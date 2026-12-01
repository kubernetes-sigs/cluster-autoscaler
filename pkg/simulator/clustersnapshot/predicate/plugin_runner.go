/*
Copyright 2024 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package predicate

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	apiv1 "k8s.io/api/core/v1"
	schedulerimpl "k8s.io/kubernetes/pkg/scheduler/framework"
)

const (
	// sequentialNodeThreshold avoids goroutine/channel/mutex setup for small node sets
	// when strict priority ordering is not required.
	sequentialNodeThreshold = 16
	// unorderedSyncProbeFilterLimit bounds how many acceptable nodes are probed synchronously
	// before fanning out to workqueue.ParallelizeUntil.
	unorderedSyncProbeFilterLimit = 4
	// unorderedSyncProbeScanLimit bounds how many raw indices are scanned synchronously
	// while looking for acceptable nodes.
	unorderedSyncProbeScanLimit = 32
	// smallPreFilterNodeNamesLimit bounds direct GetNodeInfo lookups when PreFilter narrows
	// candidates to a small NodeNames set.
	smallPreFilterNodeNamesLimit = 32
	// fastSequentialNodeThreshold and fastSyncProbe* bound synchronous scanning on the
	// direct zero-alloc fast filter path before fanning out to worker goroutines.
	fastSequentialNodeThreshold = 64
	fastSyncProbeFilterLimit    = 32
	fastSyncProbeScanLimit      = 64
)

// SchedulerPluginRunner can be used to run various phases of scheduler plugins through the scheduler framework.
type SchedulerPluginRunner struct {
	fwHandle            *framework.Handle
	snapshot            clustersnapshot.ClusterSnapshot
	defaultNodeOrdering clustersnapshot.NodeOrderMapping
	defaultLastIndex    int
	parallelism         int
	verbosityOffset     int
	loggingCtx          context.Context
	logger              klog.Logger
	fastState           framework.FastPodFilterState
}

// NewSchedulerPluginRunner builds a SchedulerPluginRunner.
func NewSchedulerPluginRunner(fwHandle *framework.Handle, snapshot clustersnapshot.ClusterSnapshot, parallelism int, verbosityOffset int) *SchedulerPluginRunner {
	logger := klog.Background().V(verbosityOffset)
	return &SchedulerPluginRunner{
		fwHandle:            fwHandle,
		snapshot:            snapshot,
		defaultNodeOrdering: clustersnapshot.NewLastIndexOrderMapping(1),
		parallelism:         parallelism,
		verbosityOffset:     verbosityOffset,
		loggingCtx:          klog.NewContext(context.TODO(), logger),
		logger:              logger,
	}
}

func (p *SchedulerPluginRunner) draContext() (bool, bool) {
	if ps, ok := p.snapshot.(*PredicateSnapshot); ok {
		return ps.draEnabled, ps.draEnabled && ps.draSnapshot != nil && ps.draSnapshot.HasDeviceClasses()
	}
	return true, true
}

// resetCachedState drops references to snapshot NodeInfos held by the default node ordering.
// The default last-match index is intentionally preserved, matching upstream lastIndexOrderMapping semantics.
func (p *SchedulerPluginRunner) resetCachedState() {
	if p.defaultNodeOrdering != nil {
		p.defaultNodeOrdering.Reset(nil)
	}
}

// listNodeInfosForOrdering returns the NodeInfos list passed to custom NodeOrderMappings, reusing the
// PredicateSnapshot's cached read-only list when available to avoid a per-call slice allocation.
func (p *SchedulerPluginRunner) listNodeInfosForOrdering() ([]*framework.NodeInfo, error) {
	if ps, ok := p.snapshot.(*PredicateSnapshot); ok {
		return ps.listNodeInfosReadOnly()
	}
	return p.snapshot.ListNodeInfos()
}

func (p *SchedulerPluginRunner) frameworkForPod(pod *apiv1.Pod) schedulerimpl.Framework {
	if p.fwHandle.NoDRAFramework != nil &&
		len(pod.Spec.ResourceClaims) == 0 &&
		len(pod.Status.NodeAllocatableResourceClaimStatuses) == 0 &&
		pod.Status.ExtendedResourceClaimStatus == nil {
		if ps, ok := p.snapshot.(*PredicateSnapshot); ok && (!ps.draEnabled || ps.draSnapshot == nil || !ps.draSnapshot.HasDeviceClasses()) {
			return p.fwHandle.NoDRAFramework
		}
	}
	return p.fwHandle.Framework
}

func fastCycleState(needCycleState bool) *schedulerimpl.CycleState {
	if needCycleState {
		return schedulerimpl.NewCycleState()
	}
	return nil
}

// RunFiltersUntilPassingNode runs the scheduler framework PreFilter phase once, and then keeps running the Filter phase for all nodes in the cluster that match the
// opts.IsNodeAcceptable function - until a Node where the Filters pass is found. Filters are only run for matching Nodes. If no matching Node with passing Filters is found, an error is returned.
func (p *SchedulerPluginRunner) RunFiltersUntilPassingNode(pod *apiv1.Pod, opts clustersnapshot.SchedulingOptions) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	return p.runFiltersUntilPassingNode(pod, opts, true)
}

func (p *SchedulerPluginRunner) runFiltersUntilPassingNode(pod *apiv1.Pod, opts clustersnapshot.SchedulingOptions, needCycleState bool) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	loggingCtx := p.loggingCtx
	logger := p.logger
	if loggingCtx == nil {
		logger = klog.Background().V(p.verbosityOffset)
		loggingCtx = klog.NewContext(context.TODO(), logger)
	}

	draEnabled, hasDeviceClasses := p.draContext()
	if p.fwHandle.PrepareFastFilterInto(loggingCtx, pod, p.snapshot, draEnabled, hasDeviceClasses, &p.fastState) {
		// The fast-filter evaluation below never panics, so fastState is reset explicitly on every
		// return path (after the results are computed) instead of paying for a deferred call on
		// this hot path. This preserves the invariant that no pod/node pointers linger in fastState.
		if errPlugin, errReasons := p.fastState.PreFilterError(); errPlugin != "" {
			schedErr := clustersnapshot.NewFailingPredicateError(pod, errPlugin, errReasons, "PreFilter failed", "")
			p.fastState.Reset()
			return nil, nil, schedErr
		}
		if p.fastState.IsEmptyNodeNames() {
			p.fastState.Reset()
			return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
		}
		node, cycleState, schedErr := p.runFastFiltersUntilPassingNode(logger, &p.fastState, pod, opts, needCycleState)
		p.fastState.Reset()
		return node, cycleState, schedErr
	}

	p.fwHandle.DelegatingLister.UpdateDelegate(p.snapshot)
	defer p.fwHandle.DelegatingLister.ResetDelegate()

	fw := p.frameworkForPod(pod)
	state := schedulerimpl.NewCycleState()
	// Run the PreFilter phase of the framework for the Pod. This allows plugins to precompute some things (for all Nodes in the cluster at once) and
	// save them in the CycleState. During the Filter phase, plugins can retrieve the precomputes from the CycleState and use them for answering the Filter
	// for a given Node.
	preFilterResult, preFilterStatus, _ := fw.RunPreFilterPlugins(loggingCtx, state, pod)
	if !preFilterStatus.IsSuccess() {
		// If any of the plugin PreFilter methods isn't successful, the corresponding Filter method can't be run, so the whole scheduling cycle is aborted.
		// Match that behavior here.
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, preFilterStatus.Plugin(), preFilterStatus.Reasons(), "PreFilter failed", "")
	}

	allNodes := preFilterResult.AllNodes()
	if !allNodes && len(preFilterResult.NodeNames) == 0 {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	if opts.NodeOrdering == nil {
		return p.runFiltersDefaultOrder(loggingCtx, fw, state, pod, preFilterResult, allNodes, opts.IsNodeAcceptable)
	}

	nodeInfosList, err := p.listNodeInfosForOrdering()
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: %v", err))
	}
	if len(nodeInfosList) == 0 {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	nodeOrdering := opts.NodeOrdering
	nodeOrdering.Reset(nodeInfosList)

	preferInOrder := nodeOrdering.PreferProcessingInOrder()
	if p.parallelism <= 1 || (!preferInOrder && len(nodeInfosList) <= sequentialNodeThreshold) {
		for i := 0; i < len(nodeInfosList); i++ {
			nodeIndex := nodeOrdering.At(i)
			if nodeIndex < 0 {
				break
			}
			nodeInfo := nodeInfosList[nodeIndex]
			if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
				continue
			}
			if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
				nodeOrdering.MarkMatch(nodeIndex)
				return nodeInfo.Node(), state, nil
			}
		}
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	probed := 0
	if !preferInOrder {
		filtersRun := 0
		for probed < len(nodeInfosList) && probed < unorderedSyncProbeScanLimit && filtersRun < unorderedSyncProbeFilterLimit {
			nodeIndex := nodeOrdering.At(probed)
			probed++
			if nodeIndex < 0 {
				return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
			}
			nodeInfo := nodeInfosList[nodeIndex]
			if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
				continue
			}
			filtersRun++
			if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
				nodeOrdering.MarkMatch(nodeIndex)
				return nodeInfo.Node(), state, nil
			}
		}
		if probed >= len(nodeInfosList) {
			return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
		}
	}

	var (
		foundNode  *apiv1.Node
		foundIndex int
		mu         sync.Mutex
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	earliestMatch := len(nodeInfosList)

	checkNode := func(offset int) {
		i := probed + offset
		nodeIndex := nodeOrdering.At(i)
		if nodeIndex < 0 {
			cancel()
			return
		}

		nodeInfo := nodeInfosList[nodeIndex]

		// Plugins can filter some Nodes out during the PreFilter phase, if they're sure the Nodes won't work for the Pod at that stage.
		// Filters are only run for Nodes that haven't been filtered out during the PreFilter phase. Match that behavior here - skip such Nodes.
		if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
			return
		}

		// Nodes with the Unschedulable bit set will be rejected by one of the plugins during the Filter phase below. We can check that quickly here
		// and short-circuit to avoid running the expensive Filter phase at all in this case.
		if nodeInfo.Node().Spec.Unschedulable {
			return
		}

		// Check if the NodeInfo matches the provided filtering condition. This should be less expensive than running the Filter phase below, so
		// check this first.
		if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
			return
		}

		// Run the Filter phase of the framework. Plugins retrieve the state they saved during PreFilter from CycleState, and answer whether the
		// given Pod can be scheduled on the given Node.
		filterStatus := fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo)
		if filterStatus.IsSuccess() {
			// Filter passed for all plugins, so this pod can be scheduled on this Node.
			mu.Lock()
			defer mu.Unlock()
			if i < earliestMatch {
				earliestMatch = i
				foundNode = nodeInfo.Node()
				foundIndex = nodeIndex
				cancel()
			}
		}
		// Filter didn't pass for some plugin, so this Node won't work - move on to the next one.
	}

	remaining := len(nodeInfosList) - probed
	if preferInOrder {
		parallelizeUntilInOrder(ctx, p.parallelism, remaining, checkNode)
	} else {
		workqueue.ParallelizeUntil(ctx, p.parallelism, remaining, checkNode, workqueue.WithChunkSize(chunkSizeFor(remaining, p.parallelism)))
	}

	if foundNode != nil {
		nodeOrdering.MarkMatch(foundIndex)
		return foundNode, state, nil
	}

	return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
}

func (p *SchedulerPluginRunner) runFiltersDefaultOrder(
	loggingCtx context.Context,
	fw schedulerimpl.Framework,
	state *schedulerimpl.CycleState,
	pod *apiv1.Pod,
	preFilterResult *schedulerinterface.PreFilterResult,
	allNodes bool,
	isNodeAcceptable func(*framework.NodeInfo) bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	// Fast path when PreFilter narrowed candidates to a small set of node names.
	if !allNodes && len(preFilterResult.NodeNames) <= smallPreFilterNodeNamesLimit {
		for nodeName := range preFilterResult.NodeNames {
			nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
			if err != nil {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
				continue
			}
			if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
				return nodeInfo.Node(), state, nil
			}
		}
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	schedNodeInfos, err := p.snapshot.NodeInfos().List()
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: %v", err))
	}
	n := len(schedNodeInfos)
	if n == 0 {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	startOffset := (1 + p.defaultLastIndex) % n
	if startOffset < 0 {
		startOffset += n
	}

	getNodeInfo := func(raw schedulerinterface.NodeInfo) (*framework.NodeInfo, bool) {
		ni, ok := raw.(*framework.NodeInfo)
		return ni, ok
	}

	if p.parallelism <= 1 || n <= sequentialNodeThreshold {
		for i := 0; i < n; i++ {
			nodeIndex := startOffset + i
			if nodeIndex >= n {
				nodeIndex -= n
			}
			nodeInfo, ok := getNodeInfo(schedNodeInfos[nodeIndex])
			if !ok {
				return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
			}
			if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
				continue
			}
			if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
				p.defaultLastIndex = nodeIndex
				return nodeInfo.Node(), state, nil
			}
		}
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	// Probe initial candidates synchronously to avoid goroutine/mutex overhead on common fast hits.
	probed := 0
	filtersRun := 0
	for probed < n && probed < unorderedSyncProbeScanLimit && filtersRun < unorderedSyncProbeFilterLimit {
		nodeIndex := startOffset + probed
		if nodeIndex >= n {
			nodeIndex -= n
		}
		probed++
		nodeInfo, ok := getNodeInfo(schedNodeInfos[nodeIndex])
		if !ok {
			return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
		}
		if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
			continue
		}
		if nodeInfo.Node().Spec.Unschedulable {
			continue
		}
		if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
			continue
		}
		filtersRun++
		if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
			p.defaultLastIndex = nodeIndex
			return nodeInfo.Node(), state, nil
		}
	}
	if probed >= n {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	var (
		foundNode   *apiv1.Node
		foundIndex  int
		internalErr clustersnapshot.SchedulingError
		mu          sync.Mutex
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	earliestMatch := n

	remaining := n - probed
	workqueue.ParallelizeUntil(ctx, p.parallelism, remaining, func(offset int) {
		i := probed + offset
		nodeIndex := startOffset + i
		if nodeIndex >= n {
			nodeIndex -= n
		}
		nodeInfo, ok := getNodeInfo(schedNodeInfos[nodeIndex])
		if !ok {
			mu.Lock()
			if internalErr == nil {
				internalErr = clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
				cancel()
			}
			mu.Unlock()
			return
		}
		if !allNodes && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
			return
		}
		if nodeInfo.Node().Spec.Unschedulable {
			return
		}
		if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
			return
		}
		if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
			mu.Lock()
			if i < earliestMatch {
				earliestMatch = i
				foundNode = nodeInfo.Node()
				foundIndex = nodeIndex
				cancel()
			}
			mu.Unlock()
		}
	}, workqueue.WithChunkSize(chunkSizeFor(remaining, p.parallelism)))

	if internalErr != nil {
		return nil, nil, internalErr
	}
	if foundNode != nil {
		p.defaultLastIndex = foundIndex
		return foundNode, state, nil
	}

	return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
}

func (p *SchedulerPluginRunner) runFastFiltersUntilPassingNode(
	logger klog.Logger,
	fastState *framework.FastPodFilterState,
	pod *apiv1.Pod,
	opts clustersnapshot.SchedulingOptions,
	needCycleState bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	if opts.NodeOrdering == nil {
		return p.runFastFiltersDefaultOrder(logger, fastState, pod, opts.IsNodeAcceptable, needCycleState)
	}

	nodeInfosList, err := p.listNodeInfosForOrdering()
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: %v", err))
	}
	if len(nodeInfosList) == 0 {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	allNodes := fastState.AllNodes()
	nodeOrdering := opts.NodeOrdering
	nodeOrdering.Reset(nodeInfosList)

	preferInOrder := nodeOrdering.PreferProcessingInOrder()
	if p.parallelism <= 1 || (!preferInOrder && len(nodeInfosList) <= fastSequentialNodeThreshold) {
		for i := 0; i < len(nodeInfosList); i++ {
			nodeIndex := nodeOrdering.At(i)
			if nodeIndex < 0 {
				break
			}
			nodeInfo := nodeInfosList[nodeIndex]
			if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
				continue
			}
			if fastState.EvalFastFilterNode(logger, nodeInfo) {
				nodeOrdering.MarkMatch(nodeIndex)
				return nodeInfo.Node(), fastCycleState(needCycleState), nil
			}
		}
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	probed := 0
	if !preferInOrder {
		filtersRun := 0
		for probed < len(nodeInfosList) && probed < fastSyncProbeScanLimit && filtersRun < fastSyncProbeFilterLimit {
			nodeIndex := nodeOrdering.At(probed)
			probed++
			if nodeIndex < 0 {
				return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
			}
			nodeInfo := nodeInfosList[nodeIndex]
			if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
				continue
			}
			filtersRun++
			if fastState.EvalFastFilterNode(logger, nodeInfo) {
				nodeOrdering.MarkMatch(nodeIndex)
				return nodeInfo.Node(), fastCycleState(needCycleState), nil
			}
		}
		if probed >= len(nodeInfosList) {
			return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
		}
	}

	var (
		foundNode  *apiv1.Node
		foundIndex int
		mu         sync.Mutex
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	earliestMatch := len(nodeInfosList)

	checkNode := func(offset int) {
		i := probed + offset
		nodeIndex := nodeOrdering.At(i)
		if nodeIndex < 0 {
			cancel()
			return
		}

		nodeInfo := nodeInfosList[nodeIndex]
		if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
			return
		}
		if nodeInfo.Node().Spec.Unschedulable {
			return
		}
		if opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo) {
			return
		}
		if fastState.EvalFastFilterNode(logger, nodeInfo) {
			mu.Lock()
			if i < earliestMatch {
				earliestMatch = i
				foundNode = nodeInfo.Node()
				foundIndex = nodeIndex
				cancel()
			}
			mu.Unlock()
		}
	}

	remaining := len(nodeInfosList) - probed
	if preferInOrder {
		parallelizeUntilInOrder(ctx, p.parallelism, remaining, checkNode)
	} else {
		workqueue.ParallelizeUntil(ctx, p.parallelism, remaining, checkNode, workqueue.WithChunkSize(chunkSizeFor(remaining, p.parallelism)))
	}

	if foundNode != nil {
		nodeOrdering.MarkMatch(foundIndex)
		return foundNode, fastCycleState(needCycleState), nil
	}
	return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
}

func (p *SchedulerPluginRunner) runFastFiltersDefaultOrder(
	logger klog.Logger,
	fastState *framework.FastPodFilterState,
	pod *apiv1.Pod,
	isNodeAcceptable func(*framework.NodeInfo) bool,
	needCycleState bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	allNodes := fastState.AllNodes()
	if !allNodes {
		smallCount := fastState.SmallNodeNamesCount()
		if smallCount == 1 {
			nodeInfo, err := p.snapshot.GetNodeInfo(fastState.SingleNodeName())
			if err == nil && !nodeInfo.Node().Spec.Unschedulable &&
				(isNodeAcceptable == nil || isNodeAcceptable(nodeInfo)) &&
				fastState.EvalFastFilterNode(logger, nodeInfo) {
				return nodeInfo.Node(), fastCycleState(needCycleState), nil
			}
			return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
		}
		if smallCount <= smallPreFilterNodeNamesLimit {
			for nodeName := range fastState.AllowedNodeNames() {
				nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
				if err != nil {
					continue
				}
				if nodeInfo.Node().Spec.Unschedulable {
					continue
				}
				if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
					continue
				}
				if fastState.EvalFastFilterNode(logger, nodeInfo) {
					return nodeInfo.Node(), fastCycleState(needCycleState), nil
				}
			}
			return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
		}
	}

	schedNodeInfos, err := p.snapshot.NodeInfos().List()
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: %v", err))
	}
	n := len(schedNodeInfos)
	if n == 0 {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	startOffset := (1 + p.defaultLastIndex) % n
	if startOffset < 0 {
		startOffset += n
	}

	if p.parallelism <= 1 || n <= fastSequentialNodeThreshold {
		for i := 0; i < n; i++ {
			nodeIndex := startOffset + i
			if nodeIndex >= n {
				nodeIndex -= n
			}
			nodeInfo, ok := schedNodeInfos[nodeIndex].(*framework.NodeInfo)
			if !ok {
				return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
			}
			if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
				continue
			}
			if fastState.EvalFastFilterNode(logger, nodeInfo) {
				p.defaultLastIndex = nodeIndex
				return nodeInfo.Node(), fastCycleState(needCycleState), nil
			}
		}
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	probed := 0
	filtersRun := 0
	for probed < n && probed < fastSyncProbeScanLimit && filtersRun < fastSyncProbeFilterLimit {
		nodeIndex := startOffset + probed
		if nodeIndex >= n {
			nodeIndex -= n
		}
		probed++
		nodeInfo, ok := schedNodeInfos[nodeIndex].(*framework.NodeInfo)
		if !ok {
			return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
		}
		if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
			continue
		}
		if nodeInfo.Node().Spec.Unschedulable {
			continue
		}
		if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
			continue
		}
		filtersRun++
		if fastState.EvalFastFilterNode(logger, nodeInfo) {
			p.defaultLastIndex = nodeIndex
			return nodeInfo.Node(), fastCycleState(needCycleState), nil
		}
	}
	if probed >= n {
		return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}

	var (
		foundNode   *apiv1.Node
		foundIndex  int
		internalErr clustersnapshot.SchedulingError
		mu          sync.Mutex
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	earliestMatch := n

	remaining := n - probed
	workqueue.ParallelizeUntil(ctx, p.parallelism, remaining, func(offset int) {
		i := probed + offset
		nodeIndex := startOffset + i
		if nodeIndex >= n {
			nodeIndex -= n
		}
		nodeInfo, ok := schedNodeInfos[nodeIndex].(*framework.NodeInfo)
		if !ok {
			mu.Lock()
			if internalErr == nil {
				internalErr = clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error listing NodeInfos: expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfos[nodeIndex]))
				cancel()
			}
			mu.Unlock()
			return
		}
		if !allNodes && !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
			return
		}
		if nodeInfo.Node().Spec.Unschedulable {
			return
		}
		if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
			return
		}
		if fastState.EvalFastFilterNode(logger, nodeInfo) {
			mu.Lock()
			if i < earliestMatch {
				earliestMatch = i
				foundNode = nodeInfo.Node()
				foundIndex = nodeIndex
				cancel()
			}
			mu.Unlock()
		}
	}, workqueue.WithChunkSize(chunkSizeFor(remaining, p.parallelism)))

	if internalErr != nil {
		return nil, nil, internalErr
	}
	if foundNode != nil {
		p.defaultLastIndex = foundIndex
		return foundNode, fastCycleState(needCycleState), nil
	}
	return nil, nil, clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
}

// PrepareFastFilterForPod prepares dst for repeated fast-filter evaluations of pod
// against nodes in the current snapshot without running the full scheduler framework.
// Callers must call dst.Reset() once finished with the prepared state.
func (p *SchedulerPluginRunner) PrepareFastFilterForPod(pod *apiv1.Pod, dst *framework.FastPodFilterState) bool {
	loggingCtx := p.loggingCtx
	if loggingCtx == nil {
		loggingCtx = klog.NewContext(context.TODO(), klog.Background().V(p.verbosityOffset))
	}
	draEnabled, hasDeviceClasses := p.draContext()
	return p.fwHandle.PrepareFastFilterInto(loggingCtx, pod, p.snapshot, draEnabled, hasDeviceClasses, dst)
}

// RunFiltersOnNode runs the scheduler framework PreFilter and Filter phases to check if the given pod can be scheduled on the given node.
func (p *SchedulerPluginRunner) RunFiltersOnNode(pod *apiv1.Pod, nodeName string) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	return p.runFiltersOnNode(pod, nodeName, true, false)
}

func (p *SchedulerPluginRunner) runFiltersOnNode(pod *apiv1.Pod, nodeName string, needCycleState bool, skipFailureReason bool) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	loggingCtx := p.loggingCtx
	logger := p.logger
	if loggingCtx == nil {
		logger = klog.Background().V(p.verbosityOffset)
		loggingCtx = klog.NewContext(context.TODO(), logger)
	}

	nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error obtaining NodeInfo for name %q: %v", nodeName, err))
	}

	draEnabled, hasDeviceClasses := p.draContext()
	if p.fwHandle.PrepareFastFilterInto(loggingCtx, pod, p.snapshot, draEnabled, hasDeviceClasses, &p.fastState) {
		// Explicit (non-deferred) reset: fast-filter evaluation never panics. See runFiltersUntilPassingNode.
		node, cycleState, schedErr := p.evalPreparedFastFilterOnNode(logger, &p.fastState, pod, nodeInfo, needCycleState, skipFailureReason)
		p.fastState.Reset()
		return node, cycleState, schedErr
	}

	p.fwHandle.DelegatingLister.UpdateDelegate(p.snapshot)
	defer p.fwHandle.DelegatingLister.ResetDelegate()

	fw := p.frameworkForPod(pod)
	state := schedulerimpl.NewCycleState()
	// Run the PreFilter phase of the framework for the Pod and check the results. See the corresponding comments in RunFiltersUntilPassingNode() for more info.
	preFilterResult, preFilterStatus, nodeFilteringPlugins := fw.RunPreFilterPlugins(loggingCtx, state, pod)
	if !preFilterStatus.IsSuccess() {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		// nil check on preFilterStatus not required, as IsSuccess returns true for nil
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, preFilterStatus.Plugin(), preFilterStatus.Reasons(), "PreFilter failed", "")
	}
	if !preFilterResult.AllNodes() && !preFilterResult.NodeNames.Has(nodeInfo.Node().Name) {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		// in this scope, preFilterStatus is most likely nil
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, strings.Join(nodeFilteringPlugins.UnsortedList(), ", "), nil, "PreFilter filtered the Node out", "")
	}

	// Run the Filter phase of the framework for the Pod and the Node and check the results. See the corresponding comments in RunFiltersUntilPassingNode() for more info.
	filterStatus := fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo)
	if !filterStatus.IsSuccess() {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		filterName := filterStatus.Plugin()
		filterReasons := filterStatus.Reasons()
		unexpectedErrMsg := ""
		if !filterStatus.IsRejected() {
			unexpectedErrMsg = fmt.Sprintf("unexpected filter status %q", filterStatus.Code().String())
		}
		return nil, nil, p.newFailingFilterError(pod, filterName, filterReasons, unexpectedErrMsg, nodeInfo)
	}

	// PreFilter and Filter phases checked, this Pod can be scheduled on this Node.
	return nodeInfo.Node(), state, nil
}

func (p *SchedulerPluginRunner) evalPreparedFastFilterOnNode(
	logger klog.Logger,
	fastState *framework.FastPodFilterState,
	pod *apiv1.Pod,
	nodeInfo *framework.NodeInfo,
	needCycleState bool,
	skipFailureReason bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	if errPlugin, errReasons := fastState.PreFilterError(); errPlugin != "" {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, errPlugin, errReasons, "PreFilter failed", "")
	}
	if !fastState.NodeNameAllowed(nodeInfo.Node().Name) {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, fastState.PreFilterNodeFilterPlugin(), nil, "PreFilter filtered the Node out", "")
	}
	if skipFailureReason {
		if !fastState.EvalFastFilterNode(logger, nodeInfo) {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		return nodeInfo.Node(), fastCycleState(needCycleState), nil
	}
	filterName, filterReasons, passed := fastState.EvalFastFilterNodeStatus(logger, nodeInfo)
	if !passed {
		return nil, nil, p.newFailingFilterError(pod, filterName, filterReasons, "", nodeInfo)
	}
	return nodeInfo.Node(), fastCycleState(needCycleState), nil
}

func (p *SchedulerPluginRunner) runFiltersOnNodeWithFastState(
	fastState *framework.FastPodFilterState,
	pod *apiv1.Pod,
	nodeName string,
	needCycleState bool,
	skipFailureReason bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	if fastState == nil {
		return p.runFiltersOnNode(pod, nodeName, needCycleState, skipFailureReason)
	}
	logger := p.logger
	if p.loggingCtx == nil {
		logger = klog.Background().V(p.verbosityOffset)
	}
	nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
	if err != nil {
		return nil, nil, clustersnapshot.NewSchedulingInternalError(pod, fmt.Sprintf("error obtaining NodeInfo for name %q: %v", nodeName, err))
	}
	return p.evalPreparedFastFilterOnNode(logger, fastState, pod, nodeInfo, needCycleState, skipFailureReason)
}

func (p *SchedulerPluginRunner) runFiltersUntilPassingNodeOnList(
	fastState *framework.FastPodFilterState,
	pod *apiv1.Pod,
	nodeNames []string,
	excludeNodeName string,
	needCycleState bool,
	skipFailureReason bool,
) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
	noNodesErr := func() clustersnapshot.SchedulingError {
		if skipFailureReason {
			return clustersnapshot.NewFastNoNodesPassingPredicatesFoundError()
		}
		return clustersnapshot.NewNoNodesPassingPredicatesFoundError(pod)
	}
	if len(nodeNames) == 0 {
		return nil, nil, noNodesErr()
	}

	loggingCtx := p.loggingCtx
	logger := p.logger
	if loggingCtx == nil {
		logger = klog.Background().V(p.verbosityOffset)
		loggingCtx = klog.NewContext(context.TODO(), logger)
	}

	evalFastList := func(fs *framework.FastPodFilterState) (*apiv1.Node, *schedulerimpl.CycleState, clustersnapshot.SchedulingError) {
		if errPlugin, errReasons := fs.PreFilterError(); errPlugin != "" {
			if skipFailureReason {
				return nil, nil, clustersnapshot.NewFastFilterFailedError()
			}
			return nil, nil, clustersnapshot.NewFailingPredicateError(pod, errPlugin, errReasons, "PreFilter failed", "")
		}
		allNodes := fs.AllNodes()
		if !allNodes && fs.SmallNodeNamesCount() == 0 {
			return nil, nil, noNodesErr()
		}
		for _, nodeName := range nodeNames {
			if nodeName == excludeNodeName {
				continue
			}
			if !allNodes && !fs.NodeNameAllowed(nodeName) {
				continue
			}
			nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
			if err != nil {
				continue
			}
			if nodeInfo.Node().Spec.Unschedulable {
				continue
			}
			if fs.EvalFastFilterNode(logger, nodeInfo) {
				return nodeInfo.Node(), fastCycleState(needCycleState), nil
			}
		}
		return nil, nil, noNodesErr()
	}

	if fastState != nil {
		return evalFastList(fastState)
	}

	draEnabled, hasDeviceClasses := p.draContext()
	if p.fwHandle.PrepareFastFilterInto(loggingCtx, pod, p.snapshot, draEnabled, hasDeviceClasses, &p.fastState) {
		// Explicit (non-deferred) reset: fast-filter evaluation never panics. See runFiltersUntilPassingNode.
		node, cycleState, schedErr := evalFastList(&p.fastState)
		p.fastState.Reset()
		return node, cycleState, schedErr
	}

	p.fwHandle.DelegatingLister.UpdateDelegate(p.snapshot)
	defer p.fwHandle.DelegatingLister.ResetDelegate()

	fw := p.frameworkForPod(pod)
	state := schedulerimpl.NewCycleState()
	preFilterResult, preFilterStatus, _ := fw.RunPreFilterPlugins(loggingCtx, state, pod)
	if !preFilterStatus.IsSuccess() {
		if skipFailureReason {
			return nil, nil, clustersnapshot.NewFastFilterFailedError()
		}
		return nil, nil, clustersnapshot.NewFailingPredicateError(pod, preFilterStatus.Plugin(), preFilterStatus.Reasons(), "PreFilter failed", "")
	}
	allNodes := preFilterResult.AllNodes()
	if !allNodes && len(preFilterResult.NodeNames) == 0 {
		return nil, nil, noNodesErr()
	}
	for _, nodeName := range nodeNames {
		if nodeName == excludeNodeName {
			continue
		}
		if !allNodes && !preFilterResult.NodeNames.Has(nodeName) {
			continue
		}
		nodeInfo, err := p.snapshot.GetNodeInfo(nodeName)
		if err != nil {
			continue
		}
		if nodeInfo.Node().Spec.Unschedulable {
			continue
		}
		if fw.RunFilterPlugins(loggingCtx, state, pod, nodeInfo).IsSuccess() {
			return nodeInfo.Node(), state, nil
		}
	}
	return nil, nil, noNodesErr()
}

// RunReserveOnNode runs the scheduler framework Reserve phase to update the scheduler plugins state to reflect the Pod being scheduled on the Node.
func (p *SchedulerPluginRunner) RunReserveOnNode(pod *apiv1.Pod, nodeName string, postFilterState *schedulerimpl.CycleState) error {
	p.fwHandle.DelegatingLister.UpdateDelegate(p.snapshot)
	defer p.fwHandle.DelegatingLister.ResetDelegate()

	status := p.fwHandle.Framework.RunReservePluginsReserve(context.Background(), postFilterState, pod, nodeName)
	if !status.IsSuccess() {
		return fmt.Errorf("couldn't reserve node %s for pod %s/%s: %v", nodeName, pod.Namespace, pod.Name, status.Message())
	}
	return nil
}

func (p *SchedulerPluginRunner) newFailingFilterError(pod *apiv1.Pod, filterName string, filterReasons []string, unexpectedErrMsg string, nodeInfo *framework.NodeInfo) clustersnapshot.SchedulingError {
	node := nodeInfo.Node()
	if filterName == "TaintToleration" {
		return clustersnapshot.NewLazyFailingPredicateError(pod, filterName, filterReasons, unexpectedErrMsg, node.Name, true, true, slices.Clone(node.Spec.Taints))
	}
	return clustersnapshot.NewLazyFailingPredicateError(pod, filterName, filterReasons, unexpectedErrMsg, node.Name, true, false, nil)
}

// parallelizeUntilInOrder is like workqueue.ParallelizeUntil, but starts the pieces in increasing order, and never drops a
// started piece when ctx is cancelled. So if doWorkPiece cancels ctx at piece i, every piece before i still runs.
func parallelizeUntilInOrder(ctx context.Context, workers, pieces int, doWorkPiece workqueue.DoWorkPieceFunc) {
	var (
		nextPiece atomic.Int64
		wg        sync.WaitGroup
	)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				piece := int(nextPiece.Add(1) - 1)
				if piece >= pieces {
					return
				}
				doWorkPiece(piece)
			}
		}()
	}

	wg.Wait()
}

// chunkSizeFor returns a chunk size for the given number of items to use for
// parallel work. The size aims to produce good CPU utilization.
// returns max(1, min(sqrt(n), n/Parallelism))
// mimics k8s.io/kubernetes/pkg/scheduler/framework/parallelize/parallelism.go
func chunkSizeFor(n, parallelism int) int {
	s := int(math.Sqrt(float64(n)))

	if r := n/parallelism + 1; s > r {
		s = r
	} else if s < 1 {
		s = 1
	}
	return s
}
