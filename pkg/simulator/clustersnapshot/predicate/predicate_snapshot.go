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
	"errors"
	"fmt"
	"sync"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/dynamic-resource-allocation/resourceclaim"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	schedulerimpl "k8s.io/kubernetes/pkg/scheduler/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	drautils "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"
)

type featureGateSnapshot struct {
	podLevelResources                       bool
	inPlacePodLevelResourcesVerticalScaling bool
	draNodeAllocatableResources             bool
	interPodAffinityHostnameFastPath        bool
}

func currentFeatureGates() featureGateSnapshot {
	return featureGateSnapshot{
		podLevelResources:                       utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResources),
		inPlacePodLevelResourcesVerticalScaling: utilfeature.DefaultMutableFeatureGate.Enabled(features.InPlacePodLevelResourcesVerticalScaling),
		draNodeAllocatableResources:             utilfeature.DefaultFeatureGate.Enabled(features.DRANodeAllocatableResources),
		interPodAffinityHostnameFastPath:        utilfeature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath),
	}
}

// PredicateSnapshot implements ClusterSnapshot on top of a ClusterSnapshotStore by using
// SchedulerBasedPredicateChecker to check scheduler predicates.
type PredicateSnapshot struct {
	clustersnapshot.ClusterSnapshotStore
	pluginRunner                 *SchedulerPluginRunner
	draEnabled                   bool
	enableCSINodeAwareScheduling bool
	parallelism                  int
	draSnapshot                  *drasnapshot.Snapshot
	csiSnapshot                  *csisnapshot.Snapshot
	lastFeatureGates             featureGateSnapshot
	hasLastFeatureGates          bool
	cachedNodeInfos              []*framework.NodeInfo
	cachedNodeInfosValid         bool
	nodeInfosBuf                 []*framework.NodeInfo
	prevNodeBundles              map[*apiv1.Node]*framework.NodeInfoBundle
	spareNodeBundles             map[*apiv1.Node]*framework.NodeInfoBundle
	// setStateScratch holds SetClusterState's transient index buffers, reused across calls.
	setStateScratch setClusterStateScratch
}

// setClusterStateScratch holds transient, pointer-free (or cleared-after-use) buffers used while
// rebuilding the snapshot in SetClusterState. SetClusterState is never called concurrently on the
// same PredicateSnapshot, and ParallelizeUntil workers only read these buffers before
// SetClusterState returns, so reusing them across calls is safe.
type setClusterStateScratch struct {
	nodeNameToIdx     map[string]int
	nodeNameToIdxSize int
	prevPodsByIdx     [][]schedulerinterface.PodInfo
	counts            []int32
	podNodeIdxs       []int32
	starts            []int32
	order             []int32
}

func reuseInt32s(buf []int32, n int) []int32 {
	if cap(buf) < n || cap(buf) > 2*n+64 {
		return make([]int32, n)
	}
	buf = buf[:n]
	clear(buf)
	return buf
}

// NewPredicateSnapshot builds a PredicateSnapshot.
func NewPredicateSnapshot(snapshotStore clustersnapshot.ClusterSnapshotStore, fwHandle *framework.Handle, draEnabled bool, parallelism int, enableCSINodeAwareScheduling bool, schedulerVerbosityOffset int) *PredicateSnapshot {
	parallelism = max(parallelism, 1)
	snapshot := &PredicateSnapshot{
		ClusterSnapshotStore:         snapshotStore,
		draEnabled:                   draEnabled,
		enableCSINodeAwareScheduling: enableCSINodeAwareScheduling,
		parallelism:                  parallelism,
		draSnapshot:                  drasnapshot.NewEmptySnapshot(),
		csiSnapshot:                  csisnapshot.NewEmptySnapshot(),
	}
	// Plugin runner really only needs a framework.SharedLister for running the plugins, but it also needs to run the provided Node-matching functions
	// which operate on *framework.NodeInfo. The only object that allows obtaining *framework.NodeInfos is PredicateSnapshot, so we have an ugly circular
	// dependency between PluginRunner and PredicateSnapshot.
	// TODO: Refactor PluginRunner so that it doesn't depend on PredicateSnapshot (e.g. move retrieving NodeInfos out of PluginRunner, to PredicateSnapshot).
	snapshot.pluginRunner = NewSchedulerPluginRunner(fwHandle, snapshot, parallelism, schedulerVerbosityOffset)
	return snapshot
}

// SetClusterState resets the snapshot to an unforked state and replaces the contents of the snapshot
// with the provided data. scheduledPods are correlated to their Nodes based on spec.NodeName or status.NominatedNodeName.
// The provided draSnapshot and csiSnapshot are treated as the source of truth and are eagerly
// loaded into the created NodeInfo/PodInfo objects.
func (s *PredicateSnapshot) SetClusterState(ctx context.Context, nodes []*apiv1.Node, scheduledPods []*apiv1.Pod, draSnapshot *drasnapshot.Snapshot, csiSnapshot *csisnapshot.Snapshot) error {
	currentGates := currentFeatureGates()
	scratch := &s.setStateScratch
	nodeNameToIdx := scratch.nodeNameToIdx
	if nodeNameToIdx == nil || scratch.nodeNameToIdxSize > 2*len(nodes)+64 {
		nodeNameToIdx = make(map[string]int, len(nodes))
		scratch.nodeNameToIdxSize = 0
	}
	scratch.nodeNameToIdxSize = max(scratch.nodeNameToIdxSize, len(nodes))
	defer func() {
		clear(nodeNameToIdx)
		scratch.nodeNameToIdx = nodeNameToIdx
		clear(scratch.prevPodsByIdx)
	}()
	for i, node := range nodes {
		nodeNameToIdx[node.Name] = i
	}

	var prevPodsByIdx [][]schedulerinterface.PodInfo
	if s.hasLastFeatureGates && s.lastFeatureGates == currentGates && len(scheduledPods) > 0 && len(nodes) > 0 {
		if existingNodes, err := s.ClusterSnapshotStore.NodeInfos().List(); err == nil && len(existingNodes) > 0 {
			for _, raw := range existingNodes {
				if ni, ok := raw.(*framework.NodeInfo); ok && ni.Node() != nil && len(ni.GetPods()) > 0 {
					if idx, found := nodeNameToIdx[ni.Node().Name]; found {
						if prevPodsByIdx == nil {
							if cap(scratch.prevPodsByIdx) >= len(nodes) && cap(scratch.prevPodsByIdx) <= 2*len(nodes)+64 {
								prevPodsByIdx = scratch.prevPodsByIdx[:len(nodes)]
								clear(prevPodsByIdx)
							} else {
								prevPodsByIdx = make([][]schedulerinterface.PodInfo, len(nodes))
							}
							scratch.prevPodsByIdx = prevPodsByIdx
						}
						prevPodsByIdx[idx] = ni.GetPods()
					}
				}
			}
		}
	}

	oldBundles := s.prevNodeBundles
	s.prevNodeBundles = nil
	defer func() {
		if oldBundles != nil {
			clear(oldBundles)
			if len(nodes) <= 4096 {
				s.spareNodeBundles = oldBundles
			}
		}
	}()

	s.hasLastFeatureGates = false
	s.resetNodeInfosCache()
	s.ClusterSnapshotStore.Clear()

	if draSnapshot == nil {
		draSnapshot = drasnapshot.NewEmptySnapshot()
	}
	s.draSnapshot = draSnapshot

	if csiSnapshot == nil {
		csiSnapshot = csisnapshot.NewEmptySnapshot()
	}
	s.csiSnapshot = csiSnapshot

	nodeLoggingQuota := klogx.NodesLoggingQuota()
	nodeInfos := make([]*framework.NodeInfo, len(nodes))
	nodeBundles := make([]*framework.NodeInfoBundle, len(nodes))
	var oldOwnPodsByIdx [][]schedulerinterface.PodInfo
	var nextBundles map[*apiv1.Node]*framework.NodeInfoBundle
	if len(nodes) > 0 {
		if s.spareNodeBundles != nil {
			nextBundles = s.spareNodeBundles
			s.spareNodeBundles = nil
		} else {
			nextBundles = make(map[*apiv1.Node]*framework.NodeInfoBundle, len(nodes))
		}
	}
	defer func() {
		for i, oldPods := range oldOwnPodsByIdx {
			if oldPods != nil && nodeBundles[i] != nil {
				nodeBundles[i].PutPodsBuf(oldPods, 256)
			}
		}
	}()

	for i, node := range nodes {
		var slices []*resourceapi.ResourceSlice
		if s.draEnabled && draSnapshot != nil {
			slices, _ = draSnapshot.NodeResourceSlices(node.Name)
		}
		var csiNode *storagev1.CSINode
		if s.enableCSINodeAwareScheduling && csiSnapshot != nil {
			// The CSINode object is created by asynchronously after the Node registers, so a Node can
			// legitimately exist without a backing CSINode for some time.
			var err error
			csiNode, err = csiSnapshot.Get(node.Name)
			if err != nil {
				if errors.Is(err, csisnapshot.ErrCsiNodeNotFound) {
					if v := klogx.V(4).UpTo(nodeLoggingQuota); v.Enabled() {
						v.Infof("SetClusterState: CSINode for node %q not found in the CSI snapshot, unable to populate node info: %v", node.Name, err)
					}
					csiNode = nil
				} else {
					return fmt.Errorf("failed to populate CSI snapshot: %w", err)
				}
			}
		}

		var b *framework.NodeInfoBundle
		if oldBundles != nil {
			if reused, ok := oldBundles[node]; ok {
				delete(oldBundles, node)
				b = reused
				if oldPods := b.DetachPods(); len(oldPods) > 0 || cap(oldPods) > 0 {
					if oldOwnPodsByIdx == nil {
						oldOwnPodsByIdx = make([][]schedulerinterface.PodInfo, len(nodes))
					}
					oldOwnPodsByIdx[i] = oldPods
				}
			}
		}
		if b == nil {
			b = &framework.NodeInfoBundle{}
		}
		ni := b.InitFromNode(node, slices, csiNode)
		nodeInfos[i] = ni
		nodeBundles[i] = b
		if nextBundles != nil && node != nil {
			nextBundles[node] = b
		}
	}

	if err := s.setClusterStatePods(ctx, nodeInfos, nodeBundles, nodeNameToIdx, scheduledPods, prevPodsByIdx, currentGates.interPodAffinityHostnameFastPath); err != nil {
		return err
	}

	// We build NodeInfo objects with all their pods before adding them to the store.
	// This allows parallelizing PodInfo construction and enables the store to
	// perform bulk internal state / cache updates per-node rather than per-pod.
	if bulkStore, ok := s.ClusterSnapshotStore.(interface {
		StoreNodeInfos([]*framework.NodeInfo) error
	}); ok {
		if err := bulkStore.StoreNodeInfos(nodeInfos); err != nil {
			return err
		}
	} else {
		if r, ok := s.ClusterSnapshotStore.(interface{ ReserveNodes(int) }); ok {
			r.ReserveNodes(len(nodeInfos))
		}
		for _, ni := range nodeInfos {
			if err := s.StoreNodeInfo(ni); err != nil {
				return err
			}
		}
	}

	s.prevNodeBundles = nextBundles
	s.lastFeatureGates = currentGates
	s.hasLastFeatureGates = true
	return nil
}

func (s *PredicateSnapshot) setClusterStatePods(ctx context.Context, nodeInfos []*framework.NodeInfo, nodeBundles []*framework.NodeInfoBundle, nodeNameToIdx map[string]int, scheduledPods []*apiv1.Pod, prevPodsByIdx [][]schedulerinterface.PodInfo, hostnameFastPath bool) error {
	missingNodeLoggingQuota := klogx.PodsLoggingQuota()
	if len(nodeInfos) == 0 || len(scheduledPods) == 0 {
		for _, pod := range scheduledPods {
			nodeName := pod.Spec.NodeName
			if nodeName == "" {
				nodeName = pod.Status.NominatedNodeName
			}
			if v := klogx.V(1).UpTo(missingNodeLoggingQuota); v.Enabled() {
				v.Warningf("SetClusterState: node %q bound or nominated by pod \"%s/%s\" does not exist in the snapshot", nodeName, pod.Namespace, pod.Name)
			}
		}
		if v := klogx.V(1).Over(missingNodeLoggingQuota); v.Enabled() {
			v.Warningf("Other %d pods were bound to or nominated non-existing node", -missingNodeLoggingQuota.Left())
		}
		return nil
	}

	scratch := &s.setStateScratch
	counts := reuseInt32s(scratch.counts, len(nodeInfos))
	scratch.counts = counts
	podNodeIdxs := reuseInt32s(scratch.podNodeIdxs, len(scheduledPods))
	scratch.podNodeIdxs = podNodeIdxs
	totalMatched := 0
	for i, pod := range scheduledPods {
		nodeName := pod.Spec.NodeName
		if nodeName == "" {
			nodeName = pod.Status.NominatedNodeName
		}
		nodeIdx, ok := nodeNameToIdx[nodeName]
		if !ok {
			podNodeIdxs[i] = -1
			if v := klogx.V(1).UpTo(missingNodeLoggingQuota); v.Enabled() {
				v.Warningf("SetClusterState: node %q bound or nominated by pod \"%s/%s\" does not exist in the snapshot", nodeName, pod.Namespace, pod.Name)
			}
			continue
		}
		podNodeIdxs[i] = int32(nodeIdx)
		counts[nodeIdx]++
		totalMatched++
	}

	if v := klogx.V(1).Over(missingNodeLoggingQuota); v.Enabled() {
		v.Warningf("Other %d pods were bound to or nominated non-existing node", -missingNodeLoggingQuota.Left())
	}

	if totalMatched == 0 {
		return nil
	}

	starts := reuseInt32s(scratch.starts, len(nodeInfos)+1)
	scratch.starts = starts
	for i, c := range counts {
		starts[i+1] = starts[i] + c
	}
	copy(counts, starts[:len(nodeInfos)])
	order := reuseInt32s(scratch.order, totalMatched)
	scratch.order = order
	var claimsByPodIdx map[int32][]*resourceapi.ResourceClaim
	var missingClaimsLoggingQuota *klogx.Quota

	for i, pod := range scheduledPods {
		nodeIdx := podNodeIdxs[i]
		if nodeIdx < 0 {
			continue
		}

		if s.draEnabled && s.draSnapshot != nil && len(pod.Spec.ResourceClaims) > 0 {
			// A scheduled or nominated pod can legitimately reference a ResourceClaim that is absent
			// from the DRA snapshot (e.g., garbage-collected while the pod stays Terminating, or
			// informer cache skew). Tolerate missing/unresolved claims rather than aborting the
			// autoscaling loop, while keeping tracked claims so DRA utilization remains accurate.
			claims, err := s.draSnapshot.PodClaims(pod)
			if err != nil {
				if errors.Is(err, drasnapshot.ErrResourceClaimNotFound) || errors.Is(err, drasnapshot.ErrResourceClaimNameUnresolved) {
					if missingClaimsLoggingQuota == nil {
						missingClaimsLoggingQuota = klogx.PodsLoggingQuota()
					}
					if v := klogx.V(1).UpTo(missingClaimsLoggingQuota); v.Enabled() {
						v.Warningf("SetClusterState: couldn't obtain all ResourceClaims for pod \"%s/%s\", continuing with tracked claims only: %v", pod.Namespace, pod.Name, err)
					}
					claims = s.draSnapshot.TrackedPodClaims(pod)
				} else {
					return fmt.Errorf("couldn't obtain pod %s/%s claims: %w", pod.Namespace, pod.Name, err)
				}
			}
			if len(claims) > 0 {
				if claimsByPodIdx == nil {
					claimsByPodIdx = make(map[int32][]*resourceapi.ResourceClaim)
				}
				claimsByPodIdx[int32(i)] = claims
			}
		}

		pos := counts[nodeIdx]
		counts[nodeIdx] = pos + 1
		order[pos] = int32(i)
	}

	if missingClaimsLoggingQuota != nil {
		if v := klogx.V(1).Over(missingClaimsLoggingQuota); v.Enabled() {
			v.Warningf("Other %d pods were missing some ResourceClaims in the DRA snapshot", -missingClaimsLoggingQuota.Left())
		}
	}

	populateNode := func(nodeIdx int) {
		start, end := int(starts[nodeIdx]), int(starts[nodeIdx+1])
		if start == end {
			return
		}
		nodeInfo := nodeInfos[nodeIdx]
		if nodeBundles[nodeIdx] != nil {
			nodeInfo.NodeInfo.Pods = nodeBundles[nodeIdx].TakePodsBuf(end - start)
		} else {
			nodeInfo.NodeInfo.Pods = make([]schedulerinterface.PodInfo, 0, end-start)
		}

		var prevPodList []schedulerinterface.PodInfo
		var prevPodMap map[*apiv1.Pod]*framework.PodInfo
		if prevPodsByIdx != nil && len(prevPodsByIdx[nodeIdx]) > 0 {
			prevPodList = prevPodsByIdx[nodeIdx]
			if len(prevPodList) > 32 {
				prevPodMap = make(map[*apiv1.Pod]*framework.PodInfo, len(prevPodList))
				for _, pi := range prevPodList {
					if fpi, ok := pi.(*framework.PodInfo); ok && fpi.MatchesPodState(fpi.Pod) {
						prevPodMap[fpi.Pod] = fpi
					}
				}
			}
		}

		hint := 0
		needGenBump := false
		for _, podIdx := range order[start:end] {
			pod := scheduledPods[podIdx]
			var claims []*resourceapi.ResourceClaim
			if claimsByPodIdx != nil {
				claims = claimsByPodIdx[podIdx]
			}
			var cached *framework.PodInfo
			if prevPodMap != nil {
				if fpi := prevPodMap[pod]; fpi != nil && fpi.MatchesPodState(pod) {
					cached = fpi
				}
			} else if len(prevPodList) > 0 {
				nPrev := len(prevPodList)
				for off := 0; off < nPrev; off++ {
					idx := hint + off
					if idx >= nPrev {
						idx -= nPrev
					}
					if fpi, ok := prevPodList[idx].(*framework.PodInfo); ok && fpi.MatchesPodState(pod) {
						cached = fpi
						hint = idx + 1
						if hint >= nPrev {
							hint = 0
						}
						break
					}
				}
			}
			var pi *framework.PodInfo
			if cached != nil {
				if len(claims) == 0 && len(cached.NeededResourceClaims) == 0 {
					pi = cached
				} else {
					pi = framework.NewPodInfoFromExisting(cached, claims)
				}
			} else {
				pi = framework.NewPodInfo(pod, claims)
			}
			if nodeInfo.AddPodInfoDirect(pi, hostnameFastPath) {
				needGenBump = true
			}
		}
		if needGenBump {
			nodeInfo.BumpGeneration()
		}
	}

	nNodes := len(nodeInfos)
	workers := min(s.parallelism, nNodes)
	if workers <= 1 || nNodes <= 16 {
		for nodeIdx := 0; nodeIdx < nNodes; nodeIdx++ {
			populateNode(nodeIdx)
		}
	} else {
		chunk := (nNodes + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			lo := w * chunk
			if lo >= nNodes {
				break
			}
			hi := min(lo+chunk, nNodes)
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for nodeIdx := lo; nodeIdx < hi; nodeIdx++ {
					populateNode(nodeIdx)
				}
			}(lo, hi)
		}
		wg.Wait()
	}

	return nil
}

func (s *PredicateSnapshot) invalidateNodeInfosCache() {
	s.cachedNodeInfosValid = false
	s.cachedNodeInfos = nil
	if len(s.nodeInfosBuf) > 0 {
		clear(s.nodeInfosBuf)
		s.nodeInfosBuf = s.nodeInfosBuf[:0]
	}
}

func (s *PredicateSnapshot) resetNodeInfosCache() {
	s.cachedNodeInfosValid = false
	s.cachedNodeInfos = nil
	clear(s.nodeInfosBuf[:cap(s.nodeInfosBuf)])
	s.nodeInfosBuf = nil
	if s.pluginRunner != nil {
		s.pluginRunner.resetCachedState()
	}
}

// StoreNodeInfo overrides the embedded ClusterSnapshotStore method to keep the cached node list coherent.
func (s *PredicateSnapshot) StoreNodeInfo(nodeInfo *framework.NodeInfo) error {
	s.invalidateNodeInfosCache()
	return s.ClusterSnapshotStore.StoreNodeInfo(nodeInfo)
}

// StorePodInfo overrides the embedded ClusterSnapshotStore method to keep the cached node list coherent.
func (s *PredicateSnapshot) StorePodInfo(podInfo *framework.PodInfo, nodeName string) error {
	s.invalidateNodeInfosCache()
	return s.ClusterSnapshotStore.StorePodInfo(podInfo, nodeName)
}

// RemovePodInfo overrides the embedded ClusterSnapshotStore method to keep the cached node list coherent.
func (s *PredicateSnapshot) RemovePodInfo(namespace, podName, nodeName string) error {
	s.invalidateNodeInfosCache()
	return s.ClusterSnapshotStore.RemovePodInfo(namespace, podName, nodeName)
}

// listNodeInfosReadOnly returns a cached read-only slice of all NodeInfos in the snapshot.
// Callers must not mutate the returned slice or retain it across snapshot mutations.
func (s *PredicateSnapshot) listNodeInfosReadOnly() ([]*framework.NodeInfo, error) {
	if s.cachedNodeInfosValid {
		return s.cachedNodeInfos, nil
	}
	schedNodeInfos, err := s.ClusterSnapshotStore.NodeInfos().List()
	if err != nil {
		return nil, err
	}
	if cap(s.nodeInfosBuf) < len(schedNodeInfos) {
		s.nodeInfosBuf = make([]*framework.NodeInfo, len(schedNodeInfos))
	} else {
		s.nodeInfosBuf = s.nodeInfosBuf[:len(schedNodeInfos)]
	}
	for i, schedNodeInfo := range schedNodeInfos {
		nodeInfo, ok := schedNodeInfo.(*framework.NodeInfo)
		if !ok {
			clear(s.nodeInfosBuf)
			s.nodeInfosBuf = s.nodeInfosBuf[:0]
			return nil, fmt.Errorf("expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfo)
		}
		s.nodeInfosBuf[i] = nodeInfo
	}
	s.cachedNodeInfos = s.nodeInfosBuf
	s.cachedNodeInfosValid = true
	return s.cachedNodeInfos, nil
}

// GetNodeInfo returns an internal NodeInfo wrapping the relevant schedulerimpl.NodeInfo.
//
// TODO(DRA): Beware that it may return stale ResourceClaim data.
// See framework.PodInfo.NeededResourceClaims comment.
func (s *PredicateSnapshot) GetNodeInfo(nodeName string) (*framework.NodeInfo, error) {
	schedNodeInfo, err := s.ClusterSnapshotStore.NodeInfos().Get(nodeName)
	if err != nil {
		return nil, err
	}
	nodeInfo, ok := schedNodeInfo.(*framework.NodeInfo)
	if !ok {
		return nil, fmt.Errorf("expected: %T, got: %T in the underlying store", &framework.NodeInfo{}, schedNodeInfo)
	}

	return nodeInfo, nil
}

// ListNodeInfos returns internal NodeInfos wrapping all schedulerimpl.NodeInfos in the snapshot.
//
// TODO(DRA): Beware that it may return stale ResourceClaim data.
// See PodInfo.NeededResourceClaims comment.
func (s *PredicateSnapshot) ListNodeInfos() ([]*framework.NodeInfo, error) {
	cached, err := s.listNodeInfosReadOnly()
	if err != nil {
		return nil, err
	}
	result := make([]*framework.NodeInfo, len(cached))
	copy(result, cached)
	return result, nil
}

// AddNodeInfo adds the provided internal NodeInfo to the snapshot.
// The DRA slices and CSI data are explicitly pushed into the underlying
// draSnapshot and csiSnapshot before being stored.
func (s *PredicateSnapshot) AddNodeInfo(nodeInfo *framework.NodeInfo) error {
	if s.draEnabled {
		// TODO(DRA): Add transaction-like clean-up in case of errors here - don't modify the state on any errors.
		if len(nodeInfo.LocalResourceSlices) > 0 {
			if err := s.draSnapshot.AddNodeResourceSlices(nodeInfo.Node().Name, nodeInfo.LocalResourceSlices); err != nil {
				return fmt.Errorf("couldn't add ResourceSlices to DRA snapshot: %v", err)
			}
		}

		for _, schedPodInfo := range nodeInfo.GetPods() {
			podInfo, ok := schedPodInfo.(*framework.PodInfo)
			if !ok {
				panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", schedPodInfo))
			}
			if len(podInfo.NeededResourceClaims) > 0 {
				if err := s.modifyResourceClaimsForNewPod(podInfo); err != nil {
					return err
				}
				if err := s.verifyScheduledPodResourceClaims(podInfo.Pod, nodeInfo.Node()); err != nil {
					return err
				}
			}
		}
	}

	if s.enableCSINodeAwareScheduling {
		if nodeInfo.CSINode != nil {
			if err := s.csiSnapshot.AddCSINode(nodeInfo.CSINode); err != nil {
				return err
			}
		}
	}

	s.invalidateNodeInfosCache()
	return s.StoreNodeInfo(nodeInfo)
}

// RemoveNodeInfo removes a NodeInfo matching the provided nodeName from the snapshot.
// The DRA slices and CSI data are removed from the underlying draSnapshot and csiSnapshot.
func (s *PredicateSnapshot) RemoveNodeInfo(ctx context.Context, nodeName string) error {
	nodeInfo, err := s.GetNodeInfo(nodeName)
	if err != nil {
		return err
	}

	s.invalidateNodeInfosCache()
	if err := s.ClusterSnapshotStore.RemoveNodeInfo(ctx, nodeName); err != nil {
		return err
	}

	if s.draEnabled {
		if _, found := s.draSnapshot.NodeResourceSlices(nodeName); found {
			s.draSnapshot.RemoveNodeResourceSlices(nodeName)
		}

		for _, schedPodInfo := range nodeInfo.GetPods() {
			pod := schedPodInfo.GetPod()
			if len(pod.Spec.ResourceClaims) > 0 {
				s.draSnapshot.RemovePodOwnedClaims(ctx, pod)
			}
		}
	}
	if s.enableCSINodeAwareScheduling {
		// generally a node name is same as csi node name and hence we should be safe
		if nodeInfo.CSINode != nil {
			s.csiSnapshot.RemoveCSINode(nodeName)
		}
	}
	return nil
}

// ReplaceNodeInfo atomically replaces an existing node with nodeInfo without creating a
// deletion tombstone in the underlying store when supported (falling back to Remove+Add).
func (s *PredicateSnapshot) ReplaceNodeInfo(ctx context.Context, nodeInfo *framework.NodeInfo) error {
	nodeName := nodeInfo.Node().Name
	replacer, ok := s.ClusterSnapshotStore.(interface {
		ReplaceNodeInfo(*framework.NodeInfo) error
	})
	if !ok {
		if err := s.RemoveNodeInfo(ctx, nodeName); err != nil {
			return err
		}
		return s.AddNodeInfo(nodeInfo)
	}

	oldNodeInfo, err := s.GetNodeInfo(nodeName)
	if err != nil {
		return err
	}

	if s.draEnabled {
		if _, found := s.draSnapshot.NodeResourceSlices(nodeName); found {
			s.draSnapshot.RemoveNodeResourceSlices(nodeName)
		}
		for _, schedPodInfo := range oldNodeInfo.GetPods() {
			pod := schedPodInfo.GetPod()
			if len(pod.Spec.ResourceClaims) > 0 {
				s.draSnapshot.RemovePodOwnedClaims(ctx, pod)
			}
		}
		if len(nodeInfo.LocalResourceSlices) > 0 {
			if err := s.draSnapshot.AddNodeResourceSlices(nodeName, nodeInfo.LocalResourceSlices); err != nil {
				return fmt.Errorf("couldn't add ResourceSlices to DRA snapshot: %v", err)
			}
		}
		for _, schedPodInfo := range nodeInfo.GetPods() {
			podInfo, ok := schedPodInfo.(*framework.PodInfo)
			if !ok {
				panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", schedPodInfo))
			}
			if len(podInfo.NeededResourceClaims) > 0 {
				if err := s.modifyResourceClaimsForNewPod(podInfo); err != nil {
					return err
				}
				if err := s.verifyScheduledPodResourceClaims(podInfo.Pod, nodeInfo.Node()); err != nil {
					return err
				}
			}
		}
	}

	if s.enableCSINodeAwareScheduling && oldNodeInfo.CSINode != nodeInfo.CSINode {
		if oldNodeInfo.CSINode != nil {
			s.csiSnapshot.RemoveCSINode(nodeName)
		}
		if nodeInfo.CSINode != nil {
			if err := s.csiSnapshot.AddCSINode(nodeInfo.CSINode); err != nil {
				return err
			}
		}
	}

	s.invalidateNodeInfosCache()
	return replacer.ReplaceNodeInfo(nodeInfo)
}

// PrepareFastFilterForPod prepares dst for repeated fast-filter checks of pod on this snapshot.
func (s *PredicateSnapshot) PrepareFastFilterForPod(pod *apiv1.Pod, dst *framework.FastPodFilterState) bool {
	if s.draEnabled && len(pod.Spec.ResourceClaims) > 0 {
		return false
	}
	return s.pluginRunner.PrepareFastFilterForPod(pod, dst)
}

// SchedulePod adds pod to the snapshot and schedules it to given node.
// The scheduler's Reserve phase computes DRA claim allocations, which are pushed to the draSnapshot.
// The updated claims are then pulled to construct the final PodInfo.
func (s *PredicateSnapshot) SchedulePod(pod *apiv1.Pod, nodeName string) clustersnapshot.SchedulingError {
	_, err := s.SchedulePodWithProtoPodInfo(pod, nil, nodeName)
	return err
}

// SchedulePodWithPodInfo runs all scheduler filters against filterPod and, on pass
// when DRA claim reservation is not needed, stores storePodInfo directly without
// rebuilding PodInfo or recalculating pod resources.
func (s *PredicateSnapshot) SchedulePodWithPodInfo(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, nodeName string) clustersnapshot.SchedulingError {
	_, err := s.SchedulePodWithProtoPodInfo(filterPod, storePodInfo, nodeName)
	return err
}

// SchedulePodWithPodInfoFast is like SchedulePodWithPodInfo, optionally returning a
// zero-allocation sentinel SchedulingError on predicate failure when skipFailureReason is true.
func (s *PredicateSnapshot) SchedulePodWithPodInfoFast(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, nodeName string, skipFailureReason bool) clustersnapshot.SchedulingError {
	_, err := s.schedulePodWithProtoPodInfo(nil, filterPod, storePodInfo, nodeName, skipFailureReason)
	return err
}

// SchedulePodWithFastState runs filters against nodeName using a pre-prepared fastState
// (when non-nil) and reuses or populates protoPodInfo on pass.
func (s *PredicateSnapshot) SchedulePodWithFastState(fastState *framework.FastPodFilterState, filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeName string, skipFailureReason bool) (*framework.PodInfo, clustersnapshot.SchedulingError) {
	return s.schedulePodWithProtoPodInfo(fastState, filterPod, protoPodInfo, nodeName, skipFailureReason)
}

// SchedulePodWithProtoPodInfo runs all scheduler filters against filterPod and, on pass,
// reuses protoPodInfo when non-nil and DRA claim reservation is not needed (otherwise
// constructing a PodInfo once and returning it for subsequent equivalent pods).
func (s *PredicateSnapshot) SchedulePodWithProtoPodInfo(filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeName string) (*framework.PodInfo, clustersnapshot.SchedulingError) {
	return s.schedulePodWithProtoPodInfo(nil, filterPod, protoPodInfo, nodeName, false)
}

func (s *PredicateSnapshot) schedulePodWithProtoPodInfo(fastState *framework.FastPodFilterState, filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeName string, skipFailureReason bool) (*framework.PodInfo, clustersnapshot.SchedulingError) {
	needCycleState := s.draEnabled && len(filterPod.Spec.ResourceClaims) > 0
	var (
		node       *apiv1.Node
		cycleState *schedulerimpl.CycleState
		schedErr   clustersnapshot.SchedulingError
	)
	if fastState != nil && !needCycleState {
		node, cycleState, schedErr = s.pluginRunner.runFiltersOnNodeWithFastState(fastState, filterPod, nodeName, false, skipFailureReason)
	} else {
		node, cycleState, schedErr = s.pluginRunner.runFiltersOnNode(filterPod, nodeName, needCycleState, skipFailureReason)
	}
	if schedErr != nil {
		return protoPodInfo, schedErr
	}

	if needCycleState {
		// TODO(DRA): Add transaction-like clean-up in case of errors here - don't modify the state on any errors.
		if err := s.modifyResourceClaimsForScheduledPod(filterPod, node, cycleState); err != nil {
			return protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
		if err := s.verifyScheduledPodResourceClaims(filterPod, node); err != nil {
			return protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}

	var podInfo *framework.PodInfo
	if !needCycleState && protoPodInfo != nil {
		podInfo = protoPodInfo
	} else {
		var err error
		podInfo, err = s.createPodInfo(filterPod)
		if err != nil {
			return protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}
	s.invalidateNodeInfosCache()
	if err := s.StorePodInfo(podInfo, nodeName); err != nil {
		return protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
	}
	if !needCycleState {
		return podInfo, nil
	}
	return protoPodInfo, nil
}

// SchedulePodOnAnyOfNodes tries to schedule filterPod onto the first passing node in
// nodeNames (skipping excludeNodeName), directly probing only those nodes rather than
// scanning the entire cluster snapshot.
func (s *PredicateSnapshot) SchedulePodOnAnyOfNodes(fastState *framework.FastPodFilterState, filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeNames []string, excludeNodeName string, skipFailureReason bool) (string, *framework.PodInfo, clustersnapshot.SchedulingError) {
	needCycleState := s.draEnabled && len(filterPod.Spec.ResourceClaims) > 0
	fs := fastState
	if needCycleState {
		fs = nil
	}
	node, cycleState, schedErr := s.pluginRunner.runFiltersUntilPassingNodeOnList(fs, filterPod, nodeNames, excludeNodeName, needCycleState, skipFailureReason)
	if schedErr != nil {
		return "", protoPodInfo, schedErr
	}

	if needCycleState {
		if err := s.modifyResourceClaimsForScheduledPod(filterPod, node, cycleState); err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
		if err := s.verifyScheduledPodResourceClaims(filterPod, node); err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}

	var podInfo *framework.PodInfo
	if !needCycleState && protoPodInfo != nil {
		podInfo = protoPodInfo
	} else {
		var err error
		podInfo, err = s.createPodInfo(filterPod)
		if err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}
	s.invalidateNodeInfosCache()
	if err := s.StorePodInfo(podInfo, node.Name); err != nil {
		return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
	}
	if !needCycleState {
		return node.Name, podInfo, nil
	}
	return node.Name, protoPodInfo, nil
}

// SchedulePodOnAnyNodeMatching adds pod to the snapshot and schedules it to any node matching the provided function.
// Data flow is the same as SchedulePod.
func (s *PredicateSnapshot) SchedulePodOnAnyNodeMatching(pod *apiv1.Pod, opts clustersnapshot.SchedulingOptions) (string, clustersnapshot.SchedulingError) {
	nodeName, _, err := s.SchedulePodWithProtoPodInfoOnAnyNodeMatching(pod, nil, opts)
	return nodeName, err
}

// SchedulePodWithPodInfoOnAnyNodeMatching runs all scheduler filters against filterPod
// on matching nodes and, on pass when DRA claim reservation is not needed, stores
// storePodInfo directly without rebuilding PodInfo.
func (s *PredicateSnapshot) SchedulePodWithPodInfoOnAnyNodeMatching(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, opts clustersnapshot.SchedulingOptions) (string, clustersnapshot.SchedulingError) {
	nodeName, _, err := s.SchedulePodWithProtoPodInfoOnAnyNodeMatching(filterPod, storePodInfo, opts)
	return nodeName, err
}

// SchedulePodWithProtoPodInfoOnAnyNodeMatching runs all scheduler filters against filterPod
// on matching nodes and reuses or populates protoPodInfo on pass when DRA claim reservation
// is not needed.
func (s *PredicateSnapshot) SchedulePodWithProtoPodInfoOnAnyNodeMatching(filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, opts clustersnapshot.SchedulingOptions) (string, *framework.PodInfo, clustersnapshot.SchedulingError) {
	needCycleState := s.draEnabled && len(filterPod.Spec.ResourceClaims) > 0
	node, cycleState, schedErr := s.pluginRunner.runFiltersUntilPassingNode(filterPod, opts, needCycleState)
	if schedErr != nil {
		return "", protoPodInfo, schedErr
	}

	if needCycleState {
		// TODO(DRA): Add transaction-like clean-up in case of errors here - don't modify the state on any errors.
		if err := s.modifyResourceClaimsForScheduledPod(filterPod, node, cycleState); err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
		if err := s.verifyScheduledPodResourceClaims(filterPod, node); err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}

	var podInfo *framework.PodInfo
	if !needCycleState && protoPodInfo != nil {
		podInfo = protoPodInfo
	} else {
		var err error
		podInfo, err = s.createPodInfo(filterPod)
		if err != nil {
			return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
		}
	}
	s.invalidateNodeInfosCache()
	if err := s.StorePodInfo(podInfo, node.Name); err != nil {
		return "", protoPodInfo, clustersnapshot.NewSchedulingInternalError(filterPod, err.Error())
	}
	if !needCycleState {
		return node.Name, podInfo, nil
	}
	return node.Name, protoPodInfo, nil
}

// UnschedulePod removes the given Pod from the given Node inside the snapshot.
func (s *PredicateSnapshot) UnschedulePod(namespace string, podName string, nodeName string) error {
	if s.draEnabled {
		nodeInfo, err := s.GetNodeInfo(nodeName)
		if err != nil {
			return err
		}

		var foundPod *apiv1.Pod
		for _, schedPodInfo := range nodeInfo.GetPods() {
			pod := schedPodInfo.GetPod()
			if pod.Namespace == namespace && pod.Name == podName {
				foundPod = pod
				break
			}
		}
		if foundPod == nil {
			return fmt.Errorf("pod %s/%s not found on node %s", namespace, podName, nodeName)
		}

		if len(foundPod.Spec.ResourceClaims) > 0 {
			if err := s.draSnapshot.UnreservePodClaims(foundPod); err != nil {
				return err
			}
		}
	}

	s.invalidateNodeInfosCache()
	return s.RemovePodInfo(namespace, podName, nodeName)
}

// ForceAddPod adds the given Pod to the Node with the given nodeName inside the snapshot without checking scheduler predicates.
// This method will allocate internal PodInfo and include the DRA-related information (taken from the DRA snapshot).
// It assumes the draSnapshot is already populated by the caller and just pulls from it to build the PodInfo.
// It does NOT compute or reserve new claims.
func (s *PredicateSnapshot) ForceAddPod(pod *apiv1.Pod, nodeName string) error {
	podInfo, err := s.createPodInfo(pod)
	if err != nil {
		return err
	}

	s.invalidateNodeInfosCache()
	return s.StorePodInfo(podInfo, nodeName)
}

// ForceRemovePod removes the given Pod from the snapshot.
func (s *PredicateSnapshot) ForceRemovePod(namespace string, podName string, nodeName string) error {
	s.invalidateNodeInfosCache()
	return s.RemovePodInfo(namespace, podName, nodeName)
}

// CheckPredicates checks whether scheduler predicates pass for the given pod on the given node.
func (s *PredicateSnapshot) CheckPredicates(pod *apiv1.Pod, nodeName string) clustersnapshot.SchedulingError {
	_, _, err := s.pluginRunner.runFiltersOnNode(pod, nodeName, false, false)
	return err
}

// DraSnapshot returns an interface that allows accessing and modifying the DRA objects in the snapshot.
func (s *PredicateSnapshot) DraSnapshot() *drasnapshot.Snapshot {
	return s.draSnapshot
}

// CsiSnapshot returns an interface that allows accessing and modifying the CSINode objects in the snapshot.
func (s *PredicateSnapshot) CsiSnapshot() *csisnapshot.Snapshot {
	return s.csiSnapshot
}

// TrimPools releases pooled temporary buffers held by the underlying snapshot store.
func (s *PredicateSnapshot) TrimPools() {
	s.spareNodeBundles = nil
	if trimmer, ok := s.ClusterSnapshotStore.(interface{ TrimPools() }); ok {
		trimmer.TrimPools()
	}
}

// TrimPoolsForReuse caps pooled temporary buffers held by the underlying snapshot store
// to a bounded warm working set for reuse on the next autoscaler cycle.
func (s *PredicateSnapshot) TrimPoolsForReuse() {
	if trimmer, ok := s.ClusterSnapshotStore.(interface{ TrimPoolsForReuse() }); ok {
		trimmer.TrimPoolsForReuse()
	} else if trimmer, ok := s.ClusterSnapshotStore.(interface{ TrimPools() }); ok {
		trimmer.TrimPools()
	}
}

// Clear resets the snapshot to an empty, unforked state.
func (s *PredicateSnapshot) Clear() {
	s.hasLastFeatureGates = false
	s.prevNodeBundles = nil
	s.spareNodeBundles = nil
	s.resetNodeInfosCache()
	s.ClusterSnapshotStore.Clear()
	s.draSnapshot = drasnapshot.NewEmptySnapshot()
	s.csiSnapshot = csisnapshot.NewEmptySnapshot()
}

// Fork creates a fork of snapshot state. All modifications can later be reverted to moment of forking via Revert().
func (s *PredicateSnapshot) Fork() {
	s.invalidateNodeInfosCache()
	s.ClusterSnapshotStore.Fork()
	s.draSnapshot.Fork()
	s.csiSnapshot.Fork()
}

// Revert reverts snapshot state to moment of forking.
func (s *PredicateSnapshot) Revert() {
	s.invalidateNodeInfosCache()
	s.ClusterSnapshotStore.Revert()
	s.draSnapshot.Revert()
	s.csiSnapshot.Revert()
}

// Commit commits changes done after forking.
func (s *PredicateSnapshot) Commit() error {
	s.invalidateNodeInfosCache()
	if err := s.ClusterSnapshotStore.Commit(); err != nil {
		return err
	}
	s.draSnapshot.Commit()
	s.csiSnapshot.Commit()
	return nil
}

// ResourceClaims exposes snapshot as ResourceClaimTracker
func (s *PredicateSnapshot) ResourceClaims() schedulerinterface.ResourceClaimTracker {
	return s.draSnapshot.ResourceClaims()
}

// ResourceSlices exposes snapshot as ResourceSliceLister.
func (s *PredicateSnapshot) ResourceSlices() schedulerinterface.ResourceSliceLister {
	return s.draSnapshot.ResourceSlices()
}

// DeviceClasses exposes the snapshot as DeviceClassLister.
func (s *PredicateSnapshot) DeviceClasses() schedulerinterface.DeviceClassLister {
	return s.draSnapshot.DeviceClasses()
}

// DeviceClassResolver exposes the snapshot as DeviceClassResolver.
func (s *PredicateSnapshot) DeviceClassResolver() schedulerinterface.DeviceClassResolver {
	return s.draSnapshot.DeviceClassResolver()
}

// CSINodes returns the CSI nodes snapshot.
func (s *PredicateSnapshot) CSINodes() schedulerinterface.CSINodeLister {
	return s.csiSnapshot.CSINodes()
}

// verifyScheduledPodResourceClaims verifies that all needed claims are tracked in the DRA snapshot, allocated, and available on the Node.
func (s *PredicateSnapshot) verifyScheduledPodResourceClaims(pod *apiv1.Pod, node *apiv1.Node) error {
	claims, err := s.draSnapshot.PodClaims(pod)
	if err != nil {
		return fmt.Errorf("couldn't obtain pod %s/%s claims: %v", pod.Namespace, pod.Name, err)
	}
	for _, claim := range claims {
		if available, err := drautils.ClaimAvailableOnNode(claim, node); err != nil || !available {
			return fmt.Errorf("pod %s/%s needs claim %s to schedule, but it isn't available on node %s (allocated: %v, available: %v, err: %v)", pod.Namespace, pod.Name, claim.Name, node.Name, drautils.ClaimAllocated(claim), available, err)
		}
	}
	return nil
}

func (s *PredicateSnapshot) createPodInfo(pod *apiv1.Pod) (*framework.PodInfo, error) {
	var claims []*resourceapi.ResourceClaim
	if s.draEnabled && len(pod.Spec.ResourceClaims) > 0 {
		var err error
		claims, err = s.draSnapshot.PodClaims(pod)
		if err != nil {
			return nil, fmt.Errorf("couldn't obtain pod %s/%s claims: %v", pod.Namespace, pod.Name, err)
		}
	}
	return framework.NewPodInfo(pod, claims), nil
}

func (s *PredicateSnapshot) modifyResourceClaimsForScheduledPod(pod *apiv1.Pod, node *apiv1.Node, postFilterState *schedulerimpl.CycleState) error {
	// We need to run the scheduler Reserve phase to allocate the appropriate ResourceClaims in the DRA snapshot. The allocations are
	// actually computed and cached in the Filter phase, and Reserve only grabs them from the cycle state. So this should be quick, but
	// it needs the cycle state from after running the Filter phase.
	if err := s.pluginRunner.RunReserveOnNode(pod, node.Name, postFilterState); err != nil {
		return fmt.Errorf("error while trying to run Reserve node %s for pod %s/%s: %v", node.Name, pod.Namespace, pod.Name, err)
	}

	// The pod isn't added to the ReservedFor field of the claim during the Reserve phase (it happens later, in PreBind). We can just do it
	// manually here. It shouldn't fail, it only fails if ReservedFor is at max length already, but that is checked during the Filter phase.
	if err := s.draSnapshot.ReservePodClaims(pod); err != nil {
		return fmt.Errorf("couldn't add pod %s/%s reservations to claims, this shouldn't happen: %v", pod.Namespace, pod.Name, err)
	}
	return nil
}

func (s *PredicateSnapshot) modifyResourceClaimsForNewPod(podInfo *framework.PodInfo) error {
	// PodInfo.NeededResourceClaims contains both Pod-owned and shared ResourceClaims that the Pod needs to schedule. When a new Pod is added to
	// ClusterSnapshot, we need to add the Pod-owned claims to the DRA snapshot. The shared ones should already be in the DRA snapshot,
	// so we don't add them. The claims should already be allocated in the provided PodInfo.
	var podOwnedClaims []*resourceapi.ResourceClaim
	for _, claim := range podInfo.NeededResourceClaims {
		// TODO(autoscaler/issues/9570): KEP-5729 changed IsForPod to be able to work
		// with pod groups, re-evaluate whether they need to be considered here.
		if err := resourceclaim.IsForPod(podInfo.Pod, claim, false); err == nil {
			podOwnedClaims = append(podOwnedClaims, claim)
		}
	}
	if err := s.draSnapshot.AddClaims(podOwnedClaims); err != nil {
		return fmt.Errorf("couldn't add ResourceSlices for pod %s/%s to DRA snapshot: %v", podInfo.Namespace, podInfo.Name, err)
	}

	// The Pod-owned claims should already be reserved for the Pod after sanitization, but we need to add the reservation for the new Pod
	// to the shared claims. This can fail if doing so would exceed the max reservation limit for a claim.
	if err := s.draSnapshot.ReservePodClaims(podInfo.Pod); err != nil {
		return fmt.Errorf("couldn't add pod %s/%s reservations to claims, this shouldn't happen: %v", podInfo.Namespace, podInfo.Name, err)
	}
	return nil
}
