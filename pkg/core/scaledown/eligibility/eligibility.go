/*
Copyright 2022 The Kubernetes Authors.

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

package eligibility

import (
	"context"
	"maps"
	"slices"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/actuation"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/unremovable"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/utilization"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/atomic"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

const (
	// ScaleDownDisabledKey is the name of annotation marking node as not eligible for scale down.
	ScaleDownDisabledKey = "cluster-autoscaler.kubernetes.io/scale-down-disabled"
)

// Checker is responsible for deciding which nodes pass the criteria for scale down.
type Checker struct {
	configGetter nodeGroupConfigGetter
}

type nodeGroupConfigGetter interface {
	// GetScaleDownUtilizationThreshold returns ScaleDownUtilizationThreshold value that should be used for a given NodeGroup.
	GetScaleDownUtilizationThreshold(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (float64, error)
	// GetScaleDownGpuUtilizationThreshold returns ScaleDownGpuUtilizationThreshold value that should be used for a given NodeGroup.
	GetScaleDownGpuUtilizationThreshold(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (float64, error)
	// GetIgnoreDaemonSetsUtilization returns IgnoreDaemonSetsUtilization value that should be used for a given NodeGroup.
	GetIgnoreDaemonSetsUtilization(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (bool, error)
}

// NewChecker creates a new Checker object.
func NewChecker(configGetter nodeGroupConfigGetter) *Checker {
	return &Checker{
		configGetter: configGetter,
	}
}

// FilterOutUnremovable accepts a list of nodes that are candidates for
// scale down and filters out nodes that cannot be removed, along with node
// utilization info.
// TODO(x13n): Node utilization could actually be calculated independently for
// all nodes and just used here. Next refactor...
func (c *Checker) FilterOutUnremovable(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleDownCandidates []*apiv1.Node, timestamp time.Time, unremovableNodes *unremovable.Nodes) ([]string, map[string]utilization.Info, []*simulator.UnremovableNode) {
	logger := klog.FromContext(ctx)
	ineligible := []*simulator.UnremovableNode{}
	skipped := 0
	utilizationMap := make(map[string]utilization.Info)
	currentlyUnneededNodeNames := make([]string, 0, len(scaleDownCandidates))
	utilLogsQuota := klogx.NewLoggingQuota(20)

	for _, node := range scaleDownCandidates {
		nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(node.Name)
		if err != nil {
			logger.Error(err, "Can't retrieve scale-down candidate from snapshot", "node", klog.KObj(node))
			ineligible = append(ineligible, &simulator.UnremovableNode{Node: node, Reason: simulator.UnexpectedError})
			continue
		}

		// Skip nodes that were recently checked.
		if unremovableNodes.IsRecent(node.Name) {
			ineligible = append(ineligible, &simulator.UnremovableNode{Node: node, Reason: simulator.RecentlyUnremovable})
			skipped++
			continue
		}

		reason, utilInfo := c.unremovableReasonAndNodeUtilization(ctx, autoscalingCtx, timestamp, nodeInfo, utilLogsQuota)
		if utilInfo != nil {
			utilizationMap[node.Name] = *utilInfo
		}
		if reason != simulator.NoReason {
			ineligible = append(ineligible, &simulator.UnremovableNode{Node: node, Reason: reason})
			continue
		}

		currentlyUnneededNodeNames = append(currentlyUnneededNodeNames, node.Name)
	}

	klogx.V(4).Over(utilLogsQuota).Infof("Skipped logging utilization for %d other nodes", -utilLogsQuota.Left())
	if skipped > 0 {
		logger.V(1).Info("Scale-down calculation: ignoring unremovable nodes", "nodesCount", skipped, "timeout", autoscalingCtx.UnremovableNodeRecheckTimeout)
	}

	currentlyUnneededNodeNames, atomicIneligible := c.filterIncompleteAtomicNodeGroups(ctx, autoscalingCtx, currentlyUnneededNodeNames)
	ineligible = append(ineligible, atomicIneligible...)

	return currentlyUnneededNodeNames, utilizationMap, ineligible
}

// filterIncompleteAtomicNodeGroups identifies atomic node groups in currentlyUnneededNodeNames.
// An atomic node group can be atomically scaled down only if it is complete: its unneeded
// candidates are as many as its target size, or they are all its registered nodes and either
// outnumber the target size or the node group has AllowNonAtomicScaleUpToMax set. Incomplete
// atomic node groups are filtered out of simulation, and returned as ineligible with
// Reason: simulator.AtomicScaleDownFailed.
func (c *Checker) filterIncompleteAtomicNodeGroups(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeNames []string) ([]string, []*simulator.UnremovableNode) {
	logger := klog.FromContext(ctx)
	atomicGroupNodes := make(map[string][]string)
	atomicGroupObj := make(map[string]cloudprovider.NodeGroup)
	nodeNameToNode := make(map[string]*apiv1.Node)

	for _, nodeName := range nodeNames {
		nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(nodeName)
		if err != nil || nodeInfo == nil || nodeInfo.Node() == nil {
			continue
		}
		node := nodeInfo.Node()
		nodeNameToNode[nodeName] = node
		nodeGroup, isAtomic := atomic.IsAtomicNodeGroup(ctx, autoscalingCtx, node)
		if isAtomic && nodeGroup != nil {
			ngID := nodeGroup.Id()
			atomicGroupNodes[ngID] = append(atomicGroupNodes[ngID], nodeName)
			atomicGroupObj[ngID] = nodeGroup
		}
	}

	if len(atomicGroupNodes) == 0 {
		return nodeNames, nil
	}

	filteredOutNodes := make(map[string]bool)
	var ineligible []*simulator.UnremovableNode
	filterOut := func(nodeNames []string, reason simulator.UnremovableReason) {
		for _, nodeName := range nodeNames {
			filteredOutNodes[nodeName] = true
			if node, ok := nodeNameToNode[nodeName]; ok {
				ineligible = append(ineligible, &simulator.UnremovableNode{
					Node:   node,
					Reason: reason,
				})
			}
		}
	}

	targetSizes := make(map[string]int, len(atomicGroupNodes))
	// Node groups with a number of unneeded candidates different from their target size, that need registered node count.
	var groupsToCount []cloudprovider.NodeGroup
	for _, ngID := range slices.Sorted(maps.Keys(atomicGroupNodes)) {
		ng := atomicGroupObj[ngID]
		targetSize, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Error(err, "Failed to get target size for atomic node group. Filtering out from scale down simulation.", "nodeGroupId", ng.Id())
			filterOut(atomicGroupNodes[ngID], simulator.UnexpectedError)
			continue
		}
		targetSizes[ngID] = targetSize
		if len(atomicGroupNodes[ngID]) != targetSize {
			groupsToCount = append(groupsToCount, ng)
		}
	}
	var registeredCounts map[string]int
	if len(groupsToCount) > 0 {
		var err error
		registeredCounts, err = atomic.CountRegisteredNodesPerGroup(ctx, autoscalingCtx.AllNodeLister(), groupsToCount)
		if err != nil {
			logger.Error(err, "Failed to count registered nodes for atomic node groups")
		}
	}

	for _, ng := range groupsToCount {
		ngID := ng.Id()
		unneededNodes := atomicGroupNodes[ngID]
		targetSize := targetSizes[ngID]
		if registeredCount, found := registeredCounts[ngID]; found && len(unneededNodes) == registeredCount {
			// All registered nodes are unneeded. That's enough if there are more of them than the target size.
			// With AllowNonAtomicScaleUpToMax it's also enough if there are fewer of them: partially failed
			// scale-ups are intentionally not cleaned up, so the registered node count may permanently
			// stay below the target size.
			if len(unneededNodes) > targetSize || atomic.AllowsNonAtomicScaleUpToMax(ctx, autoscalingCtx, ng) {
				continue
			}
		}
		logger.V(2).Info("Atomic node group has some unremovable nodes. Filtering out from scale down simulation.", "nodeGroupId", ng.Id(), "ngUnneededNodesCount", len(unneededNodes), "ngTargetSize", targetSize)
		filterOut(unneededNodes, simulator.AtomicScaleDownFailed)
	}

	if len(filteredOutNodes) == 0 {
		return nodeNames, nil
	}

	filteredNodeNames := make([]string, 0, len(nodeNames)-len(filteredOutNodes))
	for _, nodeName := range nodeNames {
		if !filteredOutNodes[nodeName] {
			filteredNodeNames = append(filteredNodeNames, nodeName)
		}
	}

	return filteredNodeNames, ineligible
}

func (c *Checker) unremovableReasonAndNodeUtilization(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, timestamp time.Time, nodeInfo *framework.NodeInfo, utilLogsQuota *klogx.Quota) (simulator.UnremovableReason, *utilization.Info) {
	logger := klog.FromContext(ctx)
	node := nodeInfo.Node()

	if actuation.IsNodeBeingDeleted(node, timestamp) {
		logger.V(1).Info("Skipping node from delete consideration - it is currently being deleted", "node", klog.KObj(node))
		return simulator.CurrentlyBeingDeleted, nil
	}

	// Skip nodes marked with no scale down annotation
	if HasNoScaleDownAnnotation(node) {
		logger.V(1).Info("Skipping node from delete consideration - it is marked as no scale down", "node", klog.KObj(node))
		return simulator.ScaleDownDisabledAnnotation, nil
	}

	nodeGroup, err := autoscalingCtx.CloudProvider.NodeGroupForNode(ctx, node)
	if err != nil {
		logger.Info("Node group not found for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, nil
	}
	if nodeGroup == nil {
		// We should never get here as non-autoscaled nodes should not be included in scaleDownCandidates list
		// (and the default PreFilteringScaleDownNodeProcessor would indeed filter them out).
		logger.Info("Skipped node from delete consideration - it is not autoscaled", "node", klog.KObj(node))
		return simulator.NotAutoscaled, nil
	}

	ignoreDaemonSetsUtilization, err := c.configGetter.GetIgnoreDaemonSetsUtilization(ctx, nodeGroup)
	if err != nil {
		logger.Info("Couldn't retrieve `IgnoreDaemonSetsUtilization` option for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, nil
	}

	gpuConfig := autoscalingCtx.CloudProvider.GetNodeGpuConfig(ctx, node)
	utilInfo, err := utilization.Calculate(ctx, nodeInfo, ignoreDaemonSetsUtilization, autoscalingCtx.IgnoreMirrorPodsUtilization, autoscalingCtx.DynamicResourceAllocationEnabled, gpuConfig, timestamp)
	if err != nil {
		logger.Info("Failed to calculate utilization for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, nil
	}

	// If scale down of unready nodes is disabled, skip the node if it is unready
	if !autoscalingCtx.ScaleDownUnreadyEnabled {
		readiness, _ := kube_util.GetNodeReadiness(node)
		if !readiness.Ready {
			logger.V(4).Info("Skipping unready node from delete consideration - scale-down of unready nodes is disabled", "node", klog.KObj(node))
			return simulator.ScaleDownUnreadyDisabled, nil
		}
	}

	underutilized, err := c.isNodeAtOrBelowUtilizationThreshold(ctx, autoscalingCtx, node, nodeGroup, utilInfo)
	if err != nil {
		logger.Info("Failed to check utilization thresholds for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, nil
	}
	if !underutilized {
		logger.V(4).Info("Node unremovable: resource utilization is above the scale-down utilization threshold", "node", klog.KObj(node), "resource", utilInfo.ResourceName, "utilization", utilInfo.Utilization*100)
		return simulator.NotUnderutilized, &utilInfo
	}

	klogx.V(4).UpTo(utilLogsQuota).Infof("Node %s - %s requested is %.6g%% of allocatable", node.Name, utilInfo.ResourceName, utilInfo.Utilization*100)

	return simulator.NoReason, &utilInfo
}

// isNodeAtOrBelowUtilizationThreshold determines if a given node utilization is at or below threshold.
func (c *Checker) isNodeAtOrBelowUtilizationThreshold(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node, nodeGroup cloudprovider.NodeGroup, utilInfo utilization.Info) (bool, error) {
	var threshold float64
	var err error
	gpuConfig := autoscalingCtx.CloudProvider.GetNodeGpuConfig(ctx, node)
	if gpuConfig != nil {
		threshold, err = c.configGetter.GetScaleDownGpuUtilizationThreshold(ctx, nodeGroup)
		if err != nil {
			return false, err
		}
	} else {
		threshold, err = c.configGetter.GetScaleDownUtilizationThreshold(ctx, nodeGroup)
		if err != nil {
			return false, err
		}
	}
	if utilInfo.Utilization > threshold {
		return false, nil
	}
	return true, nil
}

// HasNoScaleDownAnnotation checks whether the node has an annotation blocking it from being scaled down.
func HasNoScaleDownAnnotation(node *apiv1.Node) bool {
	return node.Annotations[ScaleDownDisabledKey] == "true"
}
