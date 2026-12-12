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

package unneeded

import (
	"context"
	"fmt"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/eligibility"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"

	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"

	klog "k8s.io/klog/v2"
)

// Nodes tracks the state of cluster nodes that are not needed, keeping them in
// the order in which they were last passed to Update.
type Nodes struct {
	sdtg scaleDownTimeGetter

	cachedList []*scaledown.UnneededNode
	byName     map[string]*node
	names      []string
}

type node struct {
	ntbr                     simulator.NodeToBeRemoved
	since                    time.Time
	removalThreshold         time.Duration
	thresholdRetrievalFailed bool
}

type scaleDownTimeGetter interface {
	// GetScaleDownUnneededTime returns ScaleDownUnneededTime value that should be used for a given NodeGroup.
	GetScaleDownUnneededTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
	// GetScaleDownUnreadyTime returns ScaleDownUnreadyTime value that should be used for a given NodeGroup.
	GetScaleDownUnreadyTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
}

// NewNodes returns a new initialized Nodes object.
func NewNodes(sdtg scaleDownTimeGetter) *Nodes {
	return &Nodes{
		sdtg: sdtg,
	}
}

// LoadFromExistingTaints loads any existing DeletionCandidateTaint taints from the kubernetes cluster. given a TTL for the taint
func (n *Nodes) LoadFromExistingTaints(autoscalingCtx *ca_context.AutoscalingContext, ts time.Time) error {
	allNodes, err := autoscalingCtx.ListerRegistry.AllNodeLister().List()
	if err != nil {
		return fmt.Errorf("failed to list nodes when initializing unneeded nodes: %v", err)
	}

	var deletionCandidateStalenessTTL = autoscalingCtx.NodeDeletionCandidateTTL
	var nodesWithTaints []simulator.NodeToBeRemoved
	for _, node := range allNodes {
		since, err := taints.GetDeletionCandidateTime(node)
		if err != nil {
			klog.ErrorS(err, "Failed to get pods to move for node", "node", klog.KObj(node))
			continue
		}
		if since == nil {
			continue
		}
		if since.Add(deletionCandidateStalenessTTL).Before(ts) {
			klog.V(4).InfoS("Skipping node with deletion candidate taint, since it is older than TTL", "node", klog.KObj(node), "since", since, "ttl", deletionCandidateStalenessTTL)
			continue
		}
		nodeToBeRemoved := simulator.NodeToBeRemoved{
			Node: node,
		}
		nodesWithTaints = append(nodesWithTaints, nodeToBeRemoved)
		klog.V(4).InfoS("Found node with deletion candidate taint", "node", klog.KObj(node), "since", since)
	}

	if len(nodesWithTaints) > 0 {
		klog.V(1).InfoS("Initializing unneeded nodes with nodes that have deletion candidate taints", "nodeCount", len(nodesWithTaints))
		n.initialize(autoscalingCtx, nodesWithTaints, ts)
	}

	return nil
}

// initialize initializes the Nodes object with the given node list.
// It sets the initial state of unneeded nodes reflect the taint status of nodes in the cluster.
// This is in order the avoid state loss between deployment restarts.
func (n *Nodes) initialize(autoscalingCtx *ca_context.AutoscalingContext, nodes []simulator.NodeToBeRemoved, ts time.Time) {
	n.updateInternalState(context.TODO(), autoscalingCtx, nodes, ts, func(nn simulator.NodeToBeRemoved) *time.Time {
		if since, err := taints.GetDeletionCandidateTime(nn.Node); err == nil {
			klog.V(4).InfoS("Found node with deletion candidate taint", "node", klog.KObj(nn.Node), "since", since)
			return since
		} else if since == nil {
			klog.ErrorS(err, "Failed to get deletion candidate taint time for node", "node", klog.KObj(nn.Node))
			return nil
		}
		klog.V(4).InfoS("Found node with deletion candidate taint from now", "node", klog.KObj(nn.Node))
		return nil
	})
}

// Update stores nodes along with a time at which they were found to be
// unneeded. Previously existing timestamps are preserved.
func (n *Nodes) Update(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodes []simulator.NodeToBeRemoved, ts time.Time) {
	n.updateInternalState(ctx, autoscalingCtx, nodes, ts, func(nn simulator.NodeToBeRemoved) *time.Time {
		return nil
	})
}

func (n *Nodes) updateInternalState(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodes []simulator.NodeToBeRemoved, ts time.Time, timestampGetter func(simulator.NodeToBeRemoved) *time.Time) {
	if len(nodes) == 0 {
		n.byName = nil
		n.names = nil
		n.cachedList = nil
		return
	}
	logger := klog.FromContext(ctx)
	updated := make(map[string]*node, len(nodes))
	names := make([]string, 0, len(nodes))
	nodeSlab := make([]node, len(nodes))
	for i, nn := range nodes {
		name := nn.Node.Name
		if _, seen := updated[name]; seen {
			continue
		}
		names = append(names, name)

		var since time.Time
		if val, found := n.byName[name]; found {
			since = val.since
		} else if existingts := timestampGetter(nn); existingts != nil {
			since = *existingts
		} else {
			since = ts
		}
		nodeSlab[i] = node{
			ntbr:  nn,
			since: since,
		}
		n.lookupAndSetRemovalThreshold(ctx, &nodeSlab[i], autoscalingCtx.CloudProvider)
		updated[name] = &nodeSlab[i]
	}
	n.byName = updated
	n.names = names
	n.cachedList = nil
	if loggerV := logger.V(4); loggerV.Enabled() {
		for _, k := range n.names {
			v := n.byName[k]
			loggerV.Info("Node is unneeded", "nodeName", k, "since", v.since, "duration", ts.Sub(v.since).String())
		}
	}
}

// Clear resets the internal state, dropping information about all tracked nodes.
func (n *Nodes) Clear(ctx context.Context) {
	n.Update(ctx, nil, nil, time.Time{})
}

// Contains returns true iff a given node is unneeded.
func (n *Nodes) Contains(nodeName string) bool {
	_, found := n.byName[nodeName]
	return found
}

// Len returns the number of tracked unneeded nodes.
func (n *Nodes) Len() int {
	return len(n.byName)
}

// AsList returns a slice of unneeded Node objects in the order of the last
// Update.
func (n *Nodes) AsList() []*scaledown.UnneededNode {
	if n.cachedList == nil {
		if len(n.byName) == 0 {
			n.cachedList = []*scaledown.UnneededNode{}
			return n.cachedList
		}
		slab := make([]scaledown.UnneededNode, 0, len(n.byName))
		n.cachedList = make([]*scaledown.UnneededNode, 0, len(n.byName))
		for _, name := range n.names {
			v, found := n.byName[name]
			if !found {
				continue
			}
			scaleDownReason := metrics.Empty
			if len(v.ntbr.PodsToReschedule) > 0 {
				scaleDownReason = metrics.Underutilized
			}
			slab = append(slab, scaledown.UnneededNode{
				Node:             v.ntbr.Node,
				RemovalThreshold: v.removalThreshold,
				ScaleDownReason:  scaleDownReason,
			})
			n.cachedList = append(n.cachedList, &slab[len(slab)-1])
		}
	}
	return n.cachedList
}

// Drop stops tracking a specified node.
func (n *Nodes) Drop(node string) {
	delete(n.byName, node)
	n.cachedList = nil
}

// RemovableAt returns all nodes that can be removed at a given time, divided
// into empty and non-empty node lists, as well as a list of nodes that were
// unneeded, but are not removable, annotated by reason. Empty nodes are
// evaluated before non-empty nodes, and within each group nodes are evaluated
// and returned in the order of the last Update.
func (n *Nodes) RemovableAt(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleDownContext nodes.ScaleDownContext, ts time.Time) (empty, needDrain []simulator.NodeToBeRemoved, unremovable []simulator.UnremovableNode) {
	if len(n.byName) == 0 {
		return nil, nil, nil
	}
	logger := klog.FromContext(ctx)
	v2Enabled := logger.V(2).Enabled()
	nodeGroupSize := utils.GetNodeGroupSizeMap(ctx, autoscalingCtx.CloudProvider)

	for _, name := range n.names {
		v, found := n.byName[name]
		if !found || len(v.ntbr.PodsToReschedule) > 0 {
			continue
		}
		if v2Enabled {
			logger.V(2).Info("Node is unneeded", "nodeName", name, "duration", ts.Sub(v.since).String())
		}
		if r := n.unremovableReason(ctx, autoscalingCtx, scaleDownContext, v, ts, nodeGroupSize); r != simulator.NoReason {
			unremovable = append(unremovable, simulator.UnremovableNode{Node: v.ntbr.Node, Reason: r})
			continue
		}
		empty = append(empty, v.ntbr)
	}
	for _, name := range n.names {
		v, found := n.byName[name]
		if !found || len(v.ntbr.PodsToReschedule) == 0 {
			continue
		}
		if v2Enabled {
			logger.V(2).Info("Node is unneeded", "nodeName", name, "duration", ts.Sub(v.since).String())
		}
		if r := n.unremovableReason(ctx, autoscalingCtx, scaleDownContext, v, ts, nodeGroupSize); r != simulator.NoReason {
			unremovable = append(unremovable, simulator.UnremovableNode{Node: v.ntbr.Node, Reason: r})
			continue
		}
		needDrain = append(needDrain, v.ntbr)
	}
	return
}

// lookupAndSetRemovalThreshold gets the unneeded/unready time for a node and updates the node struct.
func (n *Nodes) lookupAndSetRemovalThreshold(ctx context.Context, v *node, cp cloudprovider.CloudProvider) {
	logger := klog.FromContext(ctx)
	nodeGroup, err := cp.NodeGroupForNode(ctx, v.ntbr.Node)
	if err != nil {
		logger.Info("Error determining node group for node", "node", klog.KObj(v.ntbr.Node), "err", err)
		return
	}
	if nodeGroup == nil {
		if loggerV := logger.V(4); loggerV.Enabled() {
			loggerV.Info("Skipping node - no node group config", "node", klog.KObj(v.ntbr.Node))
		}
		return
	}

	readiness, _ := kube_util.GetNodeReadiness(v.ntbr.Node)
	var removalThreshold time.Duration

	if readiness.Ready {
		removalThreshold, err = n.sdtg.GetScaleDownUnneededTime(ctx, nodeGroup)
	} else {
		removalThreshold, err = n.sdtg.GetScaleDownUnreadyTime(ctx, nodeGroup)
	}

	if err != nil {
		logger.Info("Failed to get scale down unneeded/unready time for node", "node", klog.KObj(v.ntbr.Node), "err", err)
		v.thresholdRetrievalFailed = true
		return
	}

	v.removalThreshold = removalThreshold
}

func (n *Nodes) unremovableReason(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleDownContext nodes.ScaleDownContext, v *node, ts time.Time, nodeGroupSize map[string]int) simulator.UnremovableReason {
	logger := klog.FromContext(ctx)
	if v.thresholdRetrievalFailed {
		return simulator.UnexpectedError
	}
	node := v.ntbr.Node
	// Check if node is marked with no scale down annotation.
	if eligibility.HasNoScaleDownAnnotation(node) {
		if loggerV := logger.V(4); loggerV.Enabled() {
			loggerV.Info("Skipping node - scale down disabled annotation found", "node", klog.KObj(node))
		}
		return simulator.ScaleDownDisabledAnnotation
	}

	readiness, _ := kube_util.GetNodeReadiness(v.ntbr.Node)

	if v.removalThreshold > 0 && !v.since.Add(v.removalThreshold).Before(ts) {
		if readiness.Ready {
			return simulator.NotUnneededLongEnough
		}
		return simulator.NotUnreadyLongEnough
	}

	nodeGroup, err := autoscalingCtx.CloudProvider.NodeGroupForNode(ctx, node)
	if err != nil || nodeGroup == nil {
		if loggerV := logger.V(4); loggerV.Enabled() {
			loggerV.Info("Skipping node - no node group config", "node", klog.KObj(node))
		}
		return simulator.NotAutoscaled
	}

	if reason := verifyMinSize(ctx, node.Name, nodeGroup, nodeGroupSize, scaleDownContext.ActuationStatus); reason != simulator.NoReason {
		return reason
	}

	checkResult, err := scaleDownContext.Tracker.ConsumeQuota(ctx, autoscalingCtx, nodeGroup, node, 1)
	if err != nil {
		logger.Error(err, "Failed to check limits for node", "node", klog.KObj(node))
		return simulator.UnexpectedError
	}

	if checkResult.Exceeded() {
		if loggerV := logger.V(2); loggerV.Enabled() {
			loggerV.Info("Skipping scale down for node in this batch - would violate minimum limits", "node", klog.KObj(node))
		}
		return simulator.MinimalResourceLimitExceeded
	}

	nodeGroupSize[nodeGroup.Id()]--
	return simulator.NoReason
}

func verifyMinSize(ctx context.Context, nodeName string, nodeGroup cloudprovider.NodeGroup, nodeGroupSize map[string]int, as scaledown.ActuationStatus) simulator.UnremovableReason {
	logger := klog.FromContext(ctx)
	size, found := nodeGroupSize[nodeGroup.Id()]
	if !found {
		logger.Error(nil, "Error while checking node group size: group size not found in cache", "nodeGroupId", nodeGroup.Id())
		return simulator.UnexpectedError
	}
	deletionsInProgress := as.DeletionsCount(nodeGroup.Id())
	if size-deletionsInProgress <= nodeGroup.MinSize(ctx) {
		if loggerV := logger.V(1); loggerV.Enabled() {
			loggerV.Info("Skipping node - node group min size reached", "nodeName", nodeName)
		}
		return simulator.NodeGroupMinSizeReached
	}
	return simulator.NoReason
}
