/*
Copyright 2016 The Kubernetes Authors.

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

package simulator

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/set"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability/rules"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/scheduling"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/tpu"

	"k8s.io/klog/v2"
)

// NodeToBeRemoved contain information about a node that can be removed.
type NodeToBeRemoved struct {
	// Node to be removed.
	Node *apiv1.Node
	// IsRisky indicates that node has high chance to fail during removal.
	IsRisky bool
	// PodsToReschedule contains pods on the node that should be rescheduled elsewhere.
	PodsToReschedule []*apiv1.Pod
	DaemonSetPods    []*apiv1.Pod
	// OnCompletionPods contains pods on the node that have safe-to-evict=on-completion annotation
	OnCompletionPods []*apiv1.Pod
}

// UnremovableNode represents a node that can't be removed by CA.
type UnremovableNode struct {
	Node        *apiv1.Node
	Reason      UnremovableReason
	BlockingPod *drain.BlockingPod
}

// UnremovableReason represents a reason why a node can't be removed by CA.
type UnremovableReason int

// String returns the string representation of UnremovableReason.
func (r UnremovableReason) String() string {
	switch r {
	case NoReason:
		return "NoReason"
	case ScaleDownDisabledAnnotation:
		return "ScaleDownDisabledAnnotation"
	case ScaleDownUnreadyDisabled:
		return "ScaleDownUnreadyDisabled"
	case NotAutoscaled:
		return "NotAutoscaled"
	case NotUnneededLongEnough:
		return "NotUnneededLongEnough"
	case NotUnreadyLongEnough:
		return "NotUnreadyLongEnough"
	case NodeGroupMinSizeReached:
		return "NodeGroupMinSizeReached"
	case NodeGroupMaxDeletionCountReached:
		return "NodeGroupMaxDeletionCountReached"
	case AtomicScaleDownFailed:
		return "AtomicScaleDownFailed"
	case MinimalResourceLimitExceeded:
		return "MinimalResourceLimitExceeded"
	case CurrentlyBeingDeleted:
		return "CurrentlyBeingDeleted"
	case NotUnderutilized:
		return "NotUnderutilized"
	case NotUnneededOtherReason:
		return "NotUnneededOtherReason"
	case RecentlyUnremovable:
		return "RecentlyUnremovable"
	case NoPlaceToMovePods:
		return "NoPlaceToMovePods"
	case BlockedByPod:
		return "BlockedByPod"
	case UnexpectedError:
		return "UnexpectedError"
	case NoNodeInfo:
		return "NoNodeInfo"
	case BlockedByOnCompletionPod:
		return "BlockedByOnCompletionPod"
	default:
		return "Unknown"
	}
}

const (
	// NoReason - sanity check, this should never be set explicitly. If this is found in the wild, it means that it was
	// implicitly initialized and might indicate a bug.
	NoReason UnremovableReason = iota
	// ScaleDownDisabledAnnotation - node can't be removed because it has a "scale down disabled" annotation.
	ScaleDownDisabledAnnotation
	// ScaleDownUnreadyDisabled - node can't be removed because it is unready and scale down is disabled for unready nodes.
	ScaleDownUnreadyDisabled
	// NotAutoscaled - node can't be removed because it doesn't belong to an autoscaled node group.
	NotAutoscaled
	// NotUnneededLongEnough - node can't be removed because it wasn't unneeded for long enough.
	NotUnneededLongEnough
	// NotUnreadyLongEnough - node can't be removed because it wasn't unready for long enough.
	NotUnreadyLongEnough
	// NodeGroupMinSizeReached - node can't be removed because its node group is at its minimal size already.
	NodeGroupMinSizeReached
	// NodeGroupMaxDeletionCountReached - node can't be removed because max node count to be removed value set in planner reached
	NodeGroupMaxDeletionCountReached
	// AtomicScaleDownFailed - node can't be removed as node group has ZeroOrMaxNodeScaling enabled and number of nodes to remove are not equal to target size
	AtomicScaleDownFailed
	// MinimalResourceLimitExceeded - node can't be removed because it would violate cluster-wide minimal resource limits.
	MinimalResourceLimitExceeded
	// CurrentlyBeingDeleted - node can't be removed because it's already in the process of being deleted.
	CurrentlyBeingDeleted
	// NotUnderutilized - node can't be removed because it's not underutilized.
	NotUnderutilized
	// NotUnneededOtherReason - node can't be removed because it's not marked as unneeded for other reasons (e.g. it wasn't inspected at all in a given autoscaler loop).
	NotUnneededOtherReason
	// RecentlyUnremovable - node can't be removed because it was recently found to be unremovable.
	RecentlyUnremovable
	// NoPlaceToMovePods - node can't be removed because there's no place to move its pods to.
	NoPlaceToMovePods
	// BlockedByPod - node can't be removed because a pod running on it can't be moved. The reason why should be in BlockingPod.
	BlockedByPod
	// UnexpectedError - node can't be removed because of an unexpected error.
	UnexpectedError
	// NoNodeInfo - node can't be removed because it doesn't have any node info in the cluster snapshot.
	NoNodeInfo
	// BlockedByOnCompletionPod - node can't be removed because it has a pod with safe-to-evict=on-completion annotation
	BlockedByOnCompletionPod
	// unremovableReasonCount is the number of UnremovableReason values, not a reason itself. It must remain the last
	// value because UnremovableReasons relies on it. Add new reasons above it.
	unremovableReasonCount
)

// UnremovableReasons returns an iterator over all UnremovableReason values, including NoReason.
func UnremovableReasons() iter.Seq[UnremovableReason] {
	return func(yield func(UnremovableReason) bool) {
		for r := range unremovableReasonCount {
			if !yield(r) {
				return
			}
		}
	}
}

// RemovalSimulator is a helper object for simulating node removal scenarios.
type RemovalSimulator struct {
	listers             kube_util.ListerRegistry
	clusterSnapshot     clustersnapshot.ClusterSnapshot
	canPersist          bool
	deleteOptions       options.NodeDeleteOptions
	drainabilityRules   rules.Rules
	schedulingSimulator *scheduling.HintingSimulator
}

// NewRemovalSimulator returns a new RemovalSimulator.
func NewRemovalSimulator(listers kube_util.ListerRegistry, clusterSnapshot clustersnapshot.ClusterSnapshot, deleteOptions options.NodeDeleteOptions, drainabilityRules rules.Rules, persistSuccessfulSimulations bool) *RemovalSimulator {
	return &RemovalSimulator{
		listers:             listers,
		clusterSnapshot:     clusterSnapshot,
		canPersist:          persistSuccessfulSimulations,
		deleteOptions:       deleteOptions,
		drainabilityRules:   drainabilityRules,
		schedulingSimulator: scheduling.NewHintingSimulator(),
	}
}

// SimulateNodeRemoval simulates removing a node from the cluster to check
// whether it is possible to move its pods. Depending on
// the outcome, exactly one of (NodeToBeRemoved, UnremovableNode) will be
// populated in the return value, the other will be nil.
func (r *RemovalSimulator) SimulateNodeRemoval(
	ctx context.Context,
	nodeName string,
	destinationMap map[string]bool,
	timestamp time.Time,
	remainingPdbTracker pdb.RemainingPdbTracker,
) (*NodeToBeRemoved, *UnremovableNode) {
	logger := klog.FromContext(ctx)
	nodeInfo, err := r.clusterSnapshot.GetNodeInfo(nodeName)
	if err != nil {
		logger.Error(err, "Can't retrieve node from snapshot", "nodeName", nodeName)
		unremovableReason := UnexpectedError
		if errors.Is(err, clustersnapshot.ErrNodeNotFound) {
			unremovableReason = NoNodeInfo
		}
		unremovableNode := &UnremovableNode{Node: &apiv1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}}, Reason: unremovableReason}
		return nil, unremovableNode
	}
	logger.V(2).Info("Simulating node removal", "node", klog.KObj(nodeInfo.Node()))

	podMoveInfo, err := GetPodsToMove(ctx, nodeInfo, r.deleteOptions, r.drainabilityRules, r.listers, remainingPdbTracker, timestamp)
	if err != nil {
		logger.V(2).Info("Node cannot be removed", "node", klog.KObj(nodeInfo.Node()), "err", err)
		if podMoveInfo.BlockingPod != nil {
			return nil, &UnremovableNode{Node: nodeInfo.Node(), Reason: BlockedByPod, BlockingPod: podMoveInfo.BlockingPod}
		}
		return nil, &UnremovableNode{Node: nodeInfo.Node(), Reason: UnexpectedError}
	}

	err = r.withForkedSnapshot(ctx, func() error {
		return r.findPlaceFor(ctx, nodeName, podMoveInfo.Pods, destinationMap, timestamp)
	})
	if err != nil {
		logger.V(2).Info("Node is not suitable for removal", "node", klog.KObj(nodeInfo.Node()), "err", err)
		return nil, &UnremovableNode{Node: nodeInfo.Node(), Reason: NoPlaceToMovePods}
	}
	logger.V(2).Info("Node may be removed", "node", klog.KObj(nodeInfo.Node()))
	return &NodeToBeRemoved{
		Node:             nodeInfo.Node(),
		PodsToReschedule: podMoveInfo.Pods,
		DaemonSetPods:    podMoveInfo.DaemonSetPods,
		OnCompletionPods: podMoveInfo.OnCompletionPods,
	}, nil
}

// NodeGroupRemovalResult contains the outcome of a node group removal simulation.
type NodeGroupRemovalResult struct {
	// Removable contains all nodes in the group if all of them can be removed, nil otherwise.
	Removable []NodeToBeRemoved
	// Unremovable contains the failure info of the node that couldn't be removed, if any.
	Unremovable *UnremovableNode
}

// SimulateNodeGroupRemoval simulates removing a group of nodes atomically (all-or-nothing).
// If any node in the group is unremovable, or the context is done, simulation is aborted early
// and any temporary remainingPdbTracker and cluster snapshot mutations are rolled back.
// If all nodes in the group are removable, they are removed from destinationMap, so that
// subsequent simulations don't use them as destinations. Otherwise destinationMap is not modified.
//
// Drainability of each node (including the PDB rule) is evaluated against the PDB state from
// before the group simulation started. This way a PDB that allows at least one disruption doesn't
// block the group just because its budget was consumed by sibling nodes from the same group.
// Such nodes are marked as IsRisky instead, since their pods have to be evicted sequentially,
// after the pods evicted from sibling nodes get recreated elsewhere.
// Returns the simulation result and an error if the simulation was aborted, either because
// the context is done, the simulation couldn't be set up, the cluster snapshot changes couldn't
// be committed, or remainingPdbTracker couldn't be restored after the simulation was aborted.
// No node is marked as unremovable in such case, and callers shouldn't continue simulating other
// nodes with remainingPdbTracker or the cluster snapshot.
func (r *RemovalSimulator) SimulateNodeGroupRemoval(
	ctx context.Context,
	nodeNames []string,
	destinationMap map[string]bool,
	timestamp time.Time,
	remainingPdbTracker pdb.RemainingPdbTracker,
) (NodeGroupRemovalResult, error) {
	logger := klog.FromContext(ctx)

	groupNodes := set.New(nodeNames...)
	destinations := make(map[string]bool, len(destinationMap))
	for k, v := range destinationMap {
		if !groupNodes.Has(k) {
			destinations[k] = v
		}
	}

	var pdbsSnapshot []*policyv1.PodDisruptionBudget
	// drainabilityPdbTracker holds the PDB state from before the group simulation and is used
	// only for drainability checks. remainingPdbTracker keeps tracking the budget consumed by
	// the group and is used to determine whether nodes can be drained in parallel.
	var drainabilityPdbTracker pdb.RemainingPdbTracker
	if remainingPdbTracker != nil {
		// GetPdbs returns the tracker's internal objects, which RemovePods mutates in place,
		// so they have to be deep-copied to be usable for rollback.
		for _, p := range remainingPdbTracker.GetPdbs() {
			pdbsSnapshot = append(pdbsSnapshot, p.DeepCopy())
		}
		drainabilityPdbTracker = pdb.NewBasicRemainingPdbTracker()
		if err := drainabilityPdbTracker.SetPdbs(pdbsSnapshot); err != nil {
			return NodeGroupRemovalResult{}, fmt.Errorf("failed to initialize PDB tracker for group removal simulation: %w", err)
		}
	}

	r.clusterSnapshot.Fork()
	rollback := func() error {
		r.clusterSnapshot.Revert()
		if remainingPdbTracker != nil {
			if err := remainingPdbTracker.SetPdbs(pdbsSnapshot); err != nil {
				return fmt.Errorf("failed to restore PDB tracker after group removal simulation: %w", err)
			}
		}
		return nil
	}

	var removableList []NodeToBeRemoved
	for _, nodeName := range nodeNames {
		if err := ctx.Err(); err != nil {
			logger.V(2).Info("Context done. Aborting group removal simulation.", "nodeName", nodeName, "nodesCount", len(nodeNames), "err", err)
			return NodeGroupRemovalResult{}, errors.Join(err, rollback())
		}
		removable, unremovable := r.SimulateNodeRemoval(ctx, nodeName, destinations, timestamp, drainabilityPdbTracker)
		if err := ctx.Err(); err != nil {
			logger.V(2).Info("Context done. Aborting group removal simulation.", "nodeName", nodeName, "nodesCount", len(nodeNames), "err", err)
			return NodeGroupRemovalResult{}, errors.Join(err, rollback())
		}
		if unremovable != nil {
			logger.V(2).Info("Node in group cannot be removed. Early aborting group removal simulation.", "nodeName", nodeName, "nodesCount", len(nodeNames))
			if err := rollback(); err != nil {
				return NodeGroupRemovalResult{}, err
			}
			return NodeGroupRemovalResult{Unremovable: unremovable}, nil
		}

		if remainingPdbTracker != nil {
			_, inParallel, _ := remainingPdbTracker.CanRemovePods(removable.PodsToReschedule)
			if !inParallel {
				removable.IsRisky = true
			}
			remainingPdbTracker.RemovePods(removable.PodsToReschedule)
		}
		removableList = append(removableList, *removable)
	}

	if err := ctx.Err(); err != nil {
		logger.V(2).Info("Context done. Aborting group removal simulation.", "nodesCount", len(nodeNames), "err", err)
		return NodeGroupRemovalResult{}, errors.Join(err, rollback())
	}

	if err := r.clusterSnapshot.Commit(); err != nil {
		return NodeGroupRemovalResult{}, errors.Join(fmt.Errorf("failed to commit cluster snapshot after group removal simulation: %w", err), rollback())
	}
	for _, nodeName := range nodeNames {
		delete(destinationMap, nodeName)
	}
	return NodeGroupRemovalResult{Removable: removableList}, nil
}

func (r *RemovalSimulator) withForkedSnapshot(ctx context.Context, f func() error) (err error) {
	r.clusterSnapshot.Fork()
	// If f panics, err stays nil, so track whether f returned before committing.
	returned := false
	defer func() {
		if returned && err == nil && r.canPersist {
			cleanupErr := r.clusterSnapshot.Commit()
			if cleanupErr != nil {
				klog.FromContext(ctx).Error(cleanupErr, "Got error when calling ClusterSnapshot.Commit()")
				klog.FlushAndExit(klog.ExitFlushTimeout, 255)
			}
		} else {
			r.clusterSnapshot.Revert()
		}
	}()
	err = f()
	returned = true
	return err
}

func (r *RemovalSimulator) findPlaceFor(ctx context.Context, removedNode string, pods []*apiv1.Pod, nodes map[string]bool, timestamp time.Time) error {
	logger := klog.FromContext(ctx)
	isCandidateNode := func(nodeInfo *framework.NodeInfo) bool {
		return nodeInfo.Node().Name != removedNode && nodes[nodeInfo.Node().Name]
	}

	pods = tpu.ClearTPURequests(pods)

	// Unschedule the pods from the Node in the snapshot first, so that they can be scheduled elsewhere by TrySchedulePods().
	for _, pod := range pods {
		if err := r.clusterSnapshot.UnschedulePod(pod.Namespace, pod.Name, removedNode); err != nil {
			// just log error
			logger.Error(err, "Simulating removal returned error", "namespace", pod.Namespace, "pod", klog.KObj(pod))
		}
	}

	if err := r.replaceWithTaintedGhostNode(ctx, removedNode, timestamp); err != nil {
		return err
	}

	newpods := make([]*apiv1.Pod, 0, len(pods))
	for _, podptr := range pods {
		newpod := *podptr
		newpod.Spec.NodeName = ""
		newpods = append(newpods, &newpod)
	}

	schedulingResult, err := r.schedulingSimulator.TrySchedulePods(context.Background(), r.clusterSnapshot, newpods, true, clustersnapshot.SchedulingOptions{IsNodeAcceptable: isCandidateNode})
	if err != nil {
		return err
	}
	if len(schedulingResult.Statuses) != len(newpods) {
		return fmt.Errorf("can reschedule only %d out of %d pods", len(schedulingResult.Statuses), len(newpods))
	}

	// After successful scheduling simulation, remove the tainted ghost node so that
	// persisted snapshot state (used by subsequent simulations when canPersist=true)
	// correctly reflects the node being gone.
	return r.clusterSnapshot.RemoveNodeInfo(ctx, removedNode)
}

// replaceWithTaintedGhostNode replaces the given node in the snapshot with a
// pod-less copy carrying the ToBeDeletedByClusterAutoscaler NoSchedule taint.
// This mirrors what happens in reality during drain: the node is tainted but
// stays in the cluster. Keeping it in the snapshot is critical for
// PodTopologySpread constraints with the default nodeTaintsPolicy=Ignore,
// where the scheduler still counts tainted nodes as topology domains even
// though pods can't schedule on them. Removing the node entirely would
// eliminate its domain from topology calculations, making the simulation
// overly optimistic and causing scale-down/scale-up oscillation.
func (r *RemovalSimulator) replaceWithTaintedGhostNode(ctx context.Context, nodeName string, timestamp time.Time) error {
	nodeInfo, err := r.clusterSnapshot.GetNodeInfo(nodeName)
	if err != nil {
		return fmt.Errorf("couldn't get NodeInfo for removed node %s: %v", nodeName, err)
	}
	if err = r.clusterSnapshot.RemoveNodeInfo(ctx, nodeName); err != nil {
		return fmt.Errorf("couldn't remove NodeInfo for %s: %v", nodeName, err)
	}
	taintedNode := nodeInfo.Node().DeepCopy()
	taintedNode.Spec.Taints = append(taintedNode.Spec.Taints, apiv1.Taint{
		Key:    taints.ToBeDeletedTaint,
		Value:  fmt.Sprint(timestamp.Unix()),
		Effect: apiv1.TaintEffectNoSchedule,
	})
	ghostNodeInfo := framework.NewNodeInfo(taintedNode, nodeInfo.LocalResourceSlices)
	if nodeInfo.CSINode != nil {
		ghostNodeInfo.SetCSINode(nodeInfo.CSINode)
	}
	if err = r.clusterSnapshot.AddNodeInfo(ghostNodeInfo); err != nil {
		return fmt.Errorf("couldn't add tainted ghost node for %s: %v", nodeName, err)
	}
	return nil
}

// DropOldHints drops old scheduling hints.
func (r *RemovalSimulator) DropOldHints() {
	r.schedulingSimulator.DropOldHints()
}
