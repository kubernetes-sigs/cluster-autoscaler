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

package scheduling

import (
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/types"
	corev1helpers "k8s.io/component-helpers/scheduling/corev1"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"

	apiv1 "k8s.io/api/core/v1"
)

const (
	// SimulationRequestorName is the key for simulation requestor.
	SimulationRequestorName = "requestor"

	// maxPlacementVerifyPasses caps multi-pass verification of co-dependent Placed proposals
	// so reverse-ordered dependencies succeed without risking O(N^2) work.
	maxPlacementVerifyPasses = 3
)

// Status contains information about pods scheduled by the HintingSimulator
type Status struct {
	Pod      *apiv1.Pod
	NodeName string
}

// HintProvider proposes node placements for pods that have no valid cached hint.
//
// Implementations must only read clusterSnapshot and must not modify it or mutate
// the input pods slice. ProposeHints is invoked at most once per distinct pod
// priority group (in descending priority order) for pods without a valid cached
// hint. Nodes with node.Spec.Unschedulable == true are always unacceptable
// (matching SchedulePodOnAnyNodeMatching); opts.IsNodeAcceptable may be nil, in
// which case all remaining nodes are acceptable. Providers may ignore
// opts.NodeOrdering and must not mutate it unsafely.
//
// If ProposeHints returns a non-nil error while ctx.Err() == nil, HintingSimulator
// falls back to regular search for the group. If ctx expires or is canceled before
// or during placement verification, HintingSimulator stops immediately and returns
// ctx.Err() (leaving remaining pods unprocessed, matching regular search). Providers
// wishing to salvage partial placements before a deadline should stop with headroom
// before ctx.Deadline() so ctx remains active during placement verification.
type HintProvider interface {
	ProposeHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, opts clustersnapshot.SchedulingOptions) (HintProposals, error)
}

// HintProposals partitions the input pods of ProposeHints into three disjoint sets.
// Any pod key present in Skipped, present in both Placed and Unschedulable, present
// in Placed with an empty node name, or absent from all three sets fails safe to
// Skipped (regular search).
type HintProposals struct {
	// Placed maps a pod's HintKey to the proposed node name in the snapshot.
	Placed map[HintKey]string
	// Unschedulable contains pods that fit on no acceptable node. HintingSimulator
	// trusts this set and skips regular search for these pods when all Placed
	// proposals succeed verification (and for pods with required PodAffinity or
	// DoNotSchedule TopologySpreadConstraints, when no Skipped pod is scheduled
	// in the same priority group). If a custom KubeSchedulerConfiguration defines
	// cluster-default DoNotSchedule PodTopologySpread constraints or custom Filter
	// plugins that can become newly satisfied when other pods schedule, providers
	// should place affected pods in Skipped rather than Unschedulable whenever any
	// other pod in the group is Skipped.
	Unschedulable map[HintKey]struct{}
	// Skipped contains pods that the provider did not decide. HintingSimulator falls
	// back to regular search for these pods.
	Skipped map[HintKey]struct{}
}

// HintingSimulatorOption configures a HintingSimulator.
type HintingSimulatorOption func(*HintingSimulator)

// WithHintProvider sets the hint provider used for pods without a valid cached hint.
func WithHintProvider(p HintProvider) HintingSimulatorOption {
	return func(s *HintingSimulator) {
		s.hintProvider = p
	}
}

// HintingSimulator is a helper object for simulating scheduler behavior.
type HintingSimulator struct {
	hints        *Hints
	hintProvider HintProvider
}

// NewHintingSimulator returns a new HintingSimulator.
func NewHintingSimulator(opts ...HintingSimulatorOption) *HintingSimulator {
	s := &HintingSimulator{
		hints: NewHints(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Result contains the results after scheduling simulations.
type Result struct {
	Statuses                   []Status
	UnprocessedPods            []*apiv1.Pod
	OverflowingControllerCount int
}

// TrySchedulePods attempts to schedule provided pods on any acceptable nodes.
// Each node is considered acceptable iff isNodeAcceptable() returns true.
// Returns a Result object consisting list of scheduled pods with assigned pods,
// a list of unprocessed pods from simulations due to exceeding the context deadline
// and the count of overflowing controllers, or an error if an unexpected error occurs.
// If the breakOnFailure is set to true, the function will stop scheduling attempts
// after the first scheduling attempt that fails. This is useful if all provided
// pods need to be scheduled.
// Note: this function does not fork clusterSnapshot: this has to be done by the caller.
// Simulations may stop early if the context deadline has passed.
func (s *HintingSimulator) TrySchedulePods(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, breakOnFailure bool, opts clustersnapshot.SchedulingOptions) (Result, error) {
	similarPods := NewSimilarPodsScheduling()

	var statuses []Status
	loggingQuota := klogx.PodsLoggingQuota()
	unschedulablePods := make(map[types.UID]bool)

	for _, podGroup := range groupByPriority(pods) {
		podsWithoutHints, groupStatuses, err := s.tryScheduleWithHints(ctx, clusterSnapshot, podGroup, opts, loggingQuota)
		statuses = append(statuses, groupStatuses...)
		if err != nil {
			return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, err)
		}

		if len(podsWithoutHints) == 0 {
			continue
		}

		if s.hintProvider != nil {
			unschedulablePods, groupStatuses, err = s.tryScheduleWithProvider(ctx, clusterSnapshot, podsWithoutHints, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
		} else {
			unschedulablePods, groupStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, podsWithoutHints, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
		}
		statuses = append(statuses, groupStatuses...)
		if err != nil {
			return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, err)
		}
		if breakOnFailure && len(unschedulablePods) > 0 {
			break
		}
	}

	klogx.V(4).Over(loggingQuota).Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
	return newResult(pods, unschedulablePods, statuses, similarPods), nil
}

func (s *HintingSimulator) tryScheduleWithHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, opts clustersnapshot.SchedulingOptions, loggingQuota *klogx.Quota) ([]*apiv1.Pod, []Status, error) {
	var podsWithoutHints []*apiv1.Pod
	var statuses []Status
	for _, pod := range pods {
		if err := ctx.Err(); err != nil {
			return podsWithoutHints, statuses, err
		}

		klogx.V(5).UpTo(loggingQuota).Infof("Looking for place for %s/%s", pod.Namespace, pod.Name)
		nodeName, err := s.tryScheduleUsingHints(clusterSnapshot, pod, opts.IsNodeAcceptable)
		if err != nil {
			return podsWithoutHints, statuses, err
		}

		if nodeName == "" {
			podsWithoutHints = append(podsWithoutHints, pod)
			continue
		}

		klogx.V(4).UpTo(loggingQuota).Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, nodeName)
		statuses = append(statuses, Status{Pod: pod, NodeName: nodeName})
	}
	return podsWithoutHints, statuses, nil
}

type proposedPlacement struct {
	pod      *apiv1.Pod
	nodeName string
}

type nodePlacementOutcome int

const (
	placementSucceeded nodePlacementOutcome = iota
	placementNodeUnavailable
	placementPredicateFailed
)

func (s *HintingSimulator) tryScheduleWithProvider(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, unschedulablePods map[types.UID]bool, similarPods *SimilarPodsScheduling, breakOnFailure bool, opts clustersnapshot.SchedulingOptions, loggingQuota *klogx.Quota) (map[types.UID]bool, []Status, error) {
	if err := ctx.Err(); err != nil {
		return unschedulablePods, nil, err
	}

	proposeStart := time.Now()
	proposals, err := s.hintProvider.ProposeHints(ctx, clusterSnapshot, slices.Clone(pods), opts)
	proposeDuration := time.Since(proposeStart)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return unschedulablePods, nil, ctxErr
		}
		klogx.V(4).Infof("HintProvider.ProposeHints failed after %v, falling back to regular search for %d pods: %v", proposeDuration, len(pods), err)
		return s.tryScheduleWithoutHints(ctx, clusterSnapshot, pods, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
	}
	if err := ctx.Err(); err != nil {
		return unschedulablePods, nil, err
	}

	var placedPods []proposedPlacement
	var providerUnschedulable []*apiv1.Pod
	var skippedPods []*apiv1.Pod
	for _, pod := range pods {
		hk := HintKeyFromPod(pod)
		_, inSkipped := proposals.Skipped[hk]
		nodeName, inPlaced := proposals.Placed[hk]
		_, inUnsched := proposals.Unschedulable[hk]
		switch {
		case inSkipped || (inPlaced && inUnsched) || (inPlaced && nodeName == ""):
			skippedPods = append(skippedPods, pod)
		case inPlaced:
			placedPods = append(placedPods, proposedPlacement{pod: pod, nodeName: nodeName})
		case inUnsched:
			providerUnschedulable = append(providerUnschedulable, pod)
		default:
			skippedPods = append(skippedPods, pod)
		}
	}

	// Test proposed placements in up to maxPlacementVerifyPasses passes while progress is
	// made so co-dependent pending pods (e.g., required pod affinity between two pods placed
	// by the provider) can succeed regardless of input order, without O(N^2) retries or
	// re-testing placements that cannot become newly schedulable when other pods are placed.
	var statuses []Status
	var failedPlaced []proposedPlacement
	pendingPlaced := placedPods
	for pass := 0; len(pendingPlaced) > 0 && pass < maxPlacementVerifyPasses; pass++ {
		var retryPlaced []proposedPlacement
		placedInPass := 0
		for _, p := range pendingPlaced {
			if err := ctx.Err(); err != nil {
				return unschedulablePods, statuses, err
			}
			outcome, err := s.tryScheduleOnNode(clusterSnapshot, p.pod, p.nodeName, opts.IsNodeAcceptable)
			if err != nil {
				return unschedulablePods, statuses, err
			}
			if outcome == placementSucceeded {
				klogx.V(4).UpTo(loggingQuota).Infof("Pod %s/%s can be moved to %s", p.pod.Namespace, p.pod.Name, p.nodeName)
				statuses = append(statuses, Status{Pod: p.pod, NodeName: p.nodeName})
				placedInPass++
			} else if outcome == placementPredicateFailed && hasPositiveInterPodConstraint(p.pod) {
				retryPlaced = append(retryPlaced, p)
			} else {
				failedPlaced = append(failedPlaced, p)
			}
		}
		pendingPlaced = retryPlaced
		if placedInPass == 0 {
			break
		}
	}
	failedPlaced = append(failedPlaced, pendingPlaced...)

	failedPlacementTests := len(failedPlaced)
	klogx.V(4).Infof("HintProvider.ProposeHints completed in %v: input=%d placed=%d unschedulable=%d skipped=%d failedPlacementTests=%d",
		proposeDuration, len(pods), len(placedPods), len(providerUnschedulable), len(skippedPods), failedPlacementTests)

	if failedPlacementTests > 0 {
		fallbackSet := make(map[*apiv1.Pod]struct{}, len(failedPlaced)+len(skippedPods))
		for _, p := range failedPlaced {
			klogx.V(5).UpTo(loggingQuota).Infof("Proposed node %s failed placement test for %s/%s, falling back to regular search", p.nodeName, p.pod.Namespace, p.pod.Name)
			fallbackSet[p.pod] = struct{}{}
		}
		for _, pod := range skippedPods {
			klogx.V(5).UpTo(loggingQuota).Infof("HintProvider skipped %s/%s, falling back to regular search", pod.Namespace, pod.Name)
			fallbackSet[pod] = struct{}{}
		}
		regularSearchPods := make([]*apiv1.Pod, 0, len(fallbackSet))
		for _, pod := range pods {
			if _, ok := fallbackSet[pod]; ok {
				regularSearchPods = append(regularSearchPods, pod)
			}
		}
		var fallbackStatuses []Status
		unschedulablePods, fallbackStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, regularSearchPods, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
		statuses = append(statuses, fallbackStatuses...)
		if err != nil {
			return unschedulablePods, statuses, err
		}
		if breakOnFailure && len(fallbackStatuses) < len(regularSearchPods) {
			return unschedulablePods, statuses, nil
		}
		// Because one or more Placed proposals failed verification, resources or constraints
		// assumed by the provider were not consumed in clusterSnapshot; re-verify
		// providerUnschedulable via regular search instead of trusting it blindly.
		if len(providerUnschedulable) > 0 {
			recheckSimilar := similarPods
			if len(fallbackStatuses) > 0 {
				recheckSimilar = NewSimilarPodsScheduling()
			}
			var recheckStatuses []Status
			unschedulablePods, recheckStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, providerUnschedulable, unschedulablePods, recheckSimilar, breakOnFailure, opts, loggingQuota)
			if recheckSimilar != similarPods {
				for uid := range recheckSimilar.overflowingControllers {
					similarPods.overflowingControllers[uid] = true
				}
			}
			statuses = append(statuses, recheckStatuses...)
			if err != nil {
				return unschedulablePods, statuses, err
			}
		}
		return unschedulablePods, statuses, nil
	}

	// All Placed proposals succeeded. Pods without positive inter-pod constraints (required
	// PodAffinity or DoNotSchedule TopologySpreadConstraints) cannot become schedulable by
	// placing Skipped pods, so they can be trusted immediately.
	var immediateUnschedulable []*apiv1.Pod
	var deferredUnschedulable []*apiv1.Pod
	for _, pod := range providerUnschedulable {
		if len(skippedPods) > 0 && hasPositiveInterPodConstraint(pod) {
			deferredUnschedulable = append(deferredUnschedulable, pod)
		} else {
			immediateUnschedulable = append(immediateUnschedulable, pod)
		}
	}

	if breakOnFailure && len(immediateUnschedulable) > 0 {
		if err := ctx.Err(); err != nil {
			return unschedulablePods, statuses, err
		}
		pod := immediateUnschedulable[0]
		klogx.V(5).UpTo(loggingQuota).Infof("HintProvider marked %s/%s unschedulable", pod.Namespace, pod.Name)
		if !similarPods.IsSimilarUnschedulable(pod) {
			similarPods.SetUnschedulable(pod)
		}
		unschedulablePods[pod.UID] = true
		return unschedulablePods, statuses, nil
	}

	// Run regular search for Skipped pods before recording immediateUnschedulable pods in
	// similarPods so unverified provider claims never short-circuit a Skipped replica.
	var skippedStatuses []Status
	if len(skippedPods) > 0 {
		for _, pod := range skippedPods {
			klogx.V(5).UpTo(loggingQuota).Infof("HintProvider skipped %s/%s, falling back to regular search", pod.Namespace, pod.Name)
		}
		unschedulablePods, skippedStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, skippedPods, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
		statuses = append(statuses, skippedStatuses...)
		if err != nil {
			return unschedulablePods, statuses, err
		}
		if breakOnFailure && len(skippedStatuses) < len(skippedPods) {
			return unschedulablePods, statuses, nil
		}
	}

	for _, pod := range immediateUnschedulable {
		if err := ctx.Err(); err != nil {
			return unschedulablePods, statuses, err
		}
		klogx.V(5).UpTo(loggingQuota).Infof("HintProvider marked %s/%s unschedulable", pod.Namespace, pod.Name)
		if !similarPods.IsSimilarUnschedulable(pod) {
			similarPods.SetUnschedulable(pod)
		}
		unschedulablePods[pod.UID] = true
	}

	if len(deferredUnschedulable) > 0 {
		if len(skippedStatuses) > 0 {
			recheckSimilar := NewSimilarPodsScheduling()
			var recheckStatuses []Status
			unschedulablePods, recheckStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, deferredUnschedulable, unschedulablePods, recheckSimilar, breakOnFailure, opts, loggingQuota)
			for uid := range recheckSimilar.overflowingControllers {
				similarPods.overflowingControllers[uid] = true
			}
			statuses = append(statuses, recheckStatuses...)
			if err != nil {
				return unschedulablePods, statuses, err
			}
		} else {
			for _, pod := range deferredUnschedulable {
				if err := ctx.Err(); err != nil {
					return unschedulablePods, statuses, err
				}
				klogx.V(5).UpTo(loggingQuota).Infof("HintProvider marked %s/%s unschedulable", pod.Namespace, pod.Name)
				if !similarPods.IsSimilarUnschedulable(pod) {
					similarPods.SetUnschedulable(pod)
				}
				unschedulablePods[pod.UID] = true
				if breakOnFailure {
					return unschedulablePods, statuses, nil
				}
			}
		}
	}

	return unschedulablePods, statuses, nil
}

// hasPositiveInterPodConstraint reports whether placing another pod in clusterSnapshot
// could make pod newly schedulable (via required PodAffinity or DoNotSchedule
// TopologySpreadConstraints).
func hasPositiveInterPodConstraint(pod *apiv1.Pod) bool {
	if affinity := pod.Spec.Affinity; affinity != nil && affinity.PodAffinity != nil {
		if len(affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			return true
		}
	}
	for i := range pod.Spec.TopologySpreadConstraints {
		if pod.Spec.TopologySpreadConstraints[i].WhenUnsatisfiable == apiv1.DoNotSchedule {
			return true
		}
	}
	return false
}

func (s *HintingSimulator) tryScheduleWithoutHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, unschedulablePods map[types.UID]bool, similarPods *SimilarPodsScheduling, breakOnFailure bool, opts clustersnapshot.SchedulingOptions, loggingQuota *klogx.Quota) (map[types.UID]bool, []Status, error) {
	var statuses []Status
	for _, pod := range pods {
		if err := ctx.Err(); err != nil {
			return unschedulablePods, statuses, err
		}

		nodeName, err := s.trySchedule(similarPods, clusterSnapshot, pod, loggingQuota, opts)
		if err != nil {
			return unschedulablePods, statuses, err
		}

		if nodeName != "" {
			klogx.V(4).UpTo(loggingQuota).Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, nodeName)
			statuses = append(statuses, Status{Pod: pod, NodeName: nodeName})
			continue
		}

		if breakOnFailure {
			unschedulablePods[pod.UID] = true
			return unschedulablePods, statuses, nil
		}

		unschedulablePods[pod.UID] = true
	}
	return unschedulablePods, statuses, nil
}

func handleContextError(ctx context.Context, pods []*apiv1.Pod, unschedulablePods map[types.UID]bool, statuses []Status, similarPods *SimilarPodsScheduling, loggingQuota *klogx.Quota, err error) (Result, error) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		requestor, found := ctx.Value(SimulationRequestorName).(string)
		if !found {
			klogx.V(4).Infof("Scheduling simulation requestor not found from context.")
			requestor = "NOT FOUND"
		}

		unprocessedPodsCount := len(pods) - len(statuses) - len(unschedulablePods)
		klogx.V(4).Infof("Scheduling simulation aborted early due to %v. Requestor: %s, Simulated %d pods. %d pods were unprocessed", err, requestor, len(statuses)+len(unschedulablePods), unprocessedPodsCount)
		klogx.V(4).Over(loggingQuota).Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())

		return newResult(pods, unschedulablePods, statuses, similarPods), nil
	}
	return Result{}, err
}

// tryScheduleUsingHints tries to schedule the provided Pod in the provided clusterSnapshot using hints. If the pod is scheduled, the name of its Node is returned. If the
// pod couldn't be scheduled using hints, an empty string and nil error is returned. Error is only returned for unexpected errors.
func (s *HintingSimulator) tryScheduleUsingHints(clusterSnapshot clustersnapshot.ClusterSnapshot, pod *apiv1.Pod, isNodeAcceptable func(*framework.NodeInfo) bool) (string, error) {
	hk := HintKeyFromPod(pod)
	hintedNode, hasHint := s.hints.Get(hk)
	if !hasHint {
		return "", nil
	}

	outcome, err := s.tryScheduleOnNode(clusterSnapshot, pod, hintedNode, isNodeAcceptable)
	if err != nil || outcome != placementSucceeded {
		return "", err
	}
	return hintedNode, nil
}

// tryScheduleOnNode runs a placement test for pod on nodeName, storing a hint if it succeeds.
// Returns placementNodeUnavailable if nodeName is missing, cordoned (Spec.Unschedulable),
// or rejected by isNodeAcceptable, and placementPredicateFailed if scheduling predicates fail.
// Error is returned only for unexpected internal scheduling errors.
func (s *HintingSimulator) tryScheduleOnNode(clusterSnapshot clustersnapshot.ClusterSnapshot, pod *apiv1.Pod, nodeName string, isNodeAcceptable func(*framework.NodeInfo) bool) (nodePlacementOutcome, error) {
	nodeInfo, err := clusterSnapshot.GetNodeInfo(nodeName)
	if err != nil {
		// The node is no longer in the cluster.
		return placementNodeUnavailable, nil
	}
	if nodeInfo.Node() == nil || nodeInfo.Node().Spec.Unschedulable {
		return placementNodeUnavailable, nil
	}
	if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
		return placementNodeUnavailable, nil
	}

	if err := clusterSnapshot.SchedulePod(pod, nodeName); err != nil {
		if err.Type() == clustersnapshot.SchedulingInternalError {
			// Unexpected error.
			return placementPredicateFailed, err
		}
		// The pod can't be scheduled on nodeName because of scheduling predicates.
		return placementPredicateFailed, nil
	}
	// The pod was scheduled on nodeName.
	s.hints.Set(HintKeyFromPod(pod), nodeName)
	return placementSucceeded, nil
}

// trySchedule tries to schedule the provided Pod in the provided clusterSnapshot on any Node passing isNodeAcceptable. If the pod is scheduled, the name of its Node is returned. If no Node
// with passing scheduling predicates could be found, an empty string and nil error is returned. Error is only returned for unexpected errors.
func (s *HintingSimulator) trySchedule(similarPods *SimilarPodsScheduling, clusterSnapshot clustersnapshot.ClusterSnapshot, pod *apiv1.Pod, loggingQuota *klogx.Quota, opts clustersnapshot.SchedulingOptions) (string, error) {
	if similarPods.IsSimilarUnschedulable(pod) {
		klogx.V(4).UpTo(loggingQuota).Infof("failed to find place for %s/%s based on similar pods scheduling", pod.Namespace, pod.Name)
		return "", nil
	}

	newNodeName, err := clusterSnapshot.SchedulePodOnAnyNodeMatching(pod, opts)
	if err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
		// Unexpected error.
		return "", err
	} else if err != nil {
		// The pod couldn't be scheduled on any Node because of scheduling predicates.
		klogx.V(4).UpTo(loggingQuota).Infof("failed to find place for %s/%s: %v", pod.Namespace, pod.Name, err)
		similarPods.SetUnschedulable(pod)
		return "", nil
	}
	// The pod was scheduled on newNodeName.
	s.hints.Set(HintKeyFromPod(pod), newNodeName)
	return newNodeName, nil
}

// DropOldHints drops old scheduling hints.
func (s *HintingSimulator) DropOldHints() {
	s.hints.DropOld()
}

// ScheduleAnywhere can be passed to TrySchedulePods when there are no extra restrictions on nodes to consider.
func ScheduleAnywhere(_ *framework.NodeInfo) bool {
	return true
}

// groupByPriority groups pods by their priority and returns a slice of pod slices, ordered from highest to lowest priority.
func groupByPriority(pods []*apiv1.Pod) [][]*apiv1.Pod {
	podGroups := make(map[int32][]*apiv1.Pod)
	for _, pod := range pods {
		priority := corev1helpers.PodPriority(pod)
		podGroups[priority] = append(podGroups[priority], pod)
	}

	var priorities []int
	for p := range podGroups {
		priorities = append(priorities, int(p))
	}

	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})

	var result [][]*apiv1.Pod
	for _, p := range priorities {
		result = append(result, podGroups[int32(p)])
	}
	return result
}

func newResult(allPods []*apiv1.Pod, unschedulablePodMap map[types.UID]bool, statuses []Status, similarPods *SimilarPodsScheduling) Result {
	processedPodMap := make(map[types.UID]bool)
	var unprocessedPods []*apiv1.Pod
	for _, status := range statuses {
		processedPodMap[status.Pod.UID] = true
	}

	for _, pod := range allPods {
		if !processedPodMap[pod.UID] && !unschedulablePodMap[pod.UID] {
			unprocessedPods = append(unprocessedPods, pod)
		}
	}
	return Result{statuses, unprocessedPods, similarPods.OverflowingControllerCount()}
}
