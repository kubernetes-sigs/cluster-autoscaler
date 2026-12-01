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
	"sort"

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
)

// Status contains information about pods scheduled by the HintingSimulator
type Status struct {
	Pod      *apiv1.Pod
	NodeName string
}

// HintingSimulator is a helper object for simulating scheduler behavior.
type HintingSimulator struct {
	hints     *Hints
	hintOrder hintFirstNodeOrderMapping
	filterPod apiv1.Pod
}

type podInfoScheduler interface {
	SchedulePodWithPodInfo(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, nodeName string) clustersnapshot.SchedulingError
	SchedulePodWithPodInfoOnAnyNodeMatching(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, opts clustersnapshot.SchedulingOptions) (string, clustersnapshot.SchedulingError)
}

type fastPodInfoScheduler interface {
	SchedulePodWithPodInfoFast(filterPod *apiv1.Pod, storePodInfo *framework.PodInfo, nodeName string, skipFailureReason bool) clustersnapshot.SchedulingError
}

// NewHintingSimulator returns a new HintingSimulator.
func NewHintingSimulator() *HintingSimulator {
	return &HintingSimulator{
		hints: NewHints(),
	}
}

// Result contains the results after scheduling simulations.
type Result struct {
	Statuses                   []Status
	UnprocessedPods            []*apiv1.Pod
	OverflowingControllerCount int
}

// hintFirstNodeOrderMapping tries the hinted node at step 0 and then all other
// nodes, allowing a single PreFilter + CycleState pass to cover both hint and fallback.
// PreferProcessingInOrder returns false because SchedulerPluginRunner synchronously
// probes indices 0..3 first (so index 0 is always tried before any parallel workers),
// while fallback beyond index 3 benefits from chunked parallel scheduling.
type hintFirstNodeOrderMapping struct {
	hintNodeName string
	hintIndex    int
	length       int
}

func (m *hintFirstNodeOrderMapping) Reset(collection []*framework.NodeInfo) {
	m.length = len(collection)
	m.hintIndex = -1
	for i, ni := range collection {
		if ni.Node().Name == m.hintNodeName {
			m.hintIndex = i
			return
		}
	}
}

func (m *hintFirstNodeOrderMapping) At(i int) int {
	if i < 0 || i >= m.length {
		return -1
	}
	if m.hintIndex < 0 {
		return i
	}
	if i == 0 {
		return m.hintIndex
	}
	if i <= m.hintIndex {
		return i - 1
	}
	return i
}

func (m *hintFirstNodeOrderMapping) MarkMatch(int) {}

func (m *hintFirstNodeOrderMapping) PreferProcessingInOrder() bool {
	return false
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
	if len(pods) == 0 {
		return Result{}, nil
	}

	similarPods := NewSimilarPodsScheduling()

	var statuses []Status
	loggingQuota := klogx.PodsLoggingQuota()
	var unschedulablePods map[types.UID]bool

	for _, podGroup := range groupByPriority(pods) {
		if len(podGroup) == 1 && opts.NodeOrdering == nil && !similarPods.IsSimilarUnschedulable(podGroup[0]) {
			pod := podGroup[0]
			if err := ctx.Err(); err != nil {
				return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, err)
			}
			if v := klogx.V(5).UpTo(loggingQuota); v.Enabled() {
				v.Infof("Looking for place for %s/%s", pod.Namespace, pod.Name)
			}
			schedOpts := opts
			hk := HintKeyFromPod(pod)
			if hintedNode, hasHint := s.hints.Get(hk); hasHint {
				if nodeInfo, err := clusterSnapshot.GetNodeInfo(hintedNode); err == nil && (opts.IsNodeAcceptable == nil || opts.IsNodeAcceptable(nodeInfo)) {
					schedOpts.NodeOrdering = &hintFirstNodeOrderMapping{hintNodeName: hintedNode}
				}
			}
			newNodeName, schedErr := clusterSnapshot.SchedulePodOnAnyNodeMatching(pod, schedOpts)
			if schedErr != nil && schedErr.Type() == clustersnapshot.SchedulingInternalError {
				return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, schedErr)
			}
			if schedErr != nil {
				if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
					v.Infof("failed to find place for %s/%s: %v", pod.Namespace, pod.Name, schedErr)
				}
				similarPods.SetUnschedulable(pod)
				if unschedulablePods == nil {
					unschedulablePods = make(map[types.UID]bool)
				}
				unschedulablePods[pod.UID] = true
				if breakOnFailure {
					if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
						v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
					}
				}
				continue
			}
			s.hints.Set(hk, newNodeName)
			if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
				v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, newNodeName)
			}
			if statuses == nil {
				statuses = make([]Status, 0, len(pods))
			}
			statuses = append(statuses, Status{Pod: pod, NodeName: newNodeName})
			continue
		}

		podsWithoutHints, groupStatuses, err := s.tryScheduleWithHints(ctx, clusterSnapshot, podGroup, opts, loggingQuota)
		if len(groupStatuses) > 0 {
			if statuses == nil {
				statuses = groupStatuses
			} else {
				statuses = append(statuses, groupStatuses...)
			}
		}
		if err != nil {
			return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, err)
		}

		unschedulablePods, groupStatuses, err = s.tryScheduleWithoutHints(ctx, clusterSnapshot, podsWithoutHints, unschedulablePods, similarPods, breakOnFailure, opts, loggingQuota)
		if len(groupStatuses) > 0 {
			if statuses == nil {
				statuses = groupStatuses
			} else {
				statuses = append(statuses, groupStatuses...)
			}
		}
		if err != nil {
			return handleContextError(ctx, pods, unschedulablePods, statuses, similarPods, loggingQuota, err)
		}
	}

	if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
		v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
	}
	if len(statuses)+len(unschedulablePods) == len(pods) {
		return Result{statuses, nil, similarPods.OverflowingControllerCount()}, nil
	}
	return newResult(pods, unschedulablePods, statuses, similarPods), nil
}

func (s *HintingSimulator) tryScheduleWithHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, opts clustersnapshot.SchedulingOptions, loggingQuota *klogx.Quota) ([]*apiv1.Pod, []Status, error) {
	if s.hints.Len() == 0 {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		return pods, nil, nil
	}
	var podsWithoutHints []*apiv1.Pod
	var statuses []Status
	diverged := false
	for i, pod := range pods {
		if err := ctx.Err(); err != nil {
			if !diverged {
				return pods[:i], statuses, err
			}
			return podsWithoutHints, statuses, err
		}

		if v := klogx.V(5).UpTo(loggingQuota); v.Enabled() {
			v.Infof("Looking for place for %s/%s", pod.Namespace, pod.Name)
		}
		nodeName, err := s.tryScheduleUsingHints(clusterSnapshot, pod, opts.IsNodeAcceptable)
		if err != nil {
			if !diverged {
				return pods[:i], statuses, err
			}
			return podsWithoutHints, statuses, err
		}

		if nodeName == "" {
			if diverged {
				podsWithoutHints = append(podsWithoutHints, pod)
			}
			continue
		}

		if !diverged {
			diverged = true
			if i > 0 {
				podsWithoutHints = make([]*apiv1.Pod, i, len(pods)-1)
				copy(podsWithoutHints, pods[:i])
			}
		}
		if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
			v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, nodeName)
		}
		if statuses == nil {
			statuses = make([]Status, 0, len(pods)-i)
		}
		statuses = append(statuses, Status{Pod: pod, NodeName: nodeName})
	}
	if !diverged {
		return pods, statuses, nil
	}
	return podsWithoutHints, statuses, nil
}

func (s *HintingSimulator) tryScheduleWithoutHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, unschedulablePods map[types.UID]bool, similarPods *SimilarPodsScheduling, breakOnFailure bool, opts clustersnapshot.SchedulingOptions, loggingQuota *klogx.Quota) (map[types.UID]bool, []Status, error) {
	var statuses []Status
	for i, pod := range pods {
		if err := ctx.Err(); err != nil {
			return unschedulablePods, statuses, err
		}

		nodeName, err := s.trySchedule(similarPods, clusterSnapshot, pod, loggingQuota, opts)
		if err != nil {
			return unschedulablePods, statuses, err
		}

		if nodeName != "" {
			if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
				v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, nodeName)
			}
			if statuses == nil {
				statuses = make([]Status, 0, len(pods)-i)
			}
			statuses = append(statuses, Status{Pod: pod, NodeName: nodeName})
			continue
		}

		if unschedulablePods == nil {
			unschedulablePods = make(map[types.UID]bool)
		}
		unschedulablePods[pod.UID] = true
		if breakOnFailure {
			if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
				v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
			}
			return unschedulablePods, statuses, nil
		}
	}
	return unschedulablePods, statuses, nil
}

func handleContextError(ctx context.Context, pods []*apiv1.Pod, unschedulablePods map[types.UID]bool, statuses []Status, similarPods *SimilarPodsScheduling, loggingQuota *klogx.Quota, err error) (Result, error) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		requestor, found := ctx.Value(SimulationRequestorName).(string)
		if !found {
			if v := klogx.V(4); v.Enabled() {
				v.Infof("Scheduling simulation requestor not found from context.")
			}
			requestor = "NOT FOUND"
		}

		unprocessedPodsCount := len(pods) - len(statuses) - len(unschedulablePods)
		if v := klogx.V(4); v.Enabled() {
			v.Infof("Scheduling simulation aborted early due to %v. Requestor: %s, Simulated %d pods. %d pods were unprocessed", err, requestor, len(statuses)+len(unschedulablePods), unprocessedPodsCount)
		}
		if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
			v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
		}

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

	nodeInfo, err := clusterSnapshot.GetNodeInfo(hintedNode)
	if err != nil {
		// The hinted Node is no longer in the cluster. No need to error out, we can just look for another one.
		return "", nil
	}
	if isNodeAcceptable != nil && !isNodeAcceptable(nodeInfo) {
		return "", nil
	}

	var schedErr clustersnapshot.SchedulingError
	if fpis, ok := clusterSnapshot.(fastPodInfoScheduler); ok {
		schedErr = fpis.SchedulePodWithPodInfoFast(pod, nil, hintedNode, true)
	} else {
		schedErr = clusterSnapshot.SchedulePod(pod, hintedNode)
	}
	if schedErr != nil && schedErr.Type() == clustersnapshot.SchedulingInternalError {
		// Unexpected error.
		return "", schedErr
	} else if schedErr != nil {
		// The pod can't be scheduled on the hintedNode because of scheduling predicates.
		return "", nil
	}
	// The pod was scheduled on hintedNode.
	s.hints.Set(hk, hintedNode)
	return hintedNode, nil
}

// trySchedule tries to schedule the provided Pod in the provided clusterSnapshot on any Node passing isNodeAcceptable. If the pod is scheduled, the name of its Node is returned. If no Node
// with passing scheduling predicates could be found, an empty string and nil error is returned. Error is only returned for unexpected errors.
func (s *HintingSimulator) trySchedule(similarPods *SimilarPodsScheduling, clusterSnapshot clustersnapshot.ClusterSnapshot, pod *apiv1.Pod, loggingQuota *klogx.Quota, opts clustersnapshot.SchedulingOptions) (string, error) {
	if similarPods.IsSimilarUnschedulable(pod) {
		if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
			v.Infof("failed to find place for %s/%s based on similar pods scheduling", pod.Namespace, pod.Name)
		}
		return "", nil
	}

	newNodeName, err := clusterSnapshot.SchedulePodOnAnyNodeMatching(pod, opts)
	if err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
		// Unexpected error.
		return "", err
	} else if err != nil {
		// The pod couldn't be scheduled on any Node because of scheduling predicates.
		if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
			v.Infof("failed to find place for %s/%s: %v", pod.Namespace, pod.Name, err)
		}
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

// TryScheduleAllPodInfos attempts to schedule all provided pods (stopping on the first
// scheduling failure) while clearing Spec.NodeName on a single reusable filterPod copy
// and storing the caller's existing *framework.PodInfo directly when supported by the
// snapshot and safe (non-DRA, unmodified pod). It returns the number of scheduled pods.
func (s *HintingSimulator) TryScheduleAllPodInfos(
	ctx context.Context,
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	pods []*apiv1.Pod,
	podInfos []*framework.PodInfo,
	opts clustersnapshot.SchedulingOptions,
) (int, error) {
	if len(pods) == 0 {
		return 0, nil
	}

	pis, _ := clusterSnapshot.(podInfoScheduler)
	fpis, _ := clusterSnapshot.(fastPodInfoScheduler)
	loggingQuota := klogx.PodsLoggingQuota()
	defer func() {
		s.filterPod = apiv1.Pod{}
	}()

	allSame := true
	if len(pods) > 1 {
		firstPriority := corev1helpers.PodPriority(pods[0])
		for i := 1; i < len(pods); i++ {
			if corev1helpers.PodPriority(pods[i]) != firstPriority {
				allSame = false
				break
			}
		}
	}

	if allSame {
		scheduled, err := s.tryScheduleAllGroup(ctx, clusterSnapshot, pis, fpis, pods, podInfos, nil, opts, loggingQuota, &s.filterPod)
		if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
			v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
		}
		if err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
			return scheduled, nil
		}
		return scheduled, err
	}

	indexGroups := groupIndicesByPriority(pods)
	totalScheduled := 0
	for _, idxs := range indexGroups {
		groupScheduled, err := s.tryScheduleAllGroup(ctx, clusterSnapshot, pis, fpis, pods, podInfos, idxs, opts, loggingQuota, &s.filterPod)
		totalScheduled += groupScheduled
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return totalScheduled, nil
			}
			return totalScheduled, err
		}
		if groupScheduled != len(idxs) {
			break
		}
	}

	if v := klogx.V(4).Over(loggingQuota); v.Enabled() {
		v.Infof("There were also %v other logs from HintingSimulator.TrySchedulePods func that were capped.", -loggingQuota.Left())
	}
	return totalScheduled, nil
}

func podInfoAt(podInfos []*framework.PodInfo, idx int) *framework.PodInfo {
	if idx >= 0 && idx < len(podInfos) {
		return podInfos[idx]
	}
	return nil
}

func scheduleClearedPodOnNode(
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	pis podInfoScheduler,
	fpis fastPodInfoScheduler,
	pod *apiv1.Pod,
	podInfo *framework.PodInfo,
	nodeName string,
	filterPod *apiv1.Pod,
) clustersnapshot.SchedulingError {
	if podInfo != nil && len(pod.Spec.ResourceClaims) == 0 {
		if fpis != nil {
			*filterPod = *pod
			filterPod.Spec.NodeName = ""
			return fpis.SchedulePodWithPodInfoFast(filterPod, podInfo, nodeName, true)
		}
		if pis != nil {
			*filterPod = *pod
			filterPod.Spec.NodeName = ""
			return pis.SchedulePodWithPodInfo(filterPod, podInfo, nodeName)
		}
	}
	podCopy := *pod
	podCopy.Spec.NodeName = ""
	if fpis != nil {
		return fpis.SchedulePodWithPodInfoFast(&podCopy, nil, nodeName, true)
	}
	return clusterSnapshot.SchedulePod(&podCopy, nodeName)
}

func scheduleClearedPodOnAnyNode(
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	pis podInfoScheduler,
	pod *apiv1.Pod,
	podInfo *framework.PodInfo,
	opts clustersnapshot.SchedulingOptions,
	filterPod *apiv1.Pod,
) (string, clustersnapshot.SchedulingError) {
	if pis != nil && podInfo != nil && len(pod.Spec.ResourceClaims) == 0 {
		*filterPod = *pod
		filterPod.Spec.NodeName = ""
		return pis.SchedulePodWithPodInfoOnAnyNodeMatching(filterPod, podInfo, opts)
	}
	podCopy := *pod
	podCopy.Spec.NodeName = ""
	return clusterSnapshot.SchedulePodOnAnyNodeMatching(&podCopy, opts)
}

func (s *HintingSimulator) tryScheduleAllGroup(
	ctx context.Context,
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	pis podInfoScheduler,
	fpis fastPodInfoScheduler,
	pods []*apiv1.Pod,
	podInfos []*framework.PodInfo,
	idxs []int,
	opts clustersnapshot.SchedulingOptions,
	loggingQuota *klogx.Quota,
	filterPod *apiv1.Pod,
) (int, error) {
	n := len(pods)
	if idxs != nil {
		n = len(idxs)
	}
	if n == 0 {
		return 0, nil
	}

	if n == 1 && opts.NodeOrdering == nil {
		idx := 0
		if idxs != nil {
			idx = idxs[0]
		}
		pod := pods[idx]
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if v := klogx.V(5).UpTo(loggingQuota); v.Enabled() {
			v.Infof("Looking for place for %s/%s", pod.Namespace, pod.Name)
		}
		schedOpts := opts
		hk := HintKeyFromPod(pod)
		if hintedNode, hasHint := s.hints.Get(hk); hasHint {
			if nodeInfo, err := clusterSnapshot.GetNodeInfo(hintedNode); err == nil && (opts.IsNodeAcceptable == nil || opts.IsNodeAcceptable(nodeInfo)) {
				s.hintOrder = hintFirstNodeOrderMapping{hintNodeName: hintedNode}
				schedOpts.NodeOrdering = &s.hintOrder
			}
		}
		newNodeName, schedErr := scheduleClearedPodOnAnyNode(clusterSnapshot, pis, pod, podInfoAt(podInfos, idx), schedOpts, filterPod)
		s.hintOrder = hintFirstNodeOrderMapping{}
		if schedErr != nil && schedErr.Type() == clustersnapshot.SchedulingInternalError {
			return 0, schedErr
		}
		if schedErr != nil {
			if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
				v.Infof("failed to find place for %s/%s: %v", pod.Namespace, pod.Name, schedErr)
			}
			return 0, nil
		}
		s.hints.Set(hk, newNodeName)
		if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
			v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, newNodeName)
		}
		return 1, nil
	}

	scheduled := 0
	var unhintedArr [32]int
	unhinted := unhintedArr[:0]
	usedHintsPass := s.hints.Len() > 0
	if usedHintsPass {
		for k := 0; k < n; k++ {
			idx := k
			if idxs != nil {
				idx = idxs[k]
			}
			pod := pods[idx]
			if err := ctx.Err(); err != nil {
				return scheduled, err
			}
			if v := klogx.V(5).UpTo(loggingQuota); v.Enabled() {
				v.Infof("Looking for place for %s/%s", pod.Namespace, pod.Name)
			}
			hk := HintKeyFromPod(pod)
			hintedNode, hasHint := s.hints.Get(hk)
			if !hasHint {
				unhinted = append(unhinted, idx)
				continue
			}
			nodeInfo, err := clusterSnapshot.GetNodeInfo(hintedNode)
			if err != nil || (opts.IsNodeAcceptable != nil && !opts.IsNodeAcceptable(nodeInfo)) {
				unhinted = append(unhinted, idx)
				continue
			}
			if schedErr := scheduleClearedPodOnNode(clusterSnapshot, pis, fpis, pod, podInfoAt(podInfos, idx), hintedNode, filterPod); schedErr != nil {
				if schedErr.Type() == clustersnapshot.SchedulingInternalError {
					return scheduled, schedErr
				}
				unhinted = append(unhinted, idx)
				continue
			}
			s.hints.Set(hk, hintedNode)
			if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
				v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, hintedNode)
			}
			scheduled++
		}
	}

	remaining := n
	if usedHintsPass {
		remaining = len(unhinted)
	}
	for k := 0; k < remaining; k++ {
		var idx int
		if usedHintsPass {
			idx = unhinted[k]
		} else if idxs != nil {
			idx = idxs[k]
		} else {
			idx = k
		}
		pod := pods[idx]
		if err := ctx.Err(); err != nil {
			return scheduled, err
		}
		newNodeName, schedErr := scheduleClearedPodOnAnyNode(clusterSnapshot, pis, pod, podInfoAt(podInfos, idx), opts, filterPod)
		if schedErr != nil && schedErr.Type() == clustersnapshot.SchedulingInternalError {
			return scheduled, schedErr
		}
		if schedErr != nil {
			if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
				v.Infof("failed to find place for %s/%s: %v", pod.Namespace, pod.Name, schedErr)
			}
			return scheduled, nil
		}
		s.hints.Set(HintKeyFromPod(pod), newNodeName)
		if v := klogx.V(4).UpTo(loggingQuota); v.Enabled() {
			v.Infof("Pod %s/%s can be moved to %s", pod.Namespace, pod.Name, newNodeName)
		}
		scheduled++
	}
	return scheduled, nil
}

func groupIndicesByPriority(pods []*apiv1.Pod) [][]int {
	podGroups := make(map[int32][]int)
	for i, pod := range pods {
		priority := corev1helpers.PodPriority(pod)
		podGroups[priority] = append(podGroups[priority], i)
	}
	priorities := make([]int, 0, len(podGroups))
	for p := range podGroups {
		priorities = append(priorities, int(p))
	}
	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})
	result := make([][]int, 0, len(priorities))
	for _, p := range priorities {
		result = append(result, podGroups[int32(p)])
	}
	return result
}

// ScheduleAnywhere can be passed to TrySchedulePods when there are no extra restrictions on nodes to consider.
func ScheduleAnywhere(_ *framework.NodeInfo) bool {
	return true
}

// groupByPriority groups pods by their priority and returns a slice of pod slices, ordered from highest to lowest priority.
func groupByPriority(pods []*apiv1.Pod) [][]*apiv1.Pod {
	if len(pods) == 0 {
		return nil
	}
	if len(pods) == 1 {
		return [][]*apiv1.Pod{pods}
	}
	firstPriority := corev1helpers.PodPriority(pods[0])
	allSame := true
	for i := 1; i < len(pods); i++ {
		if corev1helpers.PodPriority(pods[i]) != firstPriority {
			allSame = false
			break
		}
	}
	if allSame {
		return [][]*apiv1.Pod{pods}
	}

	podGroups := make(map[int32][]*apiv1.Pod)
	for _, pod := range pods {
		priority := corev1helpers.PodPriority(pod)
		podGroups[priority] = append(podGroups[priority], pod)
	}

	priorities := make([]int, 0, len(podGroups))
	for p := range podGroups {
		priorities = append(priorities, int(p))
	}

	sort.Slice(priorities, func(i, j int) bool {
		return priorities[i] > priorities[j]
	})

	result := make([][]*apiv1.Pod, 0, len(priorities))
	for _, p := range priorities {
		result = append(result, podGroups[int32(p)])
	}
	return result
}

func newResult(allPods []*apiv1.Pod, unschedulablePodMap map[types.UID]bool, statuses []Status, similarPods *SimilarPodsScheduling) Result {
	if len(allPods) == 0 {
		return Result{statuses, nil, similarPods.OverflowingControllerCount()}
	}
	var processedPodMap map[types.UID]bool
	if len(statuses) > 0 {
		processedPodMap = make(map[types.UID]bool, len(statuses))
		for _, status := range statuses {
			processedPodMap[status.Pod.UID] = true
		}
	}
	var unprocessedPods []*apiv1.Pod
	for _, pod := range allPods {
		if !processedPodMap[pod.UID] && !unschedulablePodMap[pod.UID] {
			unprocessedPods = append(unprocessedPods, pod)
		}
	}
	return Result{statuses, unprocessedPods, similarPods.OverflowingControllerCount()}
}
