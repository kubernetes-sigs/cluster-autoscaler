/*
Copyright 2015 The Kubernetes Authors.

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
	"time"

	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/drainability/rules"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	pod_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

// PodMoveInfo contains the pods that should be relocated and those that are blocking the drain.
type PodMoveInfo struct {
	Pods             []*apiv1.Pod
	DaemonSetPods    []*apiv1.Pod
	OnCompletionPods []*apiv1.Pod
	BlockingPod      *drain.BlockingPod
}

var emptyPdbTracker pdb.RemainingPdbTracker = pdb.NewBasicRemainingPdbTracker()

// GetPodsToMove returns a list of pods that should be moved elsewhere and a
// list of DaemonSet pods that should be evicted if the node is drained.
// Raises error if there is an unreplicated pod.
// Based on kubectl drain code. If listers is nil it makes an assumption that
// RC, DS, Jobs and RS were deleted along with their pods (no abandoned pods
// with dangling created-by annotation).
// If listers is not nil it checks whether RC, DS, Jobs and RS that created
// these pods still exist.
func GetPodsToMove(ctx context.Context, nodeInfo *framework.NodeInfo, deleteOptions options.NodeDeleteOptions, drainabilityRules rules.Rules, listers kube_util.ListerRegistry, remainingPdbTracker pdb.RemainingPdbTracker, timestamp time.Time) (PodMoveInfo, error) {
	if drainabilityRules == nil {
		drainabilityRules = rules.Default(deleteOptions)
	}
	if remainingPdbTracker == nil {
		remainingPdbTracker = emptyPdbTracker
	}
	drainCtx := drainability.DrainContext{
		RemainingPdbTracker: remainingPdbTracker,
		Listers:             listers,
		Timestamp:           timestamp,
	}

	podMoveInfo := PodMoveInfo{}
	rawPods := nodeInfo.GetPods()

	for i, rawPodInfo := range rawPods {
		pod := rawPodInfo.GetPod()

		status := drainabilityRules.Drainable(ctx, &drainCtx, pod, nodeInfo)
		switch status.Outcome {
		case drainability.UndefinedOutcome, drainability.DrainOk:
			if pod_util.IsDaemonSetPod(pod) {
				if podMoveInfo.DaemonSetPods == nil {
					capHint := len(rawPods) - i
					if capHint > 4 {
						capHint = 4
					}
					podMoveInfo.DaemonSetPods = make([]*apiv1.Pod, 0, capHint)
				}
				podMoveInfo.DaemonSetPods = append(podMoveInfo.DaemonSetPods, pod)
			} else {
				if podMoveInfo.Pods == nil {
					podMoveInfo.Pods = make([]*apiv1.Pod, 0, len(rawPods)-i)
				}
				podMoveInfo.Pods = append(podMoveInfo.Pods, pod)
			}
		case drainability.WaitForCompletion:
			podMoveInfo.OnCompletionPods = append(podMoveInfo.OnCompletionPods, pod)
		case drainability.BlockDrain:
			podMoveInfo.BlockingPod = &drain.BlockingPod{
				Pod:    pod,
				Reason: status.BlockingReason,
			}
			return podMoveInfo, status.Error
		}
	}
	return podMoveInfo, nil
}

// CheckNodeEmpty reports whether the node would be empty for scale-down purposes, i.e. whether
// GetPodsToMove would succeed while returning no pods to move, and whether it has any pods that
// must run to completion. It evaluates drainability rules in the same order as GetPodsToMove but
// stops at the first pod that makes the node non-empty and does not build any pod slices.
// drainCtx must be non-nil; it is passed to drainability rules unchanged.
func CheckNodeEmpty(ctx context.Context, nodeInfo *framework.NodeInfo, drainabilityRules rules.Rules, drainCtx *drainability.DrainContext) (isEmpty bool, hasOnCompletionPods bool) {
	for _, rawPodInfo := range nodeInfo.GetPods() {
		pod := rawPodInfo.GetPod()
		status := drainabilityRules.Drainable(ctx, drainCtx, pod, nodeInfo)
		switch status.Outcome {
		case drainability.UndefinedOutcome, drainability.DrainOk:
			if !pod_util.IsDaemonSetPod(pod) {
				return false, false
			}
		case drainability.WaitForCompletion:
			hasOnCompletionPods = true
		case drainability.BlockDrain:
			return false, false
		}
	}
	return true, hasOnCompletionPods
}
