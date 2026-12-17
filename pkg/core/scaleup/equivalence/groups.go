/*
Copyright 2019 The Kubernetes Authors.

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

package equivalence

import (
	"maps"

	"sigs.k8s.io/cluster-autoscaler/pkg/utils"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	pod_utils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

// PodGroup contains a group of pods that are equivalent in terms of schedulability.
type PodGroup struct {
	Pods              []*apiv1.Pod
	SchedulingErrors  map[string]status.Reasons
	SchedulableGroups []string
	Schedulable       bool
}

// BuildPodGroups prepares pod groups with equivalent scheduling properties.
func BuildPodGroups(pods []*apiv1.Pod) []*PodGroup {
	grouped := groupPodsBySchedulingProperties(pods)
	podEquivalenceGroups := make([]*PodGroup, len(grouped))
	for i, groupPods := range grouped {
		podEquivalenceGroups[i] = &PodGroup{
			Pods:             groupPods,
			SchedulingErrors: map[string]status.Reasons{},
			Schedulable:      false,
		}
	}
	return podEquivalenceGroups
}

type equivalenceGroupId int
type equivalenceGroup struct {
	id           equivalenceGroupId
	representant *apiv1.Pod
}

const maxEquivalenceGroupsByController = 10

func labelMapsEqual(a, b map[string]string) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return maps.Equal(a, b)
}

// groupPodsBySchedulingProperties groups pods based on scheduling properties. Group ID is meaningless.
// TODO(x13n): refactor this to have shared logic with PodSchedulableMap.
func groupPodsBySchedulingProperties(pods []*apiv1.Pod) [][]*apiv1.Pod {
	if len(pods) == 0 {
		return nil
	}
	podEquivalenceGroups := make([][]*apiv1.Pod, 0, min(len(pods), 16))
	equivalenceGroupsByController := make(map[types.UID][]equivalenceGroup)

	for _, pod := range pods {
		controllerRef := drain.ControllerRef(pod)
		if controllerRef == nil || pod_utils.IsDaemonSetPod(pod) {
			podEquivalenceGroups = append(podEquivalenceGroups, []*apiv1.Pod{pod})
			continue
		}

		egs := equivalenceGroupsByController[controllerRef.UID]
		if gid, ok := match(egs, pod); ok {
			podEquivalenceGroups[gid] = append(podEquivalenceGroups[gid], pod)
			continue
		}
		nextGroupId := equivalenceGroupId(len(podEquivalenceGroups))
		if len(egs) < maxEquivalenceGroupsByController {
			// Avoid too many different pods per owner reference.
			newGroup := equivalenceGroup{
				id:           nextGroupId,
				representant: pod,
			}
			equivalenceGroupsByController[controllerRef.UID] = append(egs, newGroup)
		}
		podEquivalenceGroups = append(podEquivalenceGroups, []*apiv1.Pod{pod})
	}

	return podEquivalenceGroups
}

// match tries to find an equivalence group for a given pod and returns the
// group id and true if found.
func match(egs []equivalenceGroup, pod *apiv1.Pod) (equivalenceGroupId, bool) {
	for i := range egs {
		g := &egs[i]
		if labelMapsEqual(pod.Labels, g.representant.Labels) &&
			utils.PodSpecSemanticallyEqualPtr(&pod.Spec, &g.representant.Spec) {
			return g.id, true
		}
	}
	return 0, false
}

// Clone returns a copy of the PodGroup. It deep copies the mutable scheduling state
// (SchedulingErrors, SchedulableGroups) but shares the Pods slice reference.
// Note: We do not copy the Pods slice because it is read-only and never mutated
// after the PodGroup is constructed in BuildPodGroups. Sharing the reference
// avoids unnecessary allocations and pointer copying.
func (eg *PodGroup) Clone() *PodGroup {
	if eg == nil {
		return nil
	}
	clonedErrors := make(map[string]status.Reasons, len(eg.SchedulingErrors))
	maps.Copy(clonedErrors, eg.SchedulingErrors)
	var clonedGroups []string
	if eg.SchedulableGroups != nil {
		clonedGroups = make([]string, len(eg.SchedulableGroups))
		copy(clonedGroups, eg.SchedulableGroups)
	}

	return &PodGroup{
		Pods:              eg.Pods,
		SchedulingErrors:  clonedErrors,
		SchedulableGroups: clonedGroups,
		Schedulable:       eg.Schedulable,
	}
}
