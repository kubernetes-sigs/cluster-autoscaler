/*
Copyright 2017 The Kubernetes Authors.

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

package pod

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/version"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuretesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/types"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestIsDaemonSetPod(t *testing.T) {
	tests := []struct {
		name string
		pod  *apiv1.Pod
		want bool
	}{
		{
			name: "Pod with empty OwnerRef",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
				},
			},
			want: false,
		},
		{
			name: "Pod with empty OwnerRef.Kind == DaemonSet",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					OwnerReferences: []metav1.OwnerReference{
						{
							Controller: newBool(true),
							Kind:       "DaemonSet",
						},
					},
				},
			},
			want: true,
		},
		{
			name: "Pod with annotation but not with `DaemonSetPodAnnotationKey`",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "foo",
					Namespace:   "bar",
					Annotations: make(map[string]string),
				},
			},
			want: false,
		},
		{
			name: "Pod with `DaemonSetPodAnnotationKey` annotation but wrong value",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					Annotations: map[string]string{
						DaemonSetPodAnnotationKey: "bad value",
					},
				},
			},
			want: false,
		},
		{
			name: "Pod with `DaemonSetPodAnnotationKey:true` annotation",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					Annotations: map[string]string{
						DaemonSetPodAnnotationKey: "true",
					},
				},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsDaemonSetPod(tt.pod); got != tt.want {
				t.Errorf("IsDaemonSetPod() = %v, want %v", got, tt.want)
			}
		})
	}
}

func newBool(b bool) *bool {
	return &b
}

func TestIsMirrorPod(t *testing.T) {
	tests := []struct {
		name string
		pod  *apiv1.Pod
		want bool
	}{
		{
			name: "pod with ConfigMirrorAnnotationKey",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					Annotations: map[string]string{
						types.ConfigMirrorAnnotationKey: "",
					},
				},
			},
			want: true,
		},
		{
			name: "pod with without ConfigMirrorAnnotationKey",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					Annotations: map[string]string{
						types.ConfigMirrorAnnotationKey: "",
					},
				},
			},
			want: true,
		},
		{
			name: "pod with nil Annotations map",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
				},
			},
			want: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsMirrorPod(tt.pod); got != tt.want {
				t.Errorf("IsMirrorPod() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestIsStaticPod(t *testing.T) {
	tests := []struct {
		name string
		pod  *apiv1.Pod
		want bool
	}{
		{
			name: "not a static pod",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
				},
			},
			want: false,
		},
		{
			name: "is a static pod",
			pod: &apiv1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "foo",
					Namespace: "bar",
					Annotations: map[string]string{
						types.ConfigSourceAnnotationKey: types.FileSource,
					},
				},
			},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsStaticPod(tt.pod); got != tt.want {
				t.Errorf("IsStaticPod() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestFilterRecreatablePods(t *testing.T) {
	testCases := []struct {
		name     string
		pods     []*apiv1.Pod
		wantPods []*apiv1.Pod
	}{
		{
			name: "no pods",
		},
		{
			name:     "keep single pod",
			pods:     []*apiv1.Pod{BuildTestPod("p", 100, 1)},
			wantPods: []*apiv1.Pod{BuildTestPod("p", 100, 1)},
		},
		{
			name:     "keep single RS pod",
			pods:     []*apiv1.Pod{SetRSPodSpec(BuildTestPod("p", 100, 1), "rs")},
			wantPods: []*apiv1.Pod{SetRSPodSpec(BuildTestPod("p", 100, 1), "rs")},
		},
		{
			name: "filter-out single DS pod",
			pods: []*apiv1.Pod{SetDSPodSpec(BuildTestPod("p", 100, 1))},
		},
		{
			name: "filter-out single mirror pod",
			pods: []*apiv1.Pod{SetMirrorPodSpec(BuildTestPod("p", 100, 1))},
		},
		{
			name: "filter-out single static pod",
			pods: []*apiv1.Pod{SetStaticPodSpec(BuildTestPod("p", 100, 1))},
		},
		{
			name: "all pods together",
			pods: []*apiv1.Pod{
				BuildTestPod("p1", 100, 1),
				SetRSPodSpec(BuildTestPod("p2", 100, 1), "rs"),
				SetDSPodSpec(BuildTestPod("p3", 100, 1)),
				SetMirrorPodSpec(BuildTestPod("p4", 100, 1)),
				SetStaticPodSpec(BuildTestPod("p5", 100, 1)),
			},
			wantPods: []*apiv1.Pod{
				BuildTestPod("p1", 100, 1),
				SetRSPodSpec(BuildTestPod("p2", 100, 1), "rs"),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.ElementsMatch(t, tc.wantPods, FilterRecreatablePods(tc.pods))
		})
	}
}

func TestClearPodNodeNames(t *testing.T) {
	testCases := []struct {
		name string
		pods []*apiv1.Pod
	}{
		{
			name: "no pods",
		},
		{
			name: "single scheduled pod",
			pods: []*apiv1.Pod{BuildScheduledTestPod("p", 100, 1, "n")},
		},
		{
			name: "single not scheduled pod",
			pods: []*apiv1.Pod{BuildTestPod("p", 100, 1)},
		},
		{
			name: "mixed scheduled and not scheduled pod",
			pods: []*apiv1.Pod{
				BuildScheduledTestPod("p", 100, 1, "n"),
				BuildTestPod("p", 100, 1),
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			for i, cleanedPod := range ClearPodNodeNames(tc.pods) {
				assert.Equal(t, "", cleanedPod.Spec.NodeName)
				// check if pods are otherwise the same
				cleanedPod.Spec.NodeName = tc.pods[i].Spec.NodeName
				assert.Equal(t, tc.pods[i], cleanedPod)
			}
		})
	}
}

func TestPodRequests(t *testing.T) {
	featuretesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.PodLevelResources, true)
	featuretesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.InPlacePodLevelResourcesVerticalScaling, true)

	testCases := []struct {
		name string
		pod  *apiv1.Pod
		want apiv1.ResourceList
	}{
		{
			name: "shrunk container with stale pod-level status memory uses pod-level status",
			pod:  shrunkContainerPod(),
			want: resList("500m", "4Gi"),
		},
		{
			name: "pod-level shrink keeps higher pod status requests",
			pod: podWithPodLevelRequests(resList("500m", "1Gi"), resList("500m", "2Gi"), func(p *apiv1.Pod) {
				p.Status.AllocatedResources = resList("500m", "1Gi")
			}),
			want: resList("500m", "2Gi"),
		},
		{
			name: "pod-level infeasible resize ignores unallocated spec increase",
			pod:  podWithPodLevelRequests(resList("4", "8Gi"), resList("1", "2Gi"), withResizePending(apiv1.PodReasonInfeasible)),
			want: resList("1", "2Gi"),
		},
		{
			name: "pod-level deferred resize increase uses higher spec requests",
			pod:  podWithPodLevelRequests(resList("4", "8Gi"), resList("1", "2Gi"), withResizePending(apiv1.PodReasonDeferred)),
			want: resList("4", "8Gi"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := PodRequests(tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("PodRequests() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPodRequests_FeatureGateDisabled(t *testing.T) {
	featuretesting.SetFeatureGateEmulationVersionDuringTest(t, utilfeature.DefaultFeatureGate, version.MustParse("1.37"))
	featuretesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.PodLevelResources, true)
	featuretesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.InPlacePodLevelResourcesVerticalScaling, false)

	testCases := []struct {
		name string
		pod  *apiv1.Pod
		want apiv1.ResourceList
	}{
		{
			name: "shrunk container ignores stale pod-level status memory",
			pod:  shrunkContainerPod(),
			want: resList("500m", "1Gi"),
		},
		{
			name: "pod-level shrink ignores higher pod status requests",
			pod: podWithPodLevelRequests(resList("500m", "1Gi"), resList("500m", "2Gi"), func(p *apiv1.Pod) {
				p.Status.AllocatedResources = resList("500m", "1Gi")
			}),
			want: resList("500m", "1Gi"),
		},
		{
			name: "pod-level infeasible resize uses spec requests",
			pod:  podWithPodLevelRequests(resList("4", "8Gi"), resList("1", "2Gi"), withResizePending(apiv1.PodReasonInfeasible)),
			want: resList("4", "8Gi"),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := PodRequests(tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("PodRequests() with %s=false mismatch (-want +got):\n%s", features.InPlacePodLevelResourcesVerticalScaling, diff)
			}
		})
	}
}

func resList(cpu, memory string) apiv1.ResourceList {
	return apiv1.ResourceList{
		apiv1.ResourceCPU:    resource.MustParse(cpu),
		apiv1.ResourceMemory: resource.MustParse(memory),
	}
}

func shrunkContainerPod() *apiv1.Pod {
	return &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{
				{
					Name:      "app",
					Resources: apiv1.ResourceRequirements{Requests: resList("500m", "1Gi")},
				},
			},
		},
		Status: apiv1.PodStatus{
			ContainerStatuses: []apiv1.ContainerStatus{
				{
					Name:               "app",
					AllocatedResources: resList("500m", "1Gi"),
					Resources:          &apiv1.ResourceRequirements{Requests: resList("500m", "1Gi")},
				},
			},
			AllocatedResources: resList("500m", "1Gi"),
			Resources:          &apiv1.ResourceRequirements{Requests: resList("500m", "4Gi")},
		},
	}
}

func podWithPodLevelRequests(specReqs, statusReqs apiv1.ResourceList, opts ...func(*apiv1.Pod)) *apiv1.Pod {
	p := &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Resources:  &apiv1.ResourceRequirements{Requests: specReqs},
			Containers: []apiv1.Container{{Name: "app"}},
		},
		Status: apiv1.PodStatus{
			AllocatedResources: statusReqs,
			Resources:          &apiv1.ResourceRequirements{Requests: statusReqs},
		},
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

func withResizePending(reason string) func(*apiv1.Pod) {
	return func(p *apiv1.Pod) {
		p.Status.Conditions = append(p.Status.Conditions, apiv1.PodCondition{
			Type:   apiv1.PodResizePending,
			Status: apiv1.ConditionTrue,
			Reason: reason,
		})
	}
}
