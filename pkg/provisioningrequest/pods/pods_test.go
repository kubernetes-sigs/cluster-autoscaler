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

package pods

import (
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
)

const testProvisioningClassName = "TestProvisioningClass"

func TestPodsForProvisioningRequest(t *testing.T) {
	testPod := func(name, genName, containerName, containerImage, prName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:         name,
				GenerateName: genName,
				Namespace:    "test-namespace",
				UID:          types.UID(fmt.Sprintf("test-namespace/%s", name)),
				Annotations: map[string]string{
					v1.ProvisioningRequestPodAnnotationKey: prName,
					v1.ProvisioningClassPodAnnotationKey:   testProvisioningClassName,
				},
				Labels:     map[string]string{},
				Finalizers: []string{},
				OwnerReferences: []metav1.OwnerReference{
					{
						Controller: proto.Bool(true),
						Name:       prName,
					},
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  containerName,
						Image: containerImage,
					},
				},
				EnableServiceLinks: ptr.To(true),
			},
		}
	}

	tests := []struct {
		desc         string
		pr           *v1.ProvisioningRequest
		podTemplates []*corev1.PodTemplate
		want         []*corev1.Pod
		wantErr      bool
	}{
		{
			desc: "simple ProvReq",
			pr: &v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pr-name",
					Namespace: "test-namespace",
				},
				Spec: v1.ProvisioningRequestSpec{
					PodSets: []v1.PodSet{
						{
							Count:          1,
							PodTemplateRef: v1.Reference{Name: "template-1"},
						},
					},
					ProvisioningClassName: testProvisioningClassName,
				},
			},
			podTemplates: []*corev1.PodTemplate{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-1",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container",
									Image: "test-image",
								},
							},
						},
					},
				},
			},
			want: []*corev1.Pod{
				testPod("test-pr-name-0-0", "test-pr-name-", "test-container", "test-image", "test-pr-name"),
			},
		},
		{
			desc: "ProvReq already having taint",
			pr: &v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pr-name",
					Namespace: "test-namespace",
				},
				Spec: v1.ProvisioningRequestSpec{
					PodSets: []v1.PodSet{
						{
							Count:          1,
							PodTemplateRef: v1.Reference{Name: "template-1"},
						},
					},
					ProvisioningClassName: testProvisioningClassName,
				},
			},
			podTemplates: []*corev1.PodTemplate{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-1",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container",
									Image: "test-image",
								},
							},
						},
					},
				},
			},
			want: []*corev1.Pod{
				testPod("test-pr-name-0-0", "test-pr-name-", "test-container", "test-image", "test-pr-name"),
			},
		},
		{
			desc: "ProvReq already having nodeSelector",
			pr: &v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pr-name",
					Namespace: "test-namespace",
				},
				Spec: v1.ProvisioningRequestSpec{
					PodSets: []v1.PodSet{
						{
							Count:          1,
							PodTemplateRef: v1.Reference{Name: "template-1"},
						},
					},
					ProvisioningClassName: testProvisioningClassName,
				},
			},
			podTemplates: []*corev1.PodTemplate{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-1",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container",
									Image: "test-image",
								},
							},
						},
					},
				},
			},
			want: []*corev1.Pod{
				testPod("test-pr-name-0-0", "test-pr-name-", "test-container", "test-image", "test-pr-name"),
			},
		},
		{
			desc: "ProvReq with multiple pod sets",
			pr: &v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pr-name",
					Namespace: "test-namespace",
				},
				Spec: v1.ProvisioningRequestSpec{
					PodSets: []v1.PodSet{
						{
							Count:          2,
							PodTemplateRef: v1.Reference{Name: "template-1"},
						},
						{
							Count:          3,
							PodTemplateRef: v1.Reference{Name: "template-2"},
						},
					},
					ProvisioningClassName: testProvisioningClassName,
				},
			},
			podTemplates: []*corev1.PodTemplate{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-1",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container",
									Image: "test-image",
								},
							},
						},
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-2",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container-2",
									Image: "test-image-2",
								},
							},
						},
					},
				},
			},
			want: []*corev1.Pod{
				testPod("test-pr-name-0-0", "test-pr-name-", "test-container", "test-image", "test-pr-name"),
				testPod("test-pr-name-0-1", "test-pr-name-", "test-container", "test-image", "test-pr-name"),
				testPod("test-pr-name-1-0", "test-pr-name-", "test-container-2", "test-image-2", "test-pr-name"),
				testPod("test-pr-name-1-1", "test-pr-name-", "test-container-2", "test-image-2", "test-pr-name"),
				testPod("test-pr-name-1-2", "test-pr-name-", "test-container-2", "test-image-2", "test-pr-name"),
			},
		},
		{
			desc: "PodTemplate doesn't specify container resources requests, Pods container default resources requests to limits",
			pr: &v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pr-name",
					Namespace: "test-namespace",
				},
				Spec: v1.ProvisioningRequestSpec{
					PodSets: []v1.PodSet{
						{
							Count:          1,
							PodTemplateRef: v1.Reference{Name: "template-1"},
						},
					},
					ProvisioningClassName: testProvisioningClassName,
				},
			},
			podTemplates: []*corev1.PodTemplate{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "template-1",
						Namespace: "test-namespace",
					},
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name:  "test-container",
									Image: "test-image",
									Resources: corev1.ResourceRequirements{
										Limits: corev1.ResourceList{
											corev1.ResourceCPU:    resource.MustParse("8"),
											corev1.ResourceMemory: resource.MustParse("8G"),
										},
									},
								},
							},
						},
					},
				},
			},
			want: []*corev1.Pod{
				{
					ObjectMeta: metav1.ObjectMeta{
						Name:         "test-pr-name-0-0",
						GenerateName: "test-pr-name-",
						Namespace:    "test-namespace",
						UID:          types.UID(fmt.Sprintf("test-namespace/%s", "test-pr-name-0-0")),
						Annotations: map[string]string{
							v1.ProvisioningRequestPodAnnotationKey: "test-pr-name",
							v1.ProvisioningClassPodAnnotationKey:   testProvisioningClassName,
						},
						Labels:     map[string]string{},
						Finalizers: []string{},
						OwnerReferences: []metav1.OwnerReference{
							{
								Controller: proto.Bool(true),
								Name:       "test-pr-name",
							},
						},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{
							{
								Name:  "test-container",
								Image: "test-image",
								Resources: corev1.ResourceRequirements{
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("8"),
										corev1.ResourceMemory: resource.MustParse("8G"),
									},
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("8"),
										corev1.ResourceMemory: resource.MustParse("8G"),
									},
								},
							},
						},
						EnableServiceLinks: ptr.To(true),
					},
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.desc, func(t *testing.T) {
			got, err := PodsForProvisioningRequest(provreqwrapper.NewProvisioningRequest(tc.pr, tc.podTemplates))
			if (err != nil) != tc.wantErr {
				t.Errorf("PodsForProvisioningRequest() error = %v, wantErr %v", err, tc.wantErr)
				return
			}
			if diff := cmp.Diff(got, tc.want); diff != "" {
				t.Errorf("unexpected response from PodsForProvisioningRequest(), diff (-want +got): %v", diff)
			}
		})
	}
}

func TestPodsForProvisioningRequestPodSets(t *testing.T) {
	makeTemplate := func(name string) *corev1.PodTemplate {
		return &corev1.PodTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c", Image: "img"}},
				},
			},
		}
	}

	pr := provreqwrapper.NewProvisioningRequest(
		&v1.ProvisioningRequest{
			ObjectMeta: metav1.ObjectMeta{Name: "pr", Namespace: "ns"},
			Spec: v1.ProvisioningRequestSpec{
				ProvisioningClassName: testProvisioningClassName,
				PodSets: []v1.PodSet{
					{PodTemplateRef: v1.Reference{Name: "tpl-a"}, Count: 2},
					{PodTemplateRef: v1.Reference{Name: "tpl-b"}, Count: 3},
					{PodTemplateRef: v1.Reference{Name: "tpl-a"}, Count: 1}, // duplicate template name
				},
			},
		},
		[]*corev1.PodTemplate{makeTemplate("tpl-a"), makeTemplate("tpl-b"), makeTemplate("tpl-a")},
	)

	tests := []struct {
		name           string
		allowedIndices map[int]bool
		wantNames      []string
	}{
		{
			name:           "nil allowedIndices includes all podsets",
			allowedIndices: nil,
			wantNames:      []string{"pr-0-0", "pr-0-1", "pr-1-0", "pr-1-1", "pr-1-2", "pr-2-0"},
		},
		{
			name:           "empty allowedIndices returns no pods",
			allowedIndices: map[int]bool{},
			wantNames:      []string{},
		},
		{
			name:           "only index 0 (does not include duplicate template at index 2)",
			allowedIndices: map[int]bool{0: true},
			wantNames:      []string{"pr-0-0", "pr-0-1"},
		},
		{
			name:           "indices 1 and 2",
			allowedIndices: map[int]bool{1: true, 2: true},
			wantNames:      []string{"pr-1-0", "pr-1-1", "pr-1-2", "pr-2-0"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PodsForProvisioningRequestPodSets(pr, tc.allowedIndices)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			gotNames := make([]string, len(got))
			for i, p := range got {
				gotNames[i] = p.Name
			}
			if diff := cmp.Diff(tc.wantNames, gotNames); diff != "" {
				t.Errorf("unexpected pod names (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPodSetIndexForPod(t *testing.T) {
	tests := []struct {
		name    string
		pod     *corev1.Pod
		wantIdx int
		wantOK  bool
	}{
		{
			name:    "nil pod",
			pod:     nil,
			wantIdx: 0,
			wantOK:  false,
		},
		{
			name:    "standard pod with GenerateName",
			pod:     &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "my-pr-2-15", GenerateName: "my-pr-"}},
			wantIdx: 2,
			wantOK:  true,
		},
		{
			name:    "pod without GenerateName",
			pod:     &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "my-pr-1-0"}},
			wantIdx: 1,
			wantOK:  true,
		},
		{
			name:    "pod with GenerateName without trailing dash",
			pod:     &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "foo3-4", GenerateName: "foo"}},
			wantIdx: 3,
			wantOK:  true,
		},
		{
			name:    "pod with bare index name",
			pod:     &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "0-0"}},
			wantIdx: 0,
			wantOK:  true,
		},
		{
			name:    "unmatched pod name",
			pod:     &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "regular-pod"}},
			wantIdx: 0,
			wantOK:  false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			idx, ok := PodSetIndexForPod(tc.pod)
			if idx != tc.wantIdx || ok != tc.wantOK {
				t.Errorf("PodSetIndexForPod() = (%d, %v), want (%d, %v)", idx, ok, tc.wantIdx, tc.wantOK)
			}
		})
	}
}
