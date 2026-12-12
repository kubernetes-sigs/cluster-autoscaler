/*
Copyright 2025 The Kubernetes Authors.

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

package translators

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

const defaultNamespace = "default"

func TestScalableObjectsTranslator(t *testing.T) {
	podTemplate1 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp1",
			Namespace:  defaultNamespace,
			Generation: 3,
		},
	}
	podTemplate2 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp2",
			Namespace:  defaultNamespace,
			Generation: 4,
		},
	}
	replicaSet1 := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replicaSet1",
			Namespace: defaultNamespace,
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](10),
		},
	}
	replicaSetWithResources := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replicaSetWithResources",
			Namespace: defaultNamespace,
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](10),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									"cpu":    resource.MustParse("100m"),
									"memory": resource.MustParse("4Gi"),
								},
							},
						},
					},
				},
			},
		},
	}
	fakeKubernetesClient := fakeclient.NewSimpleClientset(podTemplate1, podTemplate2, replicaSet1, replicaSetWithResources)
	fakeBuffersClient := buffersfake.NewSimpleClientset()
	fakeCapacityBuffersClient, _ := cbclient.NewCapacityBufferClientFromClients(fakeBuffersClient, fakeKubernetesClient, nil, nil)
	notReadyMsg := "Buffer not ready for provisioning: couldn't get number of replicas for buffer: replicas, percentage and limits are not defined"
	tests := []struct {
		name                   string
		buffers                []*v1.CapacityBuffer
		expectedStatus         []*v1.CapacityBufferStatus
		expectedNumberOfErrors int
	}{
		{
			name: "no scalable ref",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("", nil, nil, nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(nil, nil, nil, nil, nil),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with fixed number of replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](2)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50%",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](5), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 200%",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](200), nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](20), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 200% and replicas 15",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](200), ptr.To[int32](15)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](20), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50% and replicas 15",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), ptr.To[int32](15)),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](15), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing valid replica set with nil percentage and replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributes("buffer1", &v1.ScalableRef{
					Name:     "replicaSet1",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, nil),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(
					&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, nil, ptr.To[int64](0), nil, testutil.GetConditionNotReadyWithMessage(notReadyMsg),
				),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "A buffer referencing replica set with percentage 50% and limits",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, ptr.To[int32](50), nil, &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist and no replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, nil, &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist with smaller replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](1), &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](1), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Limits exist with bigger replicas",
			buffers: []*v1.CapacityBuffer{
				getTestBufferWithScalableAttributesAndLimits("buffer1", &v1.ScalableRef{
					Name:     "replicaSetWithResources",
					Kind:     "ReplicaSet",
					APIGroup: "apps",
				}, nil, ptr.To[int32](5), &v1.ResourceList{
					"memory": resource.MustParse("9Gi"),
					"cpu":    resource.MustParse("200m"),
				}),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(&v1.LocalObjectRef{Name: "capacitybuffer-buffer1-uid-managed-pod-template"}, ptr.To[int32](2), ptr.To[int64](0), nil, testutil.GetConditionReady()),
			},
			expectedNumberOfErrors: 0,
		},
		{
			name: "Skips terminating scalableRef buffer",
			buffers: []*v1.CapacityBuffer{
				func() *v1.CapacityBuffer {
					now := metav1.NewTime(time.Unix(1700000000, 0))
					b := getTestBufferWithScalableAttributes("terminating-scalable", &v1.ScalableRef{
						Name:     "replicaSet1",
						Kind:     "ReplicaSet",
						APIGroup: "apps",
					}, nil, new(int32(2)))
					b.DeletionTimestamp = &now
					return b
				}(),
			},
			expectedStatus: []*v1.CapacityBufferStatus{
				testutil.GetBufferStatus(nil, nil, nil, nil, nil),
			},
			expectedNumberOfErrors: 0,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			resolver := fakepods.NewDefaultingResolver()
			translator := NewDefaultScalableObjectsTranslator(fakeCapacityBuffersClient, resolver)
			errors := translator.Translate(test.buffers)
			assert.Equal(t, test.expectedNumberOfErrors, len(errors))
			for i, buffer := range test.buffers {
				wantStatus := test.expectedStatus[i]
				if diff := cmp.Diff(wantStatus, &buffer.Status, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")); diff != "" {
					t.Errorf("buffer status mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestScalableObjectsTranslator_SkipsAdoptionWhenLiveBufferDeleting(t *testing.T) {
	now := metav1.NewTime(time.Unix(1700000000, 0))
	managedName := "capacitybuffer-b1-uid-managed-pod-template"
	replicaSet := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "replicaSet1",
			Namespace: defaultNamespace,
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: new(int32(2)),
		},
	}
	unownedManaged := testutil.NewPodTemplate(testutil.WithPodTemplateName(managedName))
	scalableRef := &v1.ScalableRef{Name: "replicaSet1", Kind: "ReplicaSet", APIGroup: "apps"}
	liveDeleting := getTestBufferWithScalableAttributes("b1", scalableRef, nil, new(int32(2)))
	liveDeleting.DeletionTimestamp = &now

	fakeBuffers := buffersfake.NewSimpleClientset(liveDeleting)
	fakeK8s := fakeclient.NewSimpleClientset(replicaSet, unownedManaged)
	cbClient, err := cbclient.NewCapacityBufferClientFromClients(fakeBuffers, fakeK8s, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClientFromClients() unexpected error: %v", err)
	}
	fakeK8s.ClearActions()

	staleCached := getTestBufferWithScalableAttributes("b1", scalableRef, nil, new(int32(2)))
	staleCached.Status = *testutil.GetBufferStatus(
		&v1.LocalObjectRef{Name: managedName},
		new(int32(2)),
		new(int64(1)),
		new(capacitybuffer.ActiveProvisioningStrategy),
		testutil.GetConditionReady(),
	)

	translator := NewDefaultScalableObjectsTranslator(cbClient, fakepods.NewDefaultingResolver())
	if errs := translator.Translate([]*v1.CapacityBuffer{staleCached}); len(errs) != 0 {
		t.Fatalf("Translate() unexpected errors: %v", errs)
	}
	if !meta.IsStatusConditionPresentAndEqual(staleCached.Status.Conditions, capacitybuffer.ReadyForProvisioningCondition, metav1.ConditionTrue) {
		t.Errorf("Translate() unexpectedly modified status conditions: %+v", staleCached.Status.Conditions)
	}
	if diff := cmp.Diff(&v1.LocalObjectRef{Name: managedName}, staleCached.Status.PodTemplateRef); diff != "" {
		t.Errorf("Translate() unexpectedly modified status.podTemplateRef (-want +got):\n%s", diff)
	}
	for _, action := range fakeK8s.Actions() {
		if action.GetVerb() == "update" || action.GetVerb() == "create" {
			t.Errorf("Translate() performed unexpected write action: %+v", action)
		}
	}
}

func getTestBufferWithScalableAttributesAndLimits(bufferName string, scalableRef *v1.ScalableRef, percentage *int32, replicas *int32, limits *v1.ResourceList) *v1.CapacityBuffer {
	buffer := getTestBufferWithScalableAttributes(bufferName, scalableRef, percentage, replicas)
	buffer.Spec.Limits = limits
	return buffer
}

func getTestBufferWithScalableAttributes(bufferName string, scalableRef *v1.ScalableRef, percentage *int32, replicas *int32) *v1.CapacityBuffer {
	buffer := &v1.CapacityBuffer{}
	buffer.Name = bufferName
	buffer.Namespace = defaultNamespace
	buffer.UID = types.UID(bufferName + "-uid")
	buffer.Spec.ScalableRef = scalableRef
	buffer.Spec.Percentage = percentage
	buffer.Spec.Replicas = replicas
	return buffer
}

func TestScalableObjectsTranslatorDryRunOwnerReference(t *testing.T) {
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-deploy",
			Namespace: defaultNamespace,
			UID:       types.UID("deploy-uid"),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(3)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "my-deploy"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
				},
			},
		},
	}

	wantDryRunOwnerRefs := []metav1.OwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "Deployment",
		Name:       "my-deploy",
		UID:        types.UID("deploy-uid"),
		Controller: new(true),
	}}
	mutatedRequests := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}

	kubeClient := fakeclient.NewClientset(deploy)
	var capturedDryRunPod *corev1.Pod
	kubeClient.PrependReactor("create", "pods", func(action ktesting.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(ktesting.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		dryRun := createAction.GetCreateOptions().DryRun
		if len(dryRun) != 1 || dryRun[0] != metav1.DryRunAll {
			return false, nil, nil
		}
		pod := createAction.GetObject().(*corev1.Pod)
		capturedDryRunPod = pod.DeepCopy()
		// Simulate an owner-aware mutating webhook (e.g. VPA) sizing the Pod when matched by controller OwnerReference.
		if cmp.Equal(wantDryRunOwnerRefs, pod.OwnerReferences) {
			pod.Spec.Containers[0].Resources.Requests = mutatedRequests.DeepCopy()
		}
		return true, pod, nil
	})

	cbClient, err := cbclient.NewCapacityBufferClientFromClients(buffersfake.NewClientset(), kubeClient, nil, nil)
	if err != nil {
		t.Fatalf("failed to create CapacityBufferClient: %v", err)
	}

	buffer := getTestBufferWithScalableAttributes(
		"buf",
		&v1.ScalableRef{APIGroup: "apps", Kind: "Deployment", Name: "my-deploy"},
		new(int32(100)),
		nil,
	)
	buffer.UID = types.UID("buf-uid")

	translator := NewDefaultScalableObjectsTranslator(cbClient, fakepods.NewDryRunResolver(kubeClient))
	errs := translator.Translate([]*v1.CapacityBuffer{buffer})
	if len(errs) != 0 {
		t.Fatalf("Translate() returned errors: %v", errs)
	}

	if capturedDryRunPod == nil {
		t.Fatal("expected dry-run Pod create to be called")
	}
	if diff := cmp.Diff(wantDryRunOwnerRefs, capturedDryRunPod.OwnerReferences); diff != "" {
		t.Errorf("dry-run Pod OwnerReferences mismatch (-want +got):\n%s", diff)
	}

	pt, err := kubeClient.CoreV1().PodTemplates(defaultNamespace).Get(t.Context(), "capacitybuffer-buf-uid-managed-pod-template", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get managed PodTemplate: %v", err)
	}
	wantTemplateOwnerRefs := []metav1.OwnerReference{{
		APIVersion: capacitybuffer.CapacityBufferApiVersion,
		Kind:       capacitybuffer.CapacityBufferKind,
		Name:       "buf",
		UID:        types.UID("buf-uid"),
		Controller: new(true),
	}}
	if diff := cmp.Diff(wantTemplateOwnerRefs, pt.OwnerReferences); diff != "" {
		t.Errorf("managed PodTemplate OwnerReferences mismatch (-want +got):\n%s", diff)
	}
	if len(pt.Template.OwnerReferences) != 0 {
		t.Errorf("managed PodTemplate.Template.OwnerReferences = %v, want empty", pt.Template.OwnerReferences)
	}
	if diff := cmp.Diff(mutatedRequests, pt.Template.Spec.Containers[0].Resources.Requests); diff != "" {
		t.Errorf("managed PodTemplate container requests mismatch (-want +got):\n%s", diff)
	}
}
