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

package client

import (
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	bufferslisters "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/listers/autoscaling.x-k8s.io/v1beta1"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

func TestClientGetPodTemplate(t *testing.T) {
	podTemplate1 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp1",
			Namespace:  "default",
			Generation: 3,
		},
	}
	podTemplate2 := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podTemp2",
			Namespace:  "default",
			Generation: 4,
		},
	}
	tests := []struct {
		name                      string
		objectsInKubernetesClient []runtime.Object
		objectName                string
		expectedValue             *corev1.PodTemplate
		expectError               bool
	}{
		{
			name:                      "simple existing pod template",
			objectsInKubernetesClient: []runtime.Object{podTemplate1, podTemplate2},
			objectName:                podTemplate1.Name,
			expectedValue:             podTemplate1,
			expectError:               false,
		},
		{
			name:                      "simple non existing pod template",
			objectsInKubernetesClient: []runtime.Object{podTemplate1, podTemplate2},
			objectName:                "RandomName",
			expectedValue:             nil,
			expectError:               true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fakeKubernetesClient := fakeclient.NewSimpleClientset(test.objectsInKubernetesClient...)
			fakeBuffersClient := buffersfake.NewSimpleClientset()
			fakeCapacityBuffersClient, _ := NewCapacityBufferClientFromClients(fakeBuffersClient, fakeKubernetesClient, nil, nil)
			pt, err := fakeCapacityBuffersClient.GetPodTemplate("default", test.objectName)
			assert.Equal(t, err != nil, test.expectError)
			assert.Equal(t, pt, test.expectedValue)
		})
	}
}

func TestPodTemplateRefIndex(t *testing.T) {
	tests := []struct {
		name     string
		buffer   runtime.Object
		wantKeys []string
		missKeys []string
	}{
		{
			name: "spec_pod_template_ref_only",
			buffer: testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithPodTemplateRef("source-pt"),
			),
			wantKeys: []string{"source-pt"},
			missKeys: []string{"capacitybuffer-b1-pod-template"},
		},
		{
			name: "spec_and_status_pod_template_ref",
			buffer: testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithPodTemplateRef("source-pt"),
				testutil.WithStatusPodTemplateRef("capacitybuffer-b1-pod-template"),
			),
			wantKeys: []string{"source-pt", "capacitybuffer-b1-pod-template"},
			missKeys: []string{"other-pt"},
		},
		{
			name: "scalable_ref_with_status_pod_template_ref",
			buffer: testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithScalableRef("apps", "Deployment", "dep-1"),
				testutil.WithStatusPodTemplateRef("capacitybuffer-b1-pod-template"),
			),
			wantKeys: []string{"capacitybuffer-b1-pod-template"},
			missKeys: []string{"dep-1"},
		},
		{
			name: "identical_spec_and_status_pod_template_ref",
			buffer: testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithPodTemplateRef("same-pt"),
				testutil.WithStatusPodTemplateRef("same-pt"),
			),
			wantKeys: []string{"same-pt"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeBuffersClient := buffersfake.NewSimpleClientset(tc.buffer)
			fakeKubernetesClient := fakeclient.NewSimpleClientset()
			cbClient, err := NewCapacityBufferClientFromClients(fakeBuffersClient, fakeKubernetesClient, nil, nil)
			if err != nil {
				t.Fatalf("NewCapacityBufferClientFromClients() unexpected error: %v", err)
			}

			indexer := cbClient.GetBufferInformer().GetIndexer()
			for _, key := range tc.wantKeys {
				got, err := indexer.ByIndex(PodTemplateRefIndex, key)
				if err != nil {
					t.Fatalf("ByIndex(%q) unexpected error: %v", key, err)
				}
				assert.Len(t, got, 1, "ByIndex(%q) item count", key)
			}
			for _, key := range tc.missKeys {
				got, err := indexer.ByIndex(PodTemplateRefIndex, key)
				if err != nil {
					t.Fatalf("ByIndex(%q) unexpected error: %v", key, err)
				}
				assert.Empty(t, got, "ByIndex(%q) item count", key)
			}
		})
	}
}

func TestClientGetCapacityBufferDirect_NilBuffersClient(t *testing.T) {
	cbClient, err := NewCapacityBufferClient(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}
	got, err := cbClient.GetCapacityBufferDirect(t.Context(), "default", "b1")
	if err == nil {
		t.Fatalf("GetCapacityBufferDirect(default, b1) = (%v, nil), want error", got)
	}
}

func TestClientGetCapacityBufferDirect_BypassesStaleCache(t *testing.T) {
	stale := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1.CapacityBuffer]("default"),
		testutil.WithUID[*v1.CapacityBuffer]("uid-stale"),
	)
	live := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1.CapacityBuffer]("default"),
		testutil.WithUID[*v1.CapacityBuffer]("uid-live"),
	)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	if err := indexer.Add(stale); err != nil {
		t.Fatalf("indexer.Add(stale) unexpected error: %v", err)
	}
	fakeBufs := buffersfake.NewSimpleClientset(live)
	cbClient, err := NewCapacityBufferClient(fakeBufs, nil, bufferslisters.NewCapacityBufferLister(indexer), nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}

	cached, err := cbClient.GetCapacityBuffer("default", "b1")
	if err != nil {
		t.Fatalf("GetCapacityBuffer(default, b1) unexpected error: %v", err)
	}
	if cached.UID != "uid-stale" {
		t.Fatalf("GetCapacityBuffer(default, b1) UID = %q, want %q", cached.UID, "uid-stale")
	}

	got, err := cbClient.GetCapacityBufferDirect(t.Context(), "default", "b1")
	if err != nil {
		t.Fatalf("GetCapacityBufferDirect(default, b1) unexpected error: %v", err)
	}
	if got.UID != "uid-live" {
		t.Errorf("GetCapacityBufferDirect(default, b1) UID = %q, want %q", got.UID, "uid-live")
	}
}

func TestClientGetCapacityBufferDirect_NotFound(t *testing.T) {
	fakeBufs := buffersfake.NewSimpleClientset()
	cbClient, err := NewCapacityBufferClient(fakeBufs, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}
	got, err := cbClient.GetCapacityBufferDirect(t.Context(), "default", "missing")
	if !k8serrors.IsNotFound(err) {
		t.Fatalf("GetCapacityBufferDirect(default, missing) = (%v, %v), want NotFound error", got, err)
	}
}
