/*
Copyright 2023 The Kubernetes Authors.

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

package provreqclient

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	provreqfake "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/clientset/versioned/fake"
	listers "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/listers/autoscaling.x-k8s.io/v1"
	v1lister "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestFetchPodTemplates(t *testing.T) {
	pr1 := ProvisioningRequestWrapperForTesting("namespace", "name-1")
	pr2 := ProvisioningRequestWrapperForTesting("namespace", "name-2")
	mockProvisioningRequests := []*provreqwrapper.ProvisioningRequest{pr1, pr2}

	ctx := context.Background()
	c := NewFakeProvisioningRequestClient(ctx, t, mockProvisioningRequests...)
	got, err := c.FetchPodTemplates(context.Background(), pr1.ProvisioningRequest)
	if err != nil {
		t.Errorf("provisioningRequestClient.ProvisioningRequests() error: %v", err)
	}
	if len(got) != 1 {
		t.Errorf("provisioningRequestClient.ProvisioningRequests() got: %v, want 1 element", err)
	}
	if diff := cmp.Diff(pr1.PodTemplates, got); diff != "" {
		t.Errorf("Template mismatch, diff (-want +got):\n%s", diff)
	}
}

func TestProvisioningRequestsForPods(t *testing.T) {
	checkCapacityProvReq := provreqwrapper.BuildTestProvisioningRequest("ns", "check-capacity", "1m", "100", "", int32(100), false, time.Now(), v1.ProvisioningClassCheckCapacity)
	customProvReq := provreqwrapper.BuildTestProvisioningRequest("ns", "custom", "1m", "100", "", int32(100), false, time.Now(), "custom")
	checkCapacityPods, _ := pods.PodsForProvisioningRequest(checkCapacityProvReq)
	customProvReqPods, _ := pods.PodsForProvisioningRequest(customProvReq)
	regularPod := BuildTestPod("p1", 600, 100)
	client := NewFakeProvisioningRequestClient(context.Background(), t, checkCapacityProvReq, customProvReq)
	testCases := []struct {
		name string
		pods []*apiv1.Pod
		err  bool
		prs  []*provreqwrapper.ProvisioningRequest
	}{
		{
			name: "no pods",
			pods: []*apiv1.Pod{},
		},
		{
			name: "pods from one Provisioning Class",
			pods: checkCapacityPods,
			prs:  []*provreqwrapper.ProvisioningRequest{checkCapacityProvReq},
		},
		{
			name: "pods from different Provisioning Classes",
			pods: append(checkCapacityPods, customProvReqPods...),
			prs:  []*provreqwrapper.ProvisioningRequest{checkCapacityProvReq, customProvReq},
		},
		{
			name: "regular pod",
			pods: []*apiv1.Pod{regularPod},
		},
		{
			name: "provreq pods and regular pod",
			pods: append(checkCapacityPods, regularPod),
			prs:  []*provreqwrapper.ProvisioningRequest{checkCapacityProvReq},
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := ProvisioningRequestsForPods(context.Background(), client, tc.pods)
			assert.ElementsMatch(t, got, tc.prs)
		})
	}
}

func TestProvisioningRequestDoesNotMutateCache(t *testing.T) {
	testCases := map[string]struct {
		get func(context.Context, *ProvisioningRequestClient) (*provreqwrapper.ProvisioningRequest, error)
	}{
		"ProvisioningRequest": {
			get: func(ctx context.Context, c *ProvisioningRequestClient) (*provreqwrapper.ProvisioningRequest, error) {
				return c.ProvisioningRequest(ctx, "namespace", "name")
			},
		},
		"ProvisioningRequests": {
			get: func(ctx context.Context, c *ProvisioningRequestClient) (*provreqwrapper.ProvisioningRequest, error) {
				prs, err := c.ProvisioningRequests(ctx)
				if err != nil || len(prs) != 1 {
					return nil, fmt.Errorf("got %d ProvisioningRequests, err: %v, want 1", len(prs), err)
				}
				return prs[0], nil
			},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			c := NewFakeProvisioningRequestClient(ctx, t, ProvisioningRequestWrapperForTesting("namespace", "name"))
			pr, err := tc.get(ctx, c)
			if err != nil {
				t.Fatalf("Getting ProvisioningRequest failed: %v", err)
			}
			pr.SetConditions([]metav1.Condition{{Type: v1.Accepted, Status: metav1.ConditionTrue}})

			cached, err := c.provReqLister.ProvisioningRequests("namespace").Get("name")
			if err != nil {
				t.Fatalf("Getting ProvisioningRequest from lister failed: %v", err)
			}
			if len(cached.Status.Conditions) != 0 {
				t.Errorf("Informer cache was mutated, got conditions: %v, want none", cached.Status.Conditions)
			}
		})
	}
}

func TestGetProvisioningRequestNoCache(t *testing.T) {
	stalePR := ProvisioningRequestWrapperForTesting("ns", "pr-1")
	livePR := ProvisioningRequestWrapperForTesting("ns", "pr-1")
	livePR.Status.Conditions = []metav1.Condition{
		{Type: v1.Provisioned, Status: metav1.ConditionTrue},
	}

	clientset := provreqfake.NewSimpleClientset()
	if _, err := clientset.AutoscalingV1().ProvisioningRequests("ns").Create(t.Context(), livePR.ProvisioningRequest, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create live ProvisioningRequest: %v", err)
	}
	prIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := prIndexer.Add(stalePR.ProvisioningRequest); err != nil {
		t.Fatalf("failed to add stale ProvisioningRequest: %v", err)
	}
	ptIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pt := range livePR.PodTemplates {
		if err := ptIndexer.Add(pt); err != nil {
			t.Fatalf("failed to add PodTemplate: %v", err)
		}
	}

	c := NewProvisioningRequestClient(clientset, listers.NewProvisioningRequestLister(prIndexer), v1lister.NewPodTemplateLister(ptIndexer))

	got, err := c.GetProvisioningRequestNoCache(t.Context(), "ns", "pr-1")
	if err != nil {
		t.Fatalf("GetProvisioningRequestNoCache returned error: %v", err)
	}
	if diff := cmp.Diff(livePR.Status.Conditions, got.Status.Conditions); diff != "" {
		t.Errorf("conditions mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(livePR.PodTemplates, got.PodTemplates); diff != "" {
		t.Errorf("pod templates mismatch (-want +got):\n%s", diff)
	}
}
