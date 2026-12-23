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

package resourcequotas

import (
	gocontext "context"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	cptest "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

func TestCheckQuota(t *testing.T) {
	testCases := []struct {
		name         string
		tracker      *Tracker
		node         *apiv1.Node
		nodeDelta    int
		wantResult   *CheckDeltaResult
		wantExceeded bool
		wantErr      bool
	}{
		{
			name: "delta fits within limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "delta exceeds one resource limit",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu"}},
				},
			},
			wantExceeded: true,
		},
		{
			name: "delta exceeds multiple resource limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 300, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu", "memory"}},
				},
			},
			wantExceeded: true,
		},
		{
			name: "delta exceeds multiple quotas",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 2000, "nodes": 5},
				},
				{
					quota:      &FakeQuota{Name: "limiter2", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 300, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu"}},
					{ID: "limiter2", ExceededResources: []string{"memory"}},
				},
			},
			wantExceeded: true,
		},
		{
			name: "delta exceeds one out of multiple quotas",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 2000, "nodes": 5},
				},
				{
					quota:      &FakeQuota{Name: "limiter2", AppliesToFn: func(*apiv1.Node) bool { return false }},
					limitsLeft: resourceList{"cpu": 10, "memory": 300, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu"}},
				},
			},
			wantExceeded: true,
		},
		{
			name: "no matching quotas",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return false }},
					limitsLeft: resourceList{"cpu": 1, "memory": 100, "nodes": 1},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "resource in limits but not in the node",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 4, "memory": 32 * units.GiB, "gpu": 2},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 2000),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "resource in the node but not in the limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 4, "memory": 32 * units.GiB},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{NodeResourceTargets: func(node *apiv1.Node) []customresources.CustomResourceTarget {
				return []customresources.CustomResourceTarget{
					{
						ResourceType:  "gpu",
						ResourceCount: 1,
					},
				}
			}})),
			node:      test.BuildTestNode("n1", 1000, 2000),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "min enforcement: scale-down fits within limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "min enforcement: scale-down exceeds limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu"}},
				},
			},
			wantExceeded: true,
		},
		{
			name:      "negative nodeDelta returns error",
			tracker:   newTracker([]*quotaStatus{}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: -1,
			wantErr:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := cptest.NewTestCloudProviderBuilder().Build()
			ctx := &context.AutoscalingContext{CloudProvider: provider}
			gotResult, err := tc.tracker.CheckQuota(gocontext.Background(), ctx, nil, tc.node, tc.nodeDelta)
			if (err != nil) != tc.wantErr {
				t.Fatalf("CheckQuota() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(tc.wantResult, gotResult, cmpopts.EquateEmpty(), cmpopts.SortSlices(func(a, b string) bool { return a < b })); diff != "" {
				t.Errorf("CheckQuota() mismatch (-want +got):\n%s", diff)
			}
			if gotResult.Exceeded() != tc.wantExceeded {
				t.Errorf("Exceeded() mismatch, want: %v, got: %v", tc.wantExceeded, gotResult.Exceeded())
			}
		})
	}
}

func TestConsumeQuota(t *testing.T) {
	testCases := []struct {
		name           string
		tracker        *Tracker
		node           *apiv1.Node
		nodeDelta      int
		wantResult     *CheckDeltaResult
		wantLimitsLeft map[string]resourceList
		wantErr        bool
	}{
		{
			name: "delta applied successfully",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 8, "memory": 600, "nodes": 3},
			},
		},
		{
			name: "partial delta calculated, nothing applied",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 3, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 2000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu"}},
				},
			},
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 3, "memory": 1000, "nodes": 5},
			},
		},
		{
			name: "delta not applied because it exceeds limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 100, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 2000, 200),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "limiter1", ExceededResources: []string{"cpu", "memory"}},
				},
			},
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 1, "memory": 100, "nodes": 5},
			},
		},
		{
			name: "applied delta results in zero limit",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 2, "memory": 500, "nodes": 10},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 0, "memory": 100, "nodes": 8},
			},
		},
		{
			name: "min enforcement: scale-down applied successfully",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 8, "memory": 600, "nodes": 3},
			},
		},
		{
			name:      "negative nodeDelta returns error",
			tracker:   newTracker([]*quotaStatus{}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: -1,
			wantErr:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := cptest.NewTestCloudProviderBuilder().Build()
			ctx := &context.AutoscalingContext{CloudProvider: provider}
			gotResult, err := tc.tracker.ConsumeQuota(gocontext.Background(), ctx, nil, tc.node, tc.nodeDelta)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ConsumeQuota() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}

			if diff := cmp.Diff(tc.wantResult, gotResult, cmpopts.EquateEmpty(), cmpopts.SortSlices(func(a, b string) bool { return a < b })); diff != "" {
				t.Errorf("ConsumeQuota() result mismatch (-want +got):\n%s", diff)
			}

			gotLimitsLeft := make(map[string]resourceList)
			for _, ls := range tc.tracker.quotaStatuses {
				gotLimitsLeft[ls.quota.ID()] = ls.limitsLeft
			}
			if diff := cmp.Diff(tc.wantLimitsLeft, gotLimitsLeft, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ConsumeQuota() limitsLeft mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestTrackerClone(t *testing.T) {
	provider := cptest.NewTestCloudProviderBuilder().Build()
	autoscalingCtx := &context.AutoscalingContext{CloudProvider: provider}
	node := test.BuildTestNode("n1", 1000, 200)

	original := newTracker([]*quotaStatus{
		{
			quota:      &FakeQuota{Name: "shared", AppliesToFn: MatchEveryNode},
			limitsLeft: resourceList{"cpu": 10, "nodes": 10},
		},
	}, newNodeResourcesCache(&fakeCustomResourcesProcessor{}))
	clone := original.Clone()

	// Consuming on the clone must leave the original untouched.
	if _, err := clone.ConsumeQuota(t.Context(), autoscalingCtx, nil, node, 4); err != nil {
		t.Fatalf("ConsumeQuota() on clone error = %v", err)
	}
	wantOriginal := resourceList{"cpu": 10, "nodes": 10}
	if diff := cmp.Diff(wantOriginal, original.quotaStatuses[0].limitsLeft); diff != "" {
		t.Errorf("original changed after mutating the clone (-want +got):\n%s", diff)
	}
	wantClone := resourceList{"cpu": 6, "nodes": 6}
	if diff := cmp.Diff(wantClone, clone.quotaStatuses[0].limitsLeft); diff != "" {
		t.Errorf("clone limitsLeft (-want +got):\n%s", diff)
	}

	// Consuming on the original must leave the clone untouched too.
	if _, err := original.ConsumeQuota(t.Context(), autoscalingCtx, nil, node, 1); err != nil {
		t.Fatalf("ConsumeQuota() on original error = %v", err)
	}
	if diff := cmp.Diff(wantClone, clone.quotaStatuses[0].limitsLeft); diff != "" {
		t.Errorf("clone changed after mutating the original (-want +got):\n%s", diff)
	}

	// The clone shares the node resources cache, which only memoizes per node group.
	if original.nodeCache != clone.nodeCache {
		t.Errorf("Clone() did not share the node resources cache")
	}
}

func TestForceConsumeQuota(t *testing.T) {
	testCases := []struct {
		name           string
		tracker        *Tracker
		node           *apiv1.Node
		nodeDelta      int
		wantLimitsLeft map[string]resourceList
		wantErr        bool
	}{
		{
			name: "deducts within limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 10, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 2,
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 8, "memory": 600, "nodes": 3},
			},
		},
		{
			name: "clamps to zero when delta exceeds remaining limits",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 1, "memory": 1000, "nodes": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 2000, 200),
			nodeDelta: 1,
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 0, "memory": 800, "nodes": 4},
			},
		},
		{
			name: "zero delta is a no-op",
			tracker: newTracker([]*quotaStatus{
				{
					quota:      &FakeQuota{Name: "limiter1", AppliesToFn: func(*apiv1.Node) bool { return true }},
					limitsLeft: resourceList{"cpu": 5},
				},
			}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: 0,
			wantLimitsLeft: map[string]resourceList{
				"limiter1": {"cpu": 5},
			},
		},
		{
			name:      "negative nodeDelta returns error",
			tracker:   newTracker([]*quotaStatus{}, newNodeResourcesCache(&fakeCustomResourcesProcessor{})),
			node:      test.BuildTestNode("n1", 1000, 200),
			nodeDelta: -1,
			wantErr:   true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := cptest.NewTestCloudProviderBuilder().Build()
			ctx := &context.AutoscalingContext{CloudProvider: provider}
			err := tc.tracker.ForceConsumeQuota(gocontext.Background(), ctx, nil, tc.node, tc.nodeDelta)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ForceConsumeQuota() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}

			gotLimitsLeft := make(map[string]resourceList)
			for _, ls := range tc.tracker.quotaStatuses {
				gotLimitsLeft[ls.quota.ID()] = ls.limitsLeft
			}
			if diff := cmp.Diff(tc.wantLimitsLeft, gotLimitsLeft, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ForceConsumeQuota() limitsLeft mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
