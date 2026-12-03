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
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	cptest "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

type nodeExcludeFn func(node *apiv1.Node) bool

func (n nodeExcludeFn) ExcludeFromTracking(node *apiv1.Node) bool {
	return n(node)
}

func TestNewMaxQuotasTracker(t *testing.T) {
	testCases := []struct {
		name       string
		crp        customresources.CustomResourcesProcessor
		nodeFilter NodeFilter
		nodes      []*apiv1.Node
		limits     map[string]int64
		newNode    *apiv1.Node
		nodeDelta  int
		wantResult *CheckDeltaResult
	}{
		{
			name: "default config allowed operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    12,
				"memory": 32 * units.GiB,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "default config exceeded operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    6,
				"memory": 16 * units.GiB,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "cluster-wide", ExceededResources: []string{"cpu", "memory"}},
				},
			},
		},
		{
			name: "default config partially allowed operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    7,
				"memory": 16 * units.GiB,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "cluster-wide", ExceededResources: []string{"cpu", "memory"}},
				},
			},
		},
		{
			name: "custom resource config allowed operation",
			crp: &fakeCustomResourcesProcessor{
				NodeResourceTargets: func(n *apiv1.Node) []customresources.CustomResourceTarget {
					if n.Name == "n1" {
						return []customresources.CustomResourceTarget{
							{
								ResourceType:  "gpu",
								ResourceCount: 1,
							},
						}
					}
					return nil
				},
			},
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    12,
				"memory": 32 * units.GiB,
				"gpu":    6,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
			},
		},
		{
			name: "custom resource config exceeded operation",
			crp: &fakeCustomResourcesProcessor{
				NodeResourceTargets: func(n *apiv1.Node) []customresources.CustomResourceTarget {
					if n.Name == "n1" || n.Name == "n4" {
						return []customresources.CustomResourceTarget{
							{
								ResourceType:  "gpu",
								ResourceCount: 1,
							},
						}
					}
					return nil
				},
			},
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    12,
				"memory": 32 * units.GiB,
				"gpu":    1,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 2,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "cluster-wide", ExceededResources: []string{"gpu"}},
				},
			},
		},
		{
			name: "node filter config allowed operation",
			nodeFilter: nodeExcludeFn(func(node *apiv1.Node) bool {
				return node.Name == "n3"
			}),
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    4,
				"memory": 8 * units.GiB,
			},
			newNode:   test.BuildTestNode("n4", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
			},
		},
		{
			name: "node filter config exceeded operation",
			nodeFilter: nodeExcludeFn(func(node *apiv1.Node) bool {
				return node.Name == "n3"
			}),
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
				test.BuildTestNode("n3", 3000, 8*units.GiB),
			},
			limits: map[string]int64{
				"cpu":    4,
				"memory": 8 * units.GiB,
			},
			newNode:   test.BuildTestNode("n4", 2000, 4*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "cluster-wide", ExceededResources: []string{"cpu", "memory"}},
				},
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cloudProvider := cptest.NewTestCloudProviderBuilder().Build()
			resourceLimiter := cloudprovider.NewResourceLimiter(nil, tc.limits)
			cloudProvider.SetResourceLimiter(resourceLimiter)
			ctx := &context.AutoscalingContext{CloudProvider: cloudProvider}
			crp := tc.crp
			if crp == nil {
				crp = &fakeCustomResourcesProcessor{}
			}
			factory := NewTrackerFactory(TrackerOptions{
				CustomResourcesProcessor: crp,
				QuotaProvider:            NewCloudQuotasProvider(cloudProvider),
				NodeFilter:               tc.nodeFilter,
			})
			tracker, err := factory.NewMaxQuotasTracker(gocontext.Background(), ctx, tc.nodes)
			if err != nil {
				t.Errorf("failed to create tracker: %v", err)
			}
			var ng cloudprovider.NodeGroup
			result, err := tracker.CheckQuota(gocontext.Background(), ctx, ng, tc.newNode, tc.nodeDelta)
			if err != nil {
				t.Errorf("failed to check delta: %v", err)
			}
			opts := []cmp.Option{
				cmpopts.SortSlices(func(a, b string) bool { return a < b }),
				cmpopts.EquateEmpty(),
			}
			if diff := cmp.Diff(tc.wantResult, result, opts...); diff != "" {
				t.Errorf("CheckDelta() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestNewMinQuotasTracker(t *testing.T) {
	testCases := []struct {
		name       string
		crp        customresources.CustomResourcesProcessor
		nodeFilter NodeFilter
		nodes      []*apiv1.Node
		quota      Quota
		newNode    *apiv1.Node
		nodeDelta  int
		wantResult *CheckDeltaResult
	}{
		{
			name: "min enforcement allowed operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"cpu":    1,
					"memory": 2 * units.GiB,
				},
			},
			newNode:   test.BuildTestNode("n3", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
			},
		},
		{
			name: "min enforcement exceeded operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"cpu":    3,
					"memory": 6 * units.GiB,
				},
			},
			newNode:   test.BuildTestNode("n3", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "min-quota", ExceededResources: []string{"cpu", "memory"}},
				},
			},
		},
		{
			name: "min enforcement partially allowed operation",
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 1000, 2*units.GiB),
				test.BuildTestNode("n3", 1000, 2*units.GiB),
				test.BuildTestNode("n4", 1000, 2*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"cpu": 2,
				},
			},
			newNode:   test.BuildTestNode("n5", 1000, 2*units.GiB),
			nodeDelta: 3,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 2,
				ExceededQuotas: []ExceededQuota{
					{ID: "min-quota", ExceededResources: []string{"cpu"}},
				},
			},
		},
		{
			name: "custom resource config allowed operation",
			crp: &fakeCustomResourcesProcessor{
				NodeResourceTargets: func(n *apiv1.Node) []customresources.CustomResourceTarget {
					if n.Name == "n1" || n.Name == "n2" {
						return []customresources.CustomResourceTarget{
							{
								ResourceType:  "gpu",
								ResourceCount: 1,
							},
						}
					}
					return nil
				},
			},
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"gpu": 1,
				},
			},
			newNode:   test.BuildTestNode("n3", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
			},
		},
		{
			name: "custom resource config exceeded operation",
			crp: &fakeCustomResourcesProcessor{
				NodeResourceTargets: func(n *apiv1.Node) []customresources.CustomResourceTarget {
					if n.Name == "n1" || n.Name == "n2" {
						return []customresources.CustomResourceTarget{
							{
								ResourceType:  "gpu",
								ResourceCount: 1,
							},
						}
					}
					return nil
				},
			},
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 1000, 2*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"gpu": 2,
				},
			},
			newNode:   test.BuildTestNode("n1", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 0,
				ExceededQuotas: []ExceededQuota{
					{ID: "min-quota", ExceededResources: []string{"gpu"}},
				},
			},
		},
		{
			name: "node filter config allowed operation",
			nodeFilter: nodeExcludeFn(func(node *apiv1.Node) bool {
				return node.Name == "n2"
			}),
			nodes: []*apiv1.Node{
				test.BuildTestNode("n1", 2000, 4*units.GiB),
				test.BuildTestNode("n2", 2000, 4*units.GiB),
			},
			quota: &FakeQuota{
				Name:        "min-quota",
				AppliesToFn: MatchEveryNode,
				LimitsVal: map[string]int64{
					"cpu": 1,
				},
			},
			newNode:   test.BuildTestNode("n3", 1000, 2*units.GiB),
			nodeDelta: 1,
			wantResult: &CheckDeltaResult{
				AllowedDelta: 1,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cloudProvider := cptest.NewTestCloudProviderBuilder().Build()
			ctx := &context.AutoscalingContext{CloudProvider: cloudProvider}
			crp := tc.crp
			if crp == nil {
				crp = &fakeCustomResourcesProcessor{}
			}
			factory := NewTrackerFactory(TrackerOptions{
				CustomResourcesProcessor: crp,
				QuotaProvider:            NewFakeProvider([]Quota{tc.quota}),
				NodeFilter:               tc.nodeFilter,
			})
			tracker, err := factory.NewMinQuotasTracker(gocontext.Background(), ctx, tc.nodes)
			if err != nil {
				t.Errorf("failed to create tracker: %v", err)
			}
			var ng cloudprovider.NodeGroup
			result, err := tracker.CheckQuota(gocontext.Background(), ctx, ng, tc.newNode, tc.nodeDelta)
			if err != nil {
				t.Errorf("failed to check quota: %v", err)
			}
			opts := []cmp.Option{
				cmpopts.SortSlices(func(a, b string) bool { return a < b }),
				cmpopts.EquateEmpty(),
			}
			if diff := cmp.Diff(tc.wantResult, result, opts...); diff != "" {
				t.Errorf("CheckQuota() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

type failingCustomResourcesProcessor struct {
	failNode string
	calls    int
}

func (f *failingCustomResourcesProcessor) FilterOutNodesWithUnreadyResources(_ gocontext.Context, _ *context.AutoscalingContext, allNodes, readyNodes []*apiv1.Node, _ *drasnapshot.Snapshot, _ *csisnapshot.Snapshot) ([]*apiv1.Node, []*apiv1.Node) {
	return allNodes, readyNodes
}

func (f *failingCustomResourcesProcessor) GetNodeResourceTargets(_ gocontext.Context, _ *context.AutoscalingContext, node *apiv1.Node, _ cloudprovider.NodeGroup) ([]customresources.CustomResourceTarget, errors.AutoscalerError) {
	f.calls++
	if f.failNode == "" || node.Name == f.failNode {
		return nil, errors.NewAutoscalerError(errors.CloudProviderError, "crp evaluation failed")
	}
	return nil, nil
}

func (f *failingCustomResourcesProcessor) CleanUp() {}

func TestNewQuotasTrackerEmptyLimitsFailClosed(t *testing.T) {
	t.Run("fails closed when CRP errors on existing non-excluded node", func(t *testing.T) {
		cloudProvider := cptest.NewTestCloudProviderBuilder().Build()
		autoscalingCtx := &context.AutoscalingContext{CloudProvider: cloudProvider}
		crp := &failingCustomResourcesProcessor{failNode: "n1"}
		factory := NewTrackerFactory(TrackerOptions{
			CustomResourcesProcessor: crp,
			QuotaProvider: NewFakeProvider([]Quota{
				&FakeQuota{Name: "empty-quota", AppliesToFn: MatchEveryNode, LimitsVal: map[string]int64{}},
			}),
		})
		nodes := []*apiv1.Node{test.BuildTestNode("n1", 1000, 2*units.GiB)}
		tracker, err := factory.NewMaxQuotasTracker(gocontext.Background(), autoscalingCtx, nodes)
		if err == nil {
			t.Fatalf("expected error from NewMaxQuotasTracker when CRP fails on existing node, got tracker=%v", tracker)
		}
	})

	t.Run("skips excluded nodes and caches CRP validation per node group", func(t *testing.T) {
		cloudProvider := cptest.NewTestCloudProviderBuilder().Build()
		cloudProvider.AddNodeGroup("ng1", 0, 10, 2)
		cloudProvider.AddNode("ng1", test.BuildTestNode("n1", 1000, 2*units.GiB))
		cloudProvider.AddNode("ng1", test.BuildTestNode("n2", 1000, 2*units.GiB))
		autoscalingCtx := &context.AutoscalingContext{CloudProvider: cloudProvider}
		crp := &failingCustomResourcesProcessor{failNode: "n-excluded"}
		factory := NewTrackerFactory(TrackerOptions{
			CustomResourcesProcessor: crp,
			QuotaProvider:            NewFakeProvider(nil),
			NodeFilter: nodeExcludeFn(func(node *apiv1.Node) bool {
				return node.Name == "n-excluded"
			}),
		})
		nodes := []*apiv1.Node{
			test.BuildTestNode("n1", 1000, 2*units.GiB),
			test.BuildTestNode("n2", 1000, 2*units.GiB),
			test.BuildTestNode("n-excluded", 1000, 2*units.GiB),
		}
		tracker, err := factory.NewMaxQuotasTracker(gocontext.Background(), autoscalingCtx, nodes)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if crp.calls != 1 {
			t.Fatalf("expected 1 cached CRP call for ng1, got %d", crp.calls)
		}
		ng := cloudProvider.GetNodeGroup("ng1")
		res, err := tracker.CheckQuota(gocontext.Background(), autoscalingCtx, ng, nodes[0], 3)
		if err != nil || res.AllowedDelta != 3 {
			t.Fatalf("expected AllowedDelta=3, got res=%+v, err=%v", res, err)
		}
		if crp.calls != 1 {
			t.Fatalf("expected CheckQuota to reuse cached ng1 validation (1 call total), got %d", crp.calls)
		}
	})

	t.Run("totalNodeResources lazily initializes nil cache map on no-limits tracker", func(t *testing.T) {
		cloudProvider := cptest.NewTestCloudProviderBuilder().Build()
		cloudProvider.AddNodeGroup("ng1", 0, 10, 1)
		n1 := test.BuildTestNode("n1", 2000, 4*units.GiB)
		cloudProvider.AddNode("ng1", n1)
		autoscalingCtx := &context.AutoscalingContext{CloudProvider: cloudProvider}
		factory := NewTrackerFactory(TrackerOptions{
			CustomResourcesProcessor: &fakeCustomResourcesProcessor{},
			QuotaProvider:            NewFakeProvider(nil),
		})
		tracker, err := factory.NewMaxQuotasTracker(gocontext.Background(), autoscalingCtx, nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		ng := cloudProvider.GetNodeGroup("ng1")
		got, err := tracker.nodeCache.totalNodeResources(gocontext.Background(), autoscalingCtx, n1, ng)
		if err != nil {
			t.Fatalf("unexpected totalNodeResources error: %v", err)
		}
		if got[ResourceNodes] != 1 || got["cpu"] != 2 {
			t.Fatalf("unexpected cached node resources: %+v", got)
		}
		cached, err := tracker.nodeCache.totalNodeResources(gocontext.Background(), autoscalingCtx, n1, ng)
		if err != nil || cached["cpu"] != 2 {
			t.Fatalf("expected cached lookup to succeed, got %+v, err=%v", cached, err)
		}
	})
}
