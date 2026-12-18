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

package nodegroupset

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	"github.com/stretchr/testify/assert"
)

func buildBasicNodeGroups(autoscalingCtx *ca_context.AutoscalingContext) (*framework.NodeInfo, *framework.NodeInfo, *framework.NodeInfo) {
	n1 := BuildTestNode("n1", 1000, 1000)
	n2 := BuildTestNode("n2", 1000, 1000)
	n3 := BuildTestNode("n3", 2000, 2000)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNodeGroup("ng3", 1, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng2", n2)
	provider.AddNode("ng3", n3)

	ni1 := framework.NewTestNodeInfo(n1)
	ni2 := framework.NewTestNodeInfo(n2)
	ni3 := framework.NewTestNodeInfo(n3)

	autoscalingCtx.CloudProvider = provider
	return ni1, ni2, ni3
}

func basicSimilarNodeGroupsTest(
	t *testing.T,
	autoscalingCtx *ca_context.AutoscalingContext,
	processor NodeGroupSetProcessor,
	ni1 *framework.NodeInfo,
	ni2 *framework.NodeInfo,
	ni3 *framework.NodeInfo,
) {
	nodeInfosForGroups := map[string]*framework.NodeInfo{
		"ng1": ni1, "ng2": ni2, "ng3": ni3,
	}

	ng1, _ := autoscalingCtx.CloudProvider.NodeGroupForNode(context.Background(), ni1.Node())
	ng2, _ := autoscalingCtx.CloudProvider.NodeGroupForNode(context.Background(), ni2.Node())
	ng3, _ := autoscalingCtx.CloudProvider.NodeGroupForNode(context.Background(), ni3.Node())

	similar, err := processor.FindSimilarNodeGroups(context.Background(), autoscalingCtx, ng1, nodeInfosForGroups)
	assert.NoError(t, err)
	assert.Equal(t, []cloudprovider.NodeGroup{ng2}, similar)

	similar, err = processor.FindSimilarNodeGroups(context.Background(), autoscalingCtx, ng2, nodeInfosForGroups)
	assert.NoError(t, err)
	assert.Equal(t, []cloudprovider.NodeGroup{ng1}, similar)

	similar, err = processor.FindSimilarNodeGroups(context.Background(), autoscalingCtx, ng3, nodeInfosForGroups)
	assert.NoError(t, err)
	assert.Equal(t, []cloudprovider.NodeGroup{}, similar)
}

func TestFindSimilarNodeGroups(t *testing.T) {
	autoscalingCtx := &ca_context.AutoscalingContext{}
	ni1, ni2, ni3 := buildBasicNodeGroups(autoscalingCtx)
	processor := NewDefaultNodeGroupSetProcessor([]string{}, config.NodeGroupDifferenceRatios{})
	basicSimilarNodeGroupsTest(t, autoscalingCtx, processor, ni1, ni2, ni3)
}

func TestFindSimilarNodeGroupsCustomLabels(t *testing.T) {
	autoscalingCtx := &ca_context.AutoscalingContext{}
	ni1, ni2, ni3 := buildBasicNodeGroups(autoscalingCtx)
	ni1.Node().Labels["example.com/ready"] = "true"
	ni2.Node().Labels["example.com/ready"] = "false"

	processor := NewDefaultNodeGroupSetProcessor([]string{"example.com/ready"}, config.NodeGroupDifferenceRatios{})
	basicSimilarNodeGroupsTest(t, autoscalingCtx, processor, ni1, ni2, ni3)
}

func TestFindSimilarNodeGroupsCustomComparator(t *testing.T) {
	autoscalingCtx := &ca_context.AutoscalingContext{}
	ni1, ni2, ni3 := buildBasicNodeGroups(autoscalingCtx)

	processor := &BalancingNodeGroupSetProcessor{
		Comparator: func(n1, n2 *framework.NodeInfo) bool {
			return (n1.Node().Name == "n1" && n2.Node().Name == "n2") ||
				(n1.Node().Name == "n2" && n2.Node().Name == "n1")
		},
	}
	basicSimilarNodeGroupsTest(t, autoscalingCtx, processor, ni1, ni2, ni3)
}

func TestBalanceSingleGroup(t *testing.T) {
	processor := NewDefaultNodeGroupSetProcessor([]string{}, config.NodeGroupDifferenceRatios{})
	autoscalingCtx := &ca_context.AutoscalingContext{}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)

	// just one node
	scaleUpInfo, err := processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, 2, scaleUpInfo[0].NewSize)

	// multiple nodes
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 4)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, 5, scaleUpInfo[0].NewSize)
}

func TestBalanceUnderMaxSize(t *testing.T) {
	processor := NewDefaultNodeGroupSetProcessor([]string{}, config.NodeGroupDifferenceRatios{})
	autoscalingCtx := &ca_context.AutoscalingContext{}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 3)
	provider.AddNodeGroup("ng3", 1, 10, 5)
	provider.AddNodeGroup("ng4", 1, 10, 5)

	// add a single node
	scaleUpInfo, err := processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, 2, scaleUpInfo[0].NewSize)

	// add multiple nodes to single group
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 2)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, 3, scaleUpInfo[0].NewSize)

	// add nodes to groups of different sizes, divisible
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 4)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(scaleUpInfo))
	assert.Equal(t, 4, scaleUpInfo[0].NewSize)
	assert.Equal(t, 4, scaleUpInfo[1].NewSize)
	assert.True(t, scaleUpInfo[0].Group.Id() == "ng1" || scaleUpInfo[1].Group.Id() == "ng1")
	assert.True(t, scaleUpInfo[0].Group.Id() == "ng2" || scaleUpInfo[1].Group.Id() == "ng2")

	// add nodes to groups of different sizes, non-divisible
	// we expect new sizes to be 4 and 5, doesn't matter which group gets how many
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 5)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(scaleUpInfo))
	assert.Equal(t, 9, scaleUpInfo[0].NewSize+scaleUpInfo[1].NewSize)
	assert.True(t, scaleUpInfo[0].NewSize == 4 || scaleUpInfo[0].NewSize == 5)
	assert.True(t, scaleUpInfo[0].Group.Id() == "ng1" || scaleUpInfo[1].Group.Id() == "ng1")
	assert.True(t, scaleUpInfo[0].Group.Id() == "ng2" || scaleUpInfo[1].Group.Id() == "ng2")

	// add nodes to all groups, divisible
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, provider.NodeGroups(context.Background()), 10)
	assert.NoError(t, err)
	assert.Equal(t, 4, len(scaleUpInfo))
	for _, info := range scaleUpInfo {
		assert.Equal(t, 6, info.NewSize)
	}
}

func TestBalanceHittingMaxSize(t *testing.T) {
	processor := NewDefaultNodeGroupSetProcessor([]string{}, config.NodeGroupDifferenceRatios{})
	autoscalingCtx := &ca_context.AutoscalingContext{}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 1, 1)
	provider.AddNodeGroup("ng2", 1, 3, 1)
	provider.AddNodeGroup("ng3", 1, 10, 3)
	provider.AddNodeGroup("ng4", 1, 7, 5)
	provider.AddNodeGroup("ng5", 1, 3, 6)
	groupsMap := make(map[string]cloudprovider.NodeGroup)
	for _, group := range provider.NodeGroups(context.Background()) {
		groupsMap[group.Id()] = group
	}

	getGroups := func(names ...string) []cloudprovider.NodeGroup {
		result := make([]cloudprovider.NodeGroup, 0)
		for _, n := range names {
			result = append(result, groupsMap[n])
		}
		return result
	}

	toMap := func(suiList []ScaleUpInfo) map[string]ScaleUpInfo {
		result := make(map[string]ScaleUpInfo, 0)
		for _, sui := range suiList {
			result[sui.Group.Id()] = sui
		}
		return result
	}

	// Just one maxed out group
	scaleUpInfo, err := processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng1"), 1)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(scaleUpInfo))

	// Smallest group already maxed out, add one node
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng1", "ng2"), 1)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, "ng2", scaleUpInfo[0].Group.Id())
	assert.Equal(t, 2, scaleUpInfo[0].NewSize)

	// Smallest group already maxed out, too many nodes (should cap to max capacity)
	scaleUpInfo, err = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng1", "ng2"), 5)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(scaleUpInfo))
	assert.Equal(t, "ng2", scaleUpInfo[0].Group.Id())
	assert.Equal(t, 3, scaleUpInfo[0].NewSize)

	// First group maxes out before proceeding to next one
	scaleUpInfo, _ = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng2", "ng3"), 4)
	assert.Equal(t, 2, len(scaleUpInfo))
	scaleUpMap := toMap(scaleUpInfo)
	assert.Equal(t, 3, scaleUpMap["ng2"].NewSize)
	assert.Equal(t, 5, scaleUpMap["ng3"].NewSize)

	// Last group maxes out before previous one
	scaleUpInfo, _ = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng2", "ng3", "ng4"), 9)
	assert.Equal(t, 3, len(scaleUpInfo))
	scaleUpMap = toMap(scaleUpInfo)
	assert.Equal(t, 3, scaleUpMap["ng2"].NewSize)
	assert.Equal(t, 8, scaleUpMap["ng3"].NewSize)
	assert.Equal(t, 7, scaleUpMap["ng4"].NewSize)

	// Use all capacity, cap to max
	scaleUpInfo, _ = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng2", "ng3", "ng4"), 900)
	assert.Equal(t, 3, len(scaleUpInfo))
	scaleUpMap = toMap(scaleUpInfo)
	assert.Equal(t, 3, scaleUpMap["ng2"].NewSize)
	assert.Equal(t, 10, scaleUpMap["ng3"].NewSize)
	assert.Equal(t, 7, scaleUpMap["ng4"].NewSize)

	// One node group exceeds max.
	scaleUpInfo, _ = processor.BalanceScaleUpBetweenGroups(context.Background(), autoscalingCtx, getGroups("ng2", "ng5"), 1)
	assert.Equal(t, 1, len(scaleUpInfo))
	scaleUpMap = toMap(scaleUpInfo)
	assert.Equal(t, 2, scaleUpMap["ng2"].NewSize)
}

func TestBalanceScaleUpBetweenGroupsWithQuota(t *testing.T) {
	testCases := []struct {
		name      string
		groups    []quotaTestGroup
		quotas    []resourcequotas.Quota
		newNodes  int
		wantSizes map[string]int
	}{
		{
			name:      "no quota",
			groups:    []quotaTestGroup{{"ng1", 1, 10}, {"ng2", 1, 10}, {"ng3", 1, 10}},
			newNodes:  6,
			wantSizes: map[string]int{"ng1": 3, "ng2": 3, "ng3": 3},
		},
		{
			name:   "group without quota left is full",
			groups: []quotaTestGroup{{"ng1", 1, 10}, {"ng2", 1, 10}, {"ng3", 1, 10}},
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{Name: "ng2", AppliesToFn: onGroups("ng2"), LimitsVal: map[string]int64{"nodes": 2}},
			},
			newNodes:  5,
			wantSizes: map[string]int{"ng1": 3, "ng2": 2, "ng3": 3},
		},
		{
			name:   "shared quota is counted once",
			groups: []quotaTestGroup{{"ng1", 1, 10}, {"ng2", 1, 10}, {"ng3", 1, 10}},
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{Name: "ng1-ng2", AppliesToFn: onGroups("ng1", "ng2"), LimitsVal: map[string]int64{"nodes": 4}},
			},
			newNodes:  4,
			wantSizes: map[string]int{"ng1": 2, "ng2": 2, "ng3": 3},
		},
		{
			name:   "group reaches max size before the shared quota runs out",
			groups: []quotaTestGroup{{"ng1", 1, 2}, {"ng2", 2, 10}},
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{Name: "ng1-ng2", AppliesToFn: onGroups("ng1", "ng2"), LimitsVal: map[string]int64{"nodes": 6}},
			},
			newNodes:  4,
			wantSizes: map[string]int{"ng1": 2, "ng2": 4},
		},
		{
			name:   "quota runs out before the new nodes",
			groups: []quotaTestGroup{{"ng1", 1, 10}, {"ng2", 1, 10}},
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{Name: "all", AppliesToFn: resourcequotas.MatchEveryNode, LimitsVal: map[string]int64{"nodes": 4}},
			},
			newNodes:  6,
			wantSizes: map[string]int{"ng1": 2, "ng2": 2},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			autoscalingCtx, nodeInfos, nodes := buildQuotaTestNodeGroups(tc.groups)
			tracker := buildQuotaTestTracker(t, autoscalingCtx, nodes, tc.quotas, &failingCustomResourcesProcessor{})
			processor := &BalancingNodeGroupSetProcessor{}
			groups := autoscalingCtx.CloudProvider.NodeGroups(t.Context())
			headroom := quotaHeadroom(t, autoscalingCtx, tracker, groups, nodeInfos)

			scaleUpInfos, err := processor.BalanceScaleUpBetweenGroupsWithQuota(t.Context(), autoscalingCtx, groups, tc.newNodes, nodeInfos, tracker)

			assert.NoError(t, err)
			gotSizes := map[string]int{}
			for _, sui := range scaleUpInfos {
				gotSizes[sui.Group.Id()] = sui.NewSize
			}
			if diff := cmp.Diff(tc.wantSizes, gotSizes); diff != "" {
				t.Errorf("unexpected new sizes (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(headroom, quotaHeadroom(t, autoscalingCtx, tracker, groups, nodeInfos)); diff != "" {
				t.Errorf("tracker changed (-before +after):\n%s", diff)
			}
		})
	}
}

func TestBalanceScaleUpBetweenGroupsWithQuotaFailsClosed(t *testing.T) {
	testCases := []struct {
		name           string
		crpErr         errors.AutoscalerError
		dropNodeInfoOf string
	}{
		{name: "quota cannot be evaluated", crpErr: errors.NewAutoscalerError(errors.CloudProviderError, "custom resources unavailable")},
		{name: "node group has no node info", dropNodeInfoOf: "ng2"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// ng2 has no nodes, so its resources are first looked up when balancing.
			autoscalingCtx, nodeInfos, nodes := buildQuotaTestNodeGroups([]quotaTestGroup{{"ng1", 1, 10}, {"ng2", 0, 10}})
			delete(nodeInfos, tc.dropNodeInfoOf)
			tracker := buildQuotaTestTracker(t, autoscalingCtx, nodes, nil, &failingCustomResourcesProcessor{failFor: "ng2", err: tc.crpErr})
			processor := &BalancingNodeGroupSetProcessor{}

			scaleUpInfos, err := processor.BalanceScaleUpBetweenGroupsWithQuota(t.Context(), autoscalingCtx, autoscalingCtx.CloudProvider.NodeGroups(t.Context()), 2, nodeInfos, tracker)

			assert.Error(t, err)
			assert.Empty(t, scaleUpInfos)
		})
	}
}

type quotaTestGroup struct {
	id            string
	size, maxSize int
}

func onGroups(ids ...string) func(*apiv1.Node) bool {
	return func(n *apiv1.Node) bool {
		return slices.Contains(ids, n.Labels["nodegroup"])
	}
}

// buildQuotaTestNodeGroups returns the node groups with their nodes, and a template node for each group.
func buildQuotaTestNodeGroups(groups []quotaTestGroup) (*ca_context.AutoscalingContext, map[string]*framework.NodeInfo, []*apiv1.Node) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	nodeInfos := map[string]*framework.NodeInfo{}
	var nodes []*apiv1.Node
	for _, g := range groups {
		provider.AddNodeGroup(g.id, 0, g.maxSize, g.size)
		for i := range g.size {
			node := BuildTestNode(fmt.Sprintf("%s-node-%d", g.id, i), 1000, 1000)
			node.Labels["nodegroup"] = g.id
			provider.AddNode(g.id, node)
			nodes = append(nodes, node)
		}
		template := BuildTestNode(g.id+"-template", 1000, 1000)
		template.Labels["nodegroup"] = g.id
		nodeInfos[g.id] = framework.NewTestNodeInfo(template)
	}
	return &ca_context.AutoscalingContext{CloudProvider: provider}, nodeInfos, nodes
}

func buildQuotaTestTracker(t *testing.T, autoscalingCtx *ca_context.AutoscalingContext, nodes []*apiv1.Node, quotas []resourcequotas.Quota, crp customresources.CustomResourcesProcessor) *resourcequotas.Tracker {
	t.Helper()
	tracker, err := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewFakeProvider(quotas),
		CustomResourcesProcessor: crp,
	}).NewMaxQuotasTracker(t.Context(), autoscalingCtx, nodes)
	assert.NoError(t, err)
	return tracker
}

// quotaHeadroom returns how many nodes the tracker still allows for each group, up to 100.
func quotaHeadroom(t *testing.T, autoscalingCtx *ca_context.AutoscalingContext, tracker *resourcequotas.Tracker, groups []cloudprovider.NodeGroup, nodeInfos map[string]*framework.NodeInfo) map[string]int {
	t.Helper()
	headroom := map[string]int{}
	for _, ng := range groups {
		result, err := tracker.CheckQuota(t.Context(), autoscalingCtx, ng, nodeInfos[ng.Id()].Node(), 100)
		assert.NoError(t, err)
		headroom[ng.Id()] = result.AllowedDelta
	}
	return headroom
}

type failingCustomResourcesProcessor struct {
	failFor string
	err     errors.AutoscalerError
}

func (p *failingCustomResourcesProcessor) FilterOutNodesWithUnreadyResources(_ context.Context, _ *ca_context.AutoscalingContext, allNodes, readyNodes []*apiv1.Node, _ *drasnapshot.Snapshot, _ *csisnapshot.Snapshot) ([]*apiv1.Node, []*apiv1.Node) {
	return allNodes, readyNodes
}

func (p *failingCustomResourcesProcessor) GetNodeResourceTargets(_ context.Context, _ *ca_context.AutoscalingContext, _ *apiv1.Node, nodeGroup cloudprovider.NodeGroup) ([]customresources.CustomResourceTarget, errors.AutoscalerError) {
	if nodeGroup != nil && nodeGroup.Id() == p.failFor {
		return nil, p.err
	}
	return nil, nil
}

func (p *failingCustomResourcesProcessor) CleanUp() {}
