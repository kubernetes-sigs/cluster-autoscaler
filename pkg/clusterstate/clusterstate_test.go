/*
Copyright 2016 The Kubernetes Authors.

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

package clusterstate

import (
	"context"
	"fmt"
	"testing"
	"time"

	apiv1 "k8s.io/api/core/v1"
	v1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/scaleupfailures"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	"k8s.io/client-go/kubernetes/fake"
	kube_record "k8s.io/client-go/tools/record"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/backoff"
)

// GetCloudProviderDeletedNodeNames returns a list of the names of nodes removed
// from cloud provider but registered in Kubernetes.
func GetCloudProviderDeletedNodeNames(csr *ClusterStateRegistry) []string {
	csr.Lock()
	defer csr.Unlock()

	result := make([]string, 0, len(csr.deletedNodes))
	for nodeName := range csr.deletedNodes {
		result = append(result, nodeName)
	}
	return result
}

type emptyTemplateNodeInfoRegistry struct{}

func (d *emptyTemplateNodeInfoRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	return nil, false
}

type mockTemplateNodeInfoRegistry struct {
	nodeInfos map[string]*framework.NodeInfo
}

func newMockTemplateNodeInfoRegistry(nodeInfos map[string]*framework.NodeInfo) *mockTemplateNodeInfoRegistry {
	return &mockTemplateNodeInfoRegistry{
		nodeInfos: nodeInfos,
	}
}

func (m *mockTemplateNodeInfoRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	nodeInfo, found := m.nodeInfos[id]
	return nodeInfo, found
}

func TestOKWithScaleUp(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNodeGroup("ng2", 1, 10, 1)

	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: time.Minute}),
		&emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 4, time.Now())
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())

	status := clusterstate.GetStatus(context.Background(), now)
	assert.Equal(t, api.ClusterAutoscalerInProgress, status.ClusterWide.ScaleUp.Status)
	assert.Equal(t, 2, len(status.NodeGroups))
	ng1Checked := false
	ng2Checked := true
	for _, nodeGroupStatus := range status.NodeGroups {
		if nodeGroupStatus.Name == "ng1" {
			assert.Equal(t, api.ClusterAutoscalerInProgress, nodeGroupStatus.ScaleUp.Status)
			ng1Checked = true
		}
		if nodeGroupStatus.Name == "ng2" {
			assert.Equal(t, api.ClusterAutoscalerNoActivity, nodeGroupStatus.ScaleUp.Status)
			ng2Checked = true
		}
	}
	assert.True(t, ng1Checked)
	assert.True(t, ng2Checked)
}

func TestEmptyOK(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 0)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()

	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: time.Minute}),
		&emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now.Add(-5*time.Second))
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
	assert.False(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))

	provider.AddNodeGroup("ng1", 0, 10, 3)
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 3, now.Add(-3*time.Second))
	//	clusterstate.scaleUpRequests["ng1"].Time = now.Add(-3 * time.Second)
	//	clusterstate.scaleUpRequests["ng1"].ExpectedAddTime = now.Add(1 * time.Minute)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)

	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.True(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
	assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
}

func TestHasNodeGroupStartedScaleUp(t *testing.T) {
	tests := map[string]struct {
		initialSize int
		delta       int
	}{
		"Target size reverts back to zero": {
			initialSize: 0,
			delta:       3,
		},
	}
	for tn, tc := range tests {
		t.Run(tn, func(t *testing.T) {
			now := time.Now()
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 5, tc.initialSize)
			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: time.Minute}),
				&emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
					MaxTotalUnreadyPercentage: 10,
					OkTotalUnreadyCount:       1,
				}))
			err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now.Add(-5*time.Second))
			assert.NoError(t, err)
			assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
			assert.False(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))

			provider.AddNodeGroup("ng1", 0, 5, tc.initialSize+tc.delta)
			clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), tc.delta, now.Add(-3*time.Second))
			err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
			assert.NoError(t, err)
			assert.True(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
			assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))

			provider.AddNodeGroup("ng1", 0, 5, tc.initialSize)
			clusterstate.Recalculate(context.Background())
			assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
			assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
		})
	}
}

// TestRecalculateStateAfterNodeGroupSizeChanged checks that Recalculate updates state correctly after
// some node group size changed. We verify that acceptable ranges are updated accordingly
// and that the UpcomingNodes reflect the node group size change (important for recalculating state after
// deleting scale-up nodes that failed to create).
func TestRecalculateStateAfterNodeGroupSizeChanged(t *testing.T) {
	ngName := "ng1"
	testCases := []struct {
		name                string
		acceptableRange     AcceptableRange
		readiness           Readiness
		newTarget           int
		scaleUpRequest      *ScaleUpRequest
		wantAcceptableRange AcceptableRange
		wantUpcoming        int
	}{
		{
			name:                "failed scale up by 3 nodes",
			acceptableRange:     AcceptableRange{MinNodes: 1, CurrentTarget: 4, MaxNodes: 4},
			readiness:           Readiness{Ready: make([]string, 1)},
			newTarget:           1,
			wantAcceptableRange: AcceptableRange{MinNodes: 1, CurrentTarget: 1, MaxNodes: 1},
			wantUpcoming:        0,
		}, {
			name:                "partially failed scale up",
			acceptableRange:     AcceptableRange{MinNodes: 5, CurrentTarget: 7, MaxNodes: 8},
			readiness:           Readiness{Ready: make([]string, 5)},
			newTarget:           6,
			wantAcceptableRange: AcceptableRange{MinNodes: 5, CurrentTarget: 6, MaxNodes: 6},
			scaleUpRequest:      &ScaleUpRequest{Increase: 1},
			wantUpcoming:        1,
		}, {
			name:                "scale up ongoing, no change",
			acceptableRange:     AcceptableRange{MinNodes: 1, CurrentTarget: 4, MaxNodes: 4},
			readiness:           Readiness{Ready: make([]string, 1)},
			newTarget:           4,
			wantAcceptableRange: AcceptableRange{MinNodes: 1, CurrentTarget: 4, MaxNodes: 4},
			scaleUpRequest:      &ScaleUpRequest{Increase: 3},
			wantUpcoming:        3,
		}, {
			name:                "no scale up, no change",
			acceptableRange:     AcceptableRange{MinNodes: 4, CurrentTarget: 4, MaxNodes: 4},
			readiness:           Readiness{Ready: make([]string, 4)},
			newTarget:           4,
			wantAcceptableRange: AcceptableRange{MinNodes: 4, CurrentTarget: 4, MaxNodes: 4},
			wantUpcoming:        0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup(ngName, 0, 1000, tc.newTarget)

			fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			clusterState := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{}), &emptyTemplateNodeInfoRegistry{})
			clusterState.acceptableRanges = map[string]AcceptableRange{ngName: tc.acceptableRange}
			clusterState.perNodeGroupReadiness = map[string]Readiness{ngName: tc.readiness}
			if tc.scaleUpRequest != nil {
				clusterState.scaleUpRequests = map[string]*ScaleUpRequest{ngName: tc.scaleUpRequest}
			}

			clusterState.Recalculate(context.Background())
			assert.Equal(t, tc.wantAcceptableRange, clusterState.acceptableRanges[ngName])
			upcomingCounts, _ := clusterState.GetUpcomingNodes(context.Background())
			if upcoming, found := upcomingCounts[ngName]; found {
				assert.Equal(t, tc.wantUpcoming, upcoming, "Unexpected upcoming nodes count, want: %d got: %d", tc.wantUpcoming, upcomingCounts[ngName])
			}
		})
	}
}

func TestOKOneUnreadyNode(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()

	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))

	status := clusterstate.GetStatus(context.Background(), now)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.ClusterWide.Health.Status)
	assert.Equal(t, api.ClusterAutoscalerNoActivity, status.ClusterWide.ScaleUp.Status)

	assert.Equal(t, 2, len(status.NodeGroups))
	ng1Checked := false
	for _, nodeGroupStatus := range status.NodeGroups {
		if nodeGroupStatus.Name == "ng1" {
			assert.Equal(t, api.ClusterAutoscalerHealthy, nodeGroupStatus.Health.Status)
			ng1Checked = true
		}
	}
	assert.True(t, ng1Checked)
}

func TestNodeWithoutNodeGroupDontCrash(t *testing.T) {
	now := time.Now()

	noNgNode := BuildTestNode("no_ng", 1000, 1000)
	SetNodeReadyState(noNgNode, true, now.Add(-time.Minute))
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNode("no_ng", noNgNode)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{noNgNode}, now)
	assert.NoError(t, err)
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	clusterstate.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{{Node: noNgNode}}, now)
}

func TestOKOneUnreadyNodeWithScaleDownCandidate(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	clusterstate.UpdateScaleDownCandidates(context.Background(), []*scaledown.UnneededNode{{Node: ng1_1}}, now)

	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))

	status := clusterstate.GetStatus(context.Background(), now)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.ClusterWide.Health.Status)
	assert.Equal(t, api.ClusterAutoscalerNoActivity, status.ClusterWide.ScaleUp.Status)
	assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, status.ClusterWide.ScaleDown.Status)

	assert.Equal(t, 2, len(status.NodeGroups))
	ng1Checked := false
	ng2Checked := false
	for _, nodeGroupStatus := range status.NodeGroups {
		if nodeGroupStatus.Name == "ng1" {
			assert.Equal(t, api.ClusterAutoscalerHealthy, nodeGroupStatus.Health.Status)
			assert.Equal(t, api.ClusterAutoscalerCandidatesPresent, nodeGroupStatus.ScaleDown.Status)
			ng1Checked = true
		}
		if nodeGroupStatus.Name == "ng2" {
			assert.Equal(t, api.ClusterAutoscalerHealthy, nodeGroupStatus.Health.Status)
			assert.Equal(t, api.ClusterAutoscalerNoCandidates, nodeGroupStatus.ScaleDown.Status)
			ng2Checked = true
		}
	}
	assert.True(t, ng1Checked)
	assert.True(t, ng2Checked)
}

func TestMissingNodes(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNodeGroup("ng2", 1, 10, 1)

	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	assert.False(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))

	status := clusterstate.GetStatus(context.Background(), now)
	assert.Equal(t, api.ClusterAutoscalerHealthy, status.ClusterWide.Health.Status)
	assert.Equal(t, 2, len(status.NodeGroups))
	ng1Checked := false
	for _, nodeGroupStatus := range status.NodeGroups {
		if nodeGroupStatus.Name == "ng1" {
			assert.Equal(t, api.ClusterAutoscalerUnhealthy, nodeGroupStatus.Health.Status)
			ng1Checked = true
		}
	}
	assert.True(t, ng1Checked)
}

func TestTooManyUnready(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, false, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 35 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.False(t, clusterstate.IsClusterHealthy())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
}

func TestIsClusterHealthyUnreadyNodesScope(t *testing.T) {
	now := time.Now()

	testCases := []struct {
		name               string
		unreadyNodesScope  string
		ngNodesReady       bool
		externalNodes      int
		externalNodesReady bool
		wantHealthy        bool
	}{
		{
			name:          "unset scope counts unready nodes outside node groups",
			ngNodesReady:  true,
			externalNodes: 3,
			wantHealthy:   false,
		},
		{
			name:              "cluster scope counts unready nodes outside node groups",
			unreadyNodesScope: config.UnreadyNodesScopeCluster,
			ngNodesReady:      true,
			externalNodes:     3,
			wantHealthy:       false,
		},
		{
			name:              "autoscaled scope ignores unready nodes outside node groups",
			unreadyNodesScope: config.UnreadyNodesScopeAutoscaled,
			ngNodesReady:      true,
			externalNodes:     3,
			wantHealthy:       true,
		},
		{
			name:               "cluster scope dilutes unready autoscaled nodes with ready nodes outside node groups",
			unreadyNodesScope:  config.UnreadyNodesScopeCluster,
			externalNodes:      30,
			externalNodesReady: true,
			wantHealthy:        true,
		},
		{
			name:               "autoscaled scope counts unready autoscaled nodes against autoscaled nodes only",
			unreadyNodesScope:  config.UnreadyNodesScopeAutoscaled,
			externalNodes:      30,
			externalNodesReady: true,
			wantHealthy:        false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 1, 10, 2)
			var nodes []*apiv1.Node
			for i := 0; i < 2; i++ {
				node := BuildTestNode(fmt.Sprintf("ng1-%d", i), 1000, 1000)
				SetNodeReadyState(node, tc.ngNodesReady, now.Add(-time.Minute))
				provider.AddNode("ng1", node)
				nodes = append(nodes, node)
			}
			for i := 0; i < tc.externalNodes; i++ {
				node := BuildTestNode(fmt.Sprintf("external-%d", i), 1000, 1000)
				SetNodeReadyState(node, tc.externalNodesReady, now.Add(-time.Minute))
				// "no-ng" is not a registered node group, so the node belongs to none.
				provider.AddNode("no-ng", node)
				nodes = append(nodes, node)
			}

			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
				MaxTotalUnreadyPercentage: 10,
				OkTotalUnreadyCount:       1,
				UnreadyNodesScope:         tc.unreadyNodesScope,
			}))
			assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now))
			assert.Equal(t, tc.wantHealthy, clusterstate.IsClusterHealthy())
		})
	}
}

func TestIsClusterHealthyNodeGroupLookupFailures(t *testing.T) {
	now := time.Now()
	testCases := []struct {
		name                      string
		unreadyNodesScope         string
		managedNodesReady         []bool
		failedLookupNodesReady    []bool
		externalReadyNodes        int
		externalUnreadyNodes      int
		maxTotalUnreadyPercentage float64
		prepareFailedLookupNode   func(*apiv1.Node)
		wantHealthy               bool
	}{
		{
			name:                   "autoscaled scope counts unready nodes when all lookups fail",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			failedLookupNodesReady: []bool{false, false},
		},
		{
			name:                   "autoscaled scope counts failed lookups alongside a known node group",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			managedNodesReady:      []bool{true},
			failedLookupNodesReady: []bool{false, false},
			externalReadyNodes:     30,
		},
		{
			name:                   "autoscaled scope excludes ready external nodes when every managed lookup fails",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			failedLookupNodesReady: []bool{false, false},
			externalReadyNodes:     30,
		},
		{
			name:                      "autoscaled scope includes ready failed lookups in the denominator",
			unreadyNodesScope:         config.UnreadyNodesScopeAutoscaled,
			managedNodesReady:         []bool{false, false},
			failedLookupNodesReady:    []bool{true, true, true},
			maxTotalUnreadyPercentage: 50,
			wantHealthy:               true,
		},
		{
			name:                 "autoscaled scope remains healthy with only known external nodes",
			unreadyNodesScope:    config.UnreadyNodesScopeAutoscaled,
			externalUnreadyNodes: 2,
			wantHealthy:          true,
		},
		{
			name:                   "cluster scope still counts unready failed lookups",
			unreadyNodesScope:      config.UnreadyNodesScopeCluster,
			failedLookupNodesReady: []bool{false, false},
		},
		{
			name:                   "unset scope still counts unready failed lookups",
			failedLookupNodesReady: []bool{false, false},
		},
		{
			name:                   "autoscaled scope preserves the startup grace period after lookup failures",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			failedLookupNodesReady: []bool{false, false},
			prepareFailedLookupNode: func(node *apiv1.Node) {
				node.CreationTimestamp = metav1.NewTime(now)
			},
			wantHealthy: true,
		},
		{
			name:                   "autoscaled scope excludes deleted nodes from unready failed lookups",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			failedLookupNodesReady: []bool{false, false},
			prepareFailedLookupNode: func(node *apiv1.Node) {
				node.Spec.Taints = []apiv1.Taint{{Key: taints.ToBeDeletedTaint, Effect: apiv1.TaintEffectNoSchedule}}
			},
			wantHealthy: true,
		},
		{
			name:                   "autoscaled scope excludes suspended nodes from unready failed lookups",
			unreadyNodesScope:      config.UnreadyNodesScopeAutoscaled,
			failedLookupNodesReady: []bool{false, false},
			prepareFailedLookupNode: func(node *apiv1.Node) {
				node.Status.Conditions = append(node.Status.Conditions, apiv1.NodeCondition{
					Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionTrue,
				})
			},
			wantHealthy: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var failedLookupNames []string
			for i := range tc.failedLookupNodesReady {
				failedLookupNames = append(failedLookupNames, fmt.Sprintf("failed-%d", i))
			}
			provider := testprovider.NewTestCloudProviderBuilder().WithNodeProcessingError(failedLookupNames).Build()
			provider.AddNodeGroup("ng1", 0, 10, len(tc.managedNodesReady)+len(tc.failedLookupNodesReady))
			var nodes []*apiv1.Node
			addNode := func(name string, ready bool, nodeGroup string) *apiv1.Node {
				node := BuildTestNode(name, 1000, 1000)
				SetNodeReadyState(node, ready, now.Add(-time.Minute))
				node.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
				provider.AddNode(nodeGroup, node)
				nodes = append(nodes, node)
				return node
			}
			for i, ready := range tc.managedNodesReady {
				addNode(fmt.Sprintf("managed-%d", i), ready, "ng1")
			}
			for i, ready := range tc.failedLookupNodesReady {
				node := addNode(failedLookupNames[i], ready, "ng1")
				if tc.prepareFailedLookupNode != nil {
					tc.prepareFailedLookupNode(node)
				}
			}
			for i := 0; i < tc.externalReadyNodes+tc.externalUnreadyNodes; i++ {
				addNode(fmt.Sprintf("external-%d", i), i < tc.externalReadyNodes, "no-ng")
			}
			maxTotalUnreadyPercentage := tc.maxTotalUnreadyPercentage
			if maxTotalUnreadyPercentage == 0 {
				maxTotalUnreadyPercentage = 10
			}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, WithConfig(ClusterStateRegistryConfig{
				MaxTotalUnreadyPercentage: maxTotalUnreadyPercentage,
				OkTotalUnreadyCount:       1,
				UnreadyNodesScope:         tc.unreadyNodesScope,
			}))
			assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now))
			assert.Equal(t, tc.wantHealthy, clusterstate.IsClusterHealthy())
		})
	}
}

func TestIsClusterHealthyNodeGroupLookupFailureRecovery(t *testing.T) {
	now := time.Now()
	nodes := []*apiv1.Node{BuildTestNode("node-0", 1000, 1000), BuildTestNode("node-1", 1000, 1000)}
	for _, node := range nodes {
		SetNodeReadyState(node, false, now.Add(-time.Minute))
		node.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	}
	provider := testprovider.NewTestCloudProviderBuilder().WithNodeProcessingError([]string{"node-0", "node-1"}).Build()
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
		UnreadyNodesScope:         config.UnreadyNodesScopeAutoscaled,
	}))
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now))
	assert.False(t, clusterstate.IsClusterHealthy())

	// Readiness must refresh even while node group lookup failures persist.
	for _, node := range nodes {
		SetNodeReadyState(node, true, now)
		RemoveNodeNotReadyTaint(node)
	}
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now.Add(time.Minute)))
	assert.True(t, clusterstate.IsClusterHealthy())

	// A successful lookup returning no node group must remove the nodes from the scoped check.
	recoveredProvider := testprovider.NewTestCloudProviderBuilder().Build()
	for _, node := range nodes {
		SetNodeReadyState(node, false, now)
		recoveredProvider.AddNode("no-ng", node)
	}
	clusterstate.cloudProvider = recoveredProvider
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now.Add(2*time.Minute)))
	assert.Len(t, clusterstate.GetClusterReadiness().Unready, len(nodes))
	assert.True(t, clusterstate.IsClusterHealthy())
}

func TestIsClusterHealthyNodeGroupLookupFailureNodeRemoval(t *testing.T) {
	now := time.Now()
	provider := testprovider.NewTestCloudProviderBuilder().WithNodeProcessingError([]string{"failed-0", "failed-1", "failed-2"}).Build()
	provider.AddNodeGroup("ng1", 0, 10, 5)
	var nodes []*apiv1.Node
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("managed-%d", i)
		if i >= 2 {
			name = fmt.Sprintf("failed-%d", i-2)
		}
		node := BuildTestNode(name, 1000, 1000)
		SetNodeReadyState(node, i >= 2, now.Add(-time.Minute))
		node.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
		provider.AddNode("ng1", node)
		nodes = append(nodes, node)
	}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 50,
		OkTotalUnreadyCount:       1,
		UnreadyNodesScope:         config.UnreadyNodesScopeAutoscaled,
	}))
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes, now))
	assert.True(t, clusterstate.IsClusterHealthy())

	// Removed ready nodes must leave the denominator even while their cloud instances remain.
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), nodes[:2], now.Add(time.Minute)))
	assert.Len(t, clusterstate.GetUnregisteredNodes(), 3)
	assert.False(t, clusterstate.IsClusterHealthy())
}

type transientNodeGroupLookupErrorProvider struct {
	cloudprovider.CloudProvider
	nodeName string
	calls    int
}

func (p *transientNodeGroupLookupErrorProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	if node.Name == p.nodeName {
		p.calls++
		if p.calls == 2 {
			return nil, fmt.Errorf("transient node group lookup failure")
		}
	}
	return p.CloudProvider.NodeGroupForNode(ctx, node)
}

func TestReadinessConsistentAcrossScopesWithTransientLookupFailure(t *testing.T) {
	now := time.Now()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroupWithCustomOptions("long-startup", 0, 10, 1, &config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: time.Hour})
	provider.AddNodeGroupWithCustomOptions("short-startup", 0, 10, 2, &config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: 35 * time.Minute})
	var nodes []*apiv1.Node
	for _, name := range []string{"ready", "unready-0", "unready-1"} {
		node := BuildTestNode(name, 1000, 1000)
		SetNodeReadyState(node, name == "ready", now.Add(-time.Minute))
		node.CreationTimestamp = metav1.NewTime(now.Add(-40 * time.Minute))
		group := "short-startup"
		if name == "ready" {
			group = "long-startup"
		}
		provider.AddNode(group, node)
		nodes = append(nodes, node)
	}
	// If group and total readiness resolve ownership separately, a transient error
	// can make the same node inherit the preceding group's longer startup timeout.
	clusterstate := &ClusterStateRegistry{
		cloudProvider:            &transientNodeGroupLookupErrorProvider{CloudProvider: provider, nodeName: "unready-0"},
		nodes:                    nodes,
		nodeGroupConfigProcessor: nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: MaxNodeStartupTime}),
		config: ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		},
	}
	clusterstate.updateReadinessStats(context.Background(), now)
	assert.ElementsMatch(t, []string{"unready-0", "unready-1"}, clusterstate.totalReadiness.Unready)
	assert.ElementsMatch(t, clusterstate.totalReadiness.Unready, clusterstate.perNodeGroupReadiness["short-startup"].Unready)
	assert.False(t, clusterstate.IsClusterHealthy())
	clusterstate.config.UnreadyNodesScope = config.UnreadyNodesScopeAutoscaled
	assert.False(t, clusterstate.IsClusterHealthy())
}

func TestNodeStartupGraceConfigurationAndNodeOrder(t *testing.T) {
	now := time.Now()
	configuredStartup, zeroStartup := 30*time.Minute, time.Duration(0)
	shortStartup, longStartup := 10*time.Minute, time.Hour
	for _, tc := range []struct {
		name              string
		configuredStartup *time.Duration
		knownGroupStartup time.Duration
		groupStartup      *time.Duration
		external          bool
		lookupError       bool
		optionsError      bool
		nodeAge           time.Duration
		wantNotStarted    bool
	}{
		{
			name: "unset fallback expires after 15 minutes", lookupError: true,
			nodeAge: 20 * time.Minute,
		},
		{
			name: "unset fallback preserves 15 minute grace", lookupError: true,
			knownGroupStartup: time.Minute, nodeAge: 10 * time.Minute, wantNotStarted: true,
		},
		{
			name: "external node uses configured grace", configuredStartup: &configuredStartup, external: true,
			nodeAge: 20 * time.Minute, wantNotStarted: true,
		},
		{
			name: "lookup failure uses configured grace", configuredStartup: &configuredStartup, lookupError: true,
			nodeAge: 20 * time.Minute, wantNotStarted: true,
		},
		{
			name: "options failure uses configured grace", configuredStartup: &configuredStartup, optionsError: true,
			nodeAge: 20 * time.Minute, wantNotStarted: true,
		},
		{
			name: "external node configured grace expires", configuredStartup: &configuredStartup, external: true,
			nodeAge: 35 * time.Minute,
		},
		{
			name: "lookup failure configured grace expires", configuredStartup: &configuredStartup, lookupError: true,
			nodeAge: 35 * time.Minute,
		},
		{
			name: "options failure configured grace expires", configuredStartup: &configuredStartup, optionsError: true,
			nodeAge: 35 * time.Minute,
		},
		{
			name: "external node respects explicit zero grace", configuredStartup: &zeroStartup, external: true,
			nodeAge: time.Minute,
		},
		{
			name: "lookup failure respects explicit zero grace", configuredStartup: &zeroStartup, lookupError: true,
			nodeAge: time.Minute,
		},
		{
			name: "options failure respects explicit zero grace", configuredStartup: &zeroStartup, optionsError: true,
			nodeAge: time.Minute,
		},
		{
			name: "shorter group override is preserved", configuredStartup: &configuredStartup, groupStartup: &shortStartup,
			nodeAge: 20 * time.Minute,
		},
		{
			name: "longer group override is preserved", configuredStartup: &configuredStartup, groupStartup: &longStartup,
			nodeAge: 40 * time.Minute, wantNotStarted: true,
		},
	} {
		for _, knownNodeFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/knownNodeFirst=%t", tc.name, knownNodeFirst), func(t *testing.T) {
				nodeNames := []string{"unready-0", "unready-1"}
				builder := testprovider.NewTestCloudProviderBuilder()
				if tc.lookupError {
					builder = builder.WithNodeProcessingError(nodeNames)
				}
				provider := builder.Build()
				knownGroupStartup := tc.knownGroupStartup
				if knownGroupStartup == 0 {
					knownGroupStartup = time.Hour
				}
				provider.AddNodeGroupWithCustomOptions("known", 0, 10, 1, &config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: knownGroupStartup})
				known := BuildTestNode("known", 1000, 1000)
				SetNodeReadyState(known, true, now.Add(-time.Minute))
				provider.AddNode("known", known)
				if tc.optionsError {
					group := &mockprovider.NodeGroup{}
					group.On("Id").Return("target")
					group.On("GetOptions", mock.Anything).Return(nil, fmt.Errorf("node group options unavailable"))
					provider.InsertNodeGroup(group)
					defer group.AssertExpectations(t)
				} else if !tc.external {
					var options *config.NodeGroupAutoscalingOptions
					if tc.groupStartup != nil {
						options = &config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: *tc.groupStartup}
					}
					provider.AddNodeGroupWithCustomOptions("target", 0, 10, len(nodeNames), options)
				}
				var nodes []*apiv1.Node
				for _, name := range nodeNames {
					node := BuildTestNode(name, 1000, 1000)
					SetNodeReadyState(node, false, now.Add(-time.Minute))
					node.CreationTimestamp = metav1.NewTime(now.Add(-tc.nodeAge))
					provider.AddNode("target", node)
					nodes = append(nodes, node)
				}
				if knownNodeFirst {
					nodes = append([]*apiv1.Node{known}, nodes...)
				} else {
					nodes = append(nodes, known)
				}
				clusterstate := &ClusterStateRegistry{
					cloudProvider:            provider,
					nodes:                    nodes,
					nodeGroupConfigProcessor: nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeStartupTime: MaxNodeStartupTime}),
					config: ClusterStateRegistryConfig{
						MaxTotalUnreadyPercentage: 10,
						OkTotalUnreadyCount:       1,
						MaxNodeStartupTime:        tc.configuredStartup,
					},
				}
				clusterstate.updateReadinessStats(context.Background(), now)
				if tc.wantNotStarted {
					assert.ElementsMatch(t, nodeNames, clusterstate.totalReadiness.NotStarted)
					assert.Empty(t, clusterstate.totalReadiness.Unready)
				} else {
					assert.ElementsMatch(t, nodeNames, clusterstate.totalReadiness.Unready)
					assert.Empty(t, clusterstate.totalReadiness.NotStarted)
				}
				assert.Equal(t, tc.wantNotStarted, clusterstate.IsClusterHealthy())
				clusterstate.config.UnreadyNodesScope = config.UnreadyNodesScopeAutoscaled
				assert.Equal(t, tc.wantNotStarted || tc.external, clusterstate.IsClusterHealthy())
			})
		}
	}
}

func TestUnreadyLongAfterCreation(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))
	ng2_1.CreationTimestamp = metav1.Time{Time: now.Add(-30 * time.Minute)}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "some-map")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Unready))
	assert.Equal(t, 0, len(clusterstate.GetClusterReadiness().NotStarted))
	upcoming, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 0, upcoming["ng1"])
	assert.Empty(t, upcomingRegistered["ng1"])
}

func TestUnreadyAfterCreationWithIncreasedStartupTime(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))
	ng2_1.CreationTimestamp = metav1.Time{Time: now.Add(-30 * time.Minute)}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "some-map")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 35 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(clusterstate.GetClusterReadiness().Unready))
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().NotStarted))
	upcoming, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 0, upcoming["ng1"])
	assert.Empty(t, upcomingRegistered["ng1"])
}

func TestNotStarted(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-4*time.Minute))
	SetNodeNotReadyTaint(ng2_1)
	ng2_1.CreationTimestamp = metav1.Time{Time: now.Add(-10 * time.Minute)}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "some-map")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 35 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().NotStarted))
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Ready))

	// node ng2_1 moves condition to ready
	SetNodeReadyState(ng2_1, true, now.Add(-4*time.Minute))
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().NotStarted))
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Ready))

	// node ng2_1 no longer has the taint
	RemoveNodeNotReadyTaint(ng2_1)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1}, now)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(clusterstate.GetClusterReadiness().NotStarted))
	assert.Equal(t, 2, len(clusterstate.GetClusterReadiness().Ready))
}

func TestExpiredScaleUp(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNode("ng1", ng1_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()

	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, withMetrics(mockMetrics, provider), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))

	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 4, now.Add(-3*time.Minute))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now)
	assert.NoError(t, err)

	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.Timeout, 4)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.False(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.Equal(t, clusterstate.GetScaleUpFailures(), map[string][]scaleupfailures.Record{
		"ng1": {
			{
				Time:      now,
				ErrorInfo: cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.Timeout), ErrorClass: cloudprovider.OtherErrorClass, ErrorMessage: fmt.Sprintf("Scale-up timed out for node group %v after %v", "ng1", now.Sub(now.Add(-3*time.Minute)))},
				Delta:     4,
			},
		},
	})
}

func TestLongUnregisteredScaleUpBacksOff(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Hour))
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	ng1 := provider.GetNodeGroup("ng1")
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)

	fakeClient := &fake.Clientset{}
	fakeRecorder := kube_record.NewFakeRecorder(10)
	fakeLogRecorder, err := utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, true, "my-cool-configmap")
	assert.Nil(t, err)
	registry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(ng1_1)})
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute})
	clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry)

	// ng1-2 never registers.
	clusterstate.RegisterScaleUp(context.Background(), ng1, 1, now)
	firstSeen := now.Add(time.Second)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, firstSeen)
	assert.NoError(t, err)
	assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
	assert.False(t, clusterstate.BackoffStatusForNodeGroup(context.Background(), ng1, firstSeen).IsBackedOff)

	// Both the request and the unregistered instance expire between loops.
	expired := firstSeen.Add(15*time.Minute + 100*time.Millisecond)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, expired)
	assert.NoError(t, err)
	backoffStatus := clusterstate.BackoffStatusForNodeGroup(context.Background(), ng1, expired)
	assert.True(t, backoffStatus.IsBackedOff)
	assert.Equal(t, string(metrics.Timeout), backoffStatus.ErrorInfo.ErrorCode)
	assert.False(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
	upcoming, _ := clusterstate.GetUpcomingNodes(context.Background())
	assert.NotContains(t, upcoming, "ng1")

	select {
	case event := <-fakeRecorder.Events:
		assert.Equal(t, "Warning ScaleUpTimedOut Nodes added to group ng1 failed to register within 15m1.1s", event)
	case <-time.After(1 * time.Second):
		t.Error("Expected a ScaleUpTimedOut event but none was recorded")
	}
}

func TestLongUnregisteredNodesKeepExtendedScaleUpInProgress(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Hour))
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	ng1_3 := BuildTestNode("ng1-3", 1000, 1000)
	SetNodeReadyState(ng1_3, true, now.Add(6*time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	ng1 := provider.GetNodeGroup("ng1")
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	registry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(ng1_1)})
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute})
	clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry)

	// ng1-2 never registers.
	clusterstate.RegisterScaleUp(context.Background(), ng1, 1, now)
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now.Add(time.Second))
	assert.NoError(t, err)

	// A second scale-up moves the deadline past the point where ng1-2 becomes long-unregistered.
	ng1.(*testprovider.TestNodeGroup).SetTargetSize(3)
	clusterstate.RegisterScaleUp(context.Background(), ng1, 1, now.Add(5*time.Minute))
	assert.Equal(t, now.Add(-15*time.Minute), clusterstate.scaleUpRequests["ng1"].IgnoreUnregisteredBefore)
	provider.AddNode("ng1", ng1_3)

	longUnregistered := now.Add(16 * time.Minute)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_3}, longUnregistered)
	assert.NoError(t, err)
	assert.Equal(t, []string{"ng1-2"}, clusterstate.GetClusterReadiness().LongUnregistered)
	assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
	assert.True(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))

	expired := now.Add(20*time.Minute + time.Second)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_3}, expired)
	assert.NoError(t, err)
	assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
	assert.True(t, clusterstate.BackoffStatusForNodeGroup(context.Background(), ng1, expired).IsBackedOff)
}

func TestLongUnregisteredNodeAboveTargetDoesNotKeepScaleUpOpen(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Hour))
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(ng1_2, true, now.Add(-time.Hour))
	ng1_3 := BuildTestNode("ng1-3", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	ng1 := provider.GetNodeGroup("ng1")
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)
	provider.AddNode("ng1", ng1_3)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	registry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(ng1_1)})
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute})
	clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry)

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2}, now)
	assert.NoError(t, err)
	clusterstate.RegisterScaleUp(context.Background(), ng1, 1, now.Add(time.Minute))
	clusterstate.updateReadinessStats(context.Background(), now.Add(16*time.Minute))
	assert.Equal(t, []string{"ng1-3"}, clusterstate.GetClusterReadiness().LongUnregistered)
	assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))

	upcoming, ok := clusterstate.getUpcomingNodesInNodeGroup(context.Background(), "ng1")
	assert.True(t, ok)
	assert.Equal(t, -1, upcoming)
	ignoreUnregisteredBefore := clusterstate.scaleUpRequests["ng1"].IgnoreUnregisteredBefore
	assert.False(t, clusterstate.unregisteredNodes["ng1-3"].UnregisteredSince.Before(ignoreUnregisteredBefore))
	assert.False(t, clusterstate.areThereUpcomingNodesInNodeGroup(context.Background(), "ng1", ignoreUnregisteredBefore))
	assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))
}

func TestOlderLongUnregisteredNodeDoesNotBlockScaleUp(t *testing.T) {
	now := time.Now()

	// ng1-1 never registered and is kept because the node group is at its minimum size.
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(ng1_2, true, now.Add(time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	ng1 := provider.GetNodeGroup("ng1")
	provider.AddNode("ng1", ng1_1)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	registry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(ng1_2)})
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute})
	clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry)

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now.Add(-time.Hour))
	assert.NoError(t, err)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)
	assert.Equal(t, []string{"ng1-1"}, clusterstate.GetClusterReadiness().LongUnregistered)

	// A later scale-up adds ng1-2, which registers.
	ng1.(*testprovider.TestNodeGroup).SetTargetSize(2)
	clusterstate.RegisterScaleUp(context.Background(), ng1, 1, now)
	provider.AddNode("ng1", ng1_2)

	registered := now.Add(2 * time.Minute)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_2}, registered)
	assert.NoError(t, err)
	assert.False(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
	assert.False(t, clusterstate.IsNodeGroupScalingUp(context.Background(), "ng1"))

	afterDeadline := now.Add(16 * time.Minute)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_2}, afterDeadline)
	assert.NoError(t, err)
	assert.False(t, clusterstate.BackoffStatusForNodeGroup(context.Background(), ng1, afterDeadline).IsBackedOff)
}

// TestScaleUpKeptWhileTargetSizeIsUnknown verifies that a failure to get the target size of a node group doesn't
// make its scale-up look finished.
func TestScaleUpKeptWhileTargetSizeIsUnknown(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("healthy", 1, 10, 1)
	healthyNode := BuildTestNode("healthy-1", 1000, 1000)
	SetNodeReadyState(healthyNode, true, now.Add(-time.Hour))
	provider.AddNode("healthy", healthyNode)
	broken := &mockprovider.NodeGroup{}
	broken.On("Id").Return("broken")
	broken.On("TargetSize", mock.Anything).Return(0, fmt.Errorf("rate limit exceeded"))
	broken.On("Nodes", mock.Anything).Return([]cloudprovider.Instance{}, nil)
	broken.On("Autoprovisioned").Return(false)
	broken.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}, nil)
	provider.InsertNodeGroup(broken)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder)

	clusterstate.RegisterScaleUp(ctx, broken, 1, now)
	assert.NoError(t, clusterstate.UpdateNodes(ctx, []*apiv1.Node{healthyNode}, now.Add(10*time.Second)))
	assert.True(t, clusterstate.HasNodeGroupStartedScaleUp("broken"))
	assert.True(t, clusterstate.IsNodeGroupScalingUp(ctx, "broken"))
	assert.False(t, clusterstate.IsNodeGroupHealthy(ctx, "broken"))
}

func TestRegisterRemovedUnregisteredNodes(t *testing.T) {
	timeoutErr := cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OtherErrorClass, ErrorCode: string(metrics.Timeout), ErrorMessage: "scale-up timed out"}
	stockoutErr := cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass, ErrorCode: "STOCKOUT", ErrorMessage: "zone is out of resources"}
	testCases := []struct {
		name                string
		scaleUpRequestDelta int
		// previousFailure is the failed scale-up registered before the nodes are removed, if any.
		previousFailure *cloudprovider.InstanceErrorInfo
		removed         int

		wantScaleUpRequestDelta int
		wantFailureRecorded     bool
	}{
		{
			name:                    "removing nodes added by a scale-up backs off the node group and closes the scale-up request",
			scaleUpRequestDelta:     2,
			removed:                 2,
			wantScaleUpRequestDelta: 0,
			wantFailureRecorded:     true,
		},
		{
			name:                    "removing some of the nodes added by a scale-up backs off the node group and shrinks the scale-up request",
			scaleUpRequestDelta:     3,
			removed:                 1,
			wantScaleUpRequestDelta: 2,
			wantFailureRecorded:     true,
		},
		{
			name:                "removing nodes without scale-up request backs off the node group",
			removed:             1,
			wantFailureRecorded: true,
		},
		{
			name:                "removing nodes of a node group backed off after a scale-up timeout doesn't back it off again",
			previousFailure:     &timeoutErr,
			removed:             1,
			wantFailureRecorded: false,
		},
		{
			name:                "removing nodes of a node group backed off for other reasons backs it off after a timeout",
			previousFailure:     &stockoutErr,
			removed:             1,
			wantFailureRecorded: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now()

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 10, 3)
			ng1 := provider.GetNodeGroup("ng1")

			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			registry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{"ng1": framework.NewTestNodeInfo(BuildTestNode("ng1-template", 1000, 1000))})
			nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute})
			scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
			clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry, withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))

			if tc.scaleUpRequestDelta > 0 {
				clusterstate.RegisterScaleUp(ctx, ng1, tc.scaleUpRequestDelta, now.Add(-16*time.Minute))
			}
			if tc.previousFailure != nil {
				clusterstate.RegisterFailedScaleUp(ctx, ng1, 1, *tc.previousFailure, now.Add(-time.Second))
			}

			clusterstate.RegisterRemovedUnregisteredNodes(ctx, ng1, tc.removed, now)

			if tc.wantScaleUpRequestDelta > 0 {
				assert.Equal(t, tc.wantScaleUpRequestDelta, clusterstate.scaleUpRequests["ng1"].Increase)
			} else {
				assert.False(t, clusterstate.HasNodeGroupStartedScaleUp("ng1"))
			}
			backoffStatus := clusterstate.BackoffStatusForNodeGroup(ctx, ng1, now)
			assert.True(t, backoffStatus.IsBackedOff)
			if tc.wantFailureRecorded {
				assert.Equal(t, string(metrics.Timeout), backoffStatus.ErrorInfo.ErrorCode)
				if assert.Len(t, clusterstate.GetScaleUpFailures()["ng1"], 1) {
					failure := clusterstate.GetScaleUpFailures()["ng1"][0]
					assert.Equal(t, tc.removed, failure.Delta)
					assert.Equal(t, string(metrics.Timeout), failure.ErrorInfo.ErrorCode)
				}
			} else {
				assert.Empty(t, clusterstate.GetScaleUpFailures()["ng1"])
			}
		})
	}
}

func TestRegisterScaleDown(t *testing.T) {
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNode("ng1", ng1_1)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 35 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	now := time.Now()
	clusterstate.RegisterScaleDown(provider.GetNodeGroup("ng1"), "ng1-1", now.Add(time.Minute), now)
	assert.Equal(t, 1, len(clusterstate.scaleDownRequests))
	clusterstate.updateScaleRequests(context.Background(), now.Add(5*time.Minute))
	assert.Equal(t, 0, len(clusterstate.scaleDownRequests))
	assert.Empty(t, clusterstate.GetScaleUpFailures())
}

func TestNodeGroupScaleUpTime(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))

	// nil node group
	_, err := clusterstate.NodeGroupScaleUpTime(nil)
	assert.ErrorContains(t, err, "failed to find scaleUpRequest for node group: unexpected node group passed")

	// node group that's not being scaled up
	provider.AddNodeGroup("ng1", 1, 10, 1)
	ng := provider.GetNodeGroup("ng1")

	_, err = clusterstate.NodeGroupScaleUpTime(ng)
	assert.ErrorContains(t, err, "failed to find scaleUpRequest for node group")

	// node group currently being scaled up
	wantScaleUpTime := time.Now()
	clusterstate.RegisterScaleUp(context.Background(), ng, 1, wantScaleUpTime)

	gotScaleUpTime, err := clusterstate.NodeGroupScaleUpTime(ng)
	assert.NoError(t, err)
	assert.Equal(t, wantScaleUpTime, gotScaleUpTime)
}

func TestUpcomingNodes(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	now := time.Now()

	// 6 nodes are expected to come.
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	provider.AddNodeGroup("ng1", 1, 10, 7)
	provider.AddNode("ng1", ng1_1)

	// One node is expected to come. One node is unready for the long time
	// but this should not make any difference.
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, false, now.Add(-time.Minute))
	provider.AddNodeGroup("ng2", 1, 10, 2)
	provider.AddNode("ng2", ng2_1)

	// Two nodes are expected to come. One is just being started for the first time,
	// the other one is not there yet.
	ng3_1 := BuildTestNode("ng3-1", 1000, 1000)
	SetNodeReadyState(ng3_1, false, now.Add(-time.Minute))
	ng3_1.CreationTimestamp = metav1.Time{Time: now.Add(-time.Minute)}
	provider.AddNodeGroup("ng3", 1, 10, 2)
	provider.AddNode("ng3", ng3_1)

	// Nothing should be added here.
	ng4_1 := BuildTestNode("ng4-1", 1000, 1000)
	SetNodeReadyState(ng4_1, false, now.Add(-time.Minute))
	provider.AddNodeGroup("ng4", 1, 10, 1)
	provider.AddNode("ng4", ng4_1)

	// One node is already there, for a second nde deletion / draining was already started.
	ng5_1 := BuildTestNode("ng5-1", 1000, 1000)
	SetNodeReadyState(ng5_1, true, now.Add(-time.Minute))
	ng5_2 := BuildTestNode("ng5-2", 1000, 1000)
	SetNodeReadyState(ng5_2, true, now.Add(-time.Minute))
	ng5_2.Spec.Taints = []apiv1.Taint{
		{
			Key:    taints.ToBeDeletedTaint,
			Value:  fmt.Sprint(time.Now().Unix()),
			Effect: apiv1.TaintEffectNoSchedule,
		},
	}
	provider.AddNodeGroup("ng5", 1, 10, 2)
	provider.AddNode("ng5", ng5_1)
	provider.AddNode("ng5", ng5_2)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 6, now)
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng2"), 1, now)
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng3"), 2, now)

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1, ng3_1, ng4_1, ng5_1, ng5_2}, now)
	assert.NoError(t, err)
	assert.Empty(t, clusterstate.GetScaleUpFailures())

	upcomingNodes, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 6, upcomingNodes["ng1"])
	assert.Empty(t, upcomingRegistered["ng1"]) // Only unregistered.
	assert.Equal(t, 1, upcomingNodes["ng2"])
	assert.Empty(t, upcomingRegistered["ng2"]) // Only unregistered.
	assert.Equal(t, 2, upcomingNodes["ng3"])
	assert.Equal(t, []string{"ng3-1"}, upcomingRegistered["ng3"]) // 1 registered, 1 unregistered.
	assert.NotContains(t, upcomingNodes, "ng4")
	assert.NotContains(t, upcomingRegistered, "ng4")
	assert.Equal(t, 0, upcomingNodes["ng5"])
	assert.Empty(t, upcomingRegistered["ng5"])
}

func TestTaintBasedNodeDeletion(t *testing.T) {
	// Create a new Cloud Provider that does not implement the HasInstance check
	// it will return the ErrNotImplemented error instead.
	provider := testprovider.NewTestCloudProviderBuilder().WithHasInstance(func(string) (bool, error) { return false, cloudprovider.ErrNotImplemented }).Build()
	now := time.Now()

	// One node is already there, for a second nde deletion / draining was already started.
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(ng1_2, true, now.Add(-time.Minute))
	ng1_2.Spec.Taints = []apiv1.Taint{
		{
			Key:    taints.ToBeDeletedTaint,
			Value:  fmt.Sprint(time.Now().Unix()),
			Effect: apiv1.TaintEffectNoSchedule,
		},
	}
	provider.AddNodeGroup("ng1", 1, 10, 2)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)

	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2}, now)
	assert.NoError(t, err)
	assert.Empty(t, clusterstate.GetScaleUpFailures())

	upcomingNodes, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 0, upcomingNodes["ng1"])
	assert.Empty(t, upcomingRegistered["ng1"])
}

func TestIncorrectSize(t *testing.T) {
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNode("ng1", ng1_1)
	assert.NotNil(t, provider)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	now := time.Now()

	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now.Add(-5*time.Minute)))
	incorrect := clusterstate.incorrectNodeGroupSizes["ng1"]
	assert.Equal(t, 5, incorrect.ExpectedSize)
	assert.Equal(t, 1, incorrect.CurrentSize)
	assert.Equal(t, now.Add(-5*time.Minute), incorrect.FirstObserved)

	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now.Add(-4*time.Minute)))
	incorrect = clusterstate.incorrectNodeGroupSizes["ng1"]
	assert.Equal(t, 5, incorrect.ExpectedSize)
	assert.Equal(t, 1, incorrect.CurrentSize)
	assert.Equal(t, now.Add(-5*time.Minute), incorrect.FirstObserved)

	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_1}, now.Add(-3*time.Minute)))
	incorrect = clusterstate.incorrectNodeGroupSizes["ng1"]
	assert.Equal(t, 5, incorrect.ExpectedSize)
	assert.Equal(t, 2, incorrect.CurrentSize)
	assert.Equal(t, now.Add(-3*time.Minute), incorrect.FirstObserved)
}

func TestUnregisteredNodes(t *testing.T) {
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	ng1_1.Spec.ProviderID = "ng1-1"
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	ng1_2.Spec.ProviderID = "ng1-2"
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 10 * time.Second}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 1, time.Now().Add(-time.Minute))

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, time.Now().Add(-time.Minute))

	assert.NoError(t, err)
	assert.Equal(t, 1, len(clusterstate.GetUnregisteredNodes()))
	assert.Equal(t, "ng1-2", clusterstate.GetUnregisteredNodes()[0].Node.Name)
	upcomingNodes, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 1, upcomingNodes["ng1"])
	assert.Empty(t, upcomingRegistered["ng1"]) // Unregistered only.

	// The node didn't come up in MaxNodeProvisionTime, it should no longer be
	// counted as upcoming (but it is still an unregistered node)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, time.Now().Add(time.Minute))
	assert.NoError(t, err)
	assert.Equal(t, 1, len(clusterstate.GetUnregisteredNodes()))
	assert.Equal(t, "ng1-2", clusterstate.GetUnregisteredNodes()[0].Node.Name)
	upcomingNodes, upcomingRegistered = clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 0, len(upcomingNodes))
	assert.Empty(t, upcomingRegistered["ng1"])

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2}, time.Now().Add(time.Minute))
	assert.NoError(t, err)
	assert.Equal(t, 0, len(clusterstate.GetUnregisteredNodes()))
}

func TestCloudProviderDeletedNodes(t *testing.T) {
	now := time.Now()
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng1_1.Spec.ProviderID = "ng1-1"
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(ng1_2, true, now.Add(-time.Minute))
	ng1_2.Spec.ProviderID = "ng1-2"
	// No Node Group - Not Autoscaled Node
	noNgNode := BuildTestNode("no-ng", 1000, 1000)
	SetNodeReadyState(noNgNode, true, now.Add(-time.Minute))

	noNgNode.Spec.ProviderID = "no-ng"
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)
	provider.AddNode("no_ng", noNgNode)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 10 * time.Second}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))
	now = now.Add(time.Minute)
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2, noNgNode}, now)

	// Nodes are registered correctly between Kubernetes and cloud provider.
	assert.NoError(t, err)
	assert.Equal(t, 0, len(GetCloudProviderDeletedNodeNames(clusterstate)))

	// The node was removed from Cloud Provider
	// should be counted as Deleted by cluster state
	nodeGroup, err := provider.NodeGroupForNode(context.Background(), ng1_2)
	assert.NoError(t, err)
	provider.DeleteNode(ng1_2)
	clusterstate.InvalidateNodeInstancesCacheEntry(context.Background(), nodeGroup)
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2, noNgNode}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(GetCloudProviderDeletedNodeNames(clusterstate)))
	assert.Equal(t, "ng1-2", GetCloudProviderDeletedNodeNames(clusterstate)[0])
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Deleted))

	// The node is removed from Kubernetes
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, noNgNode}, now)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(GetCloudProviderDeletedNodeNames(clusterstate)))

	// New Node is added afterwards
	ng1_3 := BuildTestNode("ng1-3", 1000, 1000)
	SetNodeReadyState(ng1_3, true, now.Add(-time.Minute))
	ng1_3.Spec.ProviderID = "ng1-3"
	provider.AddNode("ng1", ng1_3)
	clusterstate.InvalidateNodeInstancesCacheEntry(context.Background(), nodeGroup)
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_3, noNgNode}, now)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(GetCloudProviderDeletedNodeNames(clusterstate)))

	// Newly added node is removed from Cloud Provider
	// should be counted as Deleted by cluster state
	nodeGroup, err = provider.NodeGroupForNode(context.Background(), ng1_3)
	assert.NoError(t, err)
	provider.DeleteNode(ng1_3)
	clusterstate.InvalidateNodeInstancesCacheEntry(context.Background(), nodeGroup)
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, noNgNode, ng1_3}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(GetCloudProviderDeletedNodeNames(clusterstate)))
	assert.Equal(t, "ng1-3", GetCloudProviderDeletedNodeNames(clusterstate)[0])
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Deleted))

	// Confirm that previously identified deleted Cloud Provider nodes are still included
	// until it is removed from Kubernetes
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, noNgNode, ng1_3}, now)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(GetCloudProviderDeletedNodeNames(clusterstate)))
	assert.Equal(t, "ng1-3", GetCloudProviderDeletedNodeNames(clusterstate)[0])
	assert.Equal(t, 1, len(clusterstate.GetClusterReadiness().Deleted))

	// The node is removed from Kubernetes
	now = now.Add(time.Minute)

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, noNgNode}, now)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(GetCloudProviderDeletedNodeNames(clusterstate)))
}

func TestScaleUpBackoff(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(ng1_2, true, now.Add(-time.Minute))
	ng1_3 := BuildTestNode("ng1-3", 1000, 1000)
	SetNodeReadyState(ng1_3, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().
		WithOnScaleUp(func(nodeGroup string, delta int) error { return nil }).
		Build()
	provider.AddNodeGroup("ng1", 1, 10, 4)
	ng1 := provider.GetNodeGroup("ng1")
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)
	provider.AddNode("ng1", ng1_3)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	nodeInfos := map[string]*framework.NodeInfo{
		"ng1": framework.NewNodeInfo(ng1_1, nil),
	}
	registry := newMockTemplateNodeInfoRegistry(nodeInfos)
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 2 * time.Minute})
	clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry, withMetrics(mockMetrics, provider), WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))

	// After failed scale-up, node group should be still healthy, but should backoff from scale-ups
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 1, now.Add(-180*time.Second))
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2, ng1_3}, now)
	assert.NoError(t, err)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.Timeout, 1)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale: false,
		Healthy:     true,
		BackoffStatus: backoff.Status{
			IsBackedOff: true,
			ErrorInfo: cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OtherErrorClass,
				ErrorCode:    "timeout",
				ErrorMessage: "Scale-up timed out for node group ng1 after 3m0s",
			},
		},
	}, clusterstate.NodeGroupScaleUpSafety(context.Background(), ng1, now))
	assert.Equal(t, backoff.Status{
		IsBackedOff: true,
		ErrorInfo: cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OtherErrorClass,
			ErrorCode:    "timeout",
			ErrorMessage: "Scale-up timed out for node group ng1 after 3m0s",
		}}, clusterstate.backoff.BackoffStatus(ng1, nil, now))

	// Backoff should expire after timeout
	now = now.Add(5 * time.Minute /*InitialNodeGroupBackoffDuration*/).Add(time.Second)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.Equal(t, NodeGroupScalingSafety{SafeToScale: true, Healthy: true}, clusterstate.NodeGroupScaleUpSafety(context.Background(), ng1, now))

	// Reset target size (it was decreased when the previous scale-up timed out and was reverted)
	ng1.(*testprovider.TestNodeGroup).SetTargetSize(4)

	// Another failed scale up should cause longer backoff
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 1, now.Add(-121*time.Second))

	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2, ng1_3}, now)
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale: false,
		Healthy:     true,
		BackoffStatus: backoff.Status{
			IsBackedOff: true,
			ErrorInfo: cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OtherErrorClass,
				ErrorCode:    "timeout",
				ErrorMessage: "Scale-up timed out for node group ng1 after 2m1s",
			},
		},
	}, clusterstate.NodeGroupScaleUpSafety(context.Background(), ng1, now))

	now = now.Add(5 * time.Minute /*InitialNodeGroupBackoffDuration*/).Add(time.Second)
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale: false,
		Healthy:     true,
		BackoffStatus: backoff.Status{
			IsBackedOff: true,
			ErrorInfo: cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OtherErrorClass,
				ErrorCode:    "timeout",
				ErrorMessage: "Scale-up timed out for node group ng1 after 2m1s",
			},
		},
	}, clusterstate.NodeGroupScaleUpSafety(context.Background(), ng1, now))

	// After successful scale-up, node group should still be backed off
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 1, now)
	ng1_4 := BuildTestNode("ng1-4", 1000, 1000)
	SetNodeReadyState(ng1_4, true, now.Add(-1*time.Minute))
	provider.AddNode("ng1", ng1_4)
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2, ng1_3, ng1_4}, now)
	assert.NoError(t, err)
	assert.True(t, clusterstate.IsClusterHealthy())
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))
	assert.Equal(t, NodeGroupScalingSafety{
		SafeToScale: false,
		Healthy:     true,
		BackoffStatus: backoff.Status{
			IsBackedOff: true,
			ErrorInfo: cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OtherErrorClass,
				ErrorCode:    "timeout",
				ErrorMessage: "Scale-up timed out for node group ng1 after 2m1s",
			},
		},
	}, clusterstate.NodeGroupScaleUpSafety(context.Background(), ng1, now))
	assert.Equal(t, backoff.Status{
		IsBackedOff: true,
		ErrorInfo: cloudprovider.InstanceErrorInfo{
			ErrorClass:   cloudprovider.OtherErrorClass,
			ErrorCode:    "timeout",
			ErrorMessage: "Scale-up timed out for node group ng1 after 2m1s",
		}}, clusterstate.backoff.BackoffStatus(ng1, nil, now))
}

func TestGetClusterSize(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))
	ng2_1 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(ng2_1, true, now.Add(-time.Minute))
	notAutoscaledNode := BuildTestNode("notAutoscaledNode", 1000, 1000)
	SetNodeReadyState(notAutoscaledNode, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNodeGroup("ng2", 1, 10, 1)

	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng2", ng2_1)

	// Add a node not belonging to any autoscaled node group. This is to make sure that GetAutoscaledNodesCount doesn't
	// take nodes from non-autoscaled node groups into account.
	provider.AddNode("notAutoscaledNode", notAutoscaledNode)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
		MaxTotalUnreadyPercentage: 10,
		OkTotalUnreadyCount:       1,
	}))

	// There are 2 actual nodes in 2 node groups with target sizes of 5 and 1.
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng2_1, notAutoscaledNode}, now))
	currentSize, targetSize := clusterstate.GetAutoscaledNodesCount()
	assert.Equal(t, 2, currentSize)
	assert.Equal(t, 6, targetSize)

	// Current size should increase after a new node is added.
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_1, notAutoscaledNode, ng2_1}, now.Add(time.Minute)))
	currentSize, targetSize = clusterstate.GetAutoscaledNodesCount()
	assert.Equal(t, 3, currentSize)
	assert.Equal(t, 6, targetSize)

	// Target size should increase after a new node group is added.
	provider.AddNodeGroup("ng3", 1, 10, 1)
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_1, notAutoscaledNode, ng2_1}, now.Add(2*time.Minute)))
	currentSize, targetSize = clusterstate.GetAutoscaledNodesCount()
	assert.Equal(t, 3, currentSize)
	assert.Equal(t, 7, targetSize)

	// Target size should change after a node group changes its target size.
	for _, ng := range provider.NodeGroups(context.Background()) {
		ng.(*testprovider.TestNodeGroup).SetTargetSize(10)
	}
	assert.NoError(t, clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_1, notAutoscaledNode, ng2_1}, now.Add(3*time.Minute)))
	currentSize, targetSize = clusterstate.GetAutoscaledNodesCount()
	assert.Equal(t, 3, currentSize)
	assert.Equal(t, 30, targetSize)
}

func TestUpdateScaleUp(t *testing.T) {
	now := time.Now()
	later := now.Add(time.Minute)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNodeGroup("ng2", 1, 10, 5)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(
		provider,
		fakeLogRecorder,
		newBackoff(),
		nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 10 * time.Second}),
		&emptyTemplateNodeInfoRegistry{},
		WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}),
	)

	// Test cases for `RegisterScaleUp`
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 100, now)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Increase, 100)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Time, now)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].ExpectedAddTime, now.Add(10*time.Second))

	// expect no change of times on negative delta
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), -20, later)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Increase, 80)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Time, now)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].ExpectedAddTime, now.Add(10*time.Second))

	// update times on positive delta
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 30, later)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Increase, 110)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].Time, later)
	assert.Equal(t, clusterstate.scaleUpRequests["ng1"].ExpectedAddTime, later.Add(10*time.Second))

	// if we get below 0 scalup is deleted
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), -200, now)
	assert.Nil(t, clusterstate.scaleUpRequests["ng1"])

	// If new scalup is registered with negative delta nothing should happen
	clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), -200, now)
	assert.Nil(t, clusterstate.scaleUpRequests["ng1"])
}

func TestScaleUpFailures(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 0)
	provider.AddNodeGroup("ng2", 0, 10, 0)
	assert.NotNil(t, provider)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()

	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()

	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, withMetrics(mockMetrics, provider), withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry))

	clusterstate.scaleStateNotifier.RegisterFailedScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 3, cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.Timeout)}, now)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.Timeout, 3)
	clusterstate.scaleStateNotifier.RegisterFailedScaleUp(context.Background(), provider.GetNodeGroup("ng2"), 2, cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.Timeout)}, now)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.Timeout, 2)
	clusterstate.scaleStateNotifier.RegisterFailedScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 1, cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.APIError)}, now.Add(time.Minute))
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.APIError, "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.APIError, 1)

	failures := clusterstate.GetScaleUpFailures()
	assert.Equal(t, map[string][]scaleupfailures.Record{
		"ng1": {
			{ErrorInfo: cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.Timeout)}, Time: now, Delta: 3},
			{ErrorInfo: cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.APIError)}, Time: now.Add(time.Minute), Delta: 1},
		},
		"ng2": {
			{ErrorInfo: cloudprovider.InstanceErrorInfo{ErrorCode: string(metrics.Timeout)}, Time: now, Delta: 2},
		},
	}, failures)

	scaleUpFailuresRegistry.Refresh(context.Background())
	assert.Empty(t, clusterstate.GetScaleUpFailures())
}

func newBackoff() backoff.Backoff {
	return backoff.NewIdBasedExponentialBackoff(5*time.Minute, /*InitialNodeGroupBackoffDuration*/
		30*time.Minute /*MaxNodeGroupBackoffDuration*/, 3*time.Hour /*NodeGroupBackoffResetTimeout*/)
}

func TestUpdateAcceptableRanges(t *testing.T) {
	testCases := []struct {
		name string

		targetSizes      map[string]int
		readiness        map[string]Readiness
		scaleUpRequests  map[string]*ScaleUpRequest
		scaledDownGroups []string

		wantAcceptableRanges map[string]AcceptableRange
	}{
		{
			name: "No scale-ups/scale-downs",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 10)},
				"ng2": {Ready: make([]string, 20)},
			},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 10, MaxNodes: 10, CurrentTarget: 10},
				"ng2": {MinNodes: 20, MaxNodes: 20, CurrentTarget: 20},
			},
		},
		{
			name: "Ongoing scale-ups",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 10)},
				"ng2": {Ready: make([]string, 20)},
			},
			scaleUpRequests: map[string]*ScaleUpRequest{
				"ng1": {Increase: 3},
				"ng2": {Increase: 5},
			},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 7, MaxNodes: 10, CurrentTarget: 10},
				"ng2": {MinNodes: 15, MaxNodes: 20, CurrentTarget: 20},
			},
		},
		{
			name: "Ongoing scale-downs",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 10)},
				"ng2": {Ready: make([]string, 20)},
			},
			scaledDownGroups: []string{"ng1", "ng1", "ng2", "ng2", "ng2"},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 10, MaxNodes: 12, CurrentTarget: 10},
				"ng2": {MinNodes: 20, MaxNodes: 23, CurrentTarget: 20},
			},
		},
		{
			name: "Some short unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 8), Unregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), Unregistered: make([]string, 3)},
			},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 10, MaxNodes: 10, CurrentTarget: 10},
				"ng2": {MinNodes: 20, MaxNodes: 20, CurrentTarget: 20},
			},
		},
		{
			name: "Some long unregistered nodes",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 8), LongUnregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), LongUnregistered: make([]string, 3)},
			},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 8, MaxNodes: 10, CurrentTarget: 10},
				"ng2": {MinNodes: 17, MaxNodes: 20, CurrentTarget: 20},
			},
		},
		{
			name: "Everything together",
			targetSizes: map[string]int{
				"ng1": 10,
				"ng2": 20,
			},
			readiness: map[string]Readiness{
				"ng1": {Ready: make([]string, 8), Unregistered: make([]string, 1), LongUnregistered: make([]string, 2)},
				"ng2": {Ready: make([]string, 17), Unregistered: make([]string, 3), LongUnregistered: make([]string, 4)},
			},
			scaleUpRequests: map[string]*ScaleUpRequest{
				"ng1": {Increase: 3},
				"ng2": {Increase: 5},
			},
			scaledDownGroups: []string{"ng1", "ng1", "ng2", "ng2", "ng2"},
			wantAcceptableRanges: map[string]AcceptableRange{
				"ng1": {MinNodes: 5, MaxNodes: 12, CurrentTarget: 10},
				"ng2": {MinNodes: 11, MaxNodes: 23, CurrentTarget: 20},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			for nodeGroupName, targetSize := range tc.targetSizes {
				provider.AddNodeGroup(nodeGroupName, 0, 1000, targetSize)
			}
			var scaleDownRequests []*ScaleDownRequest
			for _, nodeGroupName := range tc.scaledDownGroups {
				scaleDownRequests = append(scaleDownRequests, &ScaleDownRequest{
					NodeGroup: provider.GetNodeGroup(nodeGroupName),
				})
			}

			clusterState := &ClusterStateRegistry{
				cloudProvider:              provider,
				perNodeGroupReadiness:      tc.readiness,
				scaleUpRequests:            tc.scaleUpRequests,
				scaleDownRequests:          scaleDownRequests,
				asyncNodeGroupStateChecker: asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
			}

			clusterState.updateAcceptableRanges(context.Background(), tc.targetSizes)
			assert.Equal(t, tc.wantAcceptableRanges, clusterState.acceptableRanges)
		})
	}
}

func TestUpdateIncorrectNodeGroupSizes(t *testing.T) {
	timeNow := time.Now()
	testCases := []struct {
		name string

		acceptableRanges map[string]AcceptableRange
		readiness        map[string]Readiness
		incorrectSizes   map[string]IncorrectNodeGroupSize

		wantIncorrectSizes map[string]IncorrectNodeGroupSize
	}{
		{
			name: "node groups with correct sizes",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 10)},
				"ng2": {Registered: make([]string, 20)},
			},
			incorrectSizes:     map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{},
		},
		{
			name: "node groups with correct sizes after not being correct sized",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 10)},
				"ng2": {Registered: make([]string, 20)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{},
		},
		{
			name: "node groups below the target size",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups above the target size",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 12)},
				"ng2": {Registered: make([]string, 25)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 12, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 25, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with changed delta",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 7, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 14, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with the same delta",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8)},
				"ng2": {Registered: make([]string, 15)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng1": {CurrentSize: 8, ExpectedSize: 10, FirstObserved: timeNow.Add(-time.Hour)},
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow.Add(-time.Minute)},
			},
		},
		{
			name: "node groups below the target size with short unregistered nodes",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8), Unregistered: make([]string, 2)},
				"ng2": {Registered: make([]string, 15), Unregistered: make([]string, 3)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with long unregistered nodes",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8), LongUnregistered: make([]string, 2)},
				"ng2": {Registered: make([]string, 15), LongUnregistered: make([]string, 3)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
		{
			name: "node groups below the target size with various unregistered nodes",
			acceptableRanges: map[string]AcceptableRange{
				"ng1": {CurrentTarget: 10},
				"ng2": {CurrentTarget: 20},
			},
			readiness: map[string]Readiness{
				"ng1": {Registered: make([]string, 8), Unregistered: make([]string, 1), LongUnregistered: make([]string, 1)},
				"ng2": {Registered: make([]string, 15), Unregistered: make([]string, 2), LongUnregistered: make([]string, 2)},
			},
			incorrectSizes: map[string]IncorrectNodeGroupSize{},
			wantIncorrectSizes: map[string]IncorrectNodeGroupSize{
				"ng2": {CurrentSize: 15, ExpectedSize: 20, FirstObserved: timeNow},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			for nodeGroupName, acceptableRange := range tc.acceptableRanges {
				provider.AddNodeGroup(nodeGroupName, 0, 1000, acceptableRange.CurrentTarget)
			}

			clusterState := &ClusterStateRegistry{
				cloudProvider:              provider,
				acceptableRanges:           tc.acceptableRanges,
				perNodeGroupReadiness:      tc.readiness,
				incorrectNodeGroupSizes:    tc.incorrectSizes,
				asyncNodeGroupStateChecker: asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
			}

			clusterState.updateIncorrectNodeGroupSizes(context.Background(), timeNow)
			assert.Equal(t, tc.wantIncorrectSizes, clusterState.incorrectNodeGroupSizes)
		})
	}
}

func TestTruncateIfExceedMaxSize(t *testing.T) {
	testCases := []struct {
		name        string
		message     string
		maxSize     int
		wantMessage string
	}{
		{
			name:        "Message doesn't exceed maxSize",
			message:     "Some message",
			maxSize:     len("Some message"),
			wantMessage: "Some message",
		},
		{
			name:        "Message exceeds maxSize",
			message:     "Some long message",
			maxSize:     len("Some long message") - 1,
			wantMessage: "Some <truncated>",
		},
		{
			name:        "Message doesn't exceed maxSize and maxSize is smaller than truncatedMessageSuffix length",
			message:     "msg",
			maxSize:     len("msg"),
			wantMessage: "msg",
		},
		{
			name:        "Message exceeds maxSize and maxSize is smaller than truncatedMessageSuffix length",
			message:     "msg",
			maxSize:     2,
			wantMessage: "ms",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := truncateIfExceedMaxLength(tc.message, tc.maxSize)
			assert.Equal(t, tc.wantMessage, got)
		})
	}
}

func TestIsNodeGroupRegistered(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	registeredNodeGroupName := "registered-node-group"
	provider.AddNodeGroup(registeredNodeGroupName, 1, 10, 1)
	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "some-map")
	clusterstate := NewClusterStateRegistry(
		provider,
		fakeLogRecorder,
		newBackoff(),
		nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}),
		&emptyTemplateNodeInfoRegistry{},
		WithConfig(ClusterStateRegistryConfig{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1}),
	)
	clusterstate.Recalculate(context.Background())

	testCases := []struct {
		nodeGroupName string
		want          bool
	}{
		{
			nodeGroupName: registeredNodeGroupName,
			want:          true,
		},
		{
			nodeGroupName: "unregistered-node-group",
			want:          false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.nodeGroupName, func(t *testing.T) {
			registered := clusterstate.IsNodeGroupRegistered(tc.nodeGroupName)
			assert.Equal(t, tc.want, registered)
		})
	}
}

func TestUpcomingNodesFromUpcomingNodeGroups(t *testing.T) {

	testCases := []struct {
		isUpcomingMockMap                 map[string]bool
		nodeGroups                        map[string]int
		expectedGroupsUpcomingNodesNumber map[string]int
		updateNodes                       bool
		scaleUpGroups                     map[string]int
	}{
		{
			isUpcomingMockMap:                 map[string]bool{"ng": true},
			nodeGroups:                        map[string]int{"ng": 2},
			expectedGroupsUpcomingNodesNumber: map[string]int{"ng": 2},
			updateNodes:                       false,
		},
		{
			isUpcomingMockMap:                 map[string]bool{"ng": true, "ng2": true},
			nodeGroups:                        map[string]int{"ng": 2, "ng2": 3},
			expectedGroupsUpcomingNodesNumber: map[string]int{"ng": 2, "ng2": 3},
			updateNodes:                       false,
		},
		{
			isUpcomingMockMap:                 map[string]bool{},
			nodeGroups:                        map[string]int{"ng": 2},
			expectedGroupsUpcomingNodesNumber: map[string]int{"ng": 2},
			updateNodes:                       true,
			scaleUpGroups:                     map[string]int{"ng": 2},
		},
		{
			isUpcomingMockMap:                 map[string]bool{"ng": true},
			nodeGroups:                        map[string]int{"ng": 2, "ng2": 1},
			expectedGroupsUpcomingNodesNumber: map[string]int{"ng": 2, "ng2": 1},
			updateNodes:                       true,
			scaleUpGroups:                     map[string]int{"ng2": 1},
		},
		{
			isUpcomingMockMap:                 map[string]bool{"ng": true},
			nodeGroups:                        map[string]int{"ng": 2, "ng2": 1},
			expectedGroupsUpcomingNodesNumber: map[string]int{"ng": 2, "ng2": 0},
			updateNodes:                       false,
		},
	}

	for _, tc := range testCases {

		now := time.Now()
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		for groupName, groupSize := range tc.nodeGroups {
			provider.AddUpcomingNodeGroup(groupName, 1, 10, groupSize)
		}

		assert.NotNil(t, provider)
		fakeClient := &fake.Clientset{}
		fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "some-map")

		clusterstate := NewClusterStateRegistry(
			provider,
			fakeLogRecorder,
			newBackoff(),
			nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}),
			&emptyTemplateNodeInfoRegistry{},
			WithConfig(ClusterStateRegistryConfig{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1}),
			WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{IsUpcomingNodeGroup: tc.isUpcomingMockMap}),
		)

		for groupName, delta := range tc.scaleUpGroups {
			clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup(groupName), delta, now)
		}
		if tc.updateNodes {
			err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
			assert.NoError(t, err)
		}

		assert.Equal(t, 0, len(clusterstate.GetClusterReadiness().Unready))
		assert.Equal(t, 0, len(clusterstate.GetClusterReadiness().NotStarted))
		upcoming, upcomingRegistered := clusterstate.GetUpcomingNodes(context.Background())
		for groupName, groupSize := range tc.expectedGroupsUpcomingNodesNumber {
			assert.Equal(t, groupSize, upcoming[groupName])
			assert.Empty(t, upcomingRegistered[groupName])
		}
	}

}

func TestHandleInstanceCreationErrors(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{
		{
			Id: "instance1",
			Status: &cloudprovider.InstanceStatus{
				State: cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "RESOURCE_POOL_EXHAUSTED",
					ErrorMessage: "",
				},
			},
		},
		{
			Id: "instance2",
			Status: &cloudprovider.InstanceStatus{
				State: cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "RESOURCE_POOL_EXHAUSTED",
					ErrorMessage: "",
				},
			},
		},
	}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(1, nil)
	node := BuildTestNode("ng1_1", 1000, 1000)
	mockedNodeGroup.On("TemplateNodeInfo").Return(framework.NewTestNodeInfo(node), nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	provider.InsertNodeGroup(mockedNodeGroup)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, withMetrics(mockMetrics, provider))
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 1, now)

	// UpdateNodes will trigger handleInstanceCreationErrors
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), "", "", "")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), 2)
}

func TestUpdateNodesNotifiesFailedScaleUpsWithoutLock(t *testing.T) {
	testCases := []struct {
		name          string
		scaleUpAge    time.Duration
		instanceError *cloudprovider.InstanceErrorInfo
	}{
		{name: "scale-up timed out", scaleUpAge: 3 * time.Minute},
		{name: "instance creation error", instanceError: &cloudprovider.InstanceErrorInfo{ErrorClass: cloudprovider.OutOfResourcesErrorClass}},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			nodeGroup := &creatingInstanceNodeGroup{TestNodeGroup: provider.BuildNodeGroup("ng1", 0, 10, 1, true, false, "", nil), errorInfo: tc.instanceError}
			provider.InsertNodeGroup(nodeGroup)
			logRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			notifier := nodegroupchange.NewNodeGroupChangeObserversList()
			csr := newTestClusterStateRegistry(provider, logRecorder, WithScaleStateNotifier(notifier))
			observer := &lockingObserver{csr: csr}
			notifier.Register(observer)
			csr.RegisterScaleUp(context.Background(), nodeGroup, 1, now.Add(-tc.scaleUpAge))

			assertNodesUpdatedWithin(t, csr, now, 10*time.Second)
			assert.Equal(t, 1, observer.failedScaleUps)
		})
	}
}

type creatingInstanceNodeGroup struct {
	*testprovider.TestNodeGroup
	errorInfo *cloudprovider.InstanceErrorInfo
}

func (ng *creatingInstanceNodeGroup) Nodes(context.Context) ([]cloudprovider.Instance, error) {
	return []cloudprovider.Instance{{
		Id:     "ng1-1",
		Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: ng.errorInfo},
	}}, nil
}

type lockingObserver struct {
	nodegroupchange.NodeGroupChangeObserver
	csr            *ClusterStateRegistry
	failedScaleUps int
}

func (o *lockingObserver) RegisterFailedScaleUp(_ context.Context, _ cloudprovider.NodeGroup, _ int, _ cloudprovider.InstanceErrorInfo, _ time.Time) {
	// Takes the ClusterStateRegistry lock, so notifying under that lock deadlocks.
	o.csr.GetUnregisteredNodes()
	o.failedScaleUps++
}

func assertNodesUpdatedWithin(t *testing.T, csr *ClusterStateRegistry, now time.Time, timeout time.Duration) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- csr.UpdateNodes(context.Background(), nil, now)
	}()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(timeout):
		t.Fatal("UpdateNodes deadlocked: failed scale-up observers were notified under the ClusterStateRegistry lock")
	}
}

func TestFailedScaleUpWithDra(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{
		{
			Id: "instance1",
			Status: &cloudprovider.InstanceStatus{
				State: cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "RESOURCE_POOL_EXHAUSTED",
					ErrorMessage: "",
				},
			},
		},
	}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(1, nil)
	node := BuildTestNode("ng1_1", 1000, 1000)
	nodeInfo := framework.NewTestNodeInfo(node)
	nodeInfo.LocalResourceSlices = []*v1.ResourceSlice{
		{
			Spec: v1.ResourceSliceSpec{
				Driver: "dra.net",
			},
		},
		{
			Spec: v1.ResourceSliceSpec{
				Driver: "driver2",
			},
		},
	}
	mockedNodeGroup.On("TemplateNodeInfo").Return(nodeInfo, nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	provider.InsertNodeGroup(mockedNodeGroup)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, withMetrics(mockMetrics, provider))
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 1, now)

	// UpdateNodes will trigger handleInstanceCreationErrors
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), "", "", "custom.driver,dra.net")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), 1)
}

func TestFailedScaleUpWithDraAndGpu(t *testing.T) {
	now := time.Now()

	builder := testprovider.NewTestCloudProviderBuilder()
	provider := builder.WithNodeGpuConfig(func(node *apiv1.Node) *cloudprovider.GpuConfig {
		return &cloudprovider.GpuConfig{
			Type:          "gpu-type",
			Label:         "gpu-resource-label",
			DraDriverName: "gpu-driver",
		}
	}).Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{
		{
			Id: "instance1",
			Status: &cloudprovider.InstanceStatus{
				State: cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "RESOURCE_POOL_EXHAUSTED",
					ErrorMessage: "",
				},
			},
		},
	}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(1, nil)
	node := BuildTestNode("ng1_1", 1000, 1000)
	nodeInfo := framework.NewTestNodeInfo(node)
	nodeInfo.LocalResourceSlices = []*v1.ResourceSlice{
		{
			Spec: v1.ResourceSliceSpec{
				Driver: "dra.net",
			},
		},
		{
			Spec: v1.ResourceSliceSpec{
				Driver: "driver2",
			},
		},
	}
	mockedNodeGroup.On("TemplateNodeInfo").Return(nodeInfo, nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	provider.InsertNodeGroup(mockedNodeGroup)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder, withMetrics(mockMetrics, provider))
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 1, now)

	// UpdateNodes will trigger handleInstanceCreationErrors
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), "dra_gpu-driver", "not-listed", "custom.driver,dra.net")
	mockMetrics.AssertCalled(t, "RegisterFailedNodeCreations", metrics.FailedScaleUpReason("RESOURCE_POOL_EXHAUSTED"), 1)
}

func TestGetUpcomingNodesSkipsWithoutScaleUpRequestOrBackoff(t *testing.T) {
	now := time.Now()

	// Setup: node group "ng1" with target=3 but only 1 ready node.
	// This means newNodes = 2 in the upcoming calculation.
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 3)
	provider.AddNode("ng1", ng1_1)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system",
		kube_record.NewFakeRecorder(5), false, "configmap-1")

	t.Run("no scale-up request means no upcoming nodes", func(t *testing.T) {
		clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(),
			nodegroupconfig.NewDefaultNodeGroupConfigProcessor(
				config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{
				MaxTotalUnreadyPercentage: 10,
				OkTotalUnreadyCount:       1,
			}))

		// NO RegisterScaleUp — simulates expired/removed request
		err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now)
		assert.NoError(t, err)

		upcomingNodes, _ := clusterstate.GetUpcomingNodes(context.Background())
		// Bug fix: without a scale-up request, upcoming should be 0
		// even though target (3) > ready nodes (1).
		assert.Equal(t, 0, upcomingNodes["ng1"])
	})

	t.Run("with active scale-up request upcoming nodes are counted", func(t *testing.T) {
		clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(),
			nodegroupconfig.NewDefaultNodeGroupConfigProcessor(
				config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{},
			WithConfig(ClusterStateRegistryConfig{
				MaxTotalUnreadyPercentage: 10,
				OkTotalUnreadyCount:       1,
			}))

		clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 2, now)
		err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now)
		assert.NoError(t, err)

		upcomingNodes, _ := clusterstate.GetUpcomingNodes(context.Background())
		assert.Equal(t, 2, upcomingNodes["ng1"])
	})

	t.Run("backed-off node group means no upcoming nodes", func(t *testing.T) {
		// Use short MaxNodeProvisionTime so the scale-up times out
		// and puts the group in backoff.
		mockMetrics := &mockMetrics{}
		mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
		mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()

		nodeInfos := map[string]*framework.NodeInfo{
			"ng1": framework.NewNodeInfo(ng1_1, nil),
		}
		registry := newMockTemplateNodeInfoRegistry(nodeInfos)
		nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 2 * time.Minute})
		clusterstate := NewNotifiedClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodeGroupConfigProcessor, registry, withMetrics(mockMetrics, provider), WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}))

		// Register scale-up 3 minutes ago with 2-minute provision time → will timeout
		clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 2, now.Add(-3*time.Minute))
		err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now)
		assert.NoError(t, err)

		// After timeout, group is in backoff. Register a new scale-up request.
		clusterstate.RegisterScaleUp(context.Background(), provider.GetNodeGroup("ng1"), 2, now)

		upcomingNodes, _ := clusterstate.GetUpcomingNodes(context.Background())
		// Bug fix: backed-off group should not report upcoming nodes.
		assert.Equal(t, 0, upcomingNodes["ng1"])
	})
}

// TestGetUpcomingNodesBackedVsUnbacked verifies that upcoming nodes backed by actual nodes/instances (NotStarted nodes
// and Unregistered instances) are always counted, while the unbacked delta between the target size and the existing
// nodes is only counted for node groups with an active scale-up request that aren't backed off. Scale-up requests and
// backoff are kept in memory only, so they're lost on CA restart/failover.
func TestGetUpcomingNodesBackedVsUnbacked(t *testing.T) {
	const ngId = "ng1"
	testCases := []struct {
		name              string
		targetSize        int
		readyNodes        int
		notStartedNodes   int
		unregisteredNodes int
		// scaleUpRequestDelta is the delta of the active scale-up request, 0 means no request (e.g. after CA restart).
		scaleUpRequestDelta int
		backedOff           bool

		wantUpcoming   int
		wantRegistered []string
	}{
		{
			name:            "CA restart during node startup: NotStarted node without scale-up request is upcoming",
			targetSize:      1,
			notStartedNodes: 1,
			wantUpcoming:    1,
			wantRegistered:  []string{"ng1-not-started-0"},
		},
		{
			name:            "CA restart during node startup: multiple NotStarted nodes next to ready nodes without scale-up request are upcoming",
			targetSize:      4,
			readyNodes:      2,
			notStartedNodes: 2,
			wantUpcoming:    2,
			wantRegistered:  []string{"ng1-not-started-0", "ng1-not-started-1"},
		},
		{
			name:              "CA restart during VM provisioning: Unregistered instance without scale-up request is upcoming",
			targetSize:        1,
			unregisteredNodes: 1,
			wantUpcoming:      1,
		},
		{
			name:              "CA restart: NotStarted nodes and Unregistered instances without scale-up request are upcoming",
			targetSize:        4,
			readyNodes:        1,
			notStartedNodes:   1,
			unregisteredNodes: 2,
			wantUpcoming:      3,
			wantRegistered:    []string{"ng1-not-started-0"},
		},
		{
			name:              "CA restart: backed nodes are upcoming, unbacked delta without scale-up request is skipped",
			targetSize:        5,
			readyNodes:        1,
			notStartedNodes:   1,
			unregisteredNodes: 1,
			wantUpcoming:      2,
			wantRegistered:    []string{"ng1-not-started-0"},
		},
		{
			name:       "unbacked delta without scale-up request is skipped",
			targetSize: 3,
			readyNodes: 1,
		},
		{
			name:                "unbacked delta with active scale-up request is upcoming",
			targetSize:          3,
			readyNodes:          1,
			scaleUpRequestDelta: 2,
			wantUpcoming:        2,
		},
		{
			name:                "backed nodes and unbacked delta with active scale-up request are upcoming",
			targetSize:          5,
			readyNodes:          1,
			notStartedNodes:     1,
			unregisteredNodes:   1,
			scaleUpRequestDelta: 4,
			wantUpcoming:        4,
			wantRegistered:      []string{"ng1-not-started-0"},
		},
		{
			name:                "backed-off node group: unbacked delta with active scale-up request is skipped",
			targetSize:          3,
			readyNodes:          1,
			scaleUpRequestDelta: 2,
			backedOff:           true,
		},
		{
			name:                "backed-off node group after partial scale-up failure: backed nodes are upcoming, unbacked delta is skipped",
			targetSize:          5,
			readyNodes:          1,
			notStartedNodes:     1,
			unregisteredNodes:   1,
			scaleUpRequestDelta: 4,
			backedOff:           true,
			wantUpcoming:        2,
			wantRegistered:      []string{"ng1-not-started-0"},
		},
		{
			name:              "backed-off node group without scale-up request: backed nodes are upcoming",
			targetSize:        3,
			notStartedNodes:   1,
			unregisteredNodes: 1,
			backedOff:         true,
			wantUpcoming:      2,
			wantRegistered:    []string{"ng1-not-started-0"},
		},
		{
			name:       "no upcoming nodes",
			targetSize: 2,
			readyNodes: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now()

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup(ngId, 0, 10, tc.targetSize)

			var registeredNodes []*apiv1.Node
			for i := 0; i < tc.readyNodes; i++ {
				node := BuildTestNode(fmt.Sprintf("%s-ready-%d", ngId, i), 1000, 1000)
				node.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
				SetNodeReadyState(node, true, now.Add(-time.Hour))
				provider.AddNode(ngId, node)
				registeredNodes = append(registeredNodes, node)
			}
			for i := 0; i < tc.notStartedNodes; i++ {
				// Registered with k8s, but not ready yet (e.g. because of unready TPU/GPU/DRA resources) and created
				// less than MaxNodeStartupTime ago.
				node := BuildTestNode(fmt.Sprintf("%s-not-started-%d", ngId, i), 1000, 1000)
				node.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
				SetNodeReadyState(node, false, now.Add(-time.Minute))
				provider.AddNode(ngId, node)
				registeredNodes = append(registeredNodes, node)
			}
			for i := 0; i < tc.unregisteredNodes; i++ {
				// Exists on the cloud provider side, but hasn't registered with k8s yet.
				node := BuildTestNode(fmt.Sprintf("%s-unregistered-%d", ngId, i), 1000, 1000)
				provider.AddNode(ngId, node)
			}

			fakeClient := &fake.Clientset{}
			fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
			templateNodeInfoRegistry := newMockTemplateNodeInfoRegistry(map[string]*framework.NodeInfo{
				ngId: framework.NewNodeInfo(BuildTestNode("ng1-template", 1000, 1000), nil),
			})
			clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(),
				nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 15 * time.Minute}),
				templateNodeInfoRegistry, WithConfig(ClusterStateRegistryConfig{OkTotalUnreadyCount: 100}))

			nodeGroup := provider.GetNodeGroup(ngId)
			if tc.scaleUpRequestDelta > 0 {
				clusterstate.RegisterScaleUp(ctx, nodeGroup, tc.scaleUpRequestDelta, now)
			}
			if tc.backedOff {
				clusterstate.RegisterFailedScaleUp(ctx, nodeGroup, 1, cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
					ErrorCode:    "STOCKOUT",
					ErrorMessage: "zone is out of resources",
				}, now)
			}
			assert.NoError(t, clusterstate.UpdateNodes(ctx, registeredNodes, now))

			// Sanity-check the setup, so that the assertions below aren't vacuous.
			readiness := clusterstate.GetClusterReadiness()
			assert.Len(t, readiness.Ready, tc.readyNodes)
			assert.Len(t, readiness.NotStarted, tc.notStartedNodes)
			assert.Len(t, readiness.Unregistered, tc.unregisteredNodes)
			_, hasScaleUpRequest := clusterstate.scaleUpRequests[ngId]
			assert.Equal(t, tc.scaleUpRequestDelta > 0, hasScaleUpRequest)
			assert.Equal(t, tc.backedOff, clusterstate.BackoffStatusForNodeGroup(ctx, nodeGroup, now).IsBackedOff)

			upcomingNodes, upcomingRegistered := clusterstate.GetUpcomingNodes(ctx)
			if tc.wantUpcoming == 0 {
				assert.NotContains(t, upcomingNodes, ngId)
				assert.NotContains(t, upcomingRegistered, ngId)
				return
			}
			assert.Equal(t, tc.wantUpcoming, upcomingNodes[ngId])
			assert.ElementsMatch(t, tc.wantRegistered, upcomingRegistered[ngId])
		})
	}
}

// TestGetUpcomingNodesAfterRestart simulates a CA restart while a scaled-up node is still starting: a fresh
// ClusterStateRegistry (with no in-memory scale-up requests) should report the same upcoming nodes as the one that
// executed the scale-up. Otherwise, the pending pods that triggered the scale-up would trigger a duplicate scale-up.
func TestGetUpcomingNodesAfterRestart(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	ready := BuildTestNode("ng1-ready", 1000, 1000)
	ready.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	SetNodeReadyState(ready, true, now.Add(-time.Hour))
	// Registered, but its accelerator isn't ready yet - overridden to unready, so classified as NotStarted.
	notStarted := BuildTestNode("ng1-not-started", 1000, 1000)
	notStarted.CreationTimestamp = metav1.NewTime(now.Add(-4 * time.Minute))
	SetNodeReadyState(notStarted, false, now.Add(-4*time.Minute))
	// Created on the cloud provider side, but not registered yet.
	unregistered := BuildTestNode("ng1-unregistered", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 3)
	provider.AddNode("ng1", ready)
	provider.AddNode("ng1", notStarted)
	provider.AddNode("ng1", unregistered)
	nodes := []*apiv1.Node{ready, notStarted}

	newCSR := func() *ClusterStateRegistry {
		fakeLogRecorder, _ := utils.NewStatusMapRecorder(&fake.Clientset{}, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
		return NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(),
			nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute, MaxNodeStartupTime: 15 * time.Minute}),
			&emptyTemplateNodeInfoRegistry{}, WithConfig(ClusterStateRegistryConfig{OkTotalUnreadyCount: 100}))
	}

	// Before the restart: the 1 -> 3 scale-up was executed by this CA instance.
	before := newCSR()
	before.RegisterScaleUp(ctx, provider.GetNodeGroup("ng1"), 2, now.Add(-5*time.Minute))
	assert.NoError(t, before.UpdateNodes(ctx, nodes, now))
	upcomingBefore, registeredBefore := before.GetUpcomingNodes(ctx)
	assert.Equal(t, 2, upcomingBefore["ng1"])
	assert.Equal(t, []string{"ng1-not-started"}, registeredBefore["ng1"])

	// After the restart: the in-memory scale-up request is gone, but the nodes are still coming up.
	after := newCSR()
	assert.NoError(t, after.UpdateNodes(ctx, nodes, now))
	assert.Empty(t, after.scaleUpRequests)
	upcomingAfter, registeredAfter := after.GetUpcomingNodes(ctx)
	assert.Equal(t, upcomingBefore, upcomingAfter)
	assert.Equal(t, registeredBefore, registeredAfter)
}

type mockMetrics struct {
	mock.Mock
}

func (m *mockMetrics) RegisterScaleUp(delta int, gpuResourceName, gpuType, draDriverName string) {
	m.Called(delta, gpuResourceName, gpuType, draDriverName)
}

func (m *mockMetrics) RegisterFailedScaleUp(reason metrics.FailedScaleUpReason, gpuResourceName, gpuType, draDrivers string) {
	m.Called(reason, gpuResourceName, gpuType, draDrivers)
}

func (m *mockMetrics) RegisterFailedNodeCreations(reason metrics.FailedScaleUpReason, nodesCount int) {
	m.Called(reason, nodesCount)
}

func TestSuspendedNodes(t *testing.T) {
	now := time.Now()

	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))

	ng1_2 := BuildTestNode("ng1-2", 1000, 1000)
	// Suspended node
	ng1_2.Status.Conditions = append(ng1_2.Status.Conditions, apiv1.NodeCondition{
		Type:   apiv1.NodeConditionType(suspendedNodeCondition),
		Status: apiv1.ConditionTrue,
	})

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 2)
	provider.AddNode("ng1", ng1_1)
	provider.AddNode("ng1", ng1_2)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := NewClusterStateRegistry(provider, fakeLogRecorder, newBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}), &emptyTemplateNodeInfoRegistry{},
		WithConfig(ClusterStateRegistryConfig{MaxTotalUnreadyPercentage: 10, OkTotalUnreadyCount: 1}))

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1, ng1_2}, now)
	assert.NoError(t, err)

	// Check readiness stats
	readiness := clusterstate.GetClusterReadiness()
	expectedReadiness := Readiness{
		Registered: []string{"ng1-1", "ng1-2"},
		Ready:      []string{"ng1-1"},
		Suspended:  []string{"ng1-2"},
		Time:       now,
	}
	assert.Equal(t, expectedReadiness, readiness)

	// Check node group health - Suspended nodes should count towards health
	// Target is 2, 1 Ready + 1 Suspended = 2. Should be healthy.
	assert.True(t, clusterstate.IsNodeGroupHealthy(context.Background(), "ng1"))

	// Check upcoming nodes
	// Target is 2, 1 Ready + 1 Suspended = 2. Upcoming should be 0.
	upcomingNodes, _ := clusterstate.GetUpcomingNodes(context.Background())
	assert.Equal(t, 0, upcomingNodes["ng1"])

	// Check status
	status := clusterstate.GetStatus(context.Background(), now)
	assert.Equal(t, 1, status.ClusterWide.Health.NodeCounts.Registered.Suspended)
}

func TestIsSuspendedNode(t *testing.T) {
	testCases := []struct {
		name     string
		node     *apiv1.Node
		expected bool
	}{
		{
			name: "Node with Suspended=True condition",
			node: &apiv1.Node{
				Status: apiv1.NodeStatus{
					Conditions: []apiv1.NodeCondition{
						{
							Type:   apiv1.NodeConditionType(suspendedNodeCondition),
							Status: apiv1.ConditionTrue,
						},
					},
				},
			},
			expected: true,
		},
		{
			name: "Node with Suspended=False condition",
			node: &apiv1.Node{
				Status: apiv1.NodeStatus{
					Conditions: []apiv1.NodeCondition{
						{
							Type:   apiv1.NodeConditionType(suspendedNodeCondition),
							Status: apiv1.ConditionFalse,
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Node with other conditions",
			node: &apiv1.Node{
				Status: apiv1.NodeStatus{
					Conditions: []apiv1.NodeCondition{
						{
							Type:   apiv1.NodeReady,
							Status: apiv1.ConditionTrue,
						},
					},
				},
			},
			expected: false,
		},
		{
			name: "Node with no conditions",
			node: &apiv1.Node{
				Status: apiv1.NodeStatus{
					Conditions: []apiv1.NodeCondition{},
				},
			},
			expected: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, isSuspendedNode(tc.node))
		})
	}
}

func TestExpiredScaleUpRevertsTargetSize(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(5, nil)
	node := BuildTestNode("ng1_1", 1000, 1000)
	mockedNodeGroup.On("TemplateNodeInfo").Return(framework.NewTestNodeInfo(node), nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	mockedNodeGroup.On("DecreaseTargetSize", -4).Return(nil)
	provider.InsertNodeGroup(mockedNodeGroup)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := newTestClusterStateRegistry(
		provider,
		fakeLogRecorder,
		withMetrics(mockMetrics, provider),
		WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}),
		withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry),
	)

	// Register scale up that started 3 minutes ago (exceeded 2 min max provision time)
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 4, now.Add(-3*time.Minute))

	// UpdateNodes should detect the timeout and call DecreaseTargetSize
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)

	// Verify DecreaseTargetSize was called with negative delta equal to the increase
	mockedNodeGroup.AssertCalled(t, "DecreaseTargetSize", -4)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")

	// Verify the scale-up request was removed from the registry
	assert.Nil(t, clusterstate.scaleUpRequests["ng1"])

	failures := clusterstate.GetScaleUpFailures()
	assert.Equal(t, map[string][]scaleupfailures.Record{
		"ng1": {
			{
				ErrorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OtherErrorClass,
					ErrorCode:    string(metrics.Timeout),
					ErrorMessage: "Scale-up timed out for node group ng1 after 3m0s",
				},
				Delta: 4,
				Time:  now,
			},
		},
	}, failures)
}

func TestExpiredScaleUpRevertsTargetSizeHandlesError(t *testing.T) {
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(5, nil)
	node := BuildTestNode("ng1_1", 1000, 1000)
	mockedNodeGroup.On("TemplateNodeInfo").Return(framework.NewTestNodeInfo(node), nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	// Simulate an error when trying to decrease target size
	mockedNodeGroup.On("DecreaseTargetSize", -4).Return(fmt.Errorf("cloud provider error"))
	provider.InsertNodeGroup(mockedNodeGroup)

	// set up a fake recorder to capture events so we can assert on them later
	fakeClient := &fake.Clientset{}
	fakeRecorder := kube_record.NewFakeRecorder(10)
	fakeLogRecorder, err := utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, true, "my-cool-configmap")
	assert.Nil(t, err)

	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := newTestClusterStateRegistry(
		provider,
		fakeLogRecorder,
		withMetrics(mockMetrics, provider),
		WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}),
		withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry),
	)

	// Register scale up that started 3 minutes ago (exceeded 2 min max provision time)
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 4, now.Add(-3*time.Minute))

	// UpdateNodes should detect the timeout and attempt to call DecreaseTargetSize
	err = clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{}, now)
	assert.NoError(t, err)

	// Verify DecreaseTargetSize was called even though it returned an error
	mockedNodeGroup.AssertCalled(t, "DecreaseTargetSize", -4)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")

	// Verify the error path was reached: DecreaseTargetSize was called exactly once
	// and despite its error, the scale-up request was still cleaned up
	mockedNodeGroup.AssertNumberOfCalls(t, "DecreaseTargetSize", 1)

	// verify two events were recorded: one for `ScaleUpTimeOut` and one for the `FailedToRevertScaleUp` error
	expectedErrors := []string{
		"Warning ScaleUpTimedOut Nodes added to group ng1 failed to register within 3m0s",
		"Warning FailedToRevertScaleUp Failed to decrease target size for group ng1 after scale-up timeout: cloud provider error",
	}

	for i := range len(expectedErrors) {
		select {
		case event := <-fakeRecorder.Events:
			assert.Equal(t, expectedErrors[i], event)
		case <-time.After(1 * time.Second):
			t.Errorf("Expected an event but none was recorded, made it to index %d", i)
		}
	}

	// The scale-up request should still be removed even when DecreaseTargetSize fails
	assert.Nil(t, clusterstate.scaleUpRequests["ng1"])

	failures := clusterstate.GetScaleUpFailures()
	assert.Equal(t, map[string][]scaleupfailures.Record{
		"ng1": {
			{
				ErrorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OtherErrorClass,
					ErrorCode:    string(metrics.Timeout),
					ErrorMessage: "Scale-up timed out for node group ng1 after 3m0s",
				},
				Delta: 4,
				Time:  now,
			},
		},
	}, failures)
}

func TestExpiredScaleUpRevertsPartialIncrease(t *testing.T) {
	now := time.Now()

	// Scenario: requested 4 new nodes, but only 2 came up before timeout.
	// The revert should only decrease by the original increase (4), not by the
	// current target size, because the code uses the recorded Increase value.
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockedNodeGroup := &mockprovider.NodeGroup{}
	mockedNodeGroup.On("Id").Return("ng1")
	// 2 of 4 requested nodes are now running
	mockedNodeGroup.On("Nodes").Return([]cloudprovider.Instance{
		{Id: "ng1_1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
		{Id: "ng1_2", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
	}, nil)
	mockedNodeGroup.On("Autoprovisioned").Return(false)
	mockedNodeGroup.On("TargetSize").Return(5, nil) // original 1 + 4 requested = target 5
	node := BuildTestNode("ng1_1", 1000, 1000)
	SetNodeReadyState(node, true, now.Add(-2*time.Minute))
	node2 := BuildTestNode("ng1_2", 1000, 1000)
	SetNodeReadyState(node2, true, now.Add(-2*time.Minute))
	mockedNodeGroup.On("TemplateNodeInfo").Return(framework.NewTestNodeInfo(node), nil)
	mockedNodeGroup.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	mockedNodeGroup.On("DecreaseTargetSize", -4).Return(nil)
	provider.InsertNodeGroup(mockedNodeGroup)

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterFailedScaleUp", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return()
	mockMetrics.On("RegisterFailedNodeCreations", mock.Anything, mock.Anything).Return()
	scaleUpFailuresRegistry := scaleupfailures.NewRegistry()
	clusterstate := newTestClusterStateRegistry(
		provider,
		fakeLogRecorder,
		withMetrics(mockMetrics, provider),
		WithConfig(ClusterStateRegistryConfig{
			MaxTotalUnreadyPercentage: 10,
			OkTotalUnreadyCount:       1,
		}),
		withNotifiedScaleUpFailuresRegistry(scaleUpFailuresRegistry),
	)

	// Register scale up requesting 4 nodes that started 3 minutes ago
	clusterstate.RegisterScaleUp(context.Background(), mockedNodeGroup, 4, now.Add(-3*time.Minute))

	// UpdateNodes should detect the timeout and revert the _entire_ recorded increase
	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{node, node2}, now)
	assert.NoError(t, err)

	// Verify DecreaseTargetSize was called with the full original increase,
	// even though 2 nodes came up out of the 4
	mockedNodeGroup.AssertCalled(t, "DecreaseTargetSize", -4)
	mockMetrics.AssertCalled(t, "RegisterFailedScaleUp", metrics.Timeout, "", "", "")

	// Verify the scale-up request was removed
	assert.Nil(t, clusterstate.scaleUpRequests["ng1"])

	failures := clusterstate.GetScaleUpFailures()
	assert.Equal(t, map[string][]scaleupfailures.Record{
		"ng1": {
			{
				ErrorInfo: cloudprovider.InstanceErrorInfo{
					ErrorClass:   cloudprovider.OtherErrorClass,
					ErrorCode:    string(metrics.Timeout),
					ErrorMessage: "Scale-up timed out for node group ng1 after 3m0s",
				},
				Delta: 4,
				Time:  now,
			},
		},
	}, failures)
}

// withNotifiedScaleUpFailuresRegistry sets ScaleUpFailures registry for the ClusterStateRegistry and registers it in the list of observers.
// The only differtence wrt WithScaleUpFailuresRegistry() is that is autoregisters the scale up failures registry.
func withNotifiedScaleUpFailuresRegistry(r *scaleupfailures.Registry) Option {
	return func(o *options) {
		o.scaleUpFailures = r
		o.scaleStateNotifier.Register(r)
	}
}

// withMetrics sets the metrics for the ClusterStateRegistry.
func withMetrics(m *mockMetrics, cloudProvider cloudprovider.CloudProvider) Option {
	return func(o *options) {
		metricProducer := nodegroupchange.NewNodeGroupChangeMetricsProducer(cloudProvider, m, &emptyTemplateNodeInfoRegistry{})
		o.scaleStateNotifier.Register(metricProducer)
	}
}

// newTestClusterStateRegistry creates new ClusterStateRegistry object and registers mock metrics observers.
func newTestClusterStateRegistry(cloudProvider cloudprovider.CloudProvider, logRecorder *utils.LogEventRecorder, opts ...Option) *ClusterStateRegistry {
	nodeGroupConfigProcessor := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 2 * time.Minute})
	return NewNotifiedClusterStateRegistry(cloudProvider, logRecorder, newBackoff(), nodeGroupConfigProcessor, &emptyTemplateNodeInfoRegistry{}, opts...)
}

func failingTargetSizeNodeGroup(id string, targetSizeErr error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize", mock.Anything).Return(0, targetSizeErr)
	ng.On("Nodes", mock.Anything).Return([]cloudprovider.Instance{}, nil)
	ng.On("Autoprovisioned").Return(false)
	ng.On("GetOptions", mock.Anything).Return(&config.NodeGroupAutoscalingOptions{}, nil)
	return ng
}

func TestGetTargetSizesContinuesOnPartialFailure(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("healthy", 1, 10, 5)
	provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", fmt.Errorf("could not find vmss: broken")))

	sizes, err := getTargetSizes(context.Background(), provider)
	assert.ErrorContains(t, err, "node group broken")
	assert.Equal(t, map[string]int{"healthy": 5}, sizes)
}

func TestGetTargetSizesAllFail(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", fmt.Errorf("could not find vmss: broken")))

	sizes, err := getTargetSizes(context.Background(), provider)
	assert.ErrorContains(t, err, "node group broken")
	assert.Empty(t, sizes)
}

func TestUpdateNodesContinuesWhenOneNodeGroupTargetSizeFails(t *testing.T) {
	now := time.Now()
	ng1_1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(ng1_1, true, now.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 5)
	provider.AddNode("ng1", ng1_1)
	provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", fmt.Errorf("could not find vmss: broken")))

	fakeClient := &fake.Clientset{}
	fakeLogRecorder, _ := utils.NewStatusMapRecorder(fakeClient, "kube-system", kube_record.NewFakeRecorder(5), false, "my-cool-configmap")
	clusterstate := newTestClusterStateRegistry(provider, fakeLogRecorder)

	err := clusterstate.UpdateNodes(context.Background(), []*apiv1.Node{ng1_1}, now)
	assert.NoError(t, err)
	_, targetSize := clusterstate.GetAutoscaledNodesCount()
	assert.Equal(t, 5, targetSize)
}
