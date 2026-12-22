/*
Copyright The Kubernetes Authors.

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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

func TestClassifyRegisteredNode(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	startupWindow := 15 * time.Minute

	nodeWith := func(created time.Time, conditions ...apiv1.NodeCondition) *apiv1.Node {
		return &apiv1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "node-1",
				CreationTimestamp: metav1.NewTime(created),
			},
			Status: apiv1.NodeStatus{
				Conditions: conditions,
			},
		}
	}

	suspendedCond := apiv1.NodeCondition{
		Type:   apiv1.NodeConditionType(suspendedNodeCondition),
		Status: apiv1.ConditionTrue,
	}
	readyCond := apiv1.NodeCondition{
		Type:   apiv1.NodeReady,
		Status: apiv1.ConditionTrue,
	}

	testCases := []struct {
		name  string
		node  *apiv1.Node
		input registeredNodeClassificationInput
		want  registeredNodeState
	}{
		{
			name: "deleted takes precedence over suspended and ready",
			node: nodeWith(now.Add(-time.Minute), suspendedCond, readyCond),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				isDeleted:          true,
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredDeleted,
		},
		{
			name: "suspended takes precedence over ready",
			node: nodeWith(now.Add(-time.Hour), suspendedCond, readyCond),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredSuspended,
		},
		{
			name: "suspended takes precedence over not started",
			node: nodeWith(now.Add(-time.Minute), suspendedCond),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: false},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredSuspended,
		},
		{
			name: "ready node within startup window",
			node: nodeWith(now.Add(-time.Minute), readyCond),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredReady,
		},
		{
			name: "ready node past startup window",
			node: nodeWith(now.Add(-time.Hour), readyCond),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredReady,
		},
		{
			name: "unready node strictly within startup window (1ns remaining) is not started",
			node: nodeWith(now.Add(-startupWindow + time.Nanosecond)),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: false},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredNotStarted,
		},
		{
			name: "unready node at exact startup boundary is unready",
			node: nodeWith(now.Add(-startupWindow)),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: false},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredUnready,
		},
		{
			name: "unready node past startup window with ResourceUnready is unready",
			node: nodeWith(now.Add(-startupWindow - time.Second)),
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: false, Reason: kube_util.ResourceUnready},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredUnready,
		},
		{
			name: "nil node marked deleted returns deleted without panic",
			node: nil,
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				isDeleted:          true,
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredDeleted,
		},
		{
			name: "nil node marked ready returns ready without panic",
			node: nil,
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: true},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredReady,
		},
		{
			name: "nil node marked unready returns unready without panic",
			node: nil,
			input: registeredNodeClassificationInput{
				readiness:          kube_util.NodeReadiness{Ready: false},
				maxNodeStartupTime: startupWindow,
				now:                now,
			},
			want: registeredUnready,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, classifyRegisteredNode(tc.node, tc.input))
		})
	}
}

func TestIsSuspendedNodeEdgeCases(t *testing.T) {
	assert.False(t, isSuspendedNode(nil))
	assert.False(t, isSuspendedNode(&apiv1.Node{
		Status: apiv1.NodeStatus{
			Conditions: []apiv1.NodeCondition{
				{Type: suspendedNodeCondition, Status: apiv1.ConditionUnknown},
			},
		},
	}))
	assert.True(t, isSuspendedNode(&apiv1.Node{
		Status: apiv1.NodeStatus{
			Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeReady, Status: apiv1.ConditionTrue},
				{Type: suspendedNodeCondition, Status: apiv1.ConditionTrue},
			},
		},
	}))
}

func TestFindNotRegisteredNodes(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	registered := &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "k8s-node-1"},
		Spec:       apiv1.NodeSpec{ProviderID: "inst-registered"},
	}

	instances := map[string][]cloudprovider.Instance{
		"ng1": {
			{Id: "inst-registered"},
			{Id: "inst-nil-status"},
			{Id: "inst-creating", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
			{Id: "inst-deleting", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting}},
			{Id: "inst-error", Status: &cloudprovider.InstanceStatus{
				State:     cloudprovider.InstanceCreating,
				ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorCode: "STOCKOUT"},
			}},
		},
	}

	got := findNotRegisteredNodes([]*apiv1.Node{nil, registered}, instances, now)
	require.Len(t, got, 2)
	names := []string{got[0].Node.Name, got[1].Node.Name}
	assert.ElementsMatch(t, []string{"inst-nil-status", "inst-creating"}, names)
	for _, u := range got {
		assert.Equal(t, now, u.UnregisteredSince)
		assert.Equal(t, cloudprovider.FakeNodeUnregistered, u.Node.Annotations[cloudprovider.FakeNodeReasonAnnotation])
	}
}

func TestClassifyNodes(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	makeNode := func(name string, created time.Time, ready bool, reason string) *apiv1.Node {
		status := apiv1.ConditionFalse
		if ready {
			status = apiv1.ConditionTrue
		}
		return &apiv1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				CreationTimestamp: metav1.NewTime(created),
			},
			Status: apiv1.NodeStatus{
				Conditions: []apiv1.NodeCondition{{Type: apiv1.NodeReady, Status: status, Reason: reason}},
			},
		}
	}

	// ng-zero explicitly sets MaxNodeStartupTime == 0: must be honored (not replaced with 15m default).
	zeroStartupNode := makeNode("zero-1", now.Add(-10*time.Second), false, string(kube_util.ResourceUnready))
	// ng-default omits MaxNodeStartupTime: falls back to 15m default -> NotStarted.
	defaultStartupNode := makeNode("def-1", now.Add(-5*time.Minute), false, "")
	// unmanaged node (not in nodeGroupIDByNodeName): only counted in total.
	unmanagedReady := makeNode("unmanaged-1", now.Add(-time.Hour), true, "")
	// deleted node in ng-default.
	deletedNode := makeNode("del-1", now.Add(-time.Minute), true, "")

	// Unregistered boundary: exact provisionTime == now -> Unregistered; strictly before -> LongUnregistered.
	unregExact := FakeNode(cloudprovider.Instance{Id: "unreg-exact"}, cloudprovider.FakeNodeUnregistered)
	unregLong := FakeNode(cloudprovider.Instance{Id: "unreg-long"}, cloudprovider.FakeNodeUnregistered)
	unregSkipped := FakeNode(cloudprovider.Instance{Id: "unreg-skipped"}, cloudprovider.FakeNodeUnregistered)

	perNg, total := classifyNodes(ctx, nodeReadinessInput{
		nodes: []*apiv1.Node{nil, zeroStartupNode, defaultStartupNode, unmanagedReady, deletedNode},
		unregisteredNodes: map[string]UnregisteredNode{
			"unreg-exact":   {Node: unregExact, UnregisteredSince: now.Add(-10 * time.Minute)},
			"unreg-long":    {Node: unregLong, UnregisteredSince: now.Add(-10*time.Minute - time.Nanosecond)},
			"unreg-skipped": {Node: unregSkipped, UnregisteredSince: now.Add(-time.Hour)},
		},
		deletedNodes:              map[string]struct{}{"del-1": {}},
		defaultMaxNodeStartupTime: 0, // <= 0 falls back to MaxNodeStartupTime (15m)
		now:                       now,
		nodeGroupIDByNodeName: map[string]string{
			"zero-1": "ng-zero",
			"def-1":  "ng-default",
			"del-1":  "ng-default",
		},
		maxNodeStartupTime: map[string]time.Duration{
			"ng-zero": 0, // explicit 0 must be honored
		},
		unregGroupIDByName: map[string]string{
			"unreg-exact": "ng-unreg",
			"unreg-long":  "ng-unreg",
			// unreg-skipped omitted (simulates NodeGroupForNode nil/error or nil TimeoutConfig)
		},
		maxNodeProvisionTime: map[string]time.Duration{
			"ng-unreg": 10 * time.Minute,
		},
	})

	assert.Equal(t, now, total.Time)
	assert.Equal(t, []string{"unmanaged-1"}, total.Ready)
	assert.Equal(t, []string{"def-1"}, total.NotStarted)
	assert.Equal(t, []string{"zero-1"}, total.Unready)
	assert.Equal(t, []string{"zero-1"}, total.ResourceUnready)
	assert.Equal(t, []string{"del-1"}, total.Deleted)
	assert.Equal(t, []string{"unreg-exact"}, total.Unregistered)
	assert.Equal(t, []string{"unreg-long"}, total.LongUnregistered)

	assert.Equal(t, now, perNg["ng-zero"].Time)
	assert.Equal(t, []string{"zero-1"}, perNg["ng-zero"].Unready)
	assert.Equal(t, []string{"zero-1"}, perNg["ng-zero"].ResourceUnready)

	assert.Equal(t, now, perNg["ng-default"].Time)
	assert.Equal(t, []string{"def-1"}, perNg["ng-default"].NotStarted)
	assert.Equal(t, []string{"del-1"}, perNg["ng-default"].Deleted)

	assert.Equal(t, now, perNg["ng-unreg"].Time)
	assert.Equal(t, []string{"unreg-exact"}, perNg["ng-unreg"].Unregistered)
	assert.Equal(t, []string{"unreg-long"}, perNg["ng-unreg"].LongUnregistered)
}
