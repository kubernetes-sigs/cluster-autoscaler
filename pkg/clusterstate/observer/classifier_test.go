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

package observer

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func makeClassifierTestNode(name, providerID string, creationTime time.Time, suspended bool) *apiv1.Node {
	n := &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.Time{Time: creationTime},
		},
		Spec: apiv1.NodeSpec{
			ProviderID: providerID,
		},
	}
	if suspended {
		n.Status.Conditions = append(n.Status.Conditions, apiv1.NodeCondition{
			Type:   apiv1.NodeConditionType(suspendedNodeCondition),
			Status: apiv1.ConditionTrue,
		})
	}
	return n
}

func TestIsSuspendedNode(t *testing.T) {
	testCases := []struct {
		name string
		node *apiv1.Node
		want bool
	}{
		{
			name: "nil node",
			node: nil,
			want: false,
		},
		{
			name: "Suspended=True",
			node: &apiv1.Node{Status: apiv1.NodeStatus{Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionTrue},
			}}},
			want: true,
		},
		{
			name: "Suspended=True alongside Ready=True",
			node: &apiv1.Node{Status: apiv1.NodeStatus{Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeReady, Status: apiv1.ConditionTrue},
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionTrue},
			}}},
			want: true,
		},
		{
			name: "Suspended=False",
			node: &apiv1.Node{Status: apiv1.NodeStatus{Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionFalse},
			}}},
			want: false,
		},
		{
			name: "Suspended=Unknown",
			node: &apiv1.Node{Status: apiv1.NodeStatus{Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeConditionType(suspendedNodeCondition), Status: apiv1.ConditionUnknown},
			}}},
			want: false,
		},
		{
			name: "unrelated Ready=True condition",
			node: &apiv1.Node{Status: apiv1.NodeStatus{Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeReady, Status: apiv1.ConditionTrue},
			}}},
			want: false,
		},
		{
			name: "no conditions",
			node: &apiv1.Node{},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isSuspendedNode(tc.node))
		})
	}
}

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

func TestClassifyNodesRegistered(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	startup := 15 * time.Minute

	testCases := []struct {
		name         string
		registered   []registeredNodeInput
		wantPerNG    map[string]Readiness
		wantTotal    Readiness
		wantAbsentNG []string
	}{
		{
			name:         "empty inputs",
			registered:   nil,
			wantPerNG:    map[string]Readiness{},
			wantTotal:    Readiness{Time: now},
			wantAbsentNG: []string{"ng1", ""},
		},
		{
			name: "all registered node states and precedence",
			registered: []registeredNodeInput{
				{
					// Deleted takes precedence over Suspended and Ready.
					node:               makeClassifierTestNode("deleted-node", "p1", now.Add(-1*time.Minute), true),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
					isDeleted:          true,
				},
				{
					// Suspended takes precedence over Ready and NotStarted.
					node:               makeClassifierTestNode("suspended-node", "p2", now.Add(-1*time.Minute), true),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
					isDeleted:          false,
				},
				{
					// Ready takes precedence over NotStarted.
					node:               makeClassifierTestNode("ready-node", "p3", now.Add(-1*time.Minute), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
				},
				{
					// NotStarted: created within startup window; ResourceUnready reason should NOT be recorded.
					node:               makeClassifierTestNode("not-started-node", "p4", now.Add(-startup+time.Nanosecond), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: false, Reason: kube_util.ResourceUnready},
					maxNodeStartupTime: startup,
				},
				{
					// Exact boundary: CreationTimestamp + maxNodeStartupTime == currentTime -> Unready (not After).
					node:               makeClassifierTestNode("boundary-unready-node", "p5", now.Add(-startup), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: false},
					maxNodeStartupTime: startup,
				},
				{
					// Unready due to missing resources -> in both Unready and ResourceUnready.
					node:               makeClassifierTestNode("resource-unready-node", "p6", now.Add(-20*time.Minute), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: false, Reason: kube_util.ResourceUnready},
					maxNodeStartupTime: startup,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered:      []string{"deleted-node", "suspended-node", "ready-node", "not-started-node", "boundary-unready-node", "resource-unready-node"},
					Deleted:         []string{"deleted-node"},
					Suspended:       []string{"suspended-node"},
					Ready:           []string{"ready-node"},
					NotStarted:      []string{"not-started-node"},
					Unready:         []string{"boundary-unready-node", "resource-unready-node"},
					ResourceUnready: []string{"resource-unready-node"},
					Time:            now,
				},
			},
			wantTotal: Readiness{
				Registered:      []string{"deleted-node", "suspended-node", "ready-node", "not-started-node", "boundary-unready-node", "resource-unready-node"},
				Deleted:         []string{"deleted-node"},
				Suspended:       []string{"suspended-node"},
				Ready:           []string{"ready-node"},
				NotStarted:      []string{"not-started-node"},
				Unready:         []string{"boundary-unready-node", "resource-unready-node"},
				ResourceUnready: []string{"resource-unready-node"},
				Time:            now,
			},
		},
		{
			name: "unmanaged node counted in total only",
			registered: []registeredNodeInput{
				{
					node:               makeClassifierTestNode("managed-ready", "p1", now.Add(-20*time.Minute), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
				},
				{
					node:               makeClassifierTestNode("unmanaged-unready", "p2", now.Add(-20*time.Minute), false),
					nodeGroupID:        "",
					readiness:          kube_util.NodeReadiness{Ready: false},
					maxNodeStartupTime: startup,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered: []string{"managed-ready"},
					Ready:      []string{"managed-ready"},
					Time:       now,
				},
			},
			wantTotal: Readiness{
				Registered: []string{"managed-ready", "unmanaged-unready"},
				Ready:      []string{"managed-ready"},
				Unready:    []string{"unmanaged-unready"},
				Time:       now,
			},
			wantAbsentNG: []string{"", "ng2"},
		},
		{
			name: "nil registered node is safely skipped without panic or phantom readiness entry",
			registered: []registeredNodeInput{
				{
					node:               nil,
					nodeGroupID:        "ng-nil",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
				},
				{
					node:               makeClassifierTestNode("ng1-ready", "p1", now.Add(-time.Minute), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: startup,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered: []string{"ng1-ready"},
					Ready:      []string{"ng1-ready"},
					Time:       now,
				},
			},
			wantTotal: Readiness{
				Registered: []string{"ng1-ready"},
				Ready:      []string{"ng1-ready"},
				Time:       now,
			},
			wantAbsentNG: []string{"ng-nil"},
		},
		{
			name: "per-node startup time respected independently",
			registered: []registeredNodeInput{
				{
					node:               makeClassifierTestNode("ng1-long-startup", "p1", now.Add(-20*time.Minute), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: false},
					maxNodeStartupTime: 30 * time.Minute,
				},
				{
					node:               makeClassifierTestNode("ng2-short-startup", "p2", now.Add(-20*time.Minute), false),
					nodeGroupID:        "ng2",
					readiness:          kube_util.NodeReadiness{Ready: false},
					maxNodeStartupTime: 10 * time.Minute,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered: []string{"ng1-long-startup"},
					NotStarted: []string{"ng1-long-startup"},
					Time:       now,
				},
				"ng2": {
					Registered: []string{"ng2-short-startup"},
					Unready:    []string{"ng2-short-startup"},
					Time:       now,
				},
			},
			wantTotal: Readiness{
				Registered: []string{"ng1-long-startup", "ng2-short-startup"},
				NotStarted: []string{"ng1-long-startup"},
				Unready:    []string{"ng2-short-startup"},
				Time:       now,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotPerNG, gotTotal := classifyNodes(tc.registered, nil, now)
			assert.Equal(t, tc.wantPerNG, gotPerNG)
			assert.Equal(t, tc.wantTotal, gotTotal)
			for _, absent := range tc.wantAbsentNG {
				_, exists := gotPerNG[absent]
				assert.False(t, exists, "expected node group %q to be absent from perNodeGroup", absent)
			}
		})
	}
}

func TestClassifyNodesUnregistered(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	provision := 10 * time.Minute

	makeUnregistered := func(name string, since time.Time) UnregisteredNode {
		return UnregisteredNode{
			Node:              FakeNode(cloudprovider.Instance{Id: name}, cloudprovider.FakeNodeUnregistered),
			UnregisteredSince: since,
		}
	}

	testCases := []struct {
		name         string
		registered   []registeredNodeInput
		unregistered []unregisteredNodeInput
		wantPerNG    map[string]Readiness
		wantTotal    Readiness
		wantAbsentNG []string
	}{
		{
			name: "unregistered vs long unregistered including exact boundary",
			unregistered: []unregisteredNodeInput{
				{
					// Recently unregistered -> Unregistered.
					node:                 makeUnregistered("recent-unreg", now.Add(-5*time.Minute)),
					nodeGroupID:          "ng1",
					maxNodeProvisionTime: provision,
				},
				{
					// Exact boundary: UnregisteredSince + maxNodeProvisionTime == currentTime -> Unregistered (not Before).
					node:                 makeUnregistered("boundary-unreg", now.Add(-provision)),
					nodeGroupID:          "ng1",
					maxNodeProvisionTime: provision,
				},
				{
					// 1ns past boundary -> LongUnregistered.
					node:                 makeUnregistered("long-unreg", now.Add(-provision-time.Nanosecond)),
					nodeGroupID:          "ng1",
					maxNodeProvisionTime: provision,
				},
				{
					// Nil node pointer is safely skipped without panic.
					node:                 UnregisteredNode{Node: nil, UnregisteredSince: now.Add(-time.Hour)},
					nodeGroupID:          "ng-nil",
					maxNodeProvisionTime: provision,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Unregistered:     []string{"recent-unreg", "boundary-unreg"},
					LongUnregistered: []string{"long-unreg"},
					Time:             now,
				},
			},
			wantTotal: Readiness{
				Unregistered:     []string{"recent-unreg", "boundary-unreg"},
				LongUnregistered: []string{"long-unreg"},
				Time:             now,
			},
			wantAbsentNG: []string{"ng-empty", "ng-nil", ""},
		},
		{
			name: "combined registered and unregistered across node groups",
			registered: []registeredNodeInput{
				{
					node:               makeClassifierTestNode("ng1-ready", "ng1-ready", now.Add(-time.Hour), false),
					nodeGroupID:        "ng1",
					readiness:          kube_util.NodeReadiness{Ready: true},
					maxNodeStartupTime: MaxNodeStartupTime,
				},
			},
			unregistered: []unregisteredNodeInput{
				{
					node:                 makeUnregistered("ng1-unreg", now.Add(-time.Minute)),
					nodeGroupID:          "ng1",
					maxNodeProvisionTime: provision,
				},
				{
					node:                 makeUnregistered("ng2-long-unreg", now.Add(-20*time.Minute)),
					nodeGroupID:          "ng2",
					maxNodeProvisionTime: provision,
				},
				{
					// Empty nodeGroupID is counted in total only, not added to perNodeGroup.
					node:                 makeUnregistered("unmanaged-unreg", now.Add(-time.Minute)),
					nodeGroupID:          "",
					maxNodeProvisionTime: provision,
				},
			},
			wantPerNG: map[string]Readiness{
				"ng1": {
					Registered:   []string{"ng1-ready"},
					Ready:        []string{"ng1-ready"},
					Unregistered: []string{"ng1-unreg"},
					Time:         now,
				},
				"ng2": {
					LongUnregistered: []string{"ng2-long-unreg"},
					Time:             now,
				},
			},
			wantTotal: Readiness{
				Registered:       []string{"ng1-ready"},
				Ready:            []string{"ng1-ready"},
				Unregistered:     []string{"ng1-unreg", "unmanaged-unreg"},
				LongUnregistered: []string{"ng2-long-unreg"},
				Time:             now,
			},
			wantAbsentNG: []string{"ng3", ""},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			gotPerNG, gotTotal := classifyNodes(tc.registered, tc.unregistered, now)
			assert.Equal(t, tc.wantPerNG, gotPerNG)
			assert.Equal(t, tc.wantTotal, gotTotal)
			for _, absent := range tc.wantAbsentNG {
				_, exists := gotPerNG[absent]
				assert.False(t, exists, "expected node group %q to be absent from perNodeGroup", absent)
			}
		})
	}
}

func TestExpectedToRegister(t *testing.T) {
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA_EXCEEDED",
		ErrorMessage: "quota exceeded",
	}

	testCases := []struct {
		name     string
		instance cloudprovider.Instance
		want     bool
	}{
		{
			name:     "nil status",
			instance: cloudprovider.Instance{Id: "i-nil", Status: nil},
			want:     true,
		},
		{
			name: "running without error",
			instance: cloudprovider.Instance{
				Id:     "i-running",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning},
			},
			want: true,
		},
		{
			name: "running with error",
			instance: cloudprovider.Instance{
				Id:     "i-running-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning, ErrorInfo: errInfo},
			},
			want: false,
		},
		{
			name: "creating without error",
			instance: cloudprovider.Instance{
				Id:     "i-creating",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating},
			},
			want: true,
		},
		{
			name: "creating with error",
			instance: cloudprovider.Instance{
				Id:     "i-creating-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo},
			},
			want: false,
		},
		{
			name: "deleting without error",
			instance: cloudprovider.Instance{
				Id:     "i-deleting",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting},
			},
			want: false,
		},
		{
			name: "deleting with error",
			instance: cloudprovider.Instance{
				Id:     "i-deleting-err",
				Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting, ErrorInfo: errInfo},
			},
			want: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, expectedToRegister(tc.instance))
		})
	}
}

func TestFindNotRegisteredNodes(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "NO_STOCK",
		ErrorMessage: "out of stock",
	}

	testCases := []struct {
		name      string
		allNodes  []*apiv1.Node
		instances map[string][]cloudprovider.Instance
		wantIDs   []string
	}{
		{
			name:      "empty inputs",
			allNodes:  nil,
			instances: nil,
			wantIDs:   []string{},
		},
		{
			name: "matched by ProviderID only; Name-only mismatch remains unregistered",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("node-a", "provider://inst-1", now, false),
				makeClassifierTestNode("provider://inst-2", "provider://different", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "provider://inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "provider://inst-2", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
				},
			},
			wantIDs: []string{"provider://inst-2"},
		},
		{
			name: "filters by expectedToRegister across statuses",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("registered", "inst-registered", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "inst-registered", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "inst-nil-status", Status: nil},
					{Id: "inst-running", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "inst-creating-ok", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
					{Id: "inst-creating-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo}},
					{Id: "inst-deleting", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting}},
				},
			},
			wantIDs: []string{"inst-nil-status", "inst-running", "inst-creating-ok"},
		},
		{
			name: "aggregates unregistered instances across multiple node groups",
			allNodes: []*apiv1.Node{
				makeClassifierTestNode("ng1-reg", "ng1-inst-1", now, false),
				makeClassifierTestNode("ng2-reg", "ng2-inst-1", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "ng1-inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "ng1-inst-2", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
				},
				"ng2": {
					{Id: "ng2-inst-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "ng2-inst-2", Status: nil},
					{Id: "ng2-inst-3", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting}},
				},
			},
			wantIDs: []string{"ng1-inst-2", "ng2-inst-2"},
		},
		{
			name: "nil nodes are skipped and duplicate ProviderIDs and instance IDs are handled",
			allNodes: []*apiv1.Node{
				nil,
				makeClassifierTestNode("dup-a", "inst-dup", now, false),
				makeClassifierTestNode("dup-b", "inst-dup", now, false),
			},
			instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "inst-dup", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "inst-unreg", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
					{Id: "inst-unreg", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
				},
			},
			wantIDs: []string{"inst-unreg", "inst-unreg"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := findNotRegisteredNodes(tc.allNodes, tc.instances, now)
			require.NotNil(t, got)
			gotIDs := make([]string, 0, len(got))
			for _, u := range got {
				assert.Equal(t, now, u.UnregisteredSince)
				require.NotNil(t, u.Node)
				assert.Equal(t, u.Node.Name, u.Node.Spec.ProviderID)
				assert.Equal(t, cloudprovider.FakeNodeUnregistered, u.Node.Annotations[cloudprovider.FakeNodeReasonAnnotation])
				gotIDs = append(gotIDs, u.Node.Name)
			}
			assert.ElementsMatch(t, tc.wantIDs, gotIDs)
		})
	}
}
