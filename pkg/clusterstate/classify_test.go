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
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
