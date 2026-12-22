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

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

func TestReadinessClone(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	orig := Readiness{
		Ready:            []string{"ready-1"},
		Unready:          []string{"unready-1"},
		Deleted:          []string{"deleted-1"},
		NotStarted:       []string{"not-started-1"},
		Suspended:        []string{"suspended-1"},
		Registered:       []string{"ready-1", "unready-1", "deleted-1", "not-started-1", "suspended-1"},
		LongUnregistered: []string{"long-unreg-1"},
		Unregistered:     []string{"unreg-1"},
		ResourceUnready:  []string{"res-unready-1"},
		Time:             now,
	}

	cloned := orig.Clone()
	assert.Equal(t, now, cloned.Time)

	cloned.Ready[0] = "mutated"
	cloned.Unready[0] = "mutated"
	cloned.Deleted[0] = "mutated"
	cloned.NotStarted[0] = "mutated"
	cloned.Suspended[0] = "mutated"
	cloned.Registered[0] = "mutated"
	cloned.LongUnregistered[0] = "mutated"
	cloned.Unregistered[0] = "mutated"
	cloned.ResourceUnready[0] = "mutated"

	assert.Equal(t, []string{"ready-1"}, orig.Ready)
	assert.Equal(t, []string{"unready-1"}, orig.Unready)
	assert.Equal(t, []string{"deleted-1"}, orig.Deleted)
	assert.Equal(t, []string{"not-started-1"}, orig.NotStarted)
	assert.Equal(t, []string{"suspended-1"}, orig.Suspended)
	assert.Equal(t, []string{"ready-1", "unready-1", "deleted-1", "not-started-1", "suspended-1"}, orig.Registered)
	assert.Equal(t, []string{"long-unreg-1"}, orig.LongUnregistered)
	assert.Equal(t, []string{"unreg-1"}, orig.Unregistered)
	assert.Equal(t, []string{"res-unready-1"}, orig.ResourceUnready)
}

func TestFakeNode(t *testing.T) {
	node := FakeNode(cloudprovider.Instance{Id: "provider://ng1-inst-1"}, cloudprovider.FakeNodeUnregistered)
	assert.Equal(t, "provider://ng1-inst-1", node.Name)
	assert.Equal(t, "provider://ng1-inst-1", node.Spec.ProviderID)
	assert.Equal(t, cloudprovider.FakeNodeUnregistered, node.Annotations[cloudprovider.FakeNodeReasonAnnotation])
}

func TestObservationHelpers(t *testing.T) {
	t.Run("nil receiver returns empty non-nil collections", func(t *testing.T) {
		var nilObs *Observation
		assert.NotNil(t, nilObs.UnregisteredNodesList())
		assert.Empty(t, nilObs.UnregisteredNodesList())
		assert.NotNil(t, nilObs.CreatedNodesWithErrors())
		assert.Empty(t, nilObs.CreatedNodesWithErrors())
	})

	t.Run("UnregisteredNodesList deep-copies Node pointers", func(t *testing.T) {
		now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		origNode := FakeNode(cloudprovider.Instance{Id: "inst-1"}, cloudprovider.FakeNodeUnregistered)
		obs := &Observation{
			UnregisteredNodes: map[string]UnregisteredNode{
				"inst-1": {Node: origNode, UnregisteredSince: now},
			},
		}

		list := obs.UnregisteredNodesList()
		assert.Len(t, list, 1)
		list[0].Node.Name = "mutated"
		list[0].Node.Annotations["extra"] = "bad"
		assert.Equal(t, "inst-1", obs.UnregisteredNodes["inst-1"].Node.Name)
		assert.NotContains(t, obs.UnregisteredNodes["inst-1"].Node.Annotations, "extra")
	})

	t.Run("CreatedNodesWithErrors filters creating instances with ErrorInfo", func(t *testing.T) {
		obs := &Observation{
			Instances: map[string][]cloudprovider.Instance{
				"ng1": {
					{Id: "running-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
					{Id: "creating-ok", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
					{Id: "deleting-err", Status: &cloudprovider.InstanceStatus{
						State:     cloudprovider.InstanceDeleting,
						ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorCode: "ERR"},
					}},
					{Id: "creating-err", Status: &cloudprovider.InstanceStatus{
						State:     cloudprovider.InstanceCreating,
						ErrorInfo: &cloudprovider.InstanceErrorInfo{ErrorCode: "STOCKOUT"},
					}},
				},
			},
		}

		got := obs.CreatedNodesWithErrors()
		assert.Len(t, got["ng1"], 1)
		assert.Equal(t, "creating-err", got["ng1"][0].Name)
		assert.Equal(t, cloudprovider.FakeNodeCreateError, got["ng1"][0].Annotations[cloudprovider.FakeNodeReasonAnnotation])
	})
}
