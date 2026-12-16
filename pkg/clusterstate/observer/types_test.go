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
)

func TestNilObservationMethods(t *testing.T) {
	var obs *Observation

	upcoming, ok := obs.UpcomingNodeCount("ng1")
	assert.False(t, ok)
	assert.Equal(t, 0, upcoming)

	cur, target := obs.AutoscaledNodesCount()
	assert.Equal(t, 0, cur)
	assert.Equal(t, 0, target)

	unreg := obs.UnregisteredNodesList()
	assert.NotNil(t, unreg)
	assert.Empty(t, unreg)

	errs := obs.CreatedNodesWithErrors()
	assert.NotNil(t, errs)
	assert.Empty(t, errs)

	allTargets := obs.AllTargetSizes()
	assert.NotNil(t, allTargets)
	assert.Empty(t, allTargets)
}

func TestObservationQueryMethods(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA",
		ErrorMessage: "quota exceeded",
	}

	obs := &Observation{
		Time: now,
		TargetSizes: map[string]int{
			"ng1": 5,
			"ng2": 2,
			"ng3": 3, // No readiness entry yet.
		},
		UpcomingNodeGroupTargetSizes: map[string]int{
			"async-ng": 4,
		},
		PerNodeGroupReadiness: map[string]Readiness{
			"ng1": {
				Registered:       []string{"n1", "n2", "n3"},
				Ready:            []string{"n1"},
				NotStarted:       []string{"n2"},
				Suspended:        []string{"n3"},
				LongUnregistered: []string{"u-long"},
			},
			"ng2": {
				Registered: []string{"m1", "m2", "m3"},
				Ready:      []string{"m1", "m2"},
				Unready:    []string{"m3"},
			},
		},
		UnregisteredNodes: map[string]UnregisteredNode{
			"u1": {Node: FakeNode(cloudprovider.Instance{Id: "u1"}, cloudprovider.FakeNodeUnregistered), UnregisteredSince: now},
			"u2": {Node: FakeNode(cloudprovider.Instance{Id: "u2"}, cloudprovider.FakeNodeUnregistered), UnregisteredSince: now.Add(-time.Minute)},
		},
		Instances: map[string][]cloudprovider.Instance{
			"ng1": {
				{Id: "i-nil", Status: nil},
				{Id: "i-ok", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating}},
				{Id: "i-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceCreating, ErrorInfo: errInfo}},
				{Id: "i-run-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning, ErrorInfo: errInfo}},
				{Id: "i-del-err", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceDeleting, ErrorInfo: errInfo}},
			},
		},
	}

	t.Run("UpcomingNodeCount", func(t *testing.T) {
		// ng1: target 5 - (1 ready + 0 unready + 1 suspended + 1 longUnregistered) = 2
		u, ok := obs.UpcomingNodeCount("ng1")
		assert.True(t, ok)
		assert.Equal(t, 2, u)

		// ng2: target 2 - (2 ready + 1 unready) = -1 (preserves signed negative result)
		u, ok = obs.UpcomingNodeCount("ng2")
		assert.True(t, ok)
		assert.Equal(t, -1, u)

		// ng3: no readiness entry -> returns targetSize
		u, ok = obs.UpcomingNodeCount("ng3")
		assert.True(t, ok)
		assert.Equal(t, 3, u)

		// unknown / async group -> not in TargetSizes
		u, ok = obs.UpcomingNodeCount("async-ng")
		assert.False(t, ok)
		assert.Equal(t, 0, u)
	})

	t.Run("AutoscaledNodesCount", func(t *testing.T) {
		// current = (3-1) + (3-0) = 5; target = 5 + 2 + 3 = 10 (excludes async-ng)
		cur, target := obs.AutoscaledNodesCount()
		assert.Equal(t, 5, cur)
		assert.Equal(t, 10, target)
	})

	t.Run("UnregisteredNodesList deep-copies nodes", func(t *testing.T) {
		unregList := obs.UnregisteredNodesList()
		require.Len(t, unregList, 2)
		origName := unregList[0].Node.Name
		unregList[0].Node.Name = "mutated"
		unregList[0].Node.Annotations["extra"] = "mutated"
		assert.Equal(t, origName, obs.UnregisteredNodes[origName].Node.Name)
		assert.NotContains(t, obs.UnregisteredNodes[origName].Node.Annotations, "extra")
	})

	t.Run("CreatedNodesWithErrors", func(t *testing.T) {
		createdErrs := obs.CreatedNodesWithErrors()
		require.Len(t, createdErrs, 1)
		require.Len(t, createdErrs["ng1"], 1)
		assert.Equal(t, "i-err", createdErrs["ng1"][0].Name)
		assert.Equal(t, cloudprovider.FakeNodeCreateError, createdErrs["ng1"][0].Annotations[cloudprovider.FakeNodeReasonAnnotation])
	})

	t.Run("AllTargetSizes merges running and async into fresh map", func(t *testing.T) {
		allTargets := obs.AllTargetSizes()
		assert.Equal(t, map[string]int{
			"ng1":      5,
			"ng2":      2,
			"ng3":      3,
			"async-ng": 4,
		}, allTargets)
		allTargets["mutated"] = 999
		assert.NotContains(t, obs.TargetSizes, "mutated")
		assert.NotContains(t, obs.UpcomingNodeGroupTargetSizes, "mutated")
	})
}

func TestReadinessClone(t *testing.T) {
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	orig := Readiness{
		Ready:            []string{"r1"},
		Unready:          []string{"u1"},
		Deleted:          []string{"d1"},
		NotStarted:       []string{"ns1"},
		Suspended:        []string{"s1"},
		Registered:       []string{"reg1"},
		LongUnregistered: []string{"lu1"},
		Unregistered:     []string{"un1"},
		ResourceUnready:  []string{"ru1"},
		Time:             now,
	}

	cloned := orig.Clone()
	assert.Equal(t, orig, cloned)

	for _, s := range [][]string{
		cloned.Ready,
		cloned.Unready,
		cloned.Deleted,
		cloned.NotStarted,
		cloned.Suspended,
		cloned.Registered,
		cloned.LongUnregistered,
		cloned.Unregistered,
		cloned.ResourceUnready,
	} {
		s[0] = "mutated"
	}

	assert.Equal(t, Readiness{
		Ready:            []string{"r1"},
		Unready:          []string{"u1"},
		Deleted:          []string{"d1"},
		NotStarted:       []string{"ns1"},
		Suspended:        []string{"s1"},
		Registered:       []string{"reg1"},
		LongUnregistered: []string{"lu1"},
		Unregistered:     []string{"un1"},
		ResourceUnready:  []string{"ru1"},
		Time:             now,
	}, orig)
}
