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
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func failingTargetSizeNodeGroup(id string, targetSizeErr error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize").Return(0, targetSizeErr)
	return ng
}

type hookCloudProvider struct {
	cloudprovider.CloudProvider
	onNodeGroups func()
}

func (p *hookCloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	if p.onNodeGroups != nil {
		p.onNodeGroups()
	}
	return p.CloudProvider.NodeGroups(ctx)
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and upcoming node groups and updates Latest", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		optionApplied := false
		o := New(provider, nil, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}), func(*ClusterObserver) {
			optionApplied = true
		})
		assert.True(t, optionApplied)
		assert.Nil(t, o.Latest())

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, sets.New("upcoming-ng"), obs.UpcomingNodeGroupIDs)
		assert.Equal(t, map[string]int{"running-ng": 3}, obs.RunningTargetSizes)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.TargetSizes)
		assert.Same(t, obs, o.Latest())
	})

	t.Run("empty provider returns empty non-nil maps", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.NotNil(t, obs.TargetSizes)
		assert.NotNil(t, obs.RunningTargetSizes)
		assert.Empty(t, obs.TargetSizes)
		assert.Empty(t, obs.RunningNodeGroups)
	})

	t.Run("partial TargetSize failure returns partial snapshot and joined errors", func(t *testing.T) {
		err1 := errors.New("could not find vmss: broken-1")
		err2 := errors.New("rate limit exceeded")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 1, 10, 5)
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-1", err1))
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-2", err2))

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, err1)
		assert.ErrorIs(t, err, err2)
		assert.ErrorContains(t, err, "node group broken-1")
		assert.ErrorContains(t, err, "node group broken-2")
		require.NotNil(t, obs)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.RunningTargetSizes)
		assert.Len(t, obs.RunningNodeGroups, 3)
	})

	t.Run("total TargetSize failure returns empty non-nil target sizes without overwriting Latest", func(t *testing.T) {
		errBroken := errors.New("could not find vmss: broken")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", errBroken))

		o := New(provider)
		prev := &Observation{TargetSizes: map[string]int{"prev": 3}}
		o.latest.Store(prev)

		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errBroken)
		assert.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.NotNil(t, obs.TargetSizes)
		assert.Empty(t, obs.TargetSizes)
		assert.Same(t, prev, o.Latest())
	})

	t.Run("carries forward non-target-size fields from previous Latest", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 4)

		now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
		o := New(provider)
		prev := &Observation{
			AutoscaledNodeGroupsCount:      2,
			AutoprovisionedNodeGroupsCount: 1,
			TotalReadiness:                 Readiness{Ready: []string{"n1"}, Time: now},
			PerNodeGroupReadiness:          map[string]Readiness{"ng1": {Ready: []string{"n1"}, Time: now}},
			UnregisteredNodes:              map[string]UnregisteredNode{"u1": {UnregisteredSince: now}},
			DeletedNodes:                   sets.New("d1"),
			Instances:                      map[string][]cloudprovider.Instance{"ng1": {{Id: "n1"}}},
			PreviousInstances:              map[string][]cloudprovider.Instance{"ng1": {{Id: "n0"}}},
			ObservedAt:                     now,
		}
		o.latest.Store(prev)

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.NotSame(t, prev, obs)
		assert.Nil(t, prev.TargetSizes)
		assert.Equal(t, map[string]int{"ng1": 4}, obs.TargetSizes)
		assert.Equal(t, 2, obs.AutoscaledNodeGroupsCount)
		assert.Equal(t, 1, obs.AutoprovisionedNodeGroupsCount)
		assert.Equal(t, prev.TotalReadiness, obs.TotalReadiness)
		assert.Equal(t, prev.PerNodeGroupReadiness, obs.PerNodeGroupReadiness)
		assert.Equal(t, prev.UnregisteredNodes, obs.UnregisteredNodes)
		assert.Equal(t, prev.DeletedNodes, obs.DeletedNodes)
		assert.Equal(t, prev.Instances, obs.Instances)
		assert.Equal(t, prev.PreviousInstances, obs.PreviousInstances)
		assert.Equal(t, now, obs.ObservedAt)
	})

	t.Run("stale RefreshTargetSizes does not overwrite a newer Latest observation", func(t *testing.T) {
		base := testprovider.NewTestCloudProviderBuilder().Build()
		base.AddNodeGroup("ng1", 0, 10, 1)

		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var callCount atomic.Int32
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func() {
				if callCount.Add(1) == 1 {
					close(firstEntered)
					<-releaseFirst
				}
			},
		}

		o := New(provider)
		var firstObs *Observation
		var firstErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			firstObs, firstErr = o.RefreshTargetSizes(ctx)
		}()

		<-firstEntered
		base.GetNodeGroup("ng1").(*testprovider.TestNodeGroup).SetTargetSize(5)
		secondObs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"ng1": 5}, secondObs.TargetSizes)
		assert.Same(t, secondObs, o.Latest())

		close(releaseFirst)
		<-done
		require.NoError(t, firstErr)
		require.NotNil(t, firstObs)
		// Latest() and the returned observation must remain secondObs (target=5), not rolled back by firstObs.
		assert.Same(t, secondObs, firstObs)
		assert.Same(t, secondObs, o.Latest())
		assert.Equal(t, map[string]int{"ng1": 5}, o.Latest().TargetSizes)
	})
}

func TestLifecycleAndCacheDelegation(t *testing.T) {
	ctx := t.Context()

	t.Run("stop before start prevents background refresh", func(t *testing.T) {
		var refreshes atomic.Int32
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups:  func() { refreshes.Add(1) },
		}

		o := New(provider)
		o.Stop()
		o.Start()
		o.Stop()
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int32(0), refreshes.Load())
	})

	t.Run("concurrent interleaved Start and Stop are race-free", func(t *testing.T) {
		var refreshes atomic.Int32
		refreshed := make(chan struct{}, 1)
		base := testprovider.NewTestCloudProviderBuilder().Build()
		provider := &hookCloudProvider{
			CloudProvider: base,
			onNodeGroups: func() {
				refreshes.Add(1)
				select {
				case refreshed <- struct{}{}:
				default:
				}
			},
		}

		o := New(provider)
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o.Start()
			}()
		}
		wg.Wait()
		<-refreshed
		assert.Equal(t, int32(1), refreshes.Load())

		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				o.Stop()
			}()
		}
		wg.Wait()
	})

	t.Run("targeted invalidation refetches only invalidated group while other stays cached", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		provider.AddNodeGroup("ng2", 0, 10, 1)
		provider.AddNode("ng1", BuildTestNode("ng1-1", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-1", 1000, 1000))

		o := New(provider)
		o.RefreshNodeInstancesCache(ctx)

		// Add nodes to both groups; only ng1 is invalidated.
		provider.AddNode("ng1", BuildTestNode("ng1-2", 1000, 1000))
		provider.AddNode("ng2", BuildTestNode("ng2-2", 1000, 1000))
		o.InvalidateNodeInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))

		instances, err := o.instancesCache.GetCloudProviderNodeInstances(ctx)
		require.NoError(t, err)
		assert.Len(t, instances["ng1"], 2)
		assert.Len(t, instances["ng2"], 1)
	})
}
