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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type stubTimeoutConfig struct {
	defaultProvision time.Duration
	defaultStartup   time.Duration
	provisionByNG    map[string]time.Duration
	provisionErrByNG map[string]error
	startupByNG      map[string]time.Duration
	startupErrByNG   map[string]error
}

func (s *stubTimeoutConfig) GetMaxNodeProvisionTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.provisionErrByNG[ng.Id()]; ok {
		return 0, err
	}
	if d, ok := s.provisionByNG[ng.Id()]; ok {
		return d, nil
	}
	return s.defaultProvision, nil
}

func (s *stubTimeoutConfig) GetMaxNodeStartupTime(_ context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	if err, ok := s.startupErrByNG[ng.Id()]; ok {
		return 0, err
	}
	if d, ok := s.startupByNG[ng.Id()]; ok {
		return d, nil
	}
	return s.defaultStartup, nil
}

type stubInstancesCache struct {
	mu               sync.Mutex
	instances        map[string][]cloudprovider.Instance
	getErr           error
	getCalls         int
	invalidatedNGIDs []string
	refreshCalls     int
	startCalls       int
	startInterrupt   chan struct{}
}

func (s *stubInstancesCache) GetCloudProviderNodeInstances(_ context.Context) (map[string][]cloudprovider.Instance, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.getCalls++
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.instances, nil
}

func (s *stubInstancesCache) InvalidateCacheEntry(_ context.Context, ng cloudprovider.NodeGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.invalidatedNGIDs = append(s.invalidatedNGIDs, ng.Id())
}

func (s *stubInstancesCache) Refresh(_ context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refreshCalls++
}

func (s *stubInstancesCache) Start(interrupt chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.startCalls++
	s.startInterrupt = interrupt
}

func makeUnreadyNode(name string, now time.Time, age time.Duration) *apiv1.Node {
	n := BuildTestNode(name, 1000, 1000)
	SetNodeReadyState(n, false, now.Add(-time.Minute))
	n.CreationTimestamp = metav1.Time{Time: now.Add(-age)}
	return n
}

func failingTargetSizeNodeGroup(id string, err error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize", mock.Anything).Return(0, err)
	ng.On("Autoprovisioned").Return(false).Maybe()
	ng.On("Nodes", mock.Anything).Return([]cloudprovider.Instance{}, nil).Maybe()
	return ng
}

func TestObserveDoesNotCallMinMaxOrExist(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	mockNG := &mockprovider.NodeGroup{}
	mockNG.On("Id").Return("mock-ng")
	mockNG.On("Autoprovisioned").Return(false)
	mockNG.On("TargetSize").Return(2, nil)
	mockNG.On("Nodes").Return([]cloudprovider.Instance{}, nil)
	// Deliberately do NOT mock MinSize, MaxSize, or Exist: testify mock panics if any is called.
	provider.InsertNodeGroup(mockNG)

	obs := New(
		provider,
		WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
	)

	snap, err := obs.Observe(ctx, nil, now)
	require.NoError(t, err)
	assert.Equal(t, 2, snap.TargetSizes["mock-ng"])
	assert.Equal(t, 1, snap.AutoscaledNodeGroupsCount)
	assert.Equal(t, 0, snap.AutoprovisionedNodeGroupsCount)

	// RefreshTargetSizes must also never call MinSize, MaxSize, Exist, or Autoprovisioned.
	refreshed, err := obs.RefreshTargetSizes(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, refreshed.TargetSizes["mock-ng"])
	mockNG.AssertNumberOfCalls(t, "Autoprovisioned", 1)
}

func TestObserveAsyncUpcomingAndAutoprovisionedCounts(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("running-std", 0, 10, 3)
	provider.AddAutoprovisionedNodeGroup("running-nap", 0, 10, 2, "nap-type")
	provider.AddUpcomingNodeGroup("async-upcoming", 0, 10, 4)

	cache := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	o := New(
		provider,
		WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
		WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-upcoming": true},
		}),
		WithNodeInstancesCache(cache),
	)

	snap, err := o.Observe(ctx, nil, now, WithInvalidateCacheForNodeGroups("running-std", "async-upcoming", "nonexistent"))
	require.NoError(t, err)

	assert.Len(t, snap.AllNodeGroups, 3)
	assert.Len(t, snap.RunningNodeGroups, 2)
	assert.Len(t, snap.NodeGroupsByID, 3)
	assert.Equal(t, 1, snap.AutoscaledNodeGroupsCount)
	assert.Equal(t, 1, snap.AutoprovisionedNodeGroupsCount)
	assert.Equal(t, map[string]int{"running-std": 3, "running-nap": 2}, snap.TargetSizes)
	assert.Equal(t, map[string]int{"async-upcoming": 4}, snap.UpcomingNodeGroupTargetSizes)
	assert.Equal(t, map[string]int{"running-std": 3, "running-nap": 2, "async-upcoming": 4}, snap.AllTargetSizes())
	assert.Empty(t, snap.UnknownTargetSizes)

	// Only running node groups in the invalidation set should be invalidated.
	assert.Equal(t, []string{"running-std"}, cache.invalidatedNGIDs)
}

func TestObservePartialAndTotalTargetSizeFailure(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)

	t.Run("partial failure continues and marks unknown running group", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 1, 10, 5)
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", errors.New("api failure on broken")))

		o := New(
			provider,
			WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
		)
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{"healthy": 5}, snap.TargetSizes)
		assert.Equal(t, map[string]bool{"broken": true}, snap.UnknownTargetSizes)
		assert.Same(t, snap, o.Latest())
	})

	t.Run("running group fails but async upcoming succeeds does not abort", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-running", errors.New("api failure on broken-running")))
		provider.AddUpcomingNodeGroup("async-ok", 0, 10, 2)

		o := New(
			provider,
			WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
			WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
				IsUpcomingNodeGroup: map[string]bool{"async-ok": true},
			}),
		)
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		assert.Empty(t, snap.TargetSizes)
		assert.Equal(t, map[string]bool{"broken-running": true}, snap.UnknownTargetSizes)
		assert.Equal(t, map[string]int{"async-ok": 2}, snap.UpcomingNodeGroupTargetSizes)
	})

	t.Run("total failure aborts without modifying latest or history", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ok", 1, 10, 1)
		unregNode := BuildTestNode("ok-unreg", 1000, 1000)
		provider.AddNode("ok", unregNode)

		o := New(
			provider,
			WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
		)
		first, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		require.Same(t, first, o.Latest())

		// Replace provider node groups with only a failing group.
		failProvider := testprovider.NewTestCloudProviderBuilder().Build()
		failProvider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-only", errors.New("api failure on broken-only")))
		o.cloudProvider = failProvider

		snap, err := o.Observe(ctx, nil, t2)
		assert.ErrorContains(t, err, "broken-only")
		assert.Nil(t, snap)
		// Latest and history must remain untouched.
		assert.Same(t, first, o.Latest())
		assert.Contains(t, o.unregisteredFirstSeen, "ok-unreg")
		assert.Equal(t, t1, o.unregisteredFirstSeen["ok-unreg"])
	})

	t.Run("zero node groups succeeds", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		o := New(
			provider,
			WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
		)
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		require.NotNil(t, snap)
		assert.Empty(t, snap.TargetSizes)
	})

	t.Run("nil instances map from cache is normalized to empty map", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 1, 10, 1)
		cache := &stubInstancesCache{instances: nil}
		o := New(provider, WithNodeInstancesCache(cache))
		snap, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)
		assert.NotNil(t, snap.Instances)
		assert.Empty(t, snap.Instances)
		assert.Nil(t, snap.PreviousInstances)
	})

	t.Run("instances cache error aborts without modifying latest or history", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 1, 10, 1)
		cache := &stubInstancesCache{
			instances: map[string][]cloudprovider.Instance{
				"ng1": {{Id: "inst-1"}},
			},
		}
		o := New(
			provider,
			WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
			WithNodeInstancesCache(cache),
		)
		first, err := o.Observe(ctx, nil, t1)
		require.NoError(t, err)

		cache.getErr = errors.New("cache backend unavailable")
		snap, err := o.Observe(ctx, nil, t2)
		assert.ErrorContains(t, err, "cache backend unavailable")
		assert.Nil(t, snap)
		assert.Same(t, first, o.Latest())
	})
}

func TestObserveHasInstanceFallback(t *testing.T) {
	ctx := t.Context()
	now := time.Now()

	taintedNode := BuildTestNode("tainted-node", 1000, 1000)
	SetNodeReadyState(taintedNode, true, now.Add(-time.Minute))
	taintedNode.Spec.Taints = []apiv1.Taint{{Key: taints.ToBeDeletedTaint, Effect: apiv1.TaintEffectNoSchedule}}

	untaintedNode := BuildTestNode("untainted-node", 1000, 1000)
	SetNodeReadyState(untaintedNode, true, now.Add(-time.Minute))

	for _, tc := range []struct {
		name        string
		hasInstance func(string) (bool, error)
		wantDeleted []string
	}{
		{
			name:        "ErrNotImplemented falls back to ToBeDeletedTaint",
			hasInstance: func(string) (bool, error) { return false, cloudprovider.ErrNotImplemented },
			wantDeleted: []string{"tainted-node"},
		},
		{
			name:        "transient error falls back to ToBeDeletedTaint",
			hasInstance: func(string) (bool, error) { return false, errors.New("throttled") },
			wantDeleted: []string{"tainted-node"},
		},
		{
			name: "explicit false marks node deleted regardless of taint",
			hasInstance: func(name string) (bool, error) {
				return name != "untainted-node", nil
			},
			wantDeleted: []string{"untainted-node"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().WithHasInstance(tc.hasInstance).Build()
			provider.AddNodeGroup("ng1", 0, 10, 2)
			provider.AddNode("ng1", taintedNode)
			provider.AddNode("ng1", untaintedNode)

			o := New(
				provider,
				WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
			)
			snap, err := o.Observe(ctx, []*apiv1.Node{taintedNode, untaintedNode}, now)
			require.NoError(t, err)
			assert.ElementsMatch(t, tc.wantDeleted, snap.TotalReadiness.Deleted)
			assert.Len(t, snap.DeletedNodes, len(tc.wantDeleted))
			for _, name := range tc.wantDeleted {
				assert.True(t, snap.DeletedNodes[name])
			}
		})
	}
}

func TestObserveHistoryImmutabilityAndTimeouts(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)
	t3 := t1.Add(20 * time.Minute)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, false, t1.Add(-time.Minute))
	n1.CreationTimestamp = metav1.Time{Time: t1.Add(-20 * time.Minute)}

	n2 := BuildTestNode("ng2-1", 1000, 1000)
	SetNodeReadyState(n2, false, t1.Add(-time.Minute))
	n2.CreationTimestamp = metav1.Time{Time: t1.Add(-20 * time.Minute)}

	u1 := BuildTestNode("ng1-unreg-1", 1000, 1000)
	SetNodeReadyState(u1, true, t3)
	u2 := BuildTestNode("ng1-unreg-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 3)
	provider.AddNodeGroup("ng2", 0, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", u1)
	provider.AddNode("ng2", n2)

	cache := &stubInstancesCache{
		instances: map[string][]cloudprovider.Instance{
			"ng1": {{Id: "ng1-1"}, {Id: "ng1-unreg-1"}},
			"ng2": {{Id: "ng2-1"}},
		},
	}
	timeouts := &stubTimeoutConfig{
		defaultProvision: 10 * time.Minute,
		defaultStartup:   MaxNodeStartupTime,
		startupByNG:      map[string]time.Duration{"ng1": 30 * time.Minute},
		startupErrByNG:   map[string]error{"ng2": errors.New("options error")},
		provisionByNG:    map[string]time.Duration{"ng1": 10 * time.Minute},
	}

	o := New(provider, WithTimeoutConfig(timeouts), WithNodeInstancesCache(cache))

	// First observation at t1.
	obs1, err := o.Observe(ctx, []*apiv1.Node{n1, n2}, t1)
	require.NoError(t, err)
	assert.Nil(t, obs1.PreviousInstances)
	assert.Nil(t, obs1.PreviousPerNodeGroupReadiness)
	assert.Equal(t, []string{"ng1-1"}, obs1.PerNodeGroupReadiness["ng1"].NotStarted)
	assert.Equal(t, []string{"ng2-1"}, obs1.PerNodeGroupReadiness["ng2"].Unready)
	assert.Equal(t, 30*time.Minute, obs1.MaxNodeStartupTimes["ng1"])
	assert.True(t, obs1.UnknownMaxNodeStartupTimes["ng2"])
	require.Contains(t, obs1.UnregisteredNodes, "ng1-unreg-1")
	assert.Equal(t, t1, obs1.UnregisteredNodes["ng1-unreg-1"].UnregisteredSince)

	// Mutate cache's map in place before second observation to prove obs1.Instances is isolated.
	provider.AddNode("ng1", u2)
	cache.instances["ng1"] = append(cache.instances["ng1"], cloudprovider.Instance{Id: "ng1-unreg-2"})

	// Second observation at t2: ng1-unreg-1 preserves t1, ng1-unreg-2 gets t2.
	obs2, err := o.Observe(ctx, []*apiv1.Node{n1, n2}, t2)
	require.NoError(t, err)
	assert.Len(t, obs1.Instances["ng1"], 2, "obs1.Instances must not be mutated after publication")
	assert.Equal(t, obs1.Instances, obs2.PreviousInstances)
	assert.Equal(t, obs1.PerNodeGroupReadiness, obs2.PreviousPerNodeGroupReadiness)
	assert.Equal(t, t1, obs2.UnregisteredNodes["ng1-unreg-1"].UnregisteredSince)
	assert.Equal(t, t2, obs2.UnregisteredNodes["ng1-unreg-2"].UnregisteredSince)
	assert.Len(t, obs1.UnregisteredNodes, 1, "obs1.UnregisteredNodes must remain distinct from later observations")

	// Third observation at t3: u1 registers, u2 becomes LongUnregistered (>10m since t2).
	obs3, err := o.Observe(ctx, []*apiv1.Node{n1, n2, u1}, t3)
	require.NoError(t, err)
	assert.NotContains(t, obs3.UnregisteredNodes, "ng1-unreg-1")
	assert.Contains(t, obs3.UnregisteredNodes, "ng1-unreg-2")
	assert.Equal(t, []string{"ng1-unreg-2"}, obs3.PerNodeGroupReadiness["ng1"].LongUnregistered)
	assert.Equal(t, obs2.PerNodeGroupReadiness, obs3.PreviousPerNodeGroupReadiness)
	assert.Len(t, obs2.UnregisteredNodes, 2, "obs2.UnregisteredNodes must remain unchanged")
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	newObserved := func(t *testing.T) (*testprovider.TestCloudProvider, *ClusterObserver, *Observation) {
		t.Helper()
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 2)
		n1 := BuildTestNode("ng1-1", 1000, 1000)
		SetNodeReadyState(n1, true, t1.Add(-time.Minute))
		provider.AddNode("ng1", n1)

		o := New(provider, WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}))
		obs1, err := o.Observe(ctx, []*apiv1.Node{n1}, t1)
		require.NoError(t, err)
		return provider, o, obs1
	}

	t.Run("before first Observe initializes empty snapshot maps", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 2)
		o := New(provider)

		assert.Nil(t, o.Latest())
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		assert.Same(t, obs, o.Latest())
		assert.Equal(t, map[string]int{"ng1": 2}, obs.TargetSizes)
		assert.NotNil(t, obs.Instances)
		assert.NotNil(t, obs.UnregisteredNodes)
		assert.NotNil(t, obs.DeletedNodes)
		assert.NotNil(t, obs.PerNodeGroupReadiness)
		assert.NotNil(t, obs.MaxNodeStartupTimes)
		assert.NotNil(t, obs.UnknownMaxNodeStartupTimes)
		assert.Zero(t, obs.Time)
		assert.Zero(t, obs.TotalNodes)
		assert.Zero(t, obs.AutoscaledNodeGroupsCount)
	})

	t.Run("after Observe updates target sizes and preserves prior state", func(t *testing.T) {
		provider, o, obs1 := newObserved(t)
		ng1 := provider.GetNodeGroup("ng1")
		ng1.(*testprovider.TestNodeGroup).SetTargetSize(5)
		broken := failingTargetSizeNodeGroup("broken", errors.New("boom"))
		provider.InsertNodeGroup(broken)

		obs2, err := o.RefreshTargetSizes(ctx)
		assert.ErrorContains(t, err, "broken")
		require.NotNil(t, obs2)
		assert.Same(t, obs2, o.Latest())
		assert.ElementsMatch(t, []cloudprovider.NodeGroup{ng1, broken}, obs2.RunningNodeGroups)
		assert.ElementsMatch(t, []cloudprovider.NodeGroup{ng1, broken}, obs2.AllNodeGroups)

		// All fields except the refreshed node group / target size fields must be carried forward intact.
		want := *obs1
		want.RunningNodeGroups = obs2.RunningNodeGroups
		want.AllNodeGroups = obs2.AllNodeGroups
		want.NodeGroupsByID = map[string]cloudprovider.NodeGroup{"ng1": ng1, "broken": broken}
		want.TargetSizes = map[string]int{"ng1": 5}
		want.UnknownTargetSizes = map[string]bool{"broken": true}
		want.UpcomingNodeGroupTargetSizes = map[string]int{}
		assert.Equal(t, &want, obs2)

		// Previous snapshot obs1 was not mutated.
		assert.Equal(t, map[string]int{"ng1": 2}, obs1.TargetSizes)
		assert.Empty(t, obs1.UnknownTargetSizes)
	})

	t.Run("total TargetSize failure still publishes and preserves prior state", func(t *testing.T) {
		_, o, obs1 := newObserved(t)
		failProvider := testprovider.NewTestCloudProviderBuilder().Build()
		failProvider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-a", errors.New("failed broken-a")))
		failProvider.InsertNodeGroup(failingTargetSizeNodeGroup("broken-b", errors.New("failed broken-b")))
		o.cloudProvider = failProvider

		obs2, err := o.RefreshTargetSizes(ctx)
		assert.ErrorContains(t, err, "broken-a")
		assert.ErrorContains(t, err, "broken-b")
		require.NotNil(t, obs2)
		assert.Same(t, obs2, o.Latest())
		assert.Empty(t, obs2.TargetSizes)
		assert.Equal(t, map[string]bool{"broken-a": true, "broken-b": true}, obs2.UnknownTargetSizes)
		assert.Equal(t, obs1.Time, obs2.Time)
		assert.Equal(t, obs1.PerNodeGroupReadiness, obs2.PerNodeGroupReadiness)
		assert.Equal(t, obs1.Instances, obs2.Instances)
	})

	t.Run("async upcoming node groups succeed into UpcomingNodeGroupTargetSizes and fail without polluting UnknownTargetSizes", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ok", 0, 10, 3)
		provider.AddUpcomingNodeGroup("async-ok", 0, 10, 4)
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("async-broken", errors.New("async target size error")))

		o := New(provider, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"async-ok": true, "async-broken": true},
		}))

		obs, err := o.RefreshTargetSizes(ctx)
		assert.ErrorContains(t, err, "async-broken")
		require.NotNil(t, obs)
		assert.Same(t, obs, o.Latest())
		assert.Equal(t, map[string]int{"running-ok": 3}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"async-ok": 4}, obs.UpcomingNodeGroupTargetSizes)
		assert.Equal(t, map[string]int{"running-ok": 3, "async-ok": 4}, obs.AllTargetSizes())
		assert.Empty(t, obs.UnknownTargetSizes)
	})
}

func TestLifecycleAndNilOptionFallbacks(t *testing.T) {
	ctx := t.Context()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 1)
	n1 := BuildTestNode("ng1-1", 1000, 1000)
	provider.AddNode("ng1", n1)

	t.Run("nil and override-to-nil options fall back to defaults", func(t *testing.T) {
		customCache := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
		customChecker := &asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"ng1": true},
		}
		customTimeouts := &stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}

		testCases := []struct {
			name string
			opts []Option
		}{
			{
				name: "nil options",
				opts: []Option{WithTimeoutConfig(nil), WithNodeInstancesCache(nil), WithAsyncNodeGroupStateChecker(nil)},
			},
			{
				name: "override custom options with nil honors last-option-wins fallback",
				opts: []Option{
					WithTimeoutConfig(customTimeouts),
					WithTimeoutConfig(nil),
					WithNodeInstancesCache(customCache),
					WithNodeInstancesCache(nil),
					WithAsyncNodeGroupStateChecker(customChecker),
					WithAsyncNodeGroupStateChecker(nil),
				},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				obs := New(provider, tc.opts...)
				assert.IsType(t, &utils.CloudProviderNodeInstancesCache{}, obs.instancesCache)
				assert.NotNil(t, obs.asyncChecker)
				assert.Nil(t, obs.timeoutConfig)

				snap, err := obs.Observe(ctx, []*apiv1.Node{n1}, time.Now())
				require.NoError(t, err)
				assert.True(t, snap.UnknownMaxNodeStartupTimes["ng1"])
				assert.Equal(t, map[string]int{"ng1": 1}, snap.TargetSizes)
				assert.Empty(t, snap.UpcomingNodeGroupTargetSizes)
				assert.Zero(t, customCache.getCalls)
			})
		}
	})

	t.Run("nil cloudProvider returns error without panicking", func(t *testing.T) {
		assert.NotPanics(t, func() {
			o := New(nil)
			o.Start()
			o.RefreshNodeInstancesCache(ctx)
			o.InvalidateNodeInstancesCacheEntry(ctx, nil)
			snap, err := o.Observe(ctx, nil, time.Now())
			assert.Nil(t, snap)
			assert.ErrorContains(t, err, "cloud provider is nil")
			snap, err = o.RefreshTargetSizes(ctx)
			assert.Nil(t, snap)
			assert.ErrorContains(t, err, "cloud provider is nil")
			o.Stop()
		})
	})

	t.Run("nil nodeGroup in InvalidateNodeInstancesCacheEntry is safe with default cache", func(t *testing.T) {
		assert.NotPanics(t, func() {
			o := New(provider)
			o.InvalidateNodeInstancesCacheEntry(ctx, nil)
		})
	})

	t.Run("Stop before Start skips cache Start and zero-value Stop does not panic", func(t *testing.T) {
		stub := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
		o := New(provider, WithNodeInstancesCache(stub))
		o.Stop()
		o.Start()
		assert.Zero(t, stub.startCalls, "Start must not invoke instancesCache.Start after Stop")

		assert.NotPanics(t, func() {
			var zero ClusterObserver
			zero.Stop()
			zero.Start()
		})
	})

	stub := &stubInstancesCache{instances: map[string][]cloudprovider.Instance{}}
	o := New(provider, WithNodeInstancesCache(stub))

	// Repeated and concurrent Start() must only invoke cache.Start once.
	startBarrier := make(chan struct{})
	var startReady, startDone sync.WaitGroup
	const startWorkers = 8
	startReady.Add(startWorkers)
	startDone.Add(startWorkers)
	for range startWorkers {
		go func() {
			defer startDone.Done()
			startReady.Done()
			<-startBarrier
			o.Start()
		}()
	}
	startReady.Wait()
	close(startBarrier)
	startDone.Wait()
	o.Start()
	o.Start()
	assert.Equal(t, 1, stub.startCalls)
	require.NotNil(t, stub.startInterrupt)

	o.RefreshNodeInstancesCache(ctx)
	assert.Equal(t, 1, stub.refreshCalls)

	o.InvalidateNodeInstancesCacheEntry(ctx, provider.GetNodeGroup("ng1"))
	assert.Equal(t, []string{"ng1"}, stub.invalidatedNGIDs)

	// Idempotent and concurrency-safe Stop under synchronized barrier contention.
	assert.NotPanics(t, func() {
		start := make(chan struct{})
		var ready, done sync.WaitGroup
		const workers = 8
		ready.Add(workers)
		done.Add(workers)
		for range workers {
			go func() {
				defer done.Done()
				ready.Done()
				<-start
				o.Stop()
			}()
		}
		ready.Wait()
		close(start)
		done.Wait()

		o.Stop()
		o.Stop()
	})
	select {
	case <-stub.startInterrupt:
	default:
		t.Fatal("expected interrupt channel to be closed after Stop")
	}
}

type countingNodeGroupProvider struct {
	*testprovider.TestCloudProvider
	mu            sync.Mutex
	callsByNode   map[string]int
	errByNodeName map[string]error
}

func (p *countingNodeGroupProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	p.mu.Lock()
	p.callsByNode[node.Name]++
	err := p.errByNodeName[node.Name]
	p.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return p.TestCloudProvider.NodeGroupForNode(ctx, node)
}

type countingTimeoutConfig struct {
	stubTimeoutConfig
	mu            sync.Mutex
	startupCalls  map[string]int
	provisionCall map[string]int
}

func (c *countingTimeoutConfig) GetMaxNodeStartupTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.mu.Lock()
	c.startupCalls[ng.Id()]++
	c.mu.Unlock()
	return c.stubTimeoutConfig.GetMaxNodeStartupTime(ctx, ng)
}

func (c *countingTimeoutConfig) GetMaxNodeProvisionTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.mu.Lock()
	c.provisionCall[ng.Id()]++
	c.mu.Unlock()
	return c.stubTimeoutConfig.GetMaxNodeProvisionTime(ctx, ng)
}

func TestObservePerNodeStartupTimeScopingAndDeduplication(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	// All four nodes are 20m old: within ng-long's 30m startup window, but past the 15m default.
	// Managed long-startup node comes first to verify its 30m timeout never leaks to later nodes.
	managedLongNode := makeUnreadyNode("ng-long-1", now, 20*time.Minute)
	unmanagedNode := makeUnreadyNode("unmanaged-1", now, 20*time.Minute)
	timeoutErrNode := makeUnreadyNode("ng-err-1", now, 20*time.Minute)
	ngErrNode := makeUnreadyNode("ng-lookup-err-1", now, 20*time.Minute)

	baseProvider := testprovider.NewTestCloudProviderBuilder().
		WithHasInstance(func(string) (bool, error) { return true, nil }).
		Build()
	baseProvider.AddNodeGroup("ng-long", 0, 10, 1)
	baseProvider.AddNodeGroup("ng-err", 0, 10, 1)
	baseProvider.AddNode("ng-long", managedLongNode)
	baseProvider.AddNode("ng-err", timeoutErrNode)

	provider := &countingNodeGroupProvider{
		TestCloudProvider: baseProvider,
		callsByNode:       make(map[string]int),
		errByNodeName:     map[string]error{ngErrNode.Name: errors.New("nodegroup lookup failed")},
	}
	timeouts := &stubTimeoutConfig{
		defaultProvision: 15 * time.Minute,
		defaultStartup:   MaxNodeStartupTime,
		startupByNG:      map[string]time.Duration{"ng-long": 30 * time.Minute},
		startupErrByNG:   map[string]error{"ng-err": errors.New("timeout config error")},
	}

	nodes := []*apiv1.Node{managedLongNode, unmanagedNode, timeoutErrNode, ngErrNode}
	snap, err := New(provider, WithTimeoutConfig(timeouts)).Observe(ctx, nodes, now)
	require.NoError(t, err)

	// Only managedLongNode stays NotStarted; the three following nodes fall back to the 15m default.
	assert.Equal(t, []string{managedLongNode.Name}, snap.PerNodeGroupReadiness["ng-long"].NotStarted)
	assert.Empty(t, snap.PerNodeGroupReadiness["ng-long"].Unready)
	assert.Equal(t, []string{timeoutErrNode.Name}, snap.PerNodeGroupReadiness["ng-err"].Unready)
	assert.Empty(t, snap.PerNodeGroupReadiness["ng-err"].NotStarted)
	assert.Equal(t, []string{managedLongNode.Name}, snap.TotalReadiness.NotStarted)
	assert.Equal(t, []string{unmanagedNode.Name, timeoutErrNode.Name, ngErrNode.Name}, snap.TotalReadiness.Unready)

	// NodeGroupForNode is called exactly once per registered node.
	assert.Equal(t, map[string]int{
		managedLongNode.Name: 1,
		unmanagedNode.Name:   1,
		timeoutErrNode.Name:  1,
		ngErrNode.Name:       1,
	}, provider.callsByNode)
}

func TestObserveWithDefaultMaxNodeStartupTime(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	testCases := []struct {
		name           string
		opts           []Option
		wantUnready    []string
		wantNotStarted []string
	}{
		{
			name: "custom default applies to unmanaged and erroring groups without leaking",
			opts: []Option{WithDefaultMaxNodeStartupTime(25 * time.Minute)},
			// 20m old: within 25m default (NotStarted), past 5m ng-short override (Unready).
			wantNotStarted: []string{"unmanaged-1", "ng-err-1"},
			wantUnready:    []string{"ng-short-1"},
		},
		{
			name: "non-positive default falls back to package MaxNodeStartupTime constant",
			opts: []Option{WithDefaultMaxNodeStartupTime(25 * time.Minute), WithDefaultMaxNodeStartupTime(0)},
			// 20m old: past 15m constant and 5m override -> all Unready.
			wantUnready: []string{"ng-short-1", "unmanaged-1", "ng-err-1"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			shortNode := makeUnreadyNode("ng-short-1", now, 20*time.Minute)
			unmanagedNode := makeUnreadyNode("unmanaged-1", now, 20*time.Minute)
			errNode := makeUnreadyNode("ng-err-1", now, 20*time.Minute)

			provider := testprovider.NewTestCloudProviderBuilder().
				WithHasInstance(func(string) (bool, error) { return true, nil }).
				Build()
			provider.AddNodeGroup("ng-short", 0, 10, 1)
			provider.AddNodeGroup("ng-err", 0, 10, 1)
			provider.AddNode("ng-short", shortNode)
			provider.AddNode("ng-err", errNode)

			timeouts := &stubTimeoutConfig{
				defaultProvision: 15 * time.Minute,
				defaultStartup:   25 * time.Minute,
				startupByNG:      map[string]time.Duration{"ng-short": 5 * time.Minute},
				startupErrByNG:   map[string]error{"ng-err": errors.New("options error")},
			}

			opts := append([]Option{WithTimeoutConfig(timeouts)}, tc.opts...)
			o := New(provider, opts...)

			snap, err := o.Observe(ctx, []*apiv1.Node{shortNode, unmanagedNode, errNode}, now)
			require.NoError(t, err)
			assert.Equal(t, tc.wantNotStarted, snap.TotalReadiness.NotStarted)
			assert.Equal(t, tc.wantUnready, snap.TotalReadiness.Unready)
		})
	}
}

func TestObserveConcurrency(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, now.Add(-time.Minute))
	u1 := BuildTestNode("ng1-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 10, 2)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", u1)

	o := New(
		provider,
		WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
	)

	// Hammer Observe, RefreshTargetSizes, and Latest concurrently under -race.
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 25 {
				snap, err := o.Observe(ctx, []*apiv1.Node{n1}, now.Add(time.Duration(idx*100+j)*time.Second), WithInvalidateCacheForNodeGroups("ng1"))
				assert.NoError(t, err)
				if snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_, _ = snap.UpcomingNodeCount("ng1")
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
				}
			}
		}(i)
	}
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				snap, err := o.RefreshTargetSizes(ctx)
				assert.NoError(t, err)
				if snap != nil {
					_ = snap.AllTargetSizes()
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				snap := o.Latest()
				if snap != nil {
					_, _ = snap.AutoscaledNodesCount()
					_, _ = snap.UpcomingNodeCount("ng1")
					_ = snap.UnregisteredNodesList()
					_ = snap.CreatedNodesWithErrors()
					_ = snap.AllTargetSizes()
					for range snap.UnregisteredNodes {
					}
					for range snap.PerNodeGroupReadiness {
					}
					for range snap.Instances {
					}
				}
			}
		}()
	}
	wg.Wait()
}

type lockAssertingNodeGroup struct {
	*testprovider.TestNodeGroup
	assertUnlocked func(op string)
}

func (ng *lockAssertingNodeGroup) TargetSize(ctx context.Context) (int, error) {
	ng.assertUnlocked("TargetSize")
	return ng.TestNodeGroup.TargetSize(ctx)
}

func (ng *lockAssertingNodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	ng.assertUnlocked("Nodes")
	return ng.TestNodeGroup.Nodes(ctx)
}

type lockAssertingProvider struct {
	*testprovider.TestCloudProvider
	assertUnlocked func(op string)
}

func (p *lockAssertingProvider) HasInstance(ctx context.Context, node *apiv1.Node) (bool, error) {
	p.assertUnlocked("HasInstance")
	return p.TestCloudProvider.HasInstance(ctx, node)
}

func (p *lockAssertingProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	p.assertUnlocked("NodeGroupForNode")
	return p.TestCloudProvider.NodeGroupForNode(ctx, node)
}

type lockAssertingTimeoutConfig struct {
	stubTimeoutConfig
	assertUnlocked func(op string)
}

func (c *lockAssertingTimeoutConfig) GetMaxNodeStartupTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.assertUnlocked("GetMaxNodeStartupTime")
	return c.stubTimeoutConfig.GetMaxNodeStartupTime(ctx, ng)
}

func (c *lockAssertingTimeoutConfig) GetMaxNodeProvisionTime(ctx context.Context, ng cloudprovider.NodeGroup) (time.Duration, error) {
	c.assertUnlocked("GetMaxNodeProvisionTime")
	return c.stubTimeoutConfig.GetMaxNodeProvisionTime(ctx, ng)
}

func TestObserveAndRefreshTargetSizesHoldNoLockDuringRPCs(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	regNode := BuildTestNode("ng1-reg", 1000, 1000)
	SetNodeReadyState(regNode, true, now.Add(-time.Minute))
	unregNode := BuildTestNode("ng1-unreg", 1000, 1000)

	var o *ClusterObserver
	var mu sync.Mutex
	invoked := make(map[string]int)
	assertUnlocked := func(op string) {
		if !assert.NotNil(t, o) {
			return
		}
		locked := o.historyMu.TryLock()
		assert.True(t, locked, "expected historyMu to be unlocked during RPC %s", op)
		if locked {
			o.historyMu.Unlock()
		}
		mu.Lock()
		invoked[op]++
		mu.Unlock()
	}

	baseProvider := testprovider.NewTestCloudProviderBuilder().Build()
	ng := &lockAssertingNodeGroup{
		TestNodeGroup:  baseProvider.BuildNodeGroup("ng1", 0, 10, 2, true, false, "", nil),
		assertUnlocked: assertUnlocked,
	}
	baseProvider.InsertNodeGroup(ng)
	baseProvider.AddNode("ng1", regNode)
	baseProvider.AddNode("ng1", unregNode)

	provider := &lockAssertingProvider{
		TestCloudProvider: baseProvider,
		assertUnlocked:    assertUnlocked,
	}
	timeouts := &lockAssertingTimeoutConfig{
		stubTimeoutConfig: stubTimeoutConfig{
			defaultProvision: 15 * time.Minute,
			defaultStartup:   MaxNodeStartupTime,
		},
		assertUnlocked: assertUnlocked,
	}

	o = New(provider, WithTimeoutConfig(timeouts))

	_, err := o.Observe(ctx, []*apiv1.Node{regNode}, now)
	require.NoError(t, err)

	for _, op := range []string{
		"TargetSize",
		"Nodes",
		"HasInstance",
		"NodeGroupForNode",
		"GetMaxNodeStartupTime",
		"GetMaxNodeProvisionTime",
	} {
		assert.GreaterOrEqual(t, invoked[op], 1, "expected RPC %s to have been invoked during Observe", op)
	}

	targetSizeBeforeRefresh := invoked["TargetSize"]
	_, err = o.RefreshTargetSizes(ctx)
	require.NoError(t, err)
	assert.Equal(t, targetSizeBeforeRefresh+1, invoked["TargetSize"], "expected TargetSize to be invoked unlocked during RefreshTargetSizes")
}

type pauseRefreshCtxKey struct{}

type blockingTargetSizeNodeGroup struct {
	*testprovider.TestNodeGroup
	enteredRefreshRPC chan struct{}
	releaseRefreshRPC chan struct{}
	refreshTargetSize int
}

func (ng *blockingTargetSizeNodeGroup) TargetSize(ctx context.Context) (int, error) {
	if ctx.Value(pauseRefreshCtxKey{}) != nil {
		close(ng.enteredRefreshRPC)
		<-ng.releaseRefreshRPC
		return ng.refreshTargetSize, nil
	}
	return ng.TestNodeGroup.TargetSize(ctx)
}

func TestRefreshTargetSizesRacingWithObserveDoesNotRollback(t *testing.T) {
	ctx := t.Context()
	t1 := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Minute)

	n1 := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(n1, true, t1.Add(-time.Minute))
	n2 := BuildTestNode("ng1-2", 1000, 1000)
	SetNodeReadyState(n2, true, t2.Add(-time.Minute))

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	blockingNG := &blockingTargetSizeNodeGroup{
		TestNodeGroup:     provider.BuildNodeGroup("ng1", 0, 10, 1, true, false, "", nil),
		enteredRefreshRPC: make(chan struct{}),
		releaseRefreshRPC: make(chan struct{}),
		refreshTargetSize: 5,
	}
	provider.InsertNodeGroup(blockingNG)
	provider.AddNode("ng1", n1)

	o := New(
		provider,
		WithTimeoutConfig(&stubTimeoutConfig{defaultProvision: 15 * time.Minute, defaultStartup: MaxNodeStartupTime}),
	)

	// Publish initial observation at t1 with 1 node.
	obs1, err := o.Observe(ctx, []*apiv1.Node{n1}, t1)
	require.NoError(t, err)
	require.Equal(t, t1, obs1.Time)
	require.Equal(t, 1, obs1.TotalNodes)

	releaseRefresh := sync.OnceFunc(func() { close(blockingNG.releaseRefreshRPC) })
	t.Cleanup(releaseRefresh)

	// Start RefreshTargetSizes and pause it mid-RPC while historyMu is unlocked.
	refreshCtx := context.WithValue(ctx, pauseRefreshCtxKey{}, true)
	refreshDone := make(chan struct{})
	var refreshObs *Observation
	var refreshErr error
	go func() {
		defer close(refreshDone)
		refreshObs, refreshErr = o.RefreshTargetSizes(refreshCtx)
	}()

	select {
	case <-blockingNG.enteredRefreshRPC:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RefreshTargetSizes to enter TargetSize RPC")
	}

	// While RefreshTargetSizes is blocked in its RPC, add n2 and run a newer Observe at t2.
	provider.AddNode("ng1", n2)
	blockingNG.SetTargetSize(2)
	obs2, err := o.Observe(ctx, []*apiv1.Node{n1, n2}, t2, WithInvalidateCacheForNodeGroups("ng1"))
	require.NoError(t, err)
	require.Equal(t, t2, obs2.Time)
	require.Equal(t, 2, obs2.TotalNodes)
	require.ElementsMatch(t, []string{"ng1-1", "ng1-2"}, obs2.PerNodeGroupReadiness["ng1"].Ready)
	require.Len(t, obs2.Instances["ng1"], 2)

	// Release RefreshTargetSizes; it must linearize after obs2 and NOT roll back obs2's readiness/instances/time.
	releaseRefresh()
	select {
	case <-refreshDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for RefreshTargetSizes to complete")
	}
	require.NoError(t, refreshErr)
	require.NotNil(t, refreshObs)

	latest := o.Latest()
	assert.Same(t, refreshObs, latest)
	assert.Equal(t, map[string]int{"ng1": 5}, latest.TargetSizes)
	assert.Equal(t, t2, latest.Time, "RefreshTargetSizes must not roll back observation Time")
	assert.Equal(t, 2, latest.TotalNodes, "RefreshTargetSizes must not roll back TotalNodes")
	assert.ElementsMatch(t, []string{"ng1-1", "ng1-2"}, latest.PerNodeGroupReadiness["ng1"].Ready, "RefreshTargetSizes must not roll back readiness")
	assert.Len(t, latest.Instances["ng1"], 2, "RefreshTargetSizes must not roll back instances")
}

func TestObserveMemoizesTimeoutsPerNodeGroup(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	ngLong1 := makeUnreadyNode("ng-long-1", now, 20*time.Minute)
	ngLong2 := makeUnreadyNode("ng-long-2", now, 20*time.Minute)
	ngErr1 := makeUnreadyNode("ng-err-1", now, 20*time.Minute)
	ngErr2 := makeUnreadyNode("ng-err-2", now, 20*time.Minute)
	unreg1 := BuildTestNode("ng-long-unreg-1", 1000, 1000)
	unreg2 := BuildTestNode("ng-long-unreg-2", 1000, 1000)
	unregErr1 := BuildTestNode("ng-err-unreg-1", 1000, 1000)
	unregErr2 := BuildTestNode("ng-err-unreg-2", 1000, 1000)

	provider := testprovider.NewTestCloudProviderBuilder().
		WithHasInstance(func(string) (bool, error) { return true, nil }).
		Build()
	provider.AddNodeGroup("ng-long", 0, 10, 4)
	provider.AddNodeGroup("ng-err", 0, 10, 4)
	for _, n := range []*apiv1.Node{ngLong1, ngLong2, unreg1, unreg2} {
		provider.AddNode("ng-long", n)
	}
	for _, n := range []*apiv1.Node{ngErr1, ngErr2, unregErr1, unregErr2} {
		provider.AddNode("ng-err", n)
	}

	timeouts := &countingTimeoutConfig{
		stubTimeoutConfig: stubTimeoutConfig{
			defaultProvision: 15 * time.Minute,
			defaultStartup:   MaxNodeStartupTime,
			startupByNG:      map[string]time.Duration{"ng-long": 30 * time.Minute},
			startupErrByNG:   map[string]error{"ng-err": errors.New("startup options error")},
			provisionByNG:    map[string]time.Duration{"ng-long": 10 * time.Minute},
			provisionErrByNG: map[string]error{"ng-err": errors.New("provision options error")},
		},
		startupCalls:  make(map[string]int),
		provisionCall: make(map[string]int),
	}

	o := New(provider, WithTimeoutConfig(timeouts))
	snap, err := o.Observe(ctx, []*apiv1.Node{ngLong1, ngLong2, ngErr1, ngErr2}, now)
	require.NoError(t, err)

	// Each timeout RPC is called at most once per node group despite multiple nodes per group.
	assert.Equal(t, map[string]int{"ng-long": 1, "ng-err": 1}, timeouts.startupCalls)
	assert.Equal(t, map[string]int{"ng-long": 1, "ng-err": 1}, timeouts.provisionCall)

	// MaxNodeStartupTimes and UnknownMaxNodeStartupTimes are mutually exclusive and consistent.
	assert.Equal(t, map[string]time.Duration{"ng-long": 30 * time.Minute}, snap.MaxNodeStartupTimes)
	assert.Equal(t, map[string]bool{"ng-err": true}, snap.UnknownMaxNodeStartupTimes)
	assert.ElementsMatch(t, []string{"ng-long-1", "ng-long-2"}, snap.PerNodeGroupReadiness["ng-long"].NotStarted)
	assert.ElementsMatch(t, []string{"ng-err-1", "ng-err-2"}, snap.PerNodeGroupReadiness["ng-err"].Unready)
	assert.ElementsMatch(t, []string{"ng-long-unreg-1", "ng-long-unreg-2"}, snap.PerNodeGroupReadiness["ng-long"].Unregistered)
	assert.Empty(t, snap.PerNodeGroupReadiness["ng-err"].Unregistered)
}

func TestObserveEdgeCasesAndSnapshotIsolation(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)

	baseProvider := testprovider.NewTestCloudProviderBuilder().
		WithHasInstance(func(string) (bool, error) { return true, nil }).
		Build()
	baseProvider.AddNodeGroup("ng1", 0, 10, 2)
	baseProvider.AddNodeGroup("ng2", 0, 10, 1)

	readyNode := BuildTestNode("ng1-1", 1000, 1000)
	SetNodeReadyState(readyNode, true, now.Add(-time.Minute))
	baseProvider.AddNode("ng1", readyNode)

	// Unmanaged node with no Ready condition triggers GetNodeReadiness error branch.
	noCondNode := BuildTestNode("unmanaged-no-cond", 1000, 1000)
	noCondNode.Status.Conditions = nil

	unregOKNode := BuildTestNode("ng1-unreg", 1000, 1000)
	baseProvider.AddNode("ng1", unregOKNode)

	unregErrNode := BuildTestNode("unreg-ng-err", 1000, 1000)
	baseProvider.AddNode("ng1", unregErrNode)

	provider := &countingNodeGroupProvider{
		TestCloudProvider: baseProvider,
		callsByNode:       make(map[string]int),
		errByNodeName: map[string]error{
			"unreg-ng-err": errors.New("lookup failed"),
		},
	}

	errInfo := &cloudprovider.InstanceErrorInfo{
		ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
		ErrorCode:    "QUOTA",
		ErrorMessage: "initial",
	}
	status := &cloudprovider.InstanceStatus{
		State:     cloudprovider.InstanceCreating,
		ErrorInfo: errInfo,
	}
	cache := &stubInstancesCache{
		instances: map[string][]cloudprovider.Instance{
			"ng1": {
				{Id: "ng1-1", Status: &cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}},
				{Id: "ng1-err", Status: status},
				{Id: "ng1-unreg"},
				{Id: "unreg-ng-err"},
			},
		},
	}

	// Observe with nil timeoutConfig records unregistered nodes in Observation.UnregisteredNodes,
	// excludes them from Readiness, and avoids wasted NodeGroupForNode RPCs for them.
	o := New(provider, WithNodeInstancesCache(cache))
	snap, err := o.Observe(
		ctx,
		[]*apiv1.Node{nil, readyNode, noCondNode},
		now,
		WithInvalidateCacheForNodeGroups(),
		WithInvalidateCacheForNodeGroups("ng1"),
		WithInvalidateCacheForNodeGroups("ng2"),
	)
	require.NoError(t, err)
	assert.Equal(t, 2, snap.TotalNodes)
	assert.ElementsMatch(t, []string{"ng1", "ng2"}, cache.invalidatedNGIDs)
	assert.Contains(t, snap.UnregisteredNodes, "ng1-unreg")
	assert.Contains(t, snap.UnregisteredNodes, "unreg-ng-err")
	assert.Empty(t, snap.PerNodeGroupReadiness["ng1"].Unregistered)
	assert.Empty(t, snap.PerNodeGroupReadiness["ng1"].LongUnregistered)
	assert.Empty(t, snap.TotalReadiness.Unregistered)
	assert.Empty(t, snap.TotalReadiness.LongUnregistered)
	assert.Zero(t, provider.callsByNode["ng1-unreg"])
	assert.Zero(t, provider.callsByNode["unreg-ng-err"])

	// With timeoutConfig set, ng1-unreg is classified into Readiness while unreg-ng-err
	// (whose NodeGroupForNode fails) remains in UnregisteredNodes only.
	oWithTimeouts := New(provider, WithNodeInstancesCache(cache), WithTimeoutConfig(&stubTimeoutConfig{
		defaultStartup:   15 * time.Minute,
		defaultProvision: 15 * time.Minute,
	}))
	snapWithTimeouts, err := oWithTimeouts.Observe(ctx, []*apiv1.Node{readyNode}, now)
	require.NoError(t, err)
	assert.Contains(t, snapWithTimeouts.UnregisteredNodes, "ng1-unreg")
	assert.Contains(t, snapWithTimeouts.UnregisteredNodes, "unreg-ng-err")
	assert.Equal(t, []string{"ng1-unreg"}, snapWithTimeouts.PerNodeGroupReadiness["ng1"].Unregistered)
	assert.Equal(t, []string{"ng1-unreg"}, snapWithTimeouts.TotalReadiness.Unregistered)
	assert.Equal(t, 1, provider.callsByNode["ng1-unreg"])
	assert.Equal(t, 1, provider.callsByNode["unreg-ng-err"])

	// Mutating cached Instance.Status and ErrorInfo in place must not mutate published snapshot.
	status.State = cloudprovider.InstanceDeleting
	errInfo.ErrorMessage = "mutated"
	require.Len(t, snap.Instances["ng1"], 4)
	assert.Equal(t, cloudprovider.InstanceCreating, snap.Instances["ng1"][1].Status.State)
	assert.Equal(t, "initial", snap.Instances["ng1"][1].Status.ErrorInfo.ErrorMessage)
}
