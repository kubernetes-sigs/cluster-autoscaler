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

package utils

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestCloudProviderNodeInstancesCache(t *testing.T) {
	// Fresh entry for node group in cache.
	nodeNg1_1 := BuildTestNode("ng1-1", 1000, 1000)
	instanceNg1_1 := buildRunningInstance(nodeNg1_1.Name)
	// Fresh entry for node group in cache - checks Invalidate function.
	nodeNg2_1 := BuildTestNode("ng2-1", 1000, 1000)
	instanceNg2_1 := buildRunningInstance(nodeNg2_1.Name)
	nodeNg2_2 := BuildTestNode("ng2-2", 1000, 1000)
	instanceNg2_2 := buildRunningInstance(nodeNg2_2.Name)
	// Stale entry for node group in cache - check Refresh function.
	nodeNg3_1 := BuildTestNode("ng3-1", 1000, 1000)
	instanceNg3_1 := buildRunningInstance(nodeNg3_1.Name)
	nodeNg3_2 := BuildTestNode("ng3-2", 1000, 1000)
	instanceNg3_2 := buildRunningInstance(nodeNg3_2.Name)
	// Removed node group.
	nodeNg4_1 := BuildTestNode("ng4-1", 1000, 1000)
	instanceNg4_1 := buildRunningInstance(nodeNg4_1.Name)

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNodeGroup("ng3", 1, 10, 1)
	provider.AddNode("ng1", nodeNg1_1)
	provider.AddNode("ng2", nodeNg2_2)
	provider.AddNode("ng3", nodeNg3_2)

	cache := NewCloudProviderNodeInstancesCache(provider)
	cache.cloudProviderNodeInstances["ng1"] = &cloudProviderNodeInstancesCacheEntry{
		instances:   []cloudprovider.Instance{instanceNg1_1},
		refreshTime: time.Now(),
	}
	cache.cloudProviderNodeInstances["ng2"] = &cloudProviderNodeInstancesCacheEntry{
		instances:   []cloudprovider.Instance{instanceNg2_1},
		refreshTime: time.Now(),
	}
	cache.cloudProviderNodeInstances["ng3"] = &cloudProviderNodeInstancesCacheEntry{
		instances:   []cloudprovider.Instance{instanceNg3_1},
		refreshTime: time.Now().Add(-time.Hour),
	}
	cache.cloudProviderNodeInstances["ng4"] = &cloudProviderNodeInstancesCacheEntry{
		instances:   []cloudprovider.Instance{instanceNg4_1},
		refreshTime: time.Now(),
	}

	// Fetch stale instances.
	results, err := cache.GetCloudProviderNodeInstances(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, map[string][]cloudprovider.Instance{"ng1": {instanceNg1_1}, "ng2": {instanceNg2_1}, "ng3": {instanceNg3_1}}, results)
	assert.Equal(t, 4, len(cache.cloudProviderNodeInstances))

	// Invalidate entry in cache.
	cache.InvalidateCacheEntry(context.Background(), provider.GetNodeGroup("ng2"))
	results, err = cache.GetCloudProviderNodeInstances(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, map[string][]cloudprovider.Instance{"ng1": {instanceNg1_1}, "ng2": {instanceNg2_2}, "ng3": {instanceNg3_1}}, results)
	assert.Equal(t, 4, len(cache.cloudProviderNodeInstances))

	// Refresh cache.
	cache.Refresh(context.Background())
	results, err = cache.GetCloudProviderNodeInstances(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, map[string][]cloudprovider.Instance{"ng1": {instanceNg1_1}, "ng2": {instanceNg2_2}, "ng3": {instanceNg3_2}}, results)
	assert.Equal(t, 3, len(cache.cloudProviderNodeInstances))
}

func buildRunningInstance(name string) cloudprovider.Instance {
	return cloudprovider.Instance{
		Id: name,
		Status: &cloudprovider.InstanceStatus{
			State: cloudprovider.InstanceRunning,
		},
	}
}

func TestGetCloudProviderNodeInstancesForGroups(t *testing.T) {
	t.Run("scopes results to requested groups without evicting unrequested cache entries", func(t *testing.T) {
		ctx := t.Context()
		n1 := BuildTestNode("ng1-1", 1000, 1000)
		n2 := BuildTestNode("ng2-1", 1000, 1000)

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("ng1", 0, 10, 1)
		provider.AddNodeGroup("ng2", 0, 10, 1)
		provider.AddNode("ng1", n1)
		provider.AddNode("ng2", n2)

		cache := NewCloudProviderNodeInstancesCache(provider)
		// Populate both ng1 and ng2 via Refresh.
		cache.Refresh(ctx)
		require.Len(t, cache.cloudProviderNodeInstances, 2)

		// Request only ng1 (plus a nil entry which must be ignored safely).
		results, err := cache.GetCloudProviderNodeInstancesForGroups(ctx, []cloudprovider.NodeGroup{nil, provider.GetNodeGroup("ng1")})
		require.NoError(t, err)
		assert.Equal(t, map[string][]cloudprovider.Instance{"ng1": {buildRunningInstance("ng1-1")}}, results)
		// ng2 remains cached and was not evicted.
		assert.Contains(t, cache.cloudProviderNodeInstances, "ng2")

		// Nil InvalidateCacheEntry is a safe no-op.
		cache.InvalidateCacheEntry(ctx, nil)
		assert.Len(t, cache.cloudProviderNodeInstances, 2)
	})

	t.Run("returns nil map and error when Nodes fails for a requested group", func(t *testing.T) {
		ctx := t.Context()
		wantErr := errors.New("test error")
		broken := &mockprovider.NodeGroup{}
		broken.On("Id").Return("broken")
		broken.On("Nodes").Return(([]cloudprovider.Instance)(nil), wantErr)

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 0, 10, 1)
		provider.AddNode("healthy", BuildTestNode("healthy-1", 1000, 1000))
		provider.InsertNodeGroup(broken)

		cache := NewCloudProviderNodeInstancesCache(provider)
		results, err := cache.GetCloudProviderNodeInstancesForGroups(ctx, []cloudprovider.NodeGroup{provider.GetNodeGroup("healthy"), broken})
		assert.Nil(t, results)
		assert.ErrorIs(t, err, wantErr)
	})
}
