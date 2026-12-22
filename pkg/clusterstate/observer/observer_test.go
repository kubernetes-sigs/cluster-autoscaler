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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
)

func failingTargetSizeNodeGroup(id string, targetSizeErr error) *mockprovider.NodeGroup {
	ng := &mockprovider.NodeGroup{}
	ng.On("Id").Return(id)
	ng.On("TargetSize").Return(0, targetSizeErr)
	return ng
}

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("all succeed including upcoming node groups", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		optionApplied := false
		o := New(provider, nil, func(*ClusterObserver) {
			optionApplied = true
		})
		assert.True(t, optionApplied)
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.TargetSizes)
	})

	t.Run("empty provider returns empty non-nil target sizes", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.NotNil(t, obs)
		assert.NotNil(t, obs.TargetSizes)
		assert.Empty(t, obs.TargetSizes)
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
	})

	t.Run("total TargetSize failure returns empty target sizes and joined error", func(t *testing.T) {
		errBroken := errors.New("could not find vmss: broken")

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingTargetSizeNodeGroup("broken", errBroken))

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, errBroken)
		assert.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.Empty(t, obs.TargetSizes)
	})
}
