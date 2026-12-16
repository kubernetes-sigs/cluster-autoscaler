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
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	mockprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/mocks"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

func TestRefreshTargetSizes(t *testing.T) {
	ctx := t.Context()

	t.Run("separates running and async upcoming node groups", func(t *testing.T) {
		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("running-ng", 0, 10, 3)
		provider.AddUpcomingNodeGroup("upcoming-ng", 0, 10, 2)

		o := New(provider, nil, WithAsyncNodeGroupStateChecker(&asyncnodegroups.MockAsyncNodeGroupStateChecker{
			IsUpcomingNodeGroup: map[string]bool{"upcoming-ng": true},
		}))

		obs, err := o.RefreshTargetSizes(ctx)
		require.NoError(t, err)
		require.Same(t, obs, o.latest.Load())
		require.Len(t, obs.RunningNodeGroups, 1)
		assert.Equal(t, "running-ng", obs.RunningNodeGroups[0].Id())
		assert.Equal(t, map[string]int{"running-ng": 3}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"upcoming-ng": 2}, obs.UpcomingNodeGroupTargetSizes)
		assert.Equal(t, map[string]int{"running-ng": 3, "upcoming-ng": 2}, obs.AllTargetSizes())
	})

	t.Run("partial TargetSize failure publishes snapshot and returns joined error", func(t *testing.T) {
		failingNG := &mockprovider.NodeGroup{}
		failingNG.On("Id").Return("broken")
		failingNG.On("TargetSize", mock.Anything).Return(0, errors.New("target size boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.AddNodeGroup("healthy", 0, 10, 5)
		provider.InsertNodeGroup(failingNG)

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.Same(t, obs, o.latest.Load())
		assert.Equal(t, map[string]int{"healthy": 5}, obs.TargetSizes)
		assert.Equal(t, map[string]int{"healthy": 5}, obs.AllTargetSizes())
	})

	t.Run("total TargetSize failure publishes empty target sizes and returns joined error", func(t *testing.T) {
		failingNG := &mockprovider.NodeGroup{}
		failingNG.On("Id").Return("broken")
		failingNG.On("TargetSize", mock.Anything).Return(0, errors.New("target size boom"))

		provider := testprovider.NewTestCloudProviderBuilder().Build()
		provider.InsertNodeGroup(failingNG)

		o := New(provider)
		obs, err := o.RefreshTargetSizes(ctx)
		require.ErrorContains(t, err, "node group broken")
		require.NotNil(t, obs)
		assert.Same(t, obs, o.latest.Load())
		assert.Empty(t, obs.TargetSizes)
		assert.Empty(t, obs.AllTargetSizes())
	})

	t.Run("nil Observation AllTargetSizes returns non-nil empty map", func(t *testing.T) {
		var obs *Observation
		assert.Empty(t, obs.AllTargetSizes())
		assert.NotNil(t, obs.AllTargetSizes())
	})
}
