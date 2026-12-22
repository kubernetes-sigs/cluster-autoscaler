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
	"fmt"

	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

// Option configures a ClusterObserver.
type Option func(*ClusterObserver)

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock.
type ClusterObserver struct {
	cloudProvider cloudprovider.CloudProvider
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	o := &ClusterObserver{
		cloudProvider: cloudProvider,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o
}

// RefreshTargetSizes fetches target sizes for all node groups from the cloud provider
// without holding any lock and returns a new immutable Observation.
// If TargetSize() fails for a node group, that group is skipped so healthy groups can
// still be autoscaled. Even if some or all TargetSize calls fail, the partial Observation
// is returned alongside the joined error.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	logger := klog.FromContext(ctx)
	all := o.cloudProvider.NodeGroups(ctx)
	obs := &Observation{
		TargetSizes: make(map[string]int, len(all)),
	}
	var errs []error

	for _, ng := range all {
		id := ng.Id()
		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			errs = append(errs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		obs.TargetSizes[id] = size
	}

	return obs, errors.Join(errs...)
}
