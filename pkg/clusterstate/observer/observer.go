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
	"slices"
	"sync/atomic"

	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

type observerOptions struct {
	asyncChecker asyncnodegroups.AsyncNodeGroupStateChecker
}

// Option configures optional dependencies of ClusterObserver.
type Option func(*observerOptions)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously-creating (upcoming) node groups from running node groups.
// Passing nil falls back to the default no-op checker.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *observerOptions) {
		o.asyncChecker = checker
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock.
type ClusterObserver struct {
	cloudProvider cloudprovider.CloudProvider
	asyncChecker  asyncnodegroups.AsyncNodeGroupStateChecker

	latest atomic.Pointer[Observation]
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	var o observerOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	if o.asyncChecker == nil {
		o.asyncChecker = asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker()
	}
	return &ClusterObserver{
		cloudProvider: cloudProvider,
		asyncChecker:  o.asyncChecker,
	}
}

type nodeGroupSnapshot struct {
	running         []cloudprovider.NodeGroup
	targetSizes     map[string]int
	upcomingTargets map[string]int
}

// RefreshTargetSizes refreshes node group membership and target sizes from the cloud provider
// and publishes a new immutable Observation.
// Even if some or all TargetSize calls fail, the updated Observation is published and the
// joined error is returned.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	ngSnap, targetSizeErr := o.collectNodeGroups(ctx)
	obs := &Observation{
		RunningNodeGroups:            ngSnap.running,
		TargetSizes:                  ngSnap.targetSizes,
		UpcomingNodeGroupTargetSizes: ngSnap.upcomingTargets,
	}
	o.latest.Store(obs)
	return obs, targetSizeErr
}

// collectNodeGroups queries node groups and target sizes from the cloud provider without holding any lock.
func (o *ClusterObserver) collectNodeGroups(ctx context.Context) (nodeGroupSnapshot, error) {
	logger := klog.FromContext(ctx)
	all := slices.Clone(o.cloudProvider.NodeGroups(ctx))
	snap := nodeGroupSnapshot{
		running:         make([]cloudprovider.NodeGroup, 0, len(all)),
		targetSizes:     make(map[string]int, len(all)),
		upcomingTargets: make(map[string]int),
	}
	var targetSizeErrs []error

	for _, ng := range all {
		id := ng.Id()
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if !isUpcoming {
			snap.running = append(snap.running, ng)
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		if isUpcoming {
			snap.upcomingTargets[id] = size
		} else {
			snap.targetSizes[id] = size
		}
	}

	return snap, errors.Join(targetSizeErrs...)
}
