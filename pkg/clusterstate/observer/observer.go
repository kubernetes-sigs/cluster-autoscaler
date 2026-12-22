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
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
)

// Option configures a ClusterObserver.
type Option func(*ClusterObserver)

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously created upcoming node groups from running node groups.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *ClusterObserver) {
		o.asyncChecker = checker
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock.
type ClusterObserver struct {
	cloudProvider  cloudprovider.CloudProvider
	asyncChecker   asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache *utils.CloudProviderNodeInstancesCache

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	interrupt   chan struct{}

	historyMu    sync.Mutex
	nextSeq      uint64
	publishedSeq uint64
	latest       atomic.Pointer[Observation]
}

// New creates a new ClusterObserver for the given cloudProvider and options.
func New(cloudProvider cloudprovider.CloudProvider, opts ...Option) *ClusterObserver {
	o := &ClusterObserver{
		cloudProvider:  cloudProvider,
		asyncChecker:   asyncnodegroups.NewDefaultAsyncNodeGroupStateChecker(),
		instancesCache: utils.NewCloudProviderNodeInstancesCache(cloudProvider),
		interrupt:      make(chan struct{}),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	return o
}

// Start starts background refresh of the cloud provider node instances cache.
// Calling Start multiple times or after Stop is a no-op.
func (o *ClusterObserver) Start() {
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.started || o.stopped {
		return
	}
	o.started = true
	o.instancesCache.Start(o.interrupt)
}

// Stop stops background refresh of the cloud provider node instances cache.
// Calling Stop multiple times or before Start is safe.
func (o *ClusterObserver) Stop() {
	o.lifecycleMu.Lock()
	defer o.lifecycleMu.Unlock()
	if o.stopped {
		return
	}
	o.stopped = true
	close(o.interrupt)
}

// RefreshNodeInstancesCache refreshes the cloud provider node instances cache.
func (o *ClusterObserver) RefreshNodeInstancesCache(ctx context.Context) {
	o.instancesCache.Refresh(ctx)
}

// InvalidateNodeInstancesCacheEntry removes a node group from the cloud provider
// node instances cache.
func (o *ClusterObserver) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
}

// Latest returns the most recently published Observation, or nil if no observation
// has been published yet. Safe to call lock-free from any goroutine.
func (o *ClusterObserver) Latest() *Observation {
	return o.latest.Load()
}

func (o *ClusterObserver) reserveSeq() uint64 {
	o.historyMu.Lock()
	defer o.historyMu.Unlock()
	o.nextSeq++
	return o.nextSeq
}

// publishUpdate applies update onto a shallow copy of the latest published Observation
// and stores the resulting immutable snapshot. If a newer sequence has already been
// published, Latest() is left unchanged and the already-published Observation is returned.
func (o *ClusterObserver) publishUpdate(seq uint64, update func(*Observation)) *Observation {
	o.historyMu.Lock()
	defer o.historyMu.Unlock()
	prev := o.latest.Load()
	if seq < o.publishedSeq && prev != nil {
		return prev
	}
	var next Observation
	if prev != nil {
		next = *prev
	}
	update(&next)
	o.publishedSeq = seq
	o.latest.Store(&next)
	return &next
}

// RefreshTargetSizes fetches node group membership and target sizes from the cloud provider
// without holding any lock and returns a new immutable Observation.
// If TargetSize() fails for a node group, that group is skipped so healthy groups can
// still be autoscaled. Even if some or all TargetSize calls fail, the partial Observation
// is returned alongside the joined error; if all TargetSize calls fail, Latest() is left
// unchanged.
// If a newer observation was already published before this call completes, Latest() is
// not overwritten and the already-published Observation is returned.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	logger := klog.FromContext(ctx)
	seq := o.reserveSeq()
	all := o.cloudProvider.NodeGroups(ctx)
	runningNodeGroups := make([]cloudprovider.NodeGroup, 0, len(all))
	upcomingNodeGroupIDs := sets.New[string]()
	targetSizes := make(map[string]int, len(all))
	runningTargetSizes := make(map[string]int, len(all))
	var errs []error

	for _, ng := range all {
		id := ng.Id()
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if isUpcoming {
			upcomingNodeGroupIDs.Insert(id)
		} else {
			runningNodeGroups = append(runningNodeGroups, ng)
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			errs = append(errs, fmt.Errorf("node group %s: %w", id, err))
			continue
		}
		targetSizes[id] = size
		if !isUpcoming {
			runningTargetSizes[id] = size
		}
	}

	if len(all) > 0 && len(targetSizes) == 0 && len(errs) > 0 {
		return &Observation{
			RunningNodeGroups:    runningNodeGroups,
			UpcomingNodeGroupIDs: upcomingNodeGroupIDs,
			TargetSizes:          targetSizes,
			RunningTargetSizes:   runningTargetSizes,
		}, errors.Join(errs...)
	}

	obs := o.publishUpdate(seq, func(obs *Observation) {
		obs.RunningNodeGroups = runningNodeGroups
		obs.UpcomingNodeGroupIDs = upcomingNodeGroupIDs
		obs.TargetSizes = targetSizes
		obs.RunningTargetSizes = runningTargetSizes
	})

	return obs, errors.Join(errs...)
}
