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

// Package observer provides read-only observation of Kubernetes and cloud provider
// cluster state, publishing immutable Observation snapshots without holding locks
// across cloud provider RPCs.
package observer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"
)

type observerOptions struct {
	timeoutConfig  TimeoutConfigGetter
	asyncChecker   asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache NodeInstancesCache
}

// Option configures optional dependencies of ClusterObserver.
type Option func(*observerOptions)

// WithTimeoutConfig sets the per-node-group timeout configuration provider.
// Passing nil leaves timeout configuration unset (falling back to default MaxNodeStartupTime).
func WithTimeoutConfig(getter TimeoutConfigGetter) Option {
	return func(o *observerOptions) {
		o.timeoutConfig = getter
	}
}

// WithAsyncNodeGroupStateChecker sets the checker used to distinguish
// asynchronously-creating (upcoming) node groups from running node groups.
// Passing nil falls back to the default no-op checker.
func WithAsyncNodeGroupStateChecker(checker asyncnodegroups.AsyncNodeGroupStateChecker) Option {
	return func(o *observerOptions) {
		o.asyncChecker = checker
	}
}

// WithNodeInstancesCache sets the cache used to query cloud provider node instances.
// Passing nil falls back to the default CloudProviderNodeInstancesCache.
func WithNodeInstancesCache(cache NodeInstancesCache) Option {
	return func(o *observerOptions) {
		o.instancesCache = cache
	}
}

type observeOptions struct {
	invalidateCacheForGroups sets.Set[string]
}

// ObserveOption configures a single call to ClusterObserver.Observe.
type ObserveOption func(*observeOptions)

// WithInvalidateCacheForGroups invalidates the node instances cache entries for the
// specified running node group IDs before querying instances.
func WithInvalidateCacheForGroups(nodeGroupIDs ...string) ObserveOption {
	return func(o *observeOptions) {
		if len(nodeGroupIDs) == 0 {
			return
		}
		if o.invalidateCacheForGroups == nil {
			o.invalidateCacheForGroups = sets.New[string]()
		}
		o.invalidateCacheForGroups.Insert(nodeGroupIDs...)
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock, and Latest() is lock-free.
type ClusterObserver struct {
	cloudProvider  cloudprovider.CloudProvider
	timeoutConfig  TimeoutConfigGetter
	asyncChecker   asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache NodeInstancesCache

	interrupt chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once

	latest atomic.Pointer[Observation]

	historyMu                     sync.Mutex
	unregisteredFirstSeen         map[string]UnregisteredNode
	previousInstances             map[string][]cloudprovider.Instance
	previousPerNodeGroupReadiness map[string]Readiness
}

// New creates a new ClusterObserver for the given cloudProvider and options.
// cloudProvider must be non-nil for Observe and RefreshTargetSizes to succeed.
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
	if o.instancesCache == nil && cloudProvider != nil {
		o.instancesCache = utils.NewCloudProviderNodeInstancesCache(cloudProvider)
	}
	return &ClusterObserver{
		cloudProvider:         cloudProvider,
		timeoutConfig:         o.timeoutConfig,
		asyncChecker:          o.asyncChecker,
		instancesCache:        o.instancesCache,
		interrupt:             make(chan struct{}),
		unregisteredFirstSeen: make(map[string]UnregisteredNode),
	}
}

// Start starts background components (such as the node instances cache refresher).
// It is safe to call multiple times and concurrently; background components are started at most once.
func (o *ClusterObserver) Start() {
	o.startOnce.Do(func() {
		if o.instancesCache != nil {
			o.instancesCache.Start(o.interrupt)
		}
	})
}

// Stop stops background components. It is safe to call multiple times and concurrently.
func (o *ClusterObserver) Stop() {
	o.stopOnce.Do(func() {
		close(o.interrupt)
	})
}

// Latest returns the most recently published Observation snapshot, or nil if none has been published yet.
func (o *ClusterObserver) Latest() *Observation {
	return o.latest.Load()
}

// RefreshInstancesCache refreshes the underlying cloud provider node instances cache.
func (o *ClusterObserver) RefreshInstancesCache(ctx context.Context) {
	if o.instancesCache != nil {
		o.instancesCache.Refresh(ctx)
	}
}

// InvalidateInstancesCacheEntry removes the cached instances entry for the given node group.
func (o *ClusterObserver) InvalidateInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	if o.instancesCache != nil {
		o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
	}
}

// Observe queries the cloud provider and classifies the given Kubernetes nodes at currentTime,
// publishing and returning a new immutable Observation snapshot.
// If cloudProvider is nil, TargetSize fails for all node groups, or fetching node instances fails,
// Observe returns an error without modifying the latest snapshot or internal history.
func (o *ClusterObserver) Observe(ctx context.Context, nodes []*apiv1.Node, currentTime time.Time, opts ...ObserveOption) (*Observation, error) {
	if o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}
	if o.instancesCache == nil {
		return nil, errors.New("node instances cache is nil")
	}
	logger := klog.FromContext(ctx)
	var observeOpts observeOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&observeOpts)
		}
	}

	// 1. Collect node groups, autoscaled/autoprovisioned counts, and target sizes (unlocked).
	allNodeGroups := slices.Clone(o.cloudProvider.NodeGroups(ctx))
	runningNodeGroups := make([]cloudprovider.NodeGroup, 0, len(allNodeGroups))
	nodeGroupsByID := make(map[string]cloudprovider.NodeGroup, len(allNodeGroups))
	targetSizes := make(map[string]int, len(allNodeGroups))
	unknownTargetSizes := make(map[string]bool)
	upcomingTargets := make(map[string]int)
	autoscaledCount := 0
	autoprovisionedCount := 0
	var targetSizeErrs []error

	for _, ng := range allNodeGroups {
		id := ng.Id()
		nodeGroupsByID[id] = ng
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if !isUpcoming {
			runningNodeGroups = append(runningNodeGroups, ng)
			if ng.Autoprovisioned(ctx) {
				autoprovisionedCount++
			} else {
				autoscaledCount++
			}
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			if !isUpcoming {
				unknownTargetSizes[id] = true
			}
			continue
		}
		if isUpcoming {
			upcomingTargets[id] = size
		} else {
			targetSizes[id] = size
		}
	}

	if targetSizeErr := errors.Join(targetSizeErrs...); targetSizeErr != nil {
		logger.Info("Failed to get target sizes for some node groups", "err", targetSizeErr)
		if len(targetSizes)+len(upcomingTargets) == 0 {
			return nil, targetSizeErr
		}
	}

	// 2. Invalidate cache entries for requested running node groups and fetch instances (unlocked).
	if len(observeOpts.invalidateCacheForGroups) > 0 {
		for _, ng := range runningNodeGroups {
			if observeOpts.invalidateCacheForGroups.Has(ng.Id()) {
				o.instancesCache.InvalidateCacheEntry(ctx, ng)
			}
		}
	}
	rawInstances, err := o.instancesCache.GetCloudProviderNodeInstances(ctx)
	if err != nil {
		return nil, err
	}
	instances := cloneInstancesMap(rawInstances)
	if instances == nil {
		instances = make(map[string][]cloudprovider.Instance)
	}

	// 3. Identify deleted nodes and currently unregistered cloud instances (unlocked).
	deletedNodes := o.findDeletedNodes(ctx, nodes)
	notRegistered := findNotRegisteredNodes(nodes, instances, currentTime)

	// Preserve UnregisteredSince timestamps from prior observation history into a fresh map.
	o.historyMu.Lock()
	unregisteredNodes := make(map[string]UnregisteredNode, len(notRegistered))
	for _, u := range notRegistered {
		if prev, found := o.unregisteredFirstSeen[u.Node.Name]; found {
			unregisteredNodes[u.Node.Name] = prev
		} else {
			unregisteredNodes[u.Node.Name] = u
		}
	}
	o.historyMu.Unlock()

	// 4. Classify registered and unregistered nodes (all cloud RPCs run unlocked).
	maxNodeStartupTimes := make(map[string]time.Duration)
	unknownMaxNodeStartupTimes := make(map[string]bool)
	registeredInputs := make([]registeredNodeInput, 0, len(nodes))
	for _, node := range nodes {
		nodeGroup, errNg := o.cloudProvider.NodeGroupForNode(ctx, node)
		nr, errReady := kube_util.GetNodeReadiness(node)
		maxNodeStartupTime := MaxNodeStartupTime
		if errNg == nil && nodeGroup != nil {
			if o.timeoutConfig != nil {
				if startupTime, err := o.timeoutConfig.GetMaxNodeStartupTime(ctx, nodeGroup); err == nil {
					maxNodeStartupTime = startupTime
					maxNodeStartupTimes[nodeGroup.Id()] = startupTime
					delete(unknownMaxNodeStartupTimes, nodeGroup.Id())
				} else if _, known := maxNodeStartupTimes[nodeGroup.Id()]; !known {
					unknownMaxNodeStartupTimes[nodeGroup.Id()] = true
				}
			} else {
				unknownMaxNodeStartupTimes[nodeGroup.Id()] = true
			}
		}
		logger.V(5).Info("Node: using maxNodeStartupTime", "nodeName", node.Name, "maxNodeStartupTime", maxNodeStartupTime)

		var nodeGroupID string
		// Node is most likely not autoscaled, however check the errors.
		if nodeGroup == nil {
			if errNg != nil {
				logger.Info("Failed to get nodegroup for node", "nodeName", node.Name, "err", errNg)
			}
			if errReady != nil {
				logger.Info("Failed to get readiness info for node", "nodeName", node.Name, "err", errReady)
			}
		} else {
			nodeGroupID = nodeGroup.Id()
		}

		registeredInputs = append(registeredInputs, registeredNodeInput{
			node:               node,
			nodeGroupID:        nodeGroupID,
			readiness:          nr,
			maxNodeStartupTime: maxNodeStartupTime,
			isDeleted:          deletedNodes[node.Name],
		})
	}

	maxNodeProvisionTimes := make(map[string]time.Duration)
	unregisteredInputs := make([]unregisteredNodeInput, 0, len(unregisteredNodes))
	for _, unregistered := range unregisteredNodes {
		nodeGroup, errNg := o.cloudProvider.NodeGroupForNode(ctx, unregistered.Node)
		if errNg != nil {
			logger.Info("Failed to get nodegroup for node", "nodeName", unregistered.Node.Name, "err", errNg)
			continue
		}
		if nodeGroup == nil {
			logger.Info("Nodegroup is nil for node", "nodeName", unregistered.Node.Name)
			continue
		}
		if o.timeoutConfig == nil {
			logger.Info("Failed to get maxNodeProvisionTime for node in node group: timeout config is nil", "nodeName", unregistered.Node.Name, "nodeGroupId", nodeGroup.Id())
			continue
		}
		maxNodeProvisionTime, err := o.timeoutConfig.GetMaxNodeProvisionTime(ctx, nodeGroup)
		if err != nil {
			logger.Info("Failed to get maxNodeProvisionTime for node in node group", "nodeName", unregistered.Node.Name, "nodeGroupId", nodeGroup.Id(), "err", err)
			continue
		}
		maxNodeProvisionTimes[nodeGroup.Id()] = maxNodeProvisionTime
		unregisteredInputs = append(unregisteredInputs, unregisteredNodeInput{
			node:                 unregistered,
			nodeGroupID:          nodeGroup.Id(),
			maxNodeProvisionTime: maxNodeProvisionTime,
		})
	}

	perNodeGroupReadiness, totalReadiness := classifyNodes(registeredInputs, unregisteredInputs, currentTime)
	if len(totalReadiness.LongUnregistered) > 0 {
		logger.V(3).Info("Found longUnregistered Nodes", "nodesCount", len(totalReadiness.LongUnregistered))
	}

	// 5. Linearize history commit and latest publication under historyMu (zero RPCs).
	nextFirstSeen := maps.Clone(unregisteredNodes)

	o.historyMu.Lock()
	prevInstances := o.previousInstances
	prevReadiness := o.previousPerNodeGroupReadiness
	o.previousInstances = instances
	o.previousPerNodeGroupReadiness = perNodeGroupReadiness
	o.unregisteredFirstSeen = nextFirstSeen

	obs := &Observation{
		Time:                           currentTime,
		TotalNodes:                     len(nodes),
		RunningNodeGroups:              runningNodeGroups,
		AllNodeGroups:                  allNodeGroups,
		NodeGroupsByID:                 nodeGroupsByID,
		TargetSizes:                    targetSizes,
		UnknownTargetSizes:             unknownTargetSizes,
		UpcomingNodeGroupTargetSizes:   upcomingTargets,
		Instances:                      instances,
		PreviousInstances:              prevInstances,
		UnregisteredNodes:              unregisteredNodes,
		DeletedNodes:                   deletedNodes,
		PerNodeGroupReadiness:          perNodeGroupReadiness,
		PreviousPerNodeGroupReadiness:  prevReadiness,
		TotalReadiness:                 totalReadiness,
		MaxNodeProvisionTimes:          maxNodeProvisionTimes,
		MaxNodeStartupTimes:            maxNodeStartupTimes,
		UnknownMaxNodeStartupTimes:     unknownMaxNodeStartupTimes,
		AutoscaledNodeGroupsCount:      autoscaledCount,
		AutoprovisionedNodeGroupsCount: autoprovisionedCount,
	}
	o.latest.Store(obs)
	o.historyMu.Unlock()
	return obs, nil
}

// RefreshTargetSizes refreshes node group membership and target sizes from the cloud provider
// and publishes a new immutable Observation carrying forward prior readiness and instance state.
// Even if some or all TargetSize calls fail, the updated Observation is published (recording
// failed running groups in UnknownTargetSizes) and the joined error is returned.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	if o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}
	logger := klog.FromContext(ctx)

	allNodeGroups := slices.Clone(o.cloudProvider.NodeGroups(ctx))
	runningNodeGroups := make([]cloudprovider.NodeGroup, 0, len(allNodeGroups))
	nodeGroupsByID := make(map[string]cloudprovider.NodeGroup, len(allNodeGroups))
	targetSizes := make(map[string]int, len(allNodeGroups))
	unknownTargetSizes := make(map[string]bool)
	upcomingTargets := make(map[string]int)
	var targetSizeErrs []error

	for _, ng := range allNodeGroups {
		id := ng.Id()
		nodeGroupsByID[id] = ng
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if !isUpcoming {
			runningNodeGroups = append(runningNodeGroups, ng)
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			if !isUpcoming {
				unknownTargetSizes[id] = true
			}
			continue
		}
		if isUpcoming {
			upcomingTargets[id] = size
		} else {
			targetSizes[id] = size
		}
	}

	// Linearize read-copy-store against concurrent Observe/RefreshTargetSizes under historyMu (zero RPCs).
	o.historyMu.Lock()
	prev := o.latest.Load()
	var obs *Observation
	if prev != nil {
		carriedInstances := cloneInstancesMap(prev.Instances)
		if carriedInstances == nil {
			carriedInstances = make(map[string][]cloudprovider.Instance)
		}
		obs = &Observation{
			Time:                           prev.Time,
			TotalNodes:                     prev.TotalNodes,
			RunningNodeGroups:              runningNodeGroups,
			AllNodeGroups:                  allNodeGroups,
			NodeGroupsByID:                 nodeGroupsByID,
			TargetSizes:                    targetSizes,
			UnknownTargetSizes:             unknownTargetSizes,
			UpcomingNodeGroupTargetSizes:   upcomingTargets,
			Instances:                      carriedInstances,
			PreviousInstances:              cloneInstancesMap(prev.PreviousInstances),
			UnregisteredNodes:              maps.Clone(prev.UnregisteredNodes),
			DeletedNodes:                   maps.Clone(prev.DeletedNodes),
			PerNodeGroupReadiness:          maps.Clone(prev.PerNodeGroupReadiness),
			PreviousPerNodeGroupReadiness:  maps.Clone(prev.PreviousPerNodeGroupReadiness),
			TotalReadiness:                 prev.TotalReadiness,
			MaxNodeProvisionTimes:          maps.Clone(prev.MaxNodeProvisionTimes),
			MaxNodeStartupTimes:            maps.Clone(prev.MaxNodeStartupTimes),
			UnknownMaxNodeStartupTimes:     maps.Clone(prev.UnknownMaxNodeStartupTimes),
			AutoscaledNodeGroupsCount:      prev.AutoscaledNodeGroupsCount,
			AutoprovisionedNodeGroupsCount: prev.AutoprovisionedNodeGroupsCount,
		}
	} else {
		obs = &Observation{
			RunningNodeGroups:            runningNodeGroups,
			AllNodeGroups:                allNodeGroups,
			NodeGroupsByID:               nodeGroupsByID,
			TargetSizes:                  targetSizes,
			UnknownTargetSizes:           unknownTargetSizes,
			UpcomingNodeGroupTargetSizes: upcomingTargets,
			Instances:                    make(map[string][]cloudprovider.Instance),
			UnregisteredNodes:            make(map[string]UnregisteredNode),
			DeletedNodes:                 make(map[string]bool),
			PerNodeGroupReadiness:        make(map[string]Readiness),
			MaxNodeProvisionTimes:        make(map[string]time.Duration),
			MaxNodeStartupTimes:          make(map[string]time.Duration),
			UnknownMaxNodeStartupTimes:   make(map[string]bool),
		}
	}

	o.latest.Store(obs)
	o.historyMu.Unlock()
	return obs, errors.Join(targetSizeErrs...)
}

func (o *ClusterObserver) findDeletedNodes(ctx context.Context, allNodes []*apiv1.Node) map[string]bool {
	deletedNodes := make(map[string]bool)
	for _, node := range allNodes {
		if !o.hasCloudProviderInstance(ctx, node) {
			deletedNodes[node.Name] = true
		}
	}
	return deletedNodes
}

func (o *ClusterObserver) hasCloudProviderInstance(ctx context.Context, node *apiv1.Node) bool {
	logger := klog.FromContext(ctx)
	exists, err := o.cloudProvider.HasInstance(ctx, node)
	if err == nil {
		return exists
	}
	if !errors.Is(err, cloudprovider.ErrNotImplemented) {
		logger.Info("Failed to check cloud provider has instance", "nodeName", node.Name, "err", err)
	}
	return !taints.HasToBeDeletedTaint(node)
}

func cloneInstancesMap(src map[string][]cloudprovider.Instance) map[string][]cloudprovider.Instance {
	if src == nil {
		return nil
	}
	dst := make(map[string][]cloudprovider.Instance, len(src))
	for k, v := range src {
		dst[k] = slices.Clone(v)
	}
	return dst
}
