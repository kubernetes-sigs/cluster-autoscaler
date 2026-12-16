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
	timeoutConfig             TimeoutConfigGetter
	asyncChecker              asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache            NodeInstancesCache
	defaultMaxNodeStartupTime time.Duration
}

// Option configures optional dependencies of ClusterObserver.
type Option func(*observerOptions)

// WithTimeoutConfig sets the per-node-group timeout configuration provider.
// Passing nil leaves timeout configuration unset: registered nodes fall back to
// defaultMaxNodeStartupTime, while unregistered nodes are still recorded in
// Observation.UnregisteredNodes but are excluded from Readiness.Unregistered and
// Readiness.LongUnregistered (MaxNodeProvisionTime has no package default).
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

// WithDefaultMaxNodeStartupTime sets the default maximum time from node registration
// to readiness used when a node does not belong to any node group or its node group
// options cannot be read. Passing a non-positive duration (<= 0) falls back to the
// package MaxNodeStartupTime constant (15m).
func WithDefaultMaxNodeStartupTime(d time.Duration) Option {
	return func(o *observerOptions) {
		o.defaultMaxNodeStartupTime = d
	}
}

type observeOptions struct {
	invalidateCacheForNodeGroups sets.Set[string]
}

// ObserveOption configures a single call to ClusterObserver.Observe.
type ObserveOption func(*observeOptions)

// WithInvalidateCacheForNodeGroups invalidates the node instances cache entries for the
// specified running node group IDs before querying instances. Passing this option multiple
// times accumulates all specified node group IDs into the invalidation set.
func WithInvalidateCacheForNodeGroups(nodeGroupIDs ...string) ObserveOption {
	return func(o *observeOptions) {
		if len(nodeGroupIDs) == 0 {
			return
		}
		if o.invalidateCacheForNodeGroups == nil {
			o.invalidateCacheForNodeGroups = sets.New[string]()
		}
		o.invalidateCacheForNodeGroups.Insert(nodeGroupIDs...)
	}
}

// ClusterObserver produces immutable Observation snapshots of cluster and cloud provider state.
// All cloud provider RPCs run without holding any lock, and Latest() is lock-free and safe for
// concurrent readers. Writers (Observe and RefreshTargetSizes) are expected to be serialized by
// the caller (e.g., StaticAutoscaler's single-threaded RunOnce loop); concurrent calls remain
// memory-race-free without holding locks across RPCs, but last-to-publish wins.
type ClusterObserver struct {
	cloudProvider             cloudprovider.CloudProvider
	timeoutConfig             TimeoutConfigGetter
	asyncChecker              asyncnodegroups.AsyncNodeGroupStateChecker
	instancesCache            NodeInstancesCache
	defaultMaxNodeStartupTime time.Duration

	interrupt chan struct{}
	startOnce sync.Once
	stopOnce  sync.Once

	latest atomic.Pointer[Observation]

	historyMu                     sync.Mutex
	unregisteredFirstSeen         map[string]time.Time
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
	if o.defaultMaxNodeStartupTime <= 0 {
		o.defaultMaxNodeStartupTime = MaxNodeStartupTime
	}
	return &ClusterObserver{
		cloudProvider:             cloudProvider,
		timeoutConfig:             o.timeoutConfig,
		asyncChecker:              o.asyncChecker,
		instancesCache:            o.instancesCache,
		defaultMaxNodeStartupTime: o.defaultMaxNodeStartupTime,
		interrupt:                 make(chan struct{}),
		unregisteredFirstSeen:     make(map[string]time.Time),
	}
}

// Start starts background components (such as the node instances cache refresher).
// It is safe to call multiple times and concurrently; background components are started at most once.
// If Stop was already called, Start is a no-op.
func (o *ClusterObserver) Start() {
	o.startOnce.Do(func() {
		if o.interrupt != nil {
			select {
			case <-o.interrupt:
				return
			default:
			}
		}
		if o.instancesCache != nil {
			o.instancesCache.Start(o.interrupt)
		}
	})
}

// Stop stops background components. It is safe to call multiple times and concurrently.
func (o *ClusterObserver) Stop() {
	o.stopOnce.Do(func() {
		if o.interrupt != nil {
			close(o.interrupt)
		}
	})
}

// Latest returns the most recently published Observation snapshot, or nil if none has been published yet.
func (o *ClusterObserver) Latest() *Observation {
	return o.latest.Load()
}

// RefreshNodeInstancesCache refreshes the underlying cloud provider node instances cache.
func (o *ClusterObserver) RefreshNodeInstancesCache(ctx context.Context) {
	if o.instancesCache != nil {
		o.instancesCache.Refresh(ctx)
	}
}

// InvalidateNodeInstancesCacheEntry removes the cached instances entry for the given node group.
func (o *ClusterObserver) InvalidateNodeInstancesCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup) {
	if o.instancesCache != nil && nodeGroup != nil {
		o.instancesCache.InvalidateCacheEntry(ctx, nodeGroup)
	}
}

type nodeGroupSnapshot struct {
	all                  []cloudprovider.NodeGroup
	running              []cloudprovider.NodeGroup
	byID                 map[string]cloudprovider.NodeGroup
	targetSizes          map[string]int
	unknownTargetSizes   map[string]bool
	upcomingTargets      map[string]int
	autoscaledCount      int
	autoprovisionedCount int
}

// Observe queries the cloud provider and classifies the given Kubernetes nodes at currentTime,
// publishing and returning a new immutable Observation snapshot.
// If cloudProvider is nil, TargetSize fails for all node groups, or fetching node instances fails,
// Observe returns an error without modifying the latest snapshot or internal history.
// When TimeoutConfigGetter is nil, registered nodes fall back to defaultMaxNodeStartupTime and
// unregistered nodes are recorded in Observation.UnregisteredNodes but excluded from Readiness.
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

	ngSnap, targetSizeErr := o.collectNodeGroups(ctx, true)
	if targetSizeErr != nil {
		logger.Info("Failed to get target sizes for some node groups", "err", targetSizeErr)
		if len(ngSnap.targetSizes)+len(ngSnap.upcomingTargets) == 0 {
			return nil, targetSizeErr
		}
	}

	instances, err := o.fetchInstances(ctx, ngSnap.running, observeOpts.invalidateCacheForNodeGroups)
	if err != nil {
		return nil, err
	}

	deletedNodes := o.findDeletedNodes(ctx, nodes)
	unregisteredNodes := o.resolveUnregisteredNodes(nodes, instances, currentTime)

	registeredInputs, maxNodeStartupTimes, unknownMaxNodeStartupTimes := o.buildRegisteredInputs(ctx, nodes, deletedNodes)
	unregisteredInputs := o.buildUnregisteredInputs(ctx, unregisteredNodes)

	perNodeGroupReadiness, totalReadiness := classifyNodes(registeredInputs, unregisteredInputs, currentTime)
	if len(totalReadiness.LongUnregistered) > 0 {
		logger.V(3).Info("Found longUnregistered Nodes", "nodesCount", len(totalReadiness.LongUnregistered))
	}

	obs := &Observation{
		Time:                           currentTime,
		TotalNodes:                     len(registeredInputs),
		RunningNodeGroups:              ngSnap.running,
		AllNodeGroups:                  ngSnap.all,
		NodeGroupsByID:                 ngSnap.byID,
		TargetSizes:                    ngSnap.targetSizes,
		UnknownTargetSizes:             ngSnap.unknownTargetSizes,
		UpcomingNodeGroupTargetSizes:   ngSnap.upcomingTargets,
		Instances:                      instances,
		UnregisteredNodes:              unregisteredNodes,
		DeletedNodes:                   deletedNodes,
		PerNodeGroupReadiness:          perNodeGroupReadiness,
		TotalReadiness:                 totalReadiness,
		MaxNodeStartupTimes:            maxNodeStartupTimes,
		UnknownMaxNodeStartupTimes:     unknownMaxNodeStartupTimes,
		AutoscaledNodeGroupsCount:      ngSnap.autoscaledCount,
		AutoprovisionedNodeGroupsCount: ngSnap.autoprovisionedCount,
	}
	o.commitObservation(obs)
	return obs, nil
}

// RefreshTargetSizes refreshes node group membership and target sizes from the cloud provider
// and publishes a new immutable Observation carrying forward prior readiness, instance state,
// and node group counts (AutoscaledNodeGroupsCount and AutoprovisionedNodeGroupsCount are not
// recomputed because RefreshTargetSizes does not call NodeGroup.Autoprovisioned).
// Even if some or all TargetSize calls fail, the updated Observation is published (recording
// failed running groups in UnknownTargetSizes) and the joined error is returned.
func (o *ClusterObserver) RefreshTargetSizes(ctx context.Context) (*Observation, error) {
	if o.cloudProvider == nil {
		return nil, errors.New("cloud provider is nil")
	}

	ngSnap, targetSizeErr := o.collectNodeGroups(ctx, false)

	// Linearize read-copy-store against concurrent Observe/RefreshTargetSizes under historyMu (zero RPCs).
	o.historyMu.Lock()
	prev := o.latest.Load()
	var obs *Observation
	if prev != nil {
		obsCopy := *prev
		obsCopy.RunningNodeGroups = ngSnap.running
		obsCopy.AllNodeGroups = ngSnap.all
		obsCopy.NodeGroupsByID = ngSnap.byID
		obsCopy.TargetSizes = ngSnap.targetSizes
		obsCopy.UnknownTargetSizes = ngSnap.unknownTargetSizes
		obsCopy.UpcomingNodeGroupTargetSizes = ngSnap.upcomingTargets
		obs = &obsCopy
	} else {
		obs = &Observation{
			RunningNodeGroups:            ngSnap.running,
			AllNodeGroups:                ngSnap.all,
			NodeGroupsByID:               ngSnap.byID,
			TargetSizes:                  ngSnap.targetSizes,
			UnknownTargetSizes:           ngSnap.unknownTargetSizes,
			UpcomingNodeGroupTargetSizes: ngSnap.upcomingTargets,
			Instances:                    make(map[string][]cloudprovider.Instance),
			UnregisteredNodes:            make(map[string]UnregisteredNode),
			DeletedNodes:                 make(map[string]bool),
			PerNodeGroupReadiness:        make(map[string]Readiness),
			MaxNodeStartupTimes:          make(map[string]time.Duration),
			UnknownMaxNodeStartupTimes:   make(map[string]bool),
		}
	}

	o.latest.Store(obs)
	o.historyMu.Unlock()
	return obs, targetSizeErr
}

// collectNodeGroups queries node groups and target sizes from the cloud provider without holding any lock.
// When countNodeGroups is true, it also counts autoscaled vs autoprovisioned running node groups.
func (o *ClusterObserver) collectNodeGroups(ctx context.Context, countNodeGroups bool) (nodeGroupSnapshot, error) {
	logger := klog.FromContext(ctx)
	all := slices.Clone(o.cloudProvider.NodeGroups(ctx))
	snap := nodeGroupSnapshot{
		all:                all,
		running:            make([]cloudprovider.NodeGroup, 0, len(all)),
		byID:               make(map[string]cloudprovider.NodeGroup, len(all)),
		targetSizes:        make(map[string]int, len(all)),
		unknownTargetSizes: make(map[string]bool),
		upcomingTargets:    make(map[string]int),
	}
	var targetSizeErrs []error

	for _, ng := range all {
		id := ng.Id()
		snap.byID[id] = ng
		isUpcoming := o.asyncChecker.IsUpcoming(ng)
		if !isUpcoming {
			snap.running = append(snap.running, ng)
			if countNodeGroups {
				if ng.Autoprovisioned(ctx) {
					snap.autoprovisionedCount++
				} else {
					snap.autoscaledCount++
				}
			}
		}

		size, err := ng.TargetSize(ctx)
		if err != nil {
			logger.Info("Failed to get target size for node group", "nodeGroup", id, "err", err)
			targetSizeErrs = append(targetSizeErrs, fmt.Errorf("node group %s: %w", id, err))
			if !isUpcoming {
				snap.unknownTargetSizes[id] = true
			}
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

// fetchInstances invalidates cache entries for requested running node groups and returns a
// deep-cloned snapshot of cloud provider instances without holding any lock.
func (o *ClusterObserver) fetchInstances(ctx context.Context, runningNodeGroups []cloudprovider.NodeGroup, invalidateIDs sets.Set[string]) (map[string][]cloudprovider.Instance, error) {
	if len(invalidateIDs) > 0 {
		for _, ng := range runningNodeGroups {
			if invalidateIDs.Has(ng.Id()) {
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
	return instances, nil
}

// resolveUnregisteredNodes identifies cloud instances that are not yet registered in Kubernetes
// and preserves their UnregisteredSince timestamps from prior observation history.
func (o *ClusterObserver) resolveUnregisteredNodes(nodes []*apiv1.Node, instances map[string][]cloudprovider.Instance, currentTime time.Time) map[string]UnregisteredNode {
	notRegistered := findNotRegisteredNodes(nodes, instances, currentTime)

	o.historyMu.Lock()
	defer o.historyMu.Unlock()
	unregisteredNodes := make(map[string]UnregisteredNode, len(notRegistered))
	for _, u := range notRegistered {
		if prevSince, found := o.unregisteredFirstSeen[u.Node.Name]; found {
			u.UnregisteredSince = prevSince
		}
		unregisteredNodes[u.Node.Name] = u
	}
	return unregisteredNodes
}

// buildRegisteredInputs resolves node group ownership, readiness, and per-node-group startup
// timeouts (memoized per node group) for all non-nil Kubernetes nodes without holding any lock.
func (o *ClusterObserver) buildRegisteredInputs(
	ctx context.Context,
	nodes []*apiv1.Node,
	deletedNodes map[string]bool,
) ([]registeredNodeInput, map[string]time.Duration, map[string]bool) {
	logger := klog.FromContext(ctx)
	defaultMaxNodeStartupTime := o.defaultMaxNodeStartupTime
	if defaultMaxNodeStartupTime <= 0 {
		defaultMaxNodeStartupTime = MaxNodeStartupTime
	}

	maxNodeStartupTimes := make(map[string]time.Duration)
	unknownMaxNodeStartupTimes := make(map[string]bool)
	inputs := make([]registeredNodeInput, 0, len(nodes))

	for _, node := range nodes {
		if node == nil {
			continue
		}
		nodeGroup, errNg := o.cloudProvider.NodeGroupForNode(ctx, node)
		nr, errReady := kube_util.GetNodeReadiness(node)
		maxNodeStartupTime := defaultMaxNodeStartupTime

		var nodeGroupID string
		// Node is most likely not autoscaled, however check the errors.
		if errNg != nil || nodeGroup == nil {
			if errNg != nil {
				logger.Info("Failed to get nodegroup for node", "nodeName", node.Name, "err", errNg)
			}
			if errReady != nil {
				logger.Info("Failed to get readiness info for node", "nodeName", node.Name, "err", errReady)
			}
		} else {
			nodeGroupID = nodeGroup.Id()
			maxNodeStartupTime = o.resolveMaxNodeStartupTime(ctx, nodeGroup, nodeGroupID, defaultMaxNodeStartupTime, maxNodeStartupTimes, unknownMaxNodeStartupTimes)
		}
		logger.V(5).Info("Node: using maxNodeStartupTime", "nodeName", node.Name, "maxNodeStartupTime", maxNodeStartupTime)

		inputs = append(inputs, registeredNodeInput{
			node:               node,
			nodeGroupID:        nodeGroupID,
			readiness:          nr,
			maxNodeStartupTime: maxNodeStartupTime,
			isDeleted:          deletedNodes[node.Name],
		})
	}
	return inputs, maxNodeStartupTimes, unknownMaxNodeStartupTimes
}

func (o *ClusterObserver) resolveMaxNodeStartupTime(
	ctx context.Context,
	nodeGroup cloudprovider.NodeGroup,
	ngID string,
	defaultStartupTime time.Duration,
	resolved map[string]time.Duration,
	unknown map[string]bool,
) time.Duration {
	if startupTime, ok := resolved[ngID]; ok {
		return startupTime
	}
	if unknown[ngID] {
		return defaultStartupTime
	}
	if o.timeoutConfig == nil {
		unknown[ngID] = true
		return defaultStartupTime
	}
	startupTime, err := o.timeoutConfig.GetMaxNodeStartupTime(ctx, nodeGroup)
	if err != nil {
		unknown[ngID] = true
		return defaultStartupTime
	}
	resolved[ngID] = startupTime
	return startupTime
}

// buildUnregisteredInputs resolves node group ownership and per-node-group provision timeouts
// (memoized per node group) for unregistered cloud instances without holding any lock.
func (o *ClusterObserver) buildUnregisteredInputs(ctx context.Context, unregisteredNodes map[string]UnregisteredNode) []unregisteredNodeInput {
	logger := klog.FromContext(ctx)
	if o.timeoutConfig == nil {
		if len(unregisteredNodes) > 0 {
			logger.Info("Skipping unregistered node readiness classification: timeout config is nil", "unregisteredNodesCount", len(unregisteredNodes))
		}
		return nil
	}

	provisionTimes := make(map[string]time.Duration)
	provisionErrs := make(map[string]error)
	inputs := make([]unregisteredNodeInput, 0, len(unregisteredNodes))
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
		ngID := nodeGroup.Id()
		maxNodeProvisionTime, known := provisionTimes[ngID]
		if !known {
			if err, failed := provisionErrs[ngID]; failed {
				logger.Info("Failed to get maxNodeProvisionTime for node in node group", "nodeName", unregistered.Node.Name, "nodeGroupId", ngID, "err", err)
				continue
			}
			var err error
			maxNodeProvisionTime, err = o.timeoutConfig.GetMaxNodeProvisionTime(ctx, nodeGroup)
			if err != nil {
				provisionErrs[ngID] = err
				logger.Info("Failed to get maxNodeProvisionTime for node in node group", "nodeName", unregistered.Node.Name, "nodeGroupId", ngID, "err", err)
				continue
			}
			provisionTimes[ngID] = maxNodeProvisionTime
		}
		inputs = append(inputs, unregisteredNodeInput{
			node:                 unregistered,
			nodeGroupID:          ngID,
			maxNodeProvisionTime: maxNodeProvisionTime,
		})
	}
	return inputs
}

// commitObservation linearizes history updates and atomic snapshot publication under historyMu (zero RPCs).
func (o *ClusterObserver) commitObservation(obs *Observation) {
	nextFirstSeen := make(map[string]time.Time, len(obs.UnregisteredNodes))
	for name, u := range obs.UnregisteredNodes {
		nextFirstSeen[name] = u.UnregisteredSince
	}

	o.historyMu.Lock()
	obs.PreviousInstances = o.previousInstances
	obs.PreviousPerNodeGroupReadiness = o.previousPerNodeGroupReadiness
	o.previousInstances = obs.Instances
	o.previousPerNodeGroupReadiness = obs.PerNodeGroupReadiness
	o.unregisteredFirstSeen = nextFirstSeen
	o.latest.Store(obs)
	o.historyMu.Unlock()
}

func (o *ClusterObserver) findDeletedNodes(ctx context.Context, allNodes []*apiv1.Node) map[string]bool {
	deletedNodes := make(map[string]bool)
	for _, node := range allNodes {
		if node == nil {
			continue
		}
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
		cloned := make([]cloudprovider.Instance, len(v))
		for i, inst := range v {
			if inst.Status != nil {
				statusCopy := *inst.Status
				if inst.Status.ErrorInfo != nil {
					errInfoCopy := *inst.Status.ErrorInfo
					statusCopy.ErrorInfo = &errInfoCopy
				}
				inst.Status = &statusCopy
			}
			cloned[i] = inst
		}
		dst[k] = cloned
	}
	return dst
}
