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

package orchestrator

import (
	"context"
	"slices"

	"k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup/equivalence"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

// schedulablePodGroupsProvider provides pod equivalence groups which can be scheduled on a node group.
type schedulablePodGroupsProvider interface {
	// Get returns the pod equivalence groups which can be scheduled on the node group, and whether
	// the node group is known to the provider. Node groups unknown to the provider must not be
	// considered for scale-up, e.g. as similar node groups.
	Get(ctx context.Context, nodeGroupId string) ([]estimator.PodEquivalenceGroup, bool)
}

// schedulablePodGroupsStore is a schedulablePodGroupsProvider which can also be updated, e.g. with
// node groups created during scale-up.
type schedulablePodGroupsStore interface {
	schedulablePodGroupsProvider
	// Set stores the pod equivalence groups which can be scheduled on the node group.
	Set(nodeGroup cloudprovider.NodeGroup, podGroups []estimator.PodEquivalenceGroup)
	// Delete forgets the node group.
	Delete(nodeGroupId string)
	// Copy stores the pod equivalence groups which can be scheduled on the source node group, e.g. a
	// node group which was just created from it, for the node group.
	Copy(ctx context.Context, sourceNodeGroupId string, nodeGroup cloudprovider.NodeGroup)
}

// staticSchedulablePodGroups is a schedulablePodGroupsStore backed by precomputed results. It
// adapts the map-based exported API of ScaleUpOrchestrator.
type staticSchedulablePodGroups map[string][]estimator.PodEquivalenceGroup

// Get implements schedulablePodGroupsProvider.
func (s staticSchedulablePodGroups) Get(_ context.Context, nodeGroupId string) ([]estimator.PodEquivalenceGroup, bool) {
	podGroups, found := s[nodeGroupId]
	return podGroups, found
}

// Set implements schedulablePodGroupsStore.
func (s staticSchedulablePodGroups) Set(nodeGroup cloudprovider.NodeGroup, podGroups []estimator.PodEquivalenceGroup) {
	s[nodeGroup.Id()] = podGroups
}

// Delete implements schedulablePodGroupsStore.
func (s staticSchedulablePodGroups) Delete(nodeGroupId string) {
	delete(s, nodeGroupId)
}

// Copy implements schedulablePodGroupsStore.
func (s staticSchedulablePodGroups) Copy(_ context.Context, sourceNodeGroupId string, nodeGroup cloudprovider.NodeGroup) {
	s[nodeGroup.Id()] = s[sourceNodeGroupId]
}

// schedulablePodGroupsCache computes schedulable pod groups for a node group the first time they are
// requested and caches the result, so that only node groups actually reached by binpacking (and
// their similar node groups) are simulated.
//
// To keep the snapshot fork caches effective, each node group is evaluated at most once, against all
// pod equivalence groups, within a single snapshot fork.
//
// If the context is done before all pod equivalence groups were evaluated for a node group, e.g.
// because MaxNodeGroupSchedulablePodGroupsDuration was exceeded, the result for the pod equivalence
// groups evaluated so far is cached and used, and the node group is remembered as partially
// evaluated. It is not computed again by the cache, e.g. when looked up as a similar node group, so
// a slow node group is simulated at most once during binpacking.
//
// Only eligible node groups (node groups valid for scale-up and node groups created during the
// scale-up) are computed. Other node groups, e.g. skipped ones returned by FindSimilarNodeGroups,
// are unknown to the cache.
//
// schedulablePodGroupsCache is not thread safe.
type schedulablePodGroupsCache struct {
	orchestrator         *ScaleUpOrchestrator
	podEquivalenceGroups []*equivalence.PodGroup
	// nodeInfos is shared with the scale-up logic, which adds node infos of created node groups.
	nodeInfos map[string]*framework.NodeInfo
	// nodeGroups are the eligible node groups, in binpacking order.
	nodeGroups []cloudprovider.NodeGroup
	eligible   map[string]cloudprovider.NodeGroup
	computed   map[string][]estimator.PodEquivalenceGroup
	// evaluations is the number of node groups fully evaluated by the cache.
	evaluations int
	// partial holds node groups whose computation was stopped because the context was done, with the
	// pod equivalence groups evaluated before. Binpacking considered these node groups only for them.
	partial map[string]map[*equivalence.PodGroup]bool
}

func newSchedulablePodGroupsCache(
	orchestrator *ScaleUpOrchestrator,
	podEquivalenceGroups []*equivalence.PodGroup,
	nodeInfos map[string]*framework.NodeInfo,
	nodeGroups []cloudprovider.NodeGroup,
) *schedulablePodGroupsCache {
	eligible := make(map[string]cloudprovider.NodeGroup, len(nodeGroups))
	for _, nodeGroup := range nodeGroups {
		eligible[nodeGroup.Id()] = nodeGroup
	}
	return &schedulablePodGroupsCache{
		orchestrator:         orchestrator,
		podEquivalenceGroups: podEquivalenceGroups,
		nodeInfos:            nodeInfos,
		nodeGroups:           slices.Clone(nodeGroups),
		eligible:             eligible,
		computed:             make(map[string][]estimator.PodEquivalenceGroup, len(nodeGroups)),
		partial:              make(map[string]map[*equivalence.PodGroup]bool),
	}
}

// Get implements schedulablePodGroupsProvider.
func (c *schedulablePodGroupsCache) Get(ctx context.Context, nodeGroupId string) ([]estimator.PodEquivalenceGroup, bool) {
	if podGroups, found := c.computed[nodeGroupId]; found {
		return podGroups, true
	}
	nodeGroup, found := c.eligible[nodeGroupId]
	if !found {
		return nil, false
	}
	return c.compute(ctx, nodeGroup, true)
}

// computeAll computes schedulable pod groups for all eligible node groups which weren't computed
// yet, without any time limit. It is used when lazy computation is disabled.
func (c *schedulablePodGroupsCache) computeAll(ctx context.Context) {
	for _, nodeGroup := range c.nodeGroups {
		if _, found := c.computed[nodeGroup.Id()]; !found {
			c.compute(ctx, nodeGroup, false)
		}
	}
}

// compute computes and caches schedulable pod groups for the node group. If stopOnContextDone is
// set and the computation is stopped before all pod equivalence groups were evaluated, the partial
// result is cached and the node group is remembered as partially evaluated.
func (c *schedulablePodGroupsCache) compute(ctx context.Context, nodeGroup cloudprovider.NodeGroup, stopOnContextDone bool) ([]estimator.PodEquivalenceGroup, bool) {
	nodeGroupId := nodeGroup.Id()
	logger := klog.FromContext(ctx)
	var podGroups []estimator.PodEquivalenceGroup
	// Node groups valid for scale-up always have node infos, so this is not expected to happen.
	if nodeInfo, found := c.nodeInfos[nodeGroupId]; !found {
		logger.Error(nil, "No node info for node group, assuming no pods can be scheduled on it", "nodeGroupId", nodeGroupId)
	} else {
		var evaluated int
		podGroups, evaluated = c.orchestrator.schedulablePodGroups(ctx, c.podEquivalenceGroups, nodeGroup, nodeInfo, stopOnContextDone, metrics.BinpackingPhase)
		if evaluated < len(c.podEquivalenceGroups) {
			// The partial result is used rather than dropping the node group, so that binpacking can
			// still scale it up for the pod equivalence groups evaluated so far. Cluster Autoscaler then
			// makes progress even if every node group exceeds its maximum duration: once those pods are
			// scheduled, the next loops evaluate the remaining ones, without any state across loops.
			// The price is balancing: similar node groups are compared by their schedulable pod groups,
			// so a partial result usually doesn't match, and the node group isn't balanced with its
			// similar node groups. This is acceptable while Cluster Autoscaler degrades gracefully.
			logger.V(1).Info("Couldn't compute schedulable pod groups in time, using the partial result", "nodeGroupId", nodeGroupId,
				"maxDuration", c.orchestrator.autoscalingCtx.MaxNodeGroupSchedulablePodGroupsDuration, "evaluatedPodGroups", evaluated, "podGroups", len(c.podEquivalenceGroups))
			evaluatedGroups := make(map[*equivalence.PodGroup]bool, evaluated)
			for _, eg := range c.podEquivalenceGroups[:evaluated] {
				evaluatedGroups[eg] = true
			}
			c.partial[nodeGroupId] = evaluatedGroups
		} else {
			c.evaluations++
		}
	}
	c.computed[nodeGroupId] = podGroups
	return podGroups, true
}

// Set implements schedulablePodGroupsStore.
func (c *schedulablePodGroupsCache) Set(nodeGroup cloudprovider.NodeGroup, podGroups []estimator.PodEquivalenceGroup) {
	nodeGroupId := nodeGroup.Id()
	if _, found := c.eligible[nodeGroupId]; !found {
		c.nodeGroups = append(c.nodeGroups, nodeGroup)
	}
	c.eligible[nodeGroupId] = nodeGroup
	c.computed[nodeGroupId] = podGroups
	delete(c.partial, nodeGroupId)
}

// Delete implements schedulablePodGroupsStore.
func (c *schedulablePodGroupsCache) Delete(nodeGroupId string) {
	delete(c.eligible, nodeGroupId)
	delete(c.computed, nodeGroupId)
	delete(c.partial, nodeGroupId)
	c.nodeGroups = slices.DeleteFunc(c.nodeGroups, func(ng cloudprovider.NodeGroup) bool { return ng.Id() == nodeGroupId })
}

// Copy implements schedulablePodGroupsStore. If the source node group was evaluated only partially,
// so is the node group, so that reporting still evaluates it for the remaining pod equivalence
// groups.
func (c *schedulablePodGroupsCache) Copy(ctx context.Context, sourceNodeGroupId string, nodeGroup cloudprovider.NodeGroup) {
	podGroups, _ := c.Get(ctx, sourceNodeGroupId)
	evaluated, partial := c.partial[sourceNodeGroupId]
	c.Set(nodeGroup, podGroups)
	if partial {
		c.partial[nodeGroup.Id()] = evaluated
	}
}

// schedulableOnPartial returns whether the pod equivalence group is schedulable on any node group
// which binpacking evaluated only partially, and whether it is schedulable only on such node groups
// which binpacking didn't evaluate it for (so scaling them up wasn't considered for it). Node groups
// with a scheduling error, e.g. because scaling them up failed, can't help the pod equivalence group
// anymore, so they are ignored.
func (c *schedulablePodGroupsCache) schedulableOnPartial(eg *equivalence.PodGroup) (onAnyPartial, onlyWhereNotConsidered bool) {
	if !eg.Schedulable || len(eg.SchedulableGroups) == 0 {
		return false, false
	}
	notConsidered, onlyNotConsidered := false, true
	for _, nodeGroupId := range eg.SchedulableGroups {
		if _, failed := eg.SchedulingErrors[nodeGroupId]; failed {
			continue
		}
		evaluated, partial := c.partial[nodeGroupId]
		onAnyPartial = onAnyPartial || partial
		if partial && !evaluated[eg] {
			notConsidered = true
		} else {
			onlyNotConsidered = false
		}
	}
	return onAnyPartial, notConsidered && onlyNotConsidered
}

// unevaluated returns the eligible node groups for which schedulable pod groups were not computed or
// only partially: node groups not reached by binpacking first, in binpacking order, then partially
// evaluated node groups. Partially evaluated node groups already exceeded their maximum duration
// once, so they are the least likely to be evaluated within the reporting budget.
func (c *schedulablePodGroupsCache) unevaluated() []cloudprovider.NodeGroup {
	var result, partial []cloudprovider.NodeGroup
	for _, nodeGroup := range c.nodeGroups {
		if _, found := c.partial[nodeGroup.Id()]; found {
			partial = append(partial, nodeGroup)
		} else if _, found := c.computed[nodeGroup.Id()]; !found {
			result = append(result, nodeGroup)
		}
	}
	return append(result, partial...)
}
