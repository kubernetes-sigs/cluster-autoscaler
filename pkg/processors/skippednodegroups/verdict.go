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

package skippednodegroups

import (
	"maps"
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
)

const (
	// sweepInterval bounds how often the worker scans the cache for expired verdicts.
	sweepInterval = time.Minute
	// minCompactPeakSize is the minimum peak cache size before shrinking triggers a Go map rebuild
	// to release backing bucket memory.
	minCompactPeakSize = 1024
)

// detachPodFromSchedulingError returns a pod-free copy of err so cached verdicts do not pin
// deep-copied exemplar pods in memory or leak vanished exemplar pod names into Error().
func detachPodFromSchedulingError(err clustersnapshot.SchedulingError) clustersnapshot.SchedulingError {
	return clustersnapshot.WithoutPod(err)
}

// verdictKey identifies one (pod, node group) verdict. Pod UIDs and node group ids are stable across
// loops. Changes the key does not capture, e.g. an updated node group template, are picked up once
// the verdict expires.
type verdictKey struct {
	podUID      types.UID
	nodeGroupId string
}

type verdict struct {
	schedErr    clustersnapshot.SchedulingError
	evaluatedAt time.Time
}

// verdictCache stores evaluated verdicts across autoscaling loops until they expire, with map
// compaction when shrinking far below peak size.
type verdictCache struct {
	ttl time.Duration

	mu            sync.Mutex
	cache         map[verdictKey]verdict
	peakCacheSize int
	lastSweep     time.Time
}

func newVerdictCache(ttl time.Duration) *verdictCache {
	return &verdictCache{
		ttl:   ttl,
		cache: make(map[verdictKey]verdict),
	}
}

// expired reports whether v is older than the TTL. Verdicts never expire if the TTL is zero or
// negative.
func (c *verdictCache) expired(v verdict, now time.Time) bool {
	return c.ttl > 0 && now.Sub(v.evaluatedAt) > c.ttl
}

// lookupLocked returns the verdict of the first pod in podUIDs that has an unexpired verdict for
// nodeGroupId: all pods of an equivalence group get the same verdict. Callers must hold c.mu.
func (c *verdictCache) lookupLocked(podUIDs []types.UID, nodeGroupId string, now time.Time) (schedErr clustersnapshot.SchedulingError, found bool) {
	for _, podUID := range podUIDs {
		if v, ok := c.cache[verdictKey{podUID: podUID, nodeGroupId: nodeGroupId}]; ok && !c.expired(v, now) {
			return v.schedErr, true
		}
	}
	return nil, false
}

// lookupGroups resolves all evaluable (group, template) pairs from the cache under a single lock,
// returning per-group rejection maps keyed by node group id and per-template group index lists for
// unknown pairs (never evaluated, or expired).
func (c *verdictCache) lookupGroups(skippedNGTemplates []skippedNGTemplate, podUIDsPerEg [][]types.UID, evaluableEgs []bool, now time.Time) (knownPodNodeGroupRejections []map[string]clustersnapshot.SchedulingError, unknownByNGTemplate [][]int, unknown int) {
	knownPodNodeGroupRejections = make([]map[string]clustersnapshot.SchedulingError, len(podUIDsPerEg))
	unknownByNGTemplate = make([][]int, len(skippedNGTemplates))

	c.mu.Lock()
	defer c.mu.Unlock()
	for ngIdx, skippedNGTemplate := range skippedNGTemplates {
		for egIdx, podUIDs := range podUIDsPerEg {
			if !evaluableEgs[egIdx] {
				continue
			}
			schedErr, found := c.lookupLocked(podUIDs, skippedNGTemplate.nodeGroupId, now)
			if !found {
				unknownByNGTemplate[ngIdx] = append(unknownByNGTemplate[ngIdx], egIdx)
				unknown++
				continue
			}
			if schedErr != nil {
				if knownPodNodeGroupRejections[egIdx] == nil {
					knownPodNodeGroupRejections[egIdx] = make(map[string]clustersnapshot.SchedulingError)
				}
				knownPodNodeGroupRejections[egIdx][skippedNGTemplate.nodeGroupId] = schedErr
			}
		}
	}
	return knownPodNodeGroupRejections, unknownByNGTemplate, unknown
}

// areAllFresh reports whether every pod UID in podUIDs already has an unexpired verdict for
// nodeGroupId, allowing the worker to skip duplicate evaluations of pairs that finished while a
// newer job was queued.
func (c *verdictCache) areAllFresh(podUIDs []types.UID, nodeGroupId string, now time.Time) bool {
	if len(podUIDs) == 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, podUID := range podUIDs {
		v, found := c.cache[verdictKey{podUID: podUID, nodeGroupId: nodeGroupId}]
		if !found || c.expired(v, now) {
			return false
		}
	}
	return true
}

// store records the verdict of one (pod group, node group) pair for every pod of the group.
func (c *verdictCache) store(podUIDs []types.UID, nodeGroupId string, schedErr clustersnapshot.SchedulingError, now time.Time) {
	lightErr := detachPodFromSchedulingError(schedErr)
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, podUID := range podUIDs {
		key := verdictKey{podUID: podUID, nodeGroupId: nodeGroupId}
		c.cache[key] = verdict{schedErr: lightErr, evaluatedAt: now}
		if len(c.cache) > c.peakCacheSize {
			c.peakCacheSize = len(c.cache)
		}
	}
}

// deleteExpiredLocked drops expired verdicts and returns how many were dropped. Callers must hold
// c.mu.
func (c *verdictCache) deleteExpiredLocked(now time.Time) int {
	if c.ttl <= 0 {
		return 0
	}
	deleted := 0
	for k, v := range c.cache {
		if c.expired(v, now) {
			delete(c.cache, k)
			deleted++
		}
	}
	return deleted
}

// evictExpired drops expired verdicts. Lookups only reach the pairs of the current loop, so this
// sweep is what removes the verdicts nobody asks for anymore: their pods are gone or their node
// group is no longer skipped. It runs at most once per sweepInterval.
func (c *verdictCache) evictExpired(now time.Time) int {
	if c.ttl <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.lastSweep.IsZero() && now.Sub(c.lastSweep) < sweepInterval {
		return 0
	}
	c.lastSweep = now
	evicted := c.deleteExpiredLocked(now)
	// Rebuild the map when it shrinks well below its peak size so Go's runtime can reclaim
	// backing bucket arrays allocated during transient churn spikes.
	if c.peakCacheSize >= minCompactPeakSize && len(c.cache) <= c.peakCacheSize/4 {
		compacted := make(map[verdictKey]verdict, len(c.cache))
		maps.Copy(compacted, c.cache)
		c.cache = compacted
		c.peakCacheSize = len(c.cache)
	}
	return evicted
}

func (c *verdictCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.cache)
}

// stripPodAffinity returns a shallow copy of affinity without inter-pod affinity/anti-affinity,
// which cannot be evaluated meaningfully against a lone template node, without mutating the input.
// It returns nil if nothing is left.
func stripPodAffinity(affinity *apiv1.Affinity) *apiv1.Affinity {
	if affinity == nil || affinity.NodeAffinity == nil {
		return nil
	}
	return &apiv1.Affinity{NodeAffinity: affinity.NodeAffinity}
}
