/*
Copyright 2022 The Kubernetes Authors.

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

package latencytracker

import (
	"context"
	"maps"
	"slices"
	"time"

	"k8s.io/klog/v2"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"

	processor "sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
)

const (
	// scaleDownLatencyLogThreshold is the duration after which a scale-down
	// deletion is considered "slow". Deletions that take
	// longer than this threshold will be logged at a more visible level
	scaleDownLatencyLogThreshold = 3 * time.Minute

	// scaleDownNodeRemovalTimeout is the removal latency past which a node emits
	// a one-time deleted="false" timeout sample and stops emitting further samples.
	// Matches the highest finite bucket of node_removal_latency_seconds.
	scaleDownNodeRemovalTimeout = 60 * time.Minute

	// FailedToMarkToBeDeleted is the delay reason recorded when a node's deletion
	// is aborted because tainting failed.
	FailedToMarkToBeDeleted = "FailedToMarkToBeDeleted"
)

type unneededNodeState struct {
	unneededSince     time.Time
	removalThreshold  time.Duration
	latestDelayReason string
	scaleDownReason   metrics.NodeScaleDownReason
	// scaleDownTimeout marks that this node exceeded scaleDownNodeRemovalTimeout;
	// no further metric samples are emitted while true. It starts false in
	// UpdateScaleDownCandidates and is reset when recordAndCleanup deletes the
	// entry (on scale-down or when dropped from UpdateScaleDownCandidates).
	scaleDownTimeout bool
}

// NodeLatencyTracker keeps track of nodes that are marked as unneeded, when they became unneeded,
// and removalThresholds to emit node removal latency metrics.
type NodeLatencyTracker struct {
	unneededNodes map[string]unneededNodeState
	wrapped       processor.ScaleDownStatusProcessor
}

// NewNodeLatencyTracker creates a new tracker.
func NewNodeLatencyTracker(wrapped processor.ScaleDownStatusProcessor) *NodeLatencyTracker {
	return &NodeLatencyTracker{
		unneededNodes: make(map[string]unneededNodeState),
		wrapped:       wrapped,
	}
}

// UpdateScaleDownCandidates updates tracked unneeded nodes and reports those that became needed again.
func (t *NodeLatencyTracker) UpdateScaleDownCandidates(ctx context.Context, list []*scaledown.UnneededNode, timestamp time.Time) {
	logger := klog.FromContext(ctx)
	currentSet := make(map[string]struct{}, len(list))
	for _, candidate := range list {
		nodeName := candidate.Node.Name
		currentSet[nodeName] = struct{}{}
		if info, exists := t.unneededNodes[nodeName]; !exists {
			t.unneededNodes[nodeName] = unneededNodeState{
				unneededSince:    timestamp,
				removalThreshold: candidate.RemovalThreshold,
				scaleDownReason:  candidate.ScaleDownReason,
			}
			logger.V(6).Info("Started tracking unneeded node with removal threshold.", "node", klog.KObj(candidate.Node), "timestamp", timestamp, "threshold", candidate.RemovalThreshold)
		} else {
			if info.removalThreshold != candidate.RemovalThreshold {
				info.removalThreshold = candidate.RemovalThreshold
				t.unneededNodes[nodeName] = info
				logger.V(6).Info("Updated removal threshold for tracked node.", "node", klog.KObj(candidate.Node), "threshold", candidate.RemovalThreshold)
			}
			if info.scaleDownReason != candidate.ScaleDownReason {
				info.scaleDownReason = candidate.ScaleDownReason
				t.unneededNodes[nodeName] = info
				logger.V(6).Info("Updated scale-down reason for tracked node.", "node", klog.KObj(candidate.Node), "scaleDownReason", candidate.ScaleDownReason)
			}
		}
	}
	for nodeName := range t.unneededNodes {
		if _, exists := currentSet[nodeName]; !exists {
			t.recordAndCleanup(ctx, nodeName, false)
		}
	}
}

// Process updates unremovableNodes and reports node removal latency based on scale-down status.
func (t *NodeLatencyTracker) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, status *status.ScaleDownStatus) {
	if t.wrapped != nil {
		t.wrapped.Process(ctx, autoscalingCtx, status)
	}

	t.updateLatestDelayReasons(ctx, status.UnremovableNodes, status.NodeDeleteResults)

	for _, node := range status.ScaledDownNodes {
		t.recordAndCleanup(ctx, node.Node.Name, true)
	}

	t.reportTimedOutNodes(ctx, status.Result)
}

// reportTimedOutNodes emits a one-time deleted="false" timeout sample once an
// unneeded node's latency exceeds scaleDownNodeRemovalTimeout.
func (t *NodeLatencyTracker) reportTimedOutNodes(ctx context.Context, result status.ScaleDownResult) {
	// StaticAutoscaler.scaleDown defers Process before checking shouldScaleDown()
	// (e.g. loops skipped by GracefulDegradation) or fetching candidates. Skip
	// timeout reporting when scale-down was not tried so we only emit after
	// scale-down candidates have been refreshed in the current loop.
	if result == status.ScaleDownNotTried {
		return
	}

	logger := klog.FromContext(ctx)
	now := time.Now()
	for nodeName, info := range t.unneededNodes {
		duration, latency := info.durations(now)
		if info.scaleDownTimeout || latency <= scaleDownNodeRemovalTimeout {
			continue
		}
		delayReason := info.delayReason()
		metrics.UpdateScaleDownNodeRemovalLatency(false, delayReason, info.scaleDownReason, latency)
		// Keep tracking with scaleDownTimeout=true so subsequent loops don't restart or re-emit.
		info.scaleDownTimeout = true
		t.unneededNodes[nodeName] = info
		logger.V(2).Info("Unneeded node exceeded removal latency timeout", "nodeName", nodeName, "unneededDuration", duration, "removalThreshold", info.removalThreshold, "delayReason", delayReason, "latency", latency)
	}
}

// recordAndCleanup calculates the time a node spent in the "unneeded" state, updates
// relevant Prometheus metrics, and removes the node from internal tracking.
func (t *NodeLatencyTracker) recordAndCleanup(ctx context.Context, nodeName string, isRemoved bool) {
	info, exists := t.unneededNodes[nodeName]
	if !exists {
		return
	}
	delete(t.unneededNodes, nodeName)

	duration, latency := info.durations(time.Now())
	if !info.scaleDownTimeout && latency > 0 {
		metrics.UpdateScaleDownNodeRemovalLatency(isRemoved, info.delayReason(), info.scaleDownReason, latency)
	}
	if isRemoved {
		t.logDeletion(ctx, nodeName, duration, info.removalThreshold, latency)
	} else if latency > 0 {
		klog.FromContext(ctx).V(4).Info("Node became needed again", "nodeName", nodeName, "unneededDuration", duration, "delayReason", info.delayReason(), "latency", latency)
	}
}

// logDeletion handles the logging for scaled-down nodes,
// using a higher verbosity (V2) if the latency exceeds the configured threshold.
func (t *NodeLatencyTracker) logDeletion(ctx context.Context, nodeName string, duration, threshold, latency time.Duration) {
	logger := klog.FromContext(ctx)
	level := klog.Level(6)
	if latency > scaleDownLatencyLogThreshold {
		level = klog.Level(2)
	}
	logger.V(int(level)).Info("Observing deletion for node", "nodeName", nodeName, "unneededDuration", duration, "removalThreshold", threshold)
}

// getTrackedNodes returns the names of all nodes currently tracked as unneeded.
func (t *NodeLatencyTracker) getTrackedNodes() []string {
	return slices.Collect(maps.Keys(t.unneededNodes))
}

// CleanUp cleans up internal structures.
func (t *NodeLatencyTracker) CleanUp() {
	t.unneededNodes = make(map[string]unneededNodeState)
	if t.wrapped != nil {
		t.wrapped.CleanUp()
	}
}

func (t *NodeLatencyTracker) updateLatestDelayReasons(ctx context.Context, unremovableNodes []*status.UnremovableNode, nodeDeleteResults map[string]status.NodeDeleteResult) {
	logger := klog.FromContext(ctx)
	for _, val := range unremovableNodes {
		if info, exists := t.unneededNodes[val.Node.Name]; exists {
			if isBlocker(val.Reason) {
				reasonStr := val.Reason.String()
				info.latestDelayReason = reasonStr
				t.unneededNodes[val.Node.Name] = info
				logger.V(6).Info("Tracking latest delay reason for node", "delayReason", reasonStr, "node", klog.KObj(val.Node))
			}
		}
	}
	for nodeName, res := range nodeDeleteResults {
		if res.ResultType == status.NodeDeleteErrorFailedToMarkToBeDeleted {
			if info, exists := t.unneededNodes[nodeName]; exists {
				info.latestDelayReason = FailedToMarkToBeDeleted
				t.unneededNodes[nodeName] = info
				logger.V(6).Info("Tracking latest delay reason for node", "delayReason", FailedToMarkToBeDeleted, "nodeName", nodeName)
			}
		}
	}
}

func (s unneededNodeState) delayReason() string {
	if s.latestDelayReason == "" {
		return "none"
	}
	return s.latestDelayReason
}

func (s unneededNodeState) durations(now time.Time) (unneededDuration, latency time.Duration) {
	unneededDuration = now.Sub(s.unneededSince)
	return unneededDuration, unneededDuration - s.removalThreshold
}

func isBlocker(reason simulator.UnremovableReason) bool {
	return reason != simulator.NoReason && reason != simulator.NotUnneededLongEnough && reason != simulator.NotUnreadyLongEnough
}
