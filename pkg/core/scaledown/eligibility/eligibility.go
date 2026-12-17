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

package eligibility

import (
	"context"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/actuation"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/unremovable"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/utilization"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

const (
	// ScaleDownDisabledKey is the name of annotation marking node as not eligible for scale down.
	ScaleDownDisabledKey = "cluster-autoscaler.kubernetes.io/scale-down-disabled"
)

// Checker is responsible for deciding which nodes pass the criteria for scale down.
type Checker struct {
	configGetter nodeGroupConfigGetter
}

type nodeGroupConfigGetter interface {
	// GetScaleDownUtilizationThreshold returns ScaleDownUtilizationThreshold value that should be used for a given NodeGroup.
	GetScaleDownUtilizationThreshold(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (float64, error)
	// GetScaleDownGpuUtilizationThreshold returns ScaleDownGpuUtilizationThreshold value that should be used for a given NodeGroup.
	GetScaleDownGpuUtilizationThreshold(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (float64, error)
	// GetIgnoreDaemonSetsUtilization returns IgnoreDaemonSetsUtilization value that should be used for a given NodeGroup.
	GetIgnoreDaemonSetsUtilization(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (bool, error)
}

// NewChecker creates a new Checker object.
func NewChecker(configGetter nodeGroupConfigGetter) *Checker {
	return &Checker{
		configGetter: configGetter,
	}
}

type ngEligibilityConfig struct {
	hasIgnoreDS  bool
	ignoreDS     bool
	hasThreshold bool
	threshold    float64
	hasGpuThresh bool
	gpuThreshold float64
}

// FilterOutUnremovable accepts a list of nodes that are candidates for
// scale down and filters out nodes that cannot be removed, along with node
// utilization info.
// TODO(x13n): Node utilization could actually be calculated independently for
// all nodes and just used here. Next refactor...
func (c *Checker) FilterOutUnremovable(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleDownCandidates []*apiv1.Node, timestamp time.Time, unremovableNodes *unremovable.Nodes) ([]string, map[string]utilization.Info, []*simulator.UnremovableNode) {
	logger := klog.FromContext(ctx)
	ineligible := []*simulator.UnremovableNode{}
	var ineligibleSlab []simulator.UnremovableNode
	skipped := 0
	utilizationMap := make(map[string]utilization.Info, len(scaleDownCandidates))
	currentlyUnneededNodeNames := make([]string, 0, len(scaleDownCandidates))

	v1Enabled := logger.V(1).Enabled()
	v4Enabled := logger.V(4).Enabled()
	klogV4Enabled := klog.V(4).Enabled()
	var utilLogsQuota *klogx.Quota
	if klogV4Enabled {
		utilLogsQuota = klogx.NewLoggingQuota(20)
	}
	var ngConfigs map[string]ngEligibilityConfig

	appendIneligible := func(node *apiv1.Node, reason simulator.UnremovableReason) {
		if ineligibleSlab == nil {
			ineligibleSlab = make([]simulator.UnremovableNode, 0, len(scaleDownCandidates))
			ineligible = make([]*simulator.UnremovableNode, 0, len(scaleDownCandidates))
		}
		ineligibleSlab = append(ineligibleSlab, simulator.UnremovableNode{Node: node, Reason: reason})
		ineligible = append(ineligible, &ineligibleSlab[len(ineligibleSlab)-1])
	}

	for _, node := range scaleDownCandidates {
		nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(node.Name)
		if err != nil {
			logger.Error(err, "Can't retrieve scale-down candidate from snapshot", "node", klog.KObj(node))
			appendIneligible(node, simulator.UnexpectedError)
			continue
		}

		// Skip nodes that were recently checked.
		if unremovableNodes.IsRecent(node.Name) {
			appendIneligible(node, simulator.RecentlyUnremovable)
			skipped++
			continue
		}

		if ngConfigs == nil {
			ngConfigs = make(map[string]ngEligibilityConfig, 8)
		}
		reason, utilInfo, hasUtilInfo := c.unremovableReasonAndNodeUtilization(ctx, v1Enabled, v4Enabled, klogV4Enabled, autoscalingCtx, timestamp, nodeInfo, utilLogsQuota, ngConfigs)
		if hasUtilInfo {
			utilizationMap[node.Name] = utilInfo
		}
		if reason != simulator.NoReason {
			appendIneligible(node, reason)
			continue
		}

		currentlyUnneededNodeNames = append(currentlyUnneededNodeNames, node.Name)
	}

	if klogV4Enabled {
		klogx.V(4).Over(utilLogsQuota).Infof("Skipped logging utilization for %d other nodes", -utilLogsQuota.Left())
	}
	if skipped > 0 && v1Enabled {
		logger.V(1).Info("Scale-down calculation: ignoring unremovable nodes", "nodesCount", skipped, "timeout", autoscalingCtx.UnremovableNodeRecheckTimeout)
	}
	return currentlyUnneededNodeNames, utilizationMap, ineligible
}

func (c *Checker) unremovableReasonAndNodeUtilization(ctx context.Context, v1Enabled, v4Enabled, klogV4Enabled bool, autoscalingCtx *ca_context.AutoscalingContext, timestamp time.Time, nodeInfo *framework.NodeInfo, utilLogsQuota *klogx.Quota, ngConfigs map[string]ngEligibilityConfig) (simulator.UnremovableReason, utilization.Info, bool) {
	node := nodeInfo.Node()

	if actuation.IsNodeBeingDeleted(node, timestamp) {
		if v1Enabled {
			klog.FromContext(ctx).V(1).Info("Skipping node from delete consideration - it is currently being deleted", "node", klog.KObj(node))
		}
		return simulator.CurrentlyBeingDeleted, utilization.Info{}, false
	}

	// Skip nodes marked with no scale down annotation
	if HasNoScaleDownAnnotation(node) {
		if v1Enabled {
			klog.FromContext(ctx).V(1).Info("Skipping node from delete consideration - it is marked as no scale down", "node", klog.KObj(node))
		}
		return simulator.ScaleDownDisabledAnnotation, utilization.Info{}, false
	}

	nodeGroup, err := autoscalingCtx.CloudProvider.NodeGroupForNode(ctx, node)
	if err != nil {
		klog.FromContext(ctx).Info("Node group not found for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, utilization.Info{}, false
	}
	if nodeGroup == nil {
		// We should never get here as non-autoscaled nodes should not be included in scaleDownCandidates list
		// (and the default PreFilteringScaleDownNodeProcessor would indeed filter them out).
		klog.FromContext(ctx).Info("Skipped node from delete consideration - it is not autoscaled", "node", klog.KObj(node))
		return simulator.NotAutoscaled, utilization.Info{}, false
	}

	ngID := nodeGroup.Id()
	cfg := ngConfigs[ngID]
	var ignoreDaemonSetsUtilization bool
	if cfg.hasIgnoreDS {
		ignoreDaemonSetsUtilization = cfg.ignoreDS
	} else {
		ignoreDaemonSetsUtilization, err = c.configGetter.GetIgnoreDaemonSetsUtilization(ctx, nodeGroup)
		if err != nil {
			klog.FromContext(ctx).Info("Couldn't retrieve `IgnoreDaemonSetsUtilization` option for node", "node", klog.KObj(node), "err", err)
			return simulator.UnexpectedError, utilization.Info{}, false
		}
		cfg.hasIgnoreDS = true
		cfg.ignoreDS = ignoreDaemonSetsUtilization
		ngConfigs[ngID] = cfg
	}

	// If scale down of unready nodes is disabled, skip clearly unready nodes before computing utilization.
	// When readiness status itself is missing (errReady != nil), defer until after utilization.Calculate
	// so nodes with broken capacity still surface UnexpectedError.
	unreadyWithMissingCondition := false
	if !autoscalingCtx.ScaleDownUnreadyEnabled {
		readiness, errReady := kube_util.GetNodeReadiness(node)
		if !readiness.Ready {
			if errReady == nil {
				if v4Enabled {
					klog.FromContext(ctx).V(4).Info("Skipping unready node from delete consideration - scale-down of unready nodes is disabled", "node", klog.KObj(node))
				}
				return simulator.ScaleDownUnreadyDisabled, utilization.Info{}, false
			}
			unreadyWithMissingCondition = true
		}
	}

	gpuConfig := autoscalingCtx.CloudProvider.GetNodeGpuConfig(ctx, node)
	utilInfo, err := utilization.Calculate(ctx, nodeInfo, ignoreDaemonSetsUtilization, autoscalingCtx.IgnoreMirrorPodsUtilization, autoscalingCtx.DynamicResourceAllocationEnabled, gpuConfig, timestamp)
	if err != nil {
		klog.FromContext(ctx).Info("Failed to calculate utilization for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, utilization.Info{}, false
	}

	if unreadyWithMissingCondition {
		if v4Enabled {
			klog.FromContext(ctx).V(4).Info("Skipping unready node from delete consideration - scale-down of unready nodes is disabled", "node", klog.KObj(node))
		}
		return simulator.ScaleDownUnreadyDisabled, utilization.Info{}, false
	}

	underutilized, err := c.isNodeAtOrBelowUtilizationThreshold(ctx, nodeGroup, ngID, gpuConfig, utilInfo, ngConfigs)
	if err != nil {
		klog.FromContext(ctx).Info("Failed to check utilization thresholds for node", "node", klog.KObj(node), "err", err)
		return simulator.UnexpectedError, utilization.Info{}, false
	}
	if !underutilized {
		if v4Enabled {
			klog.FromContext(ctx).V(4).Info("Node unremovable: resource utilization is above the scale-down utilization threshold", "node", klog.KObj(node), "resource", utilInfo.ResourceName, "utilization", utilInfo.Utilization*100)
		}
		return simulator.NotUnderutilized, utilInfo, true
	}

	if klogV4Enabled {
		klogx.V(4).UpTo(utilLogsQuota).Infof("Node %s - %s requested is %.6g%% of allocatable", node.Name, utilInfo.ResourceName, utilInfo.Utilization*100)
	}

	return simulator.NoReason, utilInfo, true
}

// isNodeAtOrBelowUtilizationThreshold determines if a given node utilization is at or below threshold.
func (c *Checker) isNodeAtOrBelowUtilizationThreshold(ctx context.Context, nodeGroup cloudprovider.NodeGroup, ngID string, gpuConfig *cloudprovider.GpuConfig, utilInfo utilization.Info, ngConfigs map[string]ngEligibilityConfig) (bool, error) {
	cfg := ngConfigs[ngID]
	var threshold float64
	var err error
	if gpuConfig != nil {
		if cfg.hasGpuThresh {
			threshold = cfg.gpuThreshold
		} else {
			threshold, err = c.configGetter.GetScaleDownGpuUtilizationThreshold(ctx, nodeGroup)
			if err != nil {
				return false, err
			}
			cfg.hasGpuThresh = true
			cfg.gpuThreshold = threshold
			ngConfigs[ngID] = cfg
		}
	} else {
		if cfg.hasThreshold {
			threshold = cfg.threshold
		} else {
			threshold, err = c.configGetter.GetScaleDownUtilizationThreshold(ctx, nodeGroup)
			if err != nil {
				return false, err
			}
			cfg.hasThreshold = true
			cfg.threshold = threshold
			ngConfigs[ngID] = cfg
		}
	}
	if utilInfo.Utilization > threshold {
		return false, nil
	}
	return true, nil
}

// HasNoScaleDownAnnotation checks whether the node has an annotation blocking it from being scaled down.
func HasNoScaleDownAnnotation(node *apiv1.Node) bool {
	return node.Annotations[ScaleDownDisabledKey] == "true"
}
