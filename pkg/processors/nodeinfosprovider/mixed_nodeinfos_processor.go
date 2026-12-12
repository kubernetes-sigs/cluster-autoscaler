/*
Copyright 2016 The Kubernetes Authors.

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

package nodeinfosprovider

import (
	"context"
	"errors"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/daemonset"
	caerror "sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"

	"k8s.io/klog/v2"
)

const stabilizationDelay = 1 * time.Minute
const maxCacheExpireTime = 87660 * time.Hour

type cacheItem struct {
	*framework.NodeInfo
	added time.Time
}

// MixedTemplateNodeInfoProvider build nodeInfos from the cluster's nodes and node groups.
type MixedTemplateNodeInfoProvider struct {
	nodeInfoCache   map[string]cacheItem
	ttl             time.Duration
	forceDaemonSets bool
}

// NewMixedTemplateNodeInfoProvider returns a NodeInfoProvider processor building
// NodeInfos from real-world nodes when available, otherwise from node groups templates.
func NewMixedTemplateNodeInfoProvider(t *time.Duration, forceDaemonSets bool) *MixedTemplateNodeInfoProvider {
	ttl := maxCacheExpireTime
	if t != nil {
		ttl = *t
	}
	return &MixedTemplateNodeInfoProvider{
		nodeInfoCache:   make(map[string]cacheItem),
		ttl:             ttl,
		forceDaemonSets: forceDaemonSets,
	}
}

func (p *MixedTemplateNodeInfoProvider) isCacheItemExpired(now time.Time, added time.Time) bool {
	return now.Sub(added) > p.ttl
}

// CleanUp cleans up processor's internal structures.
func (p *MixedTemplateNodeInfoProvider) CleanUp() {
}

type badCandidate struct {
	node *apiv1.Node
	id   string
}

// Process returns the nodeInfos set for this cluster
func (p *MixedTemplateNodeInfoProvider) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodes []*apiv1.Node, daemonsets []*appsv1.DaemonSet, taintConfig taints.TaintConfig, now time.Time) (map[string]*framework.NodeInfo, caerror.AutoscalerError) {
	// TODO(mwielgus): This returns map keyed by url, while most code (including scheduler) uses node.Name for a key.
	// TODO(mwielgus): Review error policy - sometimes we may continue with partial errors.
	logger := klog.FromContext(ctx)
	result := make(map[string]*framework.NodeInfo, len(p.nodeInfoCache))
	compiledDaemonSets := daemonset.CompileDaemonSets(daemonsets)
	var badCandidates []badCandidate

	buildTemplate := func(node *apiv1.Node, id string) (*framework.NodeInfo, caerror.AutoscalerError) {
		nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(node.Name)
		if err != nil {
			return nil, caerror.NewAutoscalerErrorf(caerror.InternalError, "error while retrieving node %s from cluster snapshot - this shouldn't happen: %v", node.Name, err)
		}
		return simulator.SanitizedTemplateNodeInfoFromNodeInfo(ctx, nodeInfo, id, compiledDaemonSets, p.forceDaemonSets, taintConfig)
	}

	// Single pass over nodes: populate templates from the first good candidate per node group
	// immediately and skip subsequent nodes belonging to already-resolved groups; defer bad
	// candidates as a last resort.
	for _, node := range nodes {
		nodeGroup, err := autoscalingCtx.CloudProvider.NodeGroupForNode(ctx, node)
		if err != nil {
			logger.Info("Failed to find node group for node", "node", klog.KObj(node), "err", err)
			continue
		}
		if nodeGroup == nil {
			continue
		}
		id := nodeGroup.Id()
		if _, found := result[id]; found {
			continue
		}
		if !isNodeGoodTemplateCandidate(node, now) {
			badCandidates = append(badCandidates, badCandidate{node: node, id: id})
			continue
		}
		templateNodeInfo, caErr := buildTemplate(node, id)
		if caErr != nil {
			return map[string]*framework.NodeInfo{}, caErr
		}
		result[id] = templateNodeInfo
		if p.nodeInfoCache != nil {
			// Template NodeInfos are treated as immutable read-only templates by consumers
			// (mutators like AnnotationNodeInfoProvider / AsgTagResourceNodeInfoProvider use
			// copy-on-write, and simulation clones them via SanitizedNodeInfo), avoiding a
			// redundant DeepCopy on cache store and retrieval.
			p.nodeInfoCache[id] = cacheItem{NodeInfo: templateNodeInfo, added: now}
		}
	}

	nodeGroups := autoscalingCtx.CloudProvider.NodeGroups(ctx)
	seenGroups := make(map[string]struct{}, len(nodeGroups))
	for _, nodeGroup := range nodeGroups {
		id := nodeGroup.Id()
		seenGroups[id] = struct{}{}
		if _, found := result[id]; found {
			continue
		}

		// No good template, check cache of previously running nodes.
		if p.nodeInfoCache != nil {
			if cacheItem, found := p.nodeInfoCache[id]; found {
				if p.isCacheItemExpired(now, cacheItem.added) {
					delete(p.nodeInfoCache, id)
				} else {
					result[id] = cacheItem.NodeInfo
					continue
				}
			}
		}

		// No good template, trying to generate one. This is called only if there are no
		// working nodes in the node groups. By default CA tries to use a real-world example.
		nodeInfo, err := simulator.SanitizedTemplateNodeInfoFromNodeGroup(ctx, nodeGroup, compiledDaemonSets, taintConfig)
		if err != nil {
			if !errors.Is(err, cloudprovider.ErrNotImplemented) {
				logger.Error(err, "Unable to build proper template node for node group", "nodeGroupId", id)
			}
			continue
		}
		result[id] = nodeInfo
	}

	// Remove invalid node groups from cache
	for id := range p.nodeInfoCache {
		if _, ok := seenGroups[id]; !ok {
			delete(p.nodeInfoCache, id)
		}
	}

	// Last resort - unready/unschedulable nodes.
	for _, bc := range badCandidates {
		if _, found := result[bc.id]; found {
			continue
		}
		templateNodeInfo, caErr := buildTemplate(bc.node, bc.id)
		if caErr != nil {
			return map[string]*framework.NodeInfo{}, caErr
		}
		result[bc.id] = templateNodeInfo
		logger.Info("Built template based on unready/unschedulable node", "nodeGroupId", bc.id, "node", klog.KObj(bc.node))
	}

	return result, nil
}

func isNodeGoodTemplateCandidate(node *apiv1.Node, now time.Time) bool {
	if node.Spec.Unschedulable {
		return false
	}
	for _, taint := range node.Spec.Taints {
		if taint.Key == taints.ToBeDeletedTaint {
			return false
		}
	}
	readiness, _ := kube_util.GetNodeReadiness(node)
	return readiness.Ready && readiness.LastTransitionTime.Add(stabilizationDelay).Before(now)
}
