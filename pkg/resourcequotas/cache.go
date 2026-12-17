/*
Copyright 2025 The Kubernetes Authors.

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

package resourcequotas

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	cacontext "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
)

type nodeResourcesCache struct {
	crp       customresources.CustomResourcesProcessor
	resources map[string]resourceList
}

func newNodeResourcesCache(crp customresources.CustomResourcesProcessor) *nodeResourcesCache {
	return &nodeResourcesCache{
		crp:       crp,
		resources: make(map[string]resourceList),
	}
}

// totalNodeResources returns the map of resources that a node contains.
// If the resources have been calculated previously for a node within the same
// node group, the resources will be retrieved from the cache. Otherwise,
// the resources will be calculated. If the node belongs to any node group,
// the resources will be cached for the entire node group.
func (nc *nodeResourcesCache) totalNodeResources(
	ctx context.Context,
	autoscalingCtx *cacontext.AutoscalingContext, node *corev1.Node, nodeGroup cloudprovider.NodeGroup,
) (resourceList, error) {
	if nodeGroup != nil {
		if resources, ok := nc.resources[nodeGroup.Id()]; ok {
			return resources, nil
		}
	}
	resources, err := totalNodeResources(ctx, autoscalingCtx, nc.crp, node, nodeGroup)
	if err != nil {
		return nil, err
	}
	if nodeGroup != nil {
		if nc.resources == nil {
			nc.resources = make(map[string]resourceList)
		}
		nc.resources[nodeGroup.Id()] = resources
	}
	return resources, nil
}

// totalNodeResources calculates the amount of resources that a node contains.
//
// All resources reported in node.Status.Capacity are counted, which matches the
// CapacityQuota API contract and the CapacityQuota status controller. This way
// extended resources such as nvidia.com/gpu are supported without any dedicated code.
//
// Resources returned by the CustomResourcesProcessor are applied on top of the
// capacity and take precedence over it. They provide keys that cannot be derived
// from the capacity (e.g. GPU type keys used by the legacy --gpu-total limits)
// and account for resources that are not yet visible in the capacity (e.g. GPUs
// on nodes where the drivers are still being installed).
func totalNodeResources(ctx context.Context, autoscalingCtx *cacontext.AutoscalingContext, crp customresources.CustomResourcesProcessor, node *corev1.Node, nodeGroup cloudprovider.NodeGroup) (resourceList, error) {
	nodeResources := make(resourceList, len(node.Status.Capacity)+2)
	nodeResources[ResourceNodes] = 1
	for name, quantity := range node.Status.Capacity {
		// Capacity quantities are expected to be integers (e.g. kubelet reports whole
		// CPU cores). Should a fractional quantity appear anyway (e.g. on a virtual
		// node or in a node template), Value() rounds it up to the nearest integer.
		if value := quantity.Value(); value > 0 {
			nodeResources[string(name)] = value
		}
	}

	if crp != nil {
		resourceTargets, err := crp.GetNodeResourceTargets(ctx, autoscalingCtx, node, nodeGroup)
		if err != nil {
			return nil, fmt.Errorf("failed to get custom resources: %w", err)
		}

		for _, resourceTarget := range resourceTargets {
			if resourceTarget.ResourceType != "" && resourceTarget.ResourceCount > 0 {
				nodeResources[resourceTarget.ResourceType] = resourceTarget.ResourceCount
			}
		}
	}

	return nodeResources, nil
}
