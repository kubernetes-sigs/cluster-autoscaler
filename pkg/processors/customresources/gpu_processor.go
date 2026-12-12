/*
Copyright 2021 The Kubernetes Authors.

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

package customresources

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/gpu"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

// GpuCustomResourcesProcessor handles only the GPU custom resource. It assumes,
// that the GPU may not become allocatable immediately after the node creation.
// It uses additional hacks to predict the type/count of GPUs in that case.
type GpuCustomResourcesProcessor struct {
}

// FilterOutNodesWithUnreadyResources removes nodes that should have GPU, but don't have
// it in allocatable from ready nodes list and updates their status to unready on all nodes list.
// This is a hack/workaround for nodes with GPU coming up without installed drivers, resulting
// in GPU missing from their allocatable and capacity.
func (p *GpuCustomResourcesProcessor) FilterOutNodesWithUnreadyResources(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, allNodes, readyNodes []*apiv1.Node, _ *drasnapshot.Snapshot, _ *csisnapshot.Snapshot) ([]*apiv1.Node, []*apiv1.Node) {
	gpuLabelKey := autoscalingCtx.CloudProvider.GPULabel(ctx)
	var newReadyNodes []*apiv1.Node
	var nodesWithUnreadyGpu map[string]*apiv1.Node
	for i, node := range readyNodes {
		if gpuExposedViaDra(ctx, autoscalingCtx, node) {
			if newReadyNodes != nil {
				newReadyNodes = append(newReadyNodes, node)
			}
			continue
		}

		_, hasGpuLabel := node.Labels[gpuLabelKey]
		if hasGpuLabel && !gpu.NodeHasGpuResourceAllocatable(node) {
			klog.FromContext(ctx).V(3).Info("Overriding status of node that seems to have unready GPU", "node", klog.KObj(node))
			if nodesWithUnreadyGpu == nil {
				nodesWithUnreadyGpu = make(map[string]*apiv1.Node)
				newReadyNodes = make([]*apiv1.Node, i, len(readyNodes)-1)
				copy(newReadyNodes, readyNodes[:i])
			}
			nodesWithUnreadyGpu[node.Name] = kubernetes.GetUnreadyNodeCopy(node, kubernetes.ResourceUnready)
		} else if newReadyNodes != nil {
			newReadyNodes = append(newReadyNodes, node)
		}
	}
	if len(nodesWithUnreadyGpu) == 0 {
		return allNodes, readyNodes
	}
	// Override any node with unready GPU with its "unready" copy
	newAllNodes := make([]*apiv1.Node, len(allNodes))
	for i, node := range allNodes {
		if newNode, found := nodesWithUnreadyGpu[node.Name]; found {
			newAllNodes[i] = newNode
		} else {
			newAllNodes[i] = node
		}
	}
	return newAllNodes, newReadyNodes
}

// GetNodeResourceTargets returns mapping of resource names to their targets.
// This includes resources which are not yet ready to use and visible in kubernetes.
func (p *GpuCustomResourcesProcessor) GetNodeResourceTargets(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node, nodeGroup cloudprovider.NodeGroup) ([]CustomResourceTarget, errors.AutoscalerError) {
	gpuTarget, err := p.GetNodeGpuTarget(ctx, autoscalingCtx, node, nodeGroup)
	return []CustomResourceTarget{gpuTarget}, err
}

// GetNodeGpuTarget returns the physical GPU quota target for a node, including
// GPUs expected from the node group template but not visible as whole-GPU
// allocatable resources on the node.
func (p *GpuCustomResourcesProcessor) GetNodeGpuTarget(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node, nodeGroup cloudprovider.NodeGroup) (CustomResourceTarget, errors.AutoscalerError) {
	gpuLabel, found := node.Labels[autoscalingCtx.CloudProvider.GPULabel(ctx)]
	if !found {
		return CustomResourceTarget{}, nil
	}

	if gpuExposedViaDra(ctx, autoscalingCtx, node) {
		return CustomResourceTarget{}, nil
	}

	if gpuAllocatableValue, hasGpuAllocatable := gpu.NodeHasGpuAllocatable(node); hasGpuAllocatable {
		return CustomResourceTarget{gpuLabel, gpuAllocatableValue}, nil
	}

	// A node is supposed to have GPUs based on its label, but its allocatable
	// resources don't expose a physical GPU count. This can happen while GPU
	// resources are still becoming available, or when the node exposes only MIG
	// or time-sliced resources whose quantities represent slices or replicas.
	// GPU labels identify the GPU type, but don't provide the physical GPU count,
	// so use the node group template as the source of that count.

	logger := klog.FromContext(ctx)
	if nodeGroup == nil {
		// Unmanaged nodes have no template from which to recover the physical GPU
		// count. Exclude the node from GPU quota usage rather than blocking
		// cluster-wide scale-ups. This can temporarily undercount GPU usage and
		// allow overprovisioning.
		logger.Info("Unable to determine physical GPU capacity for unmanaged node; excluding it from GPU quota usage", "node", klog.KObj(node))
		return CustomResourceTarget{}, nil
	}

	template, err := nodeGroup.TemplateNodeInfo(ctx)
	if err != nil {
		logger.Error(err, "Failed to build template for getting GPU estimation for node", "node", klog.KObj(node))
		return CustomResourceTarget{}, errors.ToAutoscalerError(errors.CloudProviderError, err)
	}
	for _, gpuVendorResourceName := range gpu.GPUVendorResourceNames {
		if gpuCapacity, found := template.Node().Status.Capacity[gpuVendorResourceName]; found {
			return CustomResourceTarget{gpuLabel, gpuCapacity.Value()}, nil
		}
	}
	// If the template doesn't define physical GPU capacity, omit it from quota usage.
	logger.Info("Template does not define physical GPU capacity even though node has a GPU label", "node", klog.KObj(node))
	return CustomResourceTarget{}, nil
}

// CleanUp cleans up processor's internal structures.
func (p *GpuCustomResourcesProcessor) CleanUp() {
}

func gpuExposedViaDra(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node) bool {
	gpuConfig := autoscalingCtx.CloudProvider.GetNodeGpuConfig(ctx, node)
	if gpuConfig == nil {
		return false
	}

	// Devices attached through DRA are not using node allocatable
	// to confirm their attachment, assume that node is ready
	// and will be checked in the separate processor
	return gpuConfig.ExposedViaDra()
}
