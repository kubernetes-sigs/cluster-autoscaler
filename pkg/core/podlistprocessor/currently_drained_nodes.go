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

package podlistprocessor

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	pod_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

type currentlyDrainedNodesPodListProcessor struct {
}

// NewCurrentlyDrainedNodesPodListProcessor returns a new processor adding pods
// from currently drained nodes to the unschedulable pods.
func NewCurrentlyDrainedNodesPodListProcessor() *currentlyDrainedNodesPodListProcessor {
	return &currentlyDrainedNodesPodListProcessor{}
}

// Process adds recreatable pods from currently drained nodes
func (p *currentlyDrainedNodesPodListProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, unschedulablePods []*apiv1.Pod) ([]*apiv1.Pod, error) {
	drainedPods := currentlyDrainedPods(ctx, autoscalingCtx)
	if len(drainedPods) == 0 {
		return unschedulablePods, nil
	}
	recreatablePods := pod_util.FilterRecreatablePods(drainedPods)
	if len(recreatablePods) == 0 {
		return unschedulablePods, nil
	}
	return append(unschedulablePods, pod_util.ClearPodNodeNames(recreatablePods)...), nil
}

func (p *currentlyDrainedNodesPodListProcessor) CleanUp() {
}

func currentlyDrainedPods(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext) []*apiv1.Pod {
	_, nodeNames := autoscalingCtx.ScaleDownActuator.CheckStatus().DeletionsInProgress()
	if len(nodeNames) == 0 {
		return nil
	}
	logger := klog.FromContext(ctx)
	var pods []*apiv1.Pod
	for _, nodeName := range nodeNames {
		nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(nodeName)
		if err != nil {
			logger.Info("Couldn't get node info, assuming the node got deleted already", "node", nodeName, "err", err)
			continue
		}
		for _, rawPodInfo := range nodeInfo.GetPods() {
			pod := rawPodInfo.GetPod()
			// Filter out pods that has deletion timestamp set
			if pod.DeletionTimestamp != nil {
				logger.Info("Pod has deletion timestamp set, skipping injection to unschedulable pods list", "pod", klog.KObj(pod))
				continue
			}
			pods = append(pods, pod)
		}
	}
	return pods
}
