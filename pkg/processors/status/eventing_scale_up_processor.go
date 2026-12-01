/*
Copyright 2018 The Kubernetes Authors.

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

package status

import (
	"context"
	"fmt"
	"strings"

	klog "k8s.io/klog/v2"

	apiv1 "k8s.io/api/core/v1"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
)

// EventingScaleUpStatusProcessor processes the state of the cluster after
// a scale-up by emitting relevant events for pods depending on their post
// scale-up status.
type EventingScaleUpStatusProcessor struct{}

// Process processes the state of the cluster after a scale-up by emitting
// relevant events for pods depending on their post scale-up status.
func (p *EventingScaleUpStatusProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, status *ScaleUpStatus) {
	if status.Result != ScaleUpSuccessful && status.Result != ScaleUpError {
		if len(status.PodsRemainUnschedulable) > 0 {
			consideredNodeGroupsMap := cloudprovider.NodeGroupListToMapById(status.ConsideredNodeGroups)
			for _, noScaleUpInfo := range status.PodsRemainUnschedulable {
				autoscalingCtx.Recorder.Event(noScaleUpInfo.Pod, apiv1.EventTypeNormal, "NotTriggerScaleUp",
					fmt.Sprintf("pod didn't trigger scale-up: %s",
						ReasonsMessage(ctx, status.Result, noScaleUpInfo, consideredNodeGroupsMap)))
			}
		}
	} else {
		if logger := klog.FromContext(ctx); logger.V(4).Enabled() {
			logger.V(4).Info("Skipping event processing for unschedulable pods since there is a scaleup attempt this loop")
		}
	}
	if len(status.ScaleUpInfos) > 0 && len(status.PodsTriggeredScaleUp) > 0 {
		msg := fmt.Sprintf("pod triggered scale-up: %v", status.ScaleUpInfos)
		for _, pod := range status.PodsTriggeredScaleUp {
			autoscalingCtx.Recorder.Event(pod, apiv1.EventTypeNormal, "TriggeredScaleUp", msg)
		}
	}
}

// CleanUp cleans up the processor's internal structures.
func (p *EventingScaleUpStatusProcessor) CleanUp() {
}

// ReasonsMessage aggregates reasons from NoScaleUpInfos.
func ReasonsMessage(ctx context.Context, scaleUpStatus ScaleUpResult, noScaleUpInfo NoScaleUpInfo, consideredNodeGroups map[string]cloudprovider.NodeGroup) string {
	messages := ReasonsMessages(ctx, scaleUpStatus, noScaleUpInfo, consideredNodeGroups)
	return strings.Join(messages, ", ")
}

// ReasonsMessages aggregates reasons from NoScaleUpInfos into a list of messages.
func ReasonsMessages(ctx context.Context, scaleUpStatus ScaleUpResult, noScaleUpInfo NoScaleUpInfo, consideredNodeGroups map[string]cloudprovider.NodeGroup) []string {
	if scaleUpStatus == ScaleUpLimitedByMaxNodesTotal {
		return []string{"max total nodes in cluster reached"}
	}

	messages := []string{}
	aggregated := map[string]int{}
	for nodeGroupId, reasons := range noScaleUpInfo.RejectedNodeGroups {
		if nodeGroup, present := consideredNodeGroups[nodeGroupId]; !present || !nodeGroup.Exist(ctx) {
			continue
		}

		for _, reason := range reasons.Reasons() {
			aggregated[reason]++
		}
	}

	for nodeGroupId, reasons := range noScaleUpInfo.SkippedNodeGroups {
		if nodeGroup, present := consideredNodeGroups[nodeGroupId]; !present || !nodeGroup.Exist(ctx) {
			continue
		}

		for _, reason := range reasons.Reasons() {
			aggregated[reason]++
		}
	}

	for msg, count := range aggregated {
		messages = append(messages, fmt.Sprintf("%d %s", count, msg))
	}
	return messages
}
