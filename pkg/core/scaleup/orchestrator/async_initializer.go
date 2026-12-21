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

package orchestrator

import (
	"context"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupset"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

// AsyncNodeGroupInitializer is a component of the Orchestrator responsible for initial
// scale up of asynchronously created node groups.
type AsyncNodeGroupInitializer struct {
	// guards allTragetSizes and processedTargetSizes
	mutex                  sync.Mutex
	allTargetSizes         map[string]int64
	processedTargetSizes   map[string]int64
	nodeGroup              cloudprovider.NodeGroup
	triggeringPods         []*apiv1.Pod
	nodeInfo               *framework.NodeInfo
	scaleUpExecutor        *scaleUpExecutor
	taintConfig            taints.TaintConfig
	daemonSets             []*appsv1.DaemonSet
	scaleUpStatusProcessor status.ScaleUpStatusProcessor
	autoscalingCtx         *ca_context.AutoscalingContext
	atomicScaleUp          bool
}

// NewAsyncNodeGroupInitializer creates a new AsyncNodeGroupInitializer instance.
func NewAsyncNodeGroupInitializer(
	option *expander.Option,
	nodeInfo *framework.NodeInfo,
	scaleUpExecutor *scaleUpExecutor,
	taintConfig taints.TaintConfig,
	daemonSets []*appsv1.DaemonSet,
	scaleUpStatusProcessor status.ScaleUpStatusProcessor,
	autoscalingCtx *ca_context.AutoscalingContext,
	atomicScaleUp bool,
) *AsyncNodeGroupInitializer {
	return &AsyncNodeGroupInitializer{
		allTargetSizes:         map[string]int64{},
		processedTargetSizes:   map[string]int64{},
		nodeGroup:              option.NodeGroup,
		triggeringPods:         option.Pods,
		nodeInfo:               nodeInfo,
		scaleUpExecutor:        scaleUpExecutor,
		taintConfig:            taintConfig,
		daemonSets:             daemonSets,
		scaleUpStatusProcessor: scaleUpStatusProcessor,
		autoscalingCtx:         autoscalingCtx,
		atomicScaleUp:          atomicScaleUp,
	}
}

// GetTargetSize returns a target size of an upcoming node group.
func (s *AsyncNodeGroupInitializer) GetTargetSize(nodeGroup string) int64 {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.allTargetSizes[nodeGroup]
}

// SetTargetSize sets a target size of an upcoming node group.
func (s *AsyncNodeGroupInitializer) SetTargetSize(nodeGroup string, size int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.allTargetSizes[nodeGroup] = size
}

// ChangeTargetSize changes by delta a target size of an upcoming node group.
func (s *AsyncNodeGroupInitializer) ChangeTargetSize(nodeGroup string, delta int64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	size := s.allTargetSizes[nodeGroup] + delta
	if size < 0 {
		size = 0
	}
	s.allTargetSizes[nodeGroup] = size
}

// InitializeNodeGroup performs the initial scale up of the node group and all additionally created
// node groups.
func (s *AsyncNodeGroupInitializer) InitializeNodeGroup(result nodegroups.AsyncNodeGroupCreationResult) {
	if result.Error != nil {
		klog.ErrorS(result.Error, "Async node group creation failed. Async scale-up is cancelled.")
		s.emitScaleUpStatus(&status.ScaleUpStatus{}, errors.ToAutoscalerError(errors.InternalError, result.Error))
		return
	}

	scaleUpInfos := s.prepareScaleUps(result)

	if len(scaleUpInfos) == 0 {
		klog.InfoS("Scale-up for node group is already finished or no new scale-ups are needed.", "nodeGroupId", s.nodeGroup.Id())
		return
	}

	klog.InfoS("Starting scale-up for async created node groups.", "scaleUps", nodegroupset.ScaleUpInfos(scaleUpInfos))
	err, failedNodeGroups, _ := s.scaleUpExecutor.ExecuteScaleUps(context.TODO(), scaleUpInfos, time.Now(), s.atomicScaleUp)
	if err != nil {
		var failedNodeGroupIds []string
		for _, failedNodeGroup := range failedNodeGroups {
			failedNodeGroupIds = append(failedNodeGroupIds, failedNodeGroup.Id())
		}
		klog.ErrorS(err, "Async scale-up for asynchronously created node group failed", "nodeGroupIds", failedNodeGroupIds)
		s.emitScaleUpStatus(&status.ScaleUpStatus{
			CreateNodeGroupResults: []nodegroups.CreateNodeGroupResult{result.CreationResult},
			FailedResizeNodeGroups: failedNodeGroups,
			PodsTriggeredScaleUp:   s.triggeringPods,
		}, err)
		return
	}
	klog.InfoS("Initial scale-up succeeded.", "scaleUps", nodegroupset.ScaleUpInfos(scaleUpInfos))
	s.emitScaleUpStatus(&status.ScaleUpStatus{
		Result:                 status.ScaleUpSuccessful,
		ScaleUpInfos:           scaleUpInfos,
		CreateNodeGroupResults: []nodegroups.CreateNodeGroupResult{result.CreationResult},
		PodsTriggeredScaleUp:   s.triggeringPods,
	}, nil)
}

func (s *AsyncNodeGroupInitializer) prepareScaleUps(result nodegroups.AsyncNodeGroupCreationResult) []nodegroupset.ScaleUpInfo {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	var scaleUpInfos []nodegroupset.ScaleUpInfo

	for _, nodeGroup := range result.CreationResult.AllCreatedNodeGroups() {
		upcomingId, ok := result.CreatedToUpcomingMapping[nodeGroup.Id()]
		if !ok {
			klog.ErrorS(nil, "Couldn't retrieve initialization data for new node group. It won't get initialized.", "nodeGroupId", nodeGroup.Id(), "createdToUpcomingMapping", result.CreatedToUpcomingMapping)
			continue
		}
		targetSize := s.allTargetSizes[upcomingId]
		currentSize := s.processedTargetSizes[upcomingId]

		if delta := targetSize - currentSize; delta > 0 {
			scaleUpInfo := nodegroupset.ScaleUpInfo{
				Group:       nodeGroup,
				CurrentSize: int(currentSize),
				NewSize:     int(targetSize),
				MaxSize:     nodeGroup.MaxSize(context.TODO()),
			}
			scaleUpInfos = append(scaleUpInfos, scaleUpInfo)
			s.processedTargetSizes[upcomingId] = targetSize
		}
	}
	return scaleUpInfos
}

func (s *AsyncNodeGroupInitializer) emitScaleUpStatus(scaleUpStatus *status.ScaleUpStatus, err errors.AutoscalerError) {
	if err != nil {
		// UpdateScaleUpError returns the status and the error it was given.
		_, _ = status.UpdateScaleUpError(scaleUpStatus, err)
	}
	s.scaleUpStatusProcessor.Process(context.TODO(), s.autoscalingCtx, scaleUpStatus)
}
