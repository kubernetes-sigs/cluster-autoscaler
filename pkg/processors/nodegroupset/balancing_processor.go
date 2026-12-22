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

package nodegroupset

import (
	"context"
	"sort"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"

	klog "k8s.io/klog/v2"
)

// BalancingNodeGroupSetProcessor tries to keep similar node groups balanced on scale-up.
type BalancingNodeGroupSetProcessor struct {
	Comparator NodeInfoComparator
}

// FindSimilarNodeGroups returns a list of NodeGroups similar to the given one using the
// BalancingNodeGroupSetProcessor's comparator function.
func (b *BalancingNodeGroupSetProcessor) FindSimilarNodeGroups(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeGroup cloudprovider.NodeGroup,
	nodeInfosForGroups map[string]*framework.NodeInfo) ([]cloudprovider.NodeGroup, errors.AutoscalerError) {

	logger := klog.FromContext(ctx)
	result := []cloudprovider.NodeGroup{}
	nodeGroupId := nodeGroup.Id()
	nodeInfo, found := nodeInfosForGroups[nodeGroupId]
	if !found {
		return []cloudprovider.NodeGroup{}, errors.NewAutoscalerErrorf(
			errors.InternalError,
			"failed to find template node for node group %s",
			nodeGroupId)
	}
	for _, ng := range autoscalingCtx.CloudProvider.NodeGroups(ctx) {
		ngId := ng.Id()
		if ngId == nodeGroupId {
			continue
		}
		ngNodeInfo, found := nodeInfosForGroups[ngId]
		if !found {
			logger.Info("Failed to find nodeInfo for group", "nodeGroupId", ngId)
			continue
		}
		comparator := b.Comparator
		if comparator == nil {
			logger.Error(nil, "BalancingNodeGroupSetProcessor comparator not set")
			klog.FlushAndExit(klog.ExitFlushTimeout, 255)
		}
		if comparator(nodeInfo, ngNodeInfo) {
			result = append(result, ng)
		}
	}
	return result, nil
}

// BalanceScaleUpBetweenGroups distributes a given number of nodes between
// given set of NodeGroups. The nodes are added to smallest group first, trying
// to make the group sizes as evenly balanced as possible.
//
// Returns ScaleUpInfos for groups that need to be resized.
//
// MaxSize of each group will be respected. If newNodes > total free capacity
// of all NodeGroups it will be capped to total capacity. In particular if all
// group already have MaxSize, empty list will be returned.
func (b *BalancingNodeGroupSetProcessor) BalanceScaleUpBetweenGroups(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, groups []cloudprovider.NodeGroup, newNodes int) ([]ScaleUpInfo, errors.AutoscalerError) {
	return balanceScaleUp(ctx, groups, newNodes, nil)
}

// BalanceScaleUpBetweenGroupsWithQuota balances like BalanceScaleUpBetweenGroups, but a group also
// stops growing when the tracker has no quota left for its next node. Quota is reserved on a clone,
// so a shared quota is counted once and the tracker itself is not changed.
func (b *BalancingNodeGroupSetProcessor) BalanceScaleUpBetweenGroupsWithQuota(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, groups []cloudprovider.NodeGroup, newNodes int,
	nodeInfos map[string]*framework.NodeInfo, tracker *resourcequotas.Tracker) ([]ScaleUpInfo, errors.AutoscalerError) {
	clone := tracker.Clone()
	fits := func(ng cloudprovider.NodeGroup) (bool, errors.AutoscalerError) {
		nodeInfo, found := nodeInfos[ng.Id()]
		if !found {
			return false, errors.NewAutoscalerErrorf(errors.CloudProviderError, "no node info for balanced node group %s", ng.Id())
		}
		result, err := clone.ConsumeQuota(ctx, autoscalingCtx, ng, nodeInfo.Node(), 1)
		if err != nil {
			return false, errors.ToAutoscalerError(errors.InternalError, err).AddPrefix("failed to check resource quotas for node group %s: ", ng.Id())
		}
		return result.AllowedDelta == 1, nil
	}
	return balanceScaleUp(ctx, groups, newNodes, fits)
}

// balanceScaleUp adds nodes to the smallest group first. If fits is set, a group that it rejects
// is treated as full.
func balanceScaleUp(ctx context.Context, groups []cloudprovider.NodeGroup, newNodes int, fits func(cloudprovider.NodeGroup) (bool, errors.AutoscalerError)) ([]ScaleUpInfo, errors.AutoscalerError) {
	logger := klog.FromContext(ctx)
	if len(groups) == 0 {
		return []ScaleUpInfo{}, errors.NewAutoscalerError(
			errors.InternalError, "Can't balance scale up between 0 groups")
	}

	// get all data from cloudprovider, build data structure
	scaleUpInfos := make([]ScaleUpInfo, 0)
	totalCapacity := 0
	for _, ng := range groups {
		currentSize, err := ng.TargetSize(ctx)
		if err != nil {
			return []ScaleUpInfo{}, errors.NewAutoscalerErrorf(
				errors.CloudProviderError,
				"failed to get node group size: %v", err)
		}
		maxSize := ng.MaxSize(ctx)
		if currentSize == maxSize {
			// group already maxed, ignore it
			continue
		}
		if maxSize > currentSize {
			// we still have capacity to expand
			totalCapacity += (maxSize - currentSize)
		}
		scaleUpInfos = append(scaleUpInfos, ScaleUpInfo{
			Group:       ng,
			CurrentSize: currentSize,
			NewSize:     currentSize,
			MaxSize:     maxSize,
		})
	}
	if totalCapacity < newNodes {
		logger.V(2).Info("Requested scale-up exceeds node group set capacity, capping", "scaleUpSize", newNodes, "capacity", totalCapacity)
		newNodes = totalCapacity
	}

	// The actual balancing algorithm.
	// Sort the node groups by current size and just loop over nodes adding
	// to smallest group. If a group hits max size, or fits rejects it, remove
	// it from the list (by moving it to start of the list and increasing startIndex).
	//
	// In each iteration we either allocate one node, or 'remove' a full
	// node group, so this will terminate in O(#nodes + #node groups) steps.
	// Without fits, newNodes <= total capacity, so we never remove all node
	// groups while we still have nodes to allocate. With fits we can, so the
	// loop also stops when no group is left.
	//
	// Loop invariants:
	// 1. i < startIndex -> scaleUpInfos[i] cannot grow
	// 2. i >= startIndex -> scaleUpInfos[i].CurrentSize < scaleUpInfos[i].MaxSize
	// 3. startIndex <= currentIndex < len(scaleUpInfos)
	// 4. currentIndex <= i < j -> scaleUpInfos[i].CurrentSize <= scaleUpInfos[j].CurrentSize
	// 5. startIndex <= i < j < currentIndex -> scaleUpInfos[i].CurrentSize == scaleUpInfos[j].CurrentSize
	// 6. startIndex <= i < currentIndex <= j -> scaleUpInfos[i].CurrentSize <= scaleUpInfos[j].CurrentSize + 1
	sort.Slice(scaleUpInfos, func(i, j int) bool {
		return scaleUpInfos[i].CurrentSize < scaleUpInfos[j].CurrentSize
	})
	canGrow := func(info *ScaleUpInfo) (bool, errors.AutoscalerError) {
		if info.NewSize >= info.MaxSize {
			return false, nil
		}
		if fits == nil {
			return true, nil
		}
		return fits(info.Group)
	}
	startIndex := 0
	currentIndex := 0
	for newNodes > 0 && startIndex < len(scaleUpInfos) {
		currentInfo := &scaleUpInfos[currentIndex]

		ok, aErr := canGrow(currentInfo)
		if aErr != nil {
			return []ScaleUpInfo{}, aErr
		}
		if ok {
			// Add a node to group on currentIndex
			currentInfo.NewSize++
			newNodes--
		} else {
			// Group on currentIndex is full. Remove it from the array.
			// Removing is done by swapping the group with the first
			// group still in array and moving the start of the array.
			// Every group between startIndex and currentIndex has the
			// same size, so we can swap without breaking ordering.
			scaleUpInfos[startIndex], scaleUpInfos[currentIndex] = scaleUpInfos[currentIndex], scaleUpInfos[startIndex]
			startIndex++
		}

		// Update currentIndex.
		// If we removed a group in this loop currentIndex may be equal to startIndex-1,
		// in which case both branches of below if will make currentIndex == startIndex.
		if currentIndex < len(scaleUpInfos)-1 && currentInfo.NewSize > scaleUpInfos[currentIndex+1].NewSize {
			// Next group has exactly one less node, than current one.
			// We will increase it in next iteration.
			currentIndex++
		} else {
			// We reached end of array, or a group larger than the current one.
			// All groups from startIndex to currentIndex have the same size.
			// So we're moving to the beginning of array to loop over all of
			// them once again.
			currentIndex = startIndex
		}
	}

	// Filter out groups that haven't changed size
	result := make([]ScaleUpInfo, 0)
	for _, info := range scaleUpInfos {
		if info.NewSize != info.CurrentSize {
			result = append(result, info)
		}
	}

	return result, nil
}

// CleanUp performs final clean up of processor state.
func (b *BalancingNodeGroupSetProcessor) CleanUp() {}
