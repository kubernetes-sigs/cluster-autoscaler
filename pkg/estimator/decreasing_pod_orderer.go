/*
Copyright 2023 The Kubernetes Authors.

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

package estimator

import (
	"slices"

	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	podutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

// podScoreInfo contains Pod and score that corresponds to how important it is to handle the pod first.
type podScoreInfo struct {
	score               float64
	podsEquivalentGroup PodEquivalenceGroup
}

// DecreasingPodOrderer is the default implementation of the EstimationPodOrderer
// It implements sorting pods by pod score in decreasing order
type DecreasingPodOrderer struct {
}

// NewDecreasingPodOrderer returns the object of DecreasingPodOrderer
func NewDecreasingPodOrderer() *DecreasingPodOrderer {
	return &DecreasingPodOrderer{}
}

// Order is the processing func that sorts the pods based on the size of the pod
func (d *DecreasingPodOrderer) Order(podsEquivalentGroups []PodEquivalenceGroup, nodeTemplate *framework.NodeInfo, _ cloudprovider.NodeGroup) []PodEquivalenceGroup {
	n := len(podsEquivalentGroups)
	if n == 0 {
		return []PodEquivalenceGroup{}
	}
	if n == 1 {
		return []PodEquivalenceGroup{podsEquivalentGroups[0]}
	}

	alloc := nodeTemplate.Node().Status.Allocatable
	var cpuAllocMilli float64
	if cpuAllocatable, ok := alloc[apiv1.ResourceCPU]; ok && cpuAllocatable.MilliValue() > 0 {
		cpuAllocMilli = float64(cpuAllocatable.MilliValue())
	}
	var memAllocBytes float64
	if memAllocatable, ok := alloc[apiv1.ResourceMemory]; ok && memAllocatable.Value() > 0 {
		memAllocBytes = float64(memAllocatable.Value())
	}

	podInfos := make([]podScoreInfo, n)
	for i, podsEquivalentGroup := range podsEquivalentGroups {
		podInfos[i] = calculatePodScoreFast(podsEquivalentGroup, cpuAllocMilli, memAllocBytes)
	}
	slices.SortFunc(podInfos, func(a, b podScoreInfo) int {
		if a.score > b.score {
			return -1
		}
		if a.score < b.score {
			return 1
		}
		return 0
	})
	sorted := make([]PodEquivalenceGroup, n)
	for i := range podInfos {
		sorted[i] = podInfos[i].podsEquivalentGroup
	}

	return sorted
}

func calculatePodScoreFast(podsEquivalentGroup PodEquivalenceGroup, cpuAllocMilli, memAllocBytes float64) podScoreInfo {
	samplePod := podsEquivalentGroup.Exemplar()
	if samplePod == nil {
		return podScoreInfo{
			score:               0,
			podsEquivalentGroup: podsEquivalentGroup,
		}
	}

	podCPU, podMemory := podutils.PodCPUMemoryRequests(samplePod)

	score := float64(0)
	if cpuAllocMilli > 0 {
		score += float64(podCPU.MilliValue()) / cpuAllocMilli
	}
	if memAllocBytes > 0 {
		score += float64(podMemory.Value()) / memAllocBytes
	}

	return podScoreInfo{
		score:               score,
		podsEquivalentGroup: podsEquivalentGroup,
	}
}
