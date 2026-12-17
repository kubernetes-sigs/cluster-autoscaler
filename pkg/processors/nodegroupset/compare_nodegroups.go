/*
Copyright 2017 The Kubernetes Authors.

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
	"fmt"
	"math"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	klog "k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

// BasicIgnoredLabels define a set of basic labels that should be ignored when comparing the similarity
// of two nodes. Customized IgnoredLabels can be implemented in the corresponding codes of
// specific cloud provider and the BasicIgnoredLabels should always be considered part of them.
var BasicIgnoredLabels = map[string]bool{
	apiv1.LabelHostname:                   true,
	apiv1.LabelZoneFailureDomain:          true,
	apiv1.LabelZoneRegion:                 true,
	apiv1.LabelZoneFailureDomainStable:    true,
	apiv1.LabelZoneRegionStable:           true,
	"beta.kubernetes.io/fluentd-ds-ready": true, // this is internal label used for determining if fluentd should be installed as deamon set. Used for migration 1.8 to 1.9.
	"kops.k8s.io/instancegroup":           true, // this is a label used by kops to identify "instance group" names. it's value is variable, defeating check of similar node groups
}

// NodeInfoComparator is a function that tells if two nodes are from NodeGroups
// similar enough to be considered a part of a single NodeGroupSet.
type NodeInfoComparator func(n1, n2 *framework.NodeInfo) bool

func quantitiesWithinTolerance(q1, q2 resource.Quantity, maxDifferenceRatio float64) bool {
	m1 := float64(q1.MilliValue())
	m2 := float64(q2.MilliValue())
	larger := math.Max(m1, m2)
	smaller := math.Min(m1, m2)
	return larger-smaller <= larger*maxDifferenceRatio
}

func freeQuantityWithinTolerance(alloc1, alloc2 apiv1.ResourceList, res apiv1.ResourceName, req1, req2 int64, isMilli bool, maxDifferenceRatio float64) bool {
	f1 := alloc1[res].DeepCopy()
	f2 := alloc2[res].DeepCopy()
	if isMilli {
		f1.Sub(*resource.NewMilliQuantity(req1, resource.DecimalSI))
		f2.Sub(*resource.NewMilliQuantity(req2, resource.DecimalSI))
	} else {
		f1.Sub(*resource.NewQuantity(req1, resource.BinarySI))
		f2.Sub(*resource.NewQuantity(req2, resource.BinarySI))
	}
	return quantitiesWithinTolerance(f1, f2, maxDifferenceRatio)
}

func compareLabelsPair(l1, l2 map[string]string, ignoredLabels map[string]bool) bool {
	count1 := 0
	for k, v1 := range l1 {
		if ignoredLabels[k] {
			continue
		}
		v2, ok := l2[k]
		if !ok || v1 != v2 {
			return false
		}
		count1++
	}
	count2 := 0
	for k := range l2 {
		if !ignoredLabels[k] {
			count2++
		}
	}
	return count1 == count2
}

// CreateGenericNodeInfoComparator returns a generic comparator that checks for node group similarity
func CreateGenericNodeInfoComparator(extraIgnoredLabels []string, ratioOpts config.NodeGroupDifferenceRatios) NodeInfoComparator {
	genericIgnoredLabels := make(map[string]bool, len(BasicIgnoredLabels)+len(extraIgnoredLabels))
	for k, v := range BasicIgnoredLabels {
		genericIgnoredLabels[k] = v
	}
	for _, k := range extraIgnoredLabels {
		genericIgnoredLabels[k] = true
	}

	return func(n1, n2 *framework.NodeInfo) bool {
		return IsCloudProviderNodeInfoSimilar(n1, n2, genericIgnoredLabels, ratioOpts)
	}
}

// IsCloudProviderNodeInfoSimilar returns true if two NodeInfos are similar enough to consider
// that the NodeGroups they come from are part of the same NodeGroupSet. The criteria are
// somewhat arbitrary, but generally we check if resources provided by both nodes
// are similar enough to likely be the same type of machine and if the set of labels
// is the same (except for a set of labels passed in to be ignored like hostname or zone).
func IsCloudProviderNodeInfoSimilar(
	n1, n2 *framework.NodeInfo, ignoredLabels map[string]bool, ratioOpts config.NodeGroupDifferenceRatios) bool {
	node1 := n1.Node()
	node2 := n2.Node()
	cap1 := node1.Status.Capacity
	cap2 := node2.Status.Capacity

	if len(cap1) != len(cap2) {
		if klogV := klog.V(5); klogV.Enabled() {
			for kind := range cap1 {
				if _, ok := cap2[kind]; !ok {
					klogV.InfoS("nodes are not similar", "node1", klog.KObj(node1), "node2", klog.KObj(node2), "reason", fmt.Sprintf("missing capacity %q", kind))
					return false
				}
			}
			for kind := range cap2 {
				if _, ok := cap1[kind]; !ok {
					klogV.InfoS("nodes are not similar", "node1", klog.KObj(node1), "node2", klog.KObj(node2), "reason", fmt.Sprintf("missing capacity %q", kind))
					return false
				}
			}
		}
		return false
	}

	for kind, q1 := range cap1 {
		q2, ok := cap2[kind]
		if !ok {
			if klogV := klog.V(5); klogV.Enabled() {
				klogV.InfoS("nodes are not similar", "node1", klog.KObj(node1), "node2", klog.KObj(node2), "reason", fmt.Sprintf("missing capacity %q", kind))
			}
			return false
		}
		switch kind {
		case apiv1.ResourceMemory:
			if !quantitiesWithinTolerance(q1, q2, ratioOpts.MaxCapacityMemoryDifferenceRatio) {
				dissimilarNodesLog(node1, node2, "memory not within tolerance")
				return false
			}
		default:
			// For other capacity types we require exact match.
			// If this is ever changed, enforcing MaxCoresTotal limits
			// as it is now may no longer work.
			if q1.Cmp(q2) != 0 {
				if klogV := klog.V(5); klogV.Enabled() {
					klogV.InfoS("nodes are not similar", "node1", klog.KObj(node1), "node2", klog.KObj(node2), "reason", fmt.Sprintf("capacity resource %q does not match", kind))
				}
				return false
			}
		}
	}

	// For allocatable and free we allow resource quantities to be within a few % of each other.
	alloc1 := node1.Status.Allocatable
	alloc2 := node2.Status.Allocatable
	if len(alloc1) != len(alloc2) {
		dissimilarNodesLog(node1, node2, "allocatable resources not within tolerance")
		return false
	}
	for res, q1 := range alloc1 {
		q2, ok := alloc2[res]
		if !ok || !quantitiesWithinTolerance(q1, q2, ratioOpts.MaxAllocatableDifferenceRatio) {
			dissimilarNodesLog(node1, node2, "allocatable resources not within tolerance")
			return false
		}
	}

	req1 := n1.GetRequested()
	req2 := n2.GetRequested()
	if !freeQuantityWithinTolerance(alloc1, alloc2, apiv1.ResourceCPU, req1.GetMilliCPU(), req2.GetMilliCPU(), true, ratioOpts.MaxFreeDifferenceRatio) ||
		!freeQuantityWithinTolerance(alloc1, alloc2, apiv1.ResourceMemory, req1.GetMemory(), req2.GetMemory(), false, ratioOpts.MaxFreeDifferenceRatio) ||
		!freeQuantityWithinTolerance(alloc1, alloc2, apiv1.ResourcePods, int64(req1.GetAllowedPodNumber()), int64(req2.GetAllowedPodNumber()), false, ratioOpts.MaxFreeDifferenceRatio) ||
		!freeQuantityWithinTolerance(alloc1, alloc2, apiv1.ResourceEphemeralStorage, req1.GetEphemeralStorage(), req2.GetEphemeralStorage(), false, ratioOpts.MaxFreeDifferenceRatio) {
		dissimilarNodesLog(node1, node2, "free resources not within tolerance")
		return false
	}
	scalars1 := req1.GetScalarResources()
	scalars2 := req2.GetScalarResources()
	if len(scalars1) != len(scalars2) {
		dissimilarNodesLog(node1, node2, "free resources not within tolerance")
		return false
	}
	for res, v1 := range scalars1 {
		v2, ok := scalars2[res]
		if !ok || !freeQuantityWithinTolerance(alloc1, alloc2, res, v1, v2, false, ratioOpts.MaxFreeDifferenceRatio) {
			dissimilarNodesLog(node1, node2, "free resources not within tolerance")
			return false
		}
	}

	if !compareLabelsPair(node1.Labels, node2.Labels, ignoredLabels) {
		dissimilarNodesLog(node1, node2, "labels do not match")
		return false
	}

	return true
}

func dissimilarNodesLog(node1, node2 *apiv1.Node, message string) {
	if klogV := klog.V(5); klogV.Enabled() {
		klogV.InfoS("nodes are not similar", "node1", klog.KObj(node1), "node2", klog.KObj(node2), "reason", message)
	}
}
