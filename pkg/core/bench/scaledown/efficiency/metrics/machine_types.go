/*
Copyright The Kubernetes Authors.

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

package metrics

import (
	"fmt"
	"strings"

	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

type pricingInfo struct {
	CPUPerHour          float64
	MemoryPerHourPerGiB float64
}

// cpuPrice returns the CPU core hourly price.
func (p pricingInfo) cpuPrice() float64 {
	return p.CPUPerHour
}

// memoryPrice returns the memory GiB hourly price.
func (p pricingInfo) memoryPrice() float64 {
	return p.MemoryPerHourPerGiB
}

// machineFamilies maps the machine family prefix to pricing information.
// Approximate ratio of 1 CPU/h ~= 7.5*mem/h/GiB with imaginary prices.
var machineFamilies = map[string]pricingInfo{
	"s": {
		CPUPerHour:          1,
		MemoryPerHourPerGiB: 0.13,
	},
	"m": {
		CPUPerHour:          2.5,
		MemoryPerHourPerGiB: 0.33,
	},
	"l": {
		CPUPerHour:          4.2,
		MemoryPerHourPerGiB: 0.56,
	},
	"xl": {
		CPUPerHour:          8,
		MemoryPerHourPerGiB: 1.06,
	},
}

// getNodePricing retrieves the pricing info for the machine family of a node based on the labels.
// if "node.kubernetes.io/instance-type" not in labels => try "beta.kubernetes.io/instance-type"
func getNodePricing(node *apiv1.Node) (pricingInfo, error) {
	instanceType, ok := node.Labels[apiv1.LabelInstanceTypeStable]
	if !ok {
		instanceType, ok = node.Labels[apiv1.LabelInstanceType]
		if !ok {
			return pricingInfo{}, fmt.Errorf("node %s has no instance type label", node.Name)
		}
	}
	chunks := strings.Split(instanceType, "-")
	pricing, ok := machineFamilies[chunks[0]]
	if !ok {
		return pricingInfo{}, fmt.Errorf("unknown pricing for machine family %s parsed from instance type %s, node %s", chunks[0], instanceType, node.Name)
	}
	return pricing, nil
}

// calculateNodeCost returns the hourly cost of the node as node_CPU_allocatable*CPU_cost + node_mem_allocatable*mem_cost.
func calculateNodeCost(node *apiv1.Node) (float64, error) {
	pricing, err := getNodePricing(node)
	if err != nil {
		return 0, err
	}
	nodeAllocatableCPU := node.Status.Allocatable[apiv1.ResourceCPU]
	nodeAllocatableMem := node.Status.Allocatable[apiv1.ResourceMemory]
	cpuCores := float64(nodeAllocatableCPU.MilliValue()) / 1000.0
	memGiB := float64(nodeAllocatableMem.Value()) / float64(units.GiB)
	cpuCost := cpuCores * pricing.cpuPrice()
	memCost := memGiB * pricing.memoryPrice()
	return cpuCost + memCost, nil
}
