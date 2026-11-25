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

package scaledowncandidates

import (
	"slices"

	apiv1 "k8s.io/api/core/v1"
)

// CandidatesComparer is an  used for sorting scale down candidates.
type CandidatesComparer interface {
	// ScaleDownEarlierThan return true if node1 should be scaled down earlier than node2.
	ScaleDownEarlierThan(node1, node2 *apiv1.Node) bool
	// ResetState resets internal state before every sorting.
	ResetState()
}

// NodeSorter struct contain the list of nodes and the list of processors that should be applied for sorting.
type NodeSorter struct {
	nodes      []*apiv1.Node
	processors []CandidatesComparer
}

// Sort returns the nodes sorted by the configured comparers, preserving the
// input order among nodes that no comparer distinguishes.
func (n *NodeSorter) Sort() []*apiv1.Node {
	if len(n.processors) == 0 {
		return n.nodes
	}
	for _, p := range n.processors {
		p.ResetState()
	}
	slices.SortStableFunc(n.nodes, func(node1, node2 *apiv1.Node) int {
		for _, processor := range n.processors {
			if processor.ScaleDownEarlierThan(node1, node2) {
				return -1
			}
			if processor.ScaleDownEarlierThan(node2, node1) {
				return 1
			}
		}
		return 0
	})
	return n.nodes
}
