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

package clusterstate

import (
	"time"

	apiv1 "k8s.io/api/core/v1"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

const suspendedNodeCondition = "Suspended"

// registeredNodeState represents the classification of a Kubernetes-registered node.
type registeredNodeState int

const (
	registeredDeleted registeredNodeState = iota
	registeredSuspended
	registeredReady
	registeredNotStarted
	registeredUnready
)

// isSuspendedNode reports whether the node has the Suspended=True condition.
func isSuspendedNode(node *apiv1.Node) bool {
	if node == nil {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == suspendedNodeCondition {
			return condition.Status == apiv1.ConditionTrue
		}
	}
	return false
}

// registeredNodeClassificationInput holds parameters for classifyRegisteredNode.
type registeredNodeClassificationInput struct {
	readiness          kube_util.NodeReadiness
	isDeleted          bool
	maxNodeStartupTime time.Duration
	now                time.Time
}

// classifyRegisteredNode classifies a Kubernetes-registered node into its
// readiness/lifecycle state using precedence:
// Deleted > Suspended > Ready > NotStarted > Unready.
func classifyRegisteredNode(node *apiv1.Node, input registeredNodeClassificationInput) registeredNodeState {
	if input.isDeleted {
		return registeredDeleted
	}
	if isSuspendedNode(node) {
		return registeredSuspended
	}
	if input.readiness.Ready {
		return registeredReady
	}
	if node != nil && node.CreationTimestamp.Time.Add(input.maxNodeStartupTime).After(input.now) {
		return registeredNotStarted
	}
	return registeredUnready
}
