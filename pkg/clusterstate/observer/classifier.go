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

package observer

import (
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

const (
	// suspendedNodeCondition is the node condition type for suspended nodes.
	suspendedNodeCondition = "Suspended"
)

// registeredNodeState represents the classification of a Kubernetes-registered node.
type registeredNodeState int

const (
	registeredDeleted registeredNodeState = iota
	registeredSuspended
	registeredReady
	registeredNotStarted
	registeredUnready
)

type registeredNodeInput struct {
	node               *apiv1.Node
	nodeGroupID        string
	readiness          kube_util.NodeReadiness
	maxNodeStartupTime time.Duration
	isDeleted          bool
}

type unregisteredNodeInput struct {
	node                 UnregisteredNode
	nodeGroupID          string
	maxNodeProvisionTime time.Duration
}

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

func classifyNodes(registered []registeredNodeInput, unregistered []unregisteredNodeInput, currentTime time.Time) (perNodeGroup map[string]Readiness, total Readiness) {
	perNodeGroup = make(map[string]Readiness)
	total = Readiness{Time: currentTime}

	addRegistered := func(current Readiness, name string, state registeredNodeState, reason kube_util.NodeNotReadyReason) Readiness {
		current.Registered = append(current.Registered, name)
		switch state {
		case registeredDeleted:
			current.Deleted = append(current.Deleted, name)
		case registeredSuspended:
			current.Suspended = append(current.Suspended, name)
		case registeredReady:
			current.Ready = append(current.Ready, name)
		case registeredNotStarted:
			current.NotStarted = append(current.NotStarted, name)
		case registeredUnready:
			current.Unready = append(current.Unready, name)
			if reason == kube_util.ResourceUnready {
				current.ResourceUnready = append(current.ResourceUnready, name)
			}
		}
		return current
	}

	for _, in := range registered {
		if in.node == nil {
			continue
		}
		state := classifyRegisteredNode(in.node, registeredNodeClassificationInput{
			readiness:          in.readiness,
			isDeleted:          in.isDeleted,
			maxNodeStartupTime: in.maxNodeStartupTime,
			now:                currentTime,
		})
		if in.nodeGroupID != "" {
			perNodeGroup[in.nodeGroupID] = addRegistered(perNodeGroup[in.nodeGroupID], in.node.Name, state, in.readiness.Reason)
		}
		total = addRegistered(total, in.node.Name, state, in.readiness.Reason)
	}

	for _, in := range unregistered {
		if in.node.Node == nil {
			continue
		}
		if in.node.UnregisteredSince.Add(in.maxNodeProvisionTime).Before(currentTime) {
			if in.nodeGroupID != "" {
				perNgCopy := perNodeGroup[in.nodeGroupID]
				perNgCopy.LongUnregistered = append(perNgCopy.LongUnregistered, in.node.Node.Name)
				perNodeGroup[in.nodeGroupID] = perNgCopy
			}
			total.LongUnregistered = append(total.LongUnregistered, in.node.Node.Name)
		} else {
			if in.nodeGroupID != "" {
				perNgCopy := perNodeGroup[in.nodeGroupID]
				perNgCopy.Unregistered = append(perNgCopy.Unregistered, in.node.Node.Name)
				perNodeGroup[in.nodeGroupID] = perNgCopy
			}
			total.Unregistered = append(total.Unregistered, in.node.Node.Name)
		}
	}

	for ngID, ngReadiness := range perNodeGroup {
		ngReadiness.Time = currentTime
		perNodeGroup[ngID] = ngReadiness
	}

	return perNodeGroup, total
}

// findNotRegisteredNodes calculates which of the existing cloud provider nodes are not yet registered in Kubernetes.
// As we are expecting for those instances to be Ready soon (O(~minutes)), to speed up the scaling process,
// we are injecting temporary, fake nodes to continue scaling based on in-memory cluster state.
func findNotRegisteredNodes(allNodes []*apiv1.Node, instances map[string][]cloudprovider.Instance, currentTime time.Time) []UnregisteredNode {
	registered := sets.New[string]()
	for _, node := range allNodes {
		if node == nil {
			continue
		}
		registered.Insert(node.Spec.ProviderID)
	}
	notRegistered := make([]UnregisteredNode, 0)
	for _, ngInstances := range instances {
		for _, instance := range ngInstances {
			if !registered.Has(instance.Id) && expectedToRegister(instance) {
				notRegistered = append(notRegistered, UnregisteredNode{
					Node:              FakeNode(instance, cloudprovider.FakeNodeUnregistered),
					UnregisteredSince: currentTime,
				})
			}
		}
	}
	return notRegistered
}

func expectedToRegister(instance cloudprovider.Instance) bool {
	return instance.Status == nil || (instance.Status.State != cloudprovider.InstanceDeleting && instance.Status.ErrorInfo == nil)
}
