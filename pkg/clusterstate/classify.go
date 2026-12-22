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
	"context"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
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

func expectedToRegister(instance cloudprovider.Instance) bool {
	return instance.Status == nil || (instance.Status.State != cloudprovider.InstanceDeleting && instance.Status.ErrorInfo == nil)
}

// findNotRegisteredNodes identifies cloud provider instances that are expected to register
// in Kubernetes but do not yet match any registered node's ProviderID.
func findNotRegisteredNodes(allNodes []*apiv1.Node, cloudProviderNodeInstances map[string][]cloudprovider.Instance, now time.Time) []UnregisteredNode {
	registered := sets.New[string]()
	for _, node := range allNodes {
		if node == nil {
			continue
		}
		registered.Insert(node.Spec.ProviderID)
	}
	notRegistered := make([]UnregisteredNode, 0)
	for _, instances := range cloudProviderNodeInstances {
		for _, instance := range instances {
			if !registered.Has(instance.Id) && expectedToRegister(instance) {
				notRegistered = append(notRegistered, UnregisteredNode{
					Node:              FakeNode(instance, cloudprovider.FakeNodeUnregistered),
					UnregisteredSince: now,
				})
			}
		}
	}
	return notRegistered
}

type nodeReadinessInput struct {
	nodes                     []*apiv1.Node
	unregisteredNodes         map[string]UnregisteredNode
	deletedNodes              map[string]struct{}
	defaultMaxNodeStartupTime time.Duration
	now                       time.Time
	nodeGroupIDByNodeName     map[string]string
	maxNodeStartupTime        map[string]time.Duration
	unregGroupIDByName        map[string]string
	maxNodeProvisionTime      map[string]time.Duration
}

// classifyNodes computes per-node-group and total Readiness from pre-resolved node
// and unregistered-node metadata without performing any cloud provider calls.
func classifyNodes(ctx context.Context, input nodeReadinessInput) (map[string]Readiness, Readiness) {
	logger := klog.FromContext(ctx)
	perNodeGroup := make(map[string]Readiness)
	total := Readiness{Time: input.now}
	defaultMaxNodeStartupTime := input.defaultMaxNodeStartupTime
	if defaultMaxNodeStartupTime <= 0 {
		defaultMaxNodeStartupTime = MaxNodeStartupTime
	}

	applyState := func(current Readiness, nodeName string, state registeredNodeState, nr kube_util.NodeReadiness) Readiness {
		current.Registered = append(current.Registered, nodeName)
		switch state {
		case registeredDeleted:
			current.Deleted = append(current.Deleted, nodeName)
		case registeredSuspended:
			current.Suspended = append(current.Suspended, nodeName)
		case registeredReady:
			current.Ready = append(current.Ready, nodeName)
		case registeredNotStarted:
			current.NotStarted = append(current.NotStarted, nodeName)
		case registeredUnready:
			current.Unready = append(current.Unready, nodeName)
			if nr.Reason == kube_util.ResourceUnready {
				current.ResourceUnready = append(current.ResourceUnready, nodeName)
			}
		}
		return current
	}

	for _, node := range input.nodes {
		if node == nil {
			continue
		}
		nr, errReady := kube_util.GetNodeReadiness(node)
		ngID, managed := input.nodeGroupIDByNodeName[node.Name]
		if !managed && errReady != nil {
			logger.Info("Failed to get readiness info for node", "nodeName", node.Name, "err", errReady)
		}
		maxNodeStartupTime := defaultMaxNodeStartupTime
		if managed {
			if ngStartupTime, ok := input.maxNodeStartupTime[ngID]; ok {
				maxNodeStartupTime = ngStartupTime
			}
		}
		logger.V(5).Info("Node: using maxNodeStartupTime", "nodeName", node.Name, "maxNodeStartupTime", maxNodeStartupTime)
		_, isDeleted := input.deletedNodes[node.Name]
		state := classifyRegisteredNode(node, registeredNodeClassificationInput{
			readiness:          nr,
			isDeleted:          isDeleted,
			maxNodeStartupTime: maxNodeStartupTime,
			now:                input.now,
		})
		if managed {
			perNodeGroup[ngID] = applyState(perNodeGroup[ngID], node.Name, state, nr)
		}
		total = applyState(total, node.Name, state, nr)
	}

	for _, unregistered := range input.unregisteredNodes {
		if unregistered.Node == nil {
			continue
		}
		ngID, ok := input.unregGroupIDByName[unregistered.Node.Name]
		if !ok {
			continue
		}
		maxNodeProvisionTime, ok := input.maxNodeProvisionTime[ngID]
		if !ok {
			continue
		}
		perNgCopy := perNodeGroup[ngID]
		if unregistered.UnregisteredSince.Add(maxNodeProvisionTime).Before(input.now) {
			perNgCopy.LongUnregistered = append(perNgCopy.LongUnregistered, unregistered.Node.Name)
			total.LongUnregistered = append(total.LongUnregistered, unregistered.Node.Name)
		} else {
			perNgCopy.Unregistered = append(perNgCopy.Unregistered, unregistered.Node.Name)
			total.Unregistered = append(total.Unregistered, unregistered.Node.Name)
		}
		perNodeGroup[ngID] = perNgCopy
	}
	if len(total.LongUnregistered) > 0 {
		logger.V(3).Info("Found longUnregistered Nodes", "nodesCount", len(total.LongUnregistered))
	}

	for ngID, ngReadiness := range perNodeGroup {
		ngReadiness.Time = input.now
		perNodeGroup[ngID] = ngReadiness
	}
	return perNodeGroup, total
}
