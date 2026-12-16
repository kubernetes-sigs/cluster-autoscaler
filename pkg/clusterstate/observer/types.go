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
	"context"
	"slices"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// MaxNodeStartupTime is the maximum time from the moment the node is registered to the time the node is ready.
	MaxNodeStartupTime = 15 * time.Minute
)

// Readiness contains readiness information about a group of nodes.
type Readiness struct {
	// Names of ready nodes.
	Ready []string
	// Names of unready nodes that broke down after they started.
	Unready []string
	// Names of nodes that are being currently deleted. They exist in K8S but
	// are not included in NodeGroup.TargetSize().
	Deleted []string
	// Names of nodes that are not yet fully started.
	NotStarted []string
	// Names of suspended nodes, identified by node condition "Suspended=True".
	Suspended []string
	// Names of all registered nodes in the group (ready/unready/deleted/etc).
	Registered []string
	// Names of nodes that failed to register within a reasonable limit.
	LongUnregistered []string
	// Names of nodes that haven't yet registered.
	Unregistered []string
	// Time when the readiness was measured.
	Time time.Time
	// Names of nodes that are Unready due to missing resources.
	// This field is only used for exposing information externally and
	// doesn't influence CA behavior.
	ResourceUnready []string
}

// Clone returns a copy of Readiness with all slice fields cloned so callers can
// mutate the returned slices without affecting published Observation snapshots.
func (r Readiness) Clone() Readiness {
	r.Ready = slices.Clone(r.Ready)
	r.Unready = slices.Clone(r.Unready)
	r.Deleted = slices.Clone(r.Deleted)
	r.NotStarted = slices.Clone(r.NotStarted)
	r.Suspended = slices.Clone(r.Suspended)
	r.Registered = slices.Clone(r.Registered)
	r.LongUnregistered = slices.Clone(r.LongUnregistered)
	r.Unregistered = slices.Clone(r.Unregistered)
	r.ResourceUnready = slices.Clone(r.ResourceUnready)
	return r
}

// UnregisteredNode contains information about nodes that are present on the cluster provider side
// but failed to register in Kubernetes.
type UnregisteredNode struct {
	// Node is a dummy node with Name, ProviderID, and FakeNodeReasonAnnotation populated.
	Node *apiv1.Node
	// UnregisteredSince is the time when the node was first spotted.
	UnregisteredSince time.Time
}

// NodeInstancesCache caches cloud provider node instances per node group.
// Implementations must be safe for concurrent use.
type NodeInstancesCache interface {
	// GetCloudProviderNodeInstances returns cached cloud provider node instances
	// keyed by node group ID (nodeGroup.Id()).
	GetCloudProviderNodeInstances(ctx context.Context) (map[string][]cloudprovider.Instance, error)
	// InvalidateCacheEntry invalidates the cached instances for the given node group.
	InvalidateCacheEntry(ctx context.Context, nodeGroup cloudprovider.NodeGroup)
	// Refresh refreshes cached node instances for all node groups.
	Refresh(ctx context.Context)
	// Start begins background cache refreshes without blocking and stops when
	// interrupt is closed. Implementations must not close interrupt; it is owned
	// by ClusterObserver.Stop.
	Start(interrupt chan struct{})
}

var _ NodeInstancesCache = (*utils.CloudProviderNodeInstancesCache)(nil)

// TimeoutConfigGetter retrieves per-node-group provisioning and startup timeout configuration.
type TimeoutConfigGetter interface {
	// GetMaxNodeProvisionTime returns the maximum time a newly provisioned instance in nodeGroup
	// is allowed to take before registering as a Kubernetes node.
	GetMaxNodeProvisionTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
	// GetMaxNodeStartupTime returns the maximum time a registered node in nodeGroup is allowed
	// to take before becoming ready.
	GetMaxNodeStartupTime(ctx context.Context, nodeGroup cloudprovider.NodeGroup) (time.Duration, error)
}

// Observation is an immutable snapshot of cluster and cloud provider state captured by ClusterObserver.
// Callers must treat all maps, slices, and pointed-to objects inside Observation as read-only.
type Observation struct {
	// Time is the timestamp at which the observation was captured.
	Time time.Time
	// TotalNodes is the total number of Kubernetes nodes supplied to Observe.
	TotalNodes int

	// RunningNodeGroups contains non-upcoming node groups returned by the cloud provider.
	RunningNodeGroups []cloudprovider.NodeGroup
	// AllNodeGroups contains all node groups (running and async upcoming) returned by the cloud provider.
	AllNodeGroups []cloudprovider.NodeGroup
	// NodeGroupsByID maps node group ID to NodeGroup for all node groups in AllNodeGroups.
	NodeGroupsByID map[string]cloudprovider.NodeGroup

	// TargetSizes maps running node group ID to its observed target size.
	TargetSizes map[string]int
	// UnknownTargetSizes contains running node group IDs whose TargetSize call failed.
	UnknownTargetSizes map[string]bool
	// UpcomingNodeGroupTargetSizes maps async upcoming node group ID to its observed target size.
	UpcomingNodeGroupTargetSizes map[string]int

	// Instances maps node group ID to cloud provider instances from the current observation.
	Instances map[string][]cloudprovider.Instance
	// PreviousInstances maps node group ID to cloud provider instances from the prior observation.
	PreviousInstances map[string][]cloudprovider.Instance

	// UnregisteredNodes maps node name to unregistered node metadata with preserved first-seen timestamps.
	UnregisteredNodes map[string]UnregisteredNode
	// DeletedNodes is the set of registered node names that no longer exist in the cloud provider.
	DeletedNodes map[string]bool

	// PerNodeGroupReadiness maps node group ID to its readiness classification in this observation.
	PerNodeGroupReadiness map[string]Readiness
	// PreviousPerNodeGroupReadiness maps node group ID to its readiness classification in the prior observation.
	PreviousPerNodeGroupReadiness map[string]Readiness
	// TotalReadiness is the cluster-wide readiness classification across all nodes.
	TotalReadiness Readiness

	// MaxNodeStartupTimes maps node group ID to its resolved MaxNodeStartupTime (for groups with registered nodes).
	MaxNodeStartupTimes map[string]time.Duration
	// UnknownMaxNodeStartupTimes contains node group IDs with observed registered nodes for which
	// MaxNodeStartupTime could not be resolved (TimeoutConfig is nil or GetMaxNodeStartupTime failed).
	UnknownMaxNodeStartupTimes map[string]bool

	// AutoscaledNodeGroupsCount is the number of non-autoprovisioned running node groups
	// counted during the last Observe call (carried forward by RefreshTargetSizes).
	AutoscaledNodeGroupsCount int
	// AutoprovisionedNodeGroupsCount is the number of autoprovisioned running node groups
	// counted during the last Observe call (carried forward by RefreshTargetSizes).
	AutoprovisionedNodeGroupsCount int
}

// UpcomingNodeCount returns the number of upcoming nodes for the given running node group,
// along with whether the node group has a known target size in this observation.
// The returned count may be negative if existing nodes outnumber the target size.
func (o *Observation) UpcomingNodeCount(nodeGroupID string) (int, bool) {
	if o == nil {
		return 0, false
	}
	targetSize, found := o.TargetSizes[nodeGroupID]
	if !found {
		return 0, false
	}
	return CalculateUpcomingNodes(o.PerNodeGroupReadiness[nodeGroupID], targetSize), true
}

// AutoscaledNodesCount calculates and returns the actual and the target number of nodes
// belonging to autoscaled running node groups in the observation.
func (o *Observation) AutoscaledNodesCount() (currentSize, targetSize int) {
	if o == nil {
		return 0, 0
	}
	for _, target := range o.TargetSizes {
		targetSize += target
	}
	for _, readiness := range o.PerNodeGroupReadiness {
		currentSize += len(readiness.Registered) - len(readiness.NotStarted)
	}
	return currentSize, targetSize
}

// UnregisteredNodesList returns a newly allocated slice of all unregistered nodes in the observation,
// with each Node deep-copied so callers cannot mutate the published Observation snapshot.
func (o *Observation) UnregisteredNodesList() []UnregisteredNode {
	if o == nil {
		return []UnregisteredNode{}
	}
	result := make([]UnregisteredNode, 0, len(o.UnregisteredNodes))
	for _, unregistered := range o.UnregisteredNodes {
		copied := unregistered
		if unregistered.Node != nil {
			copied.Node = unregistered.Node.DeepCopy()
		}
		result = append(result, copied)
	}
	return result
}

// CreatedNodesWithErrors returns a map from node group ID to fake nodes for instances
// that reported a creation error.
func (o *Observation) CreatedNodesWithErrors() map[string][]*apiv1.Node {
	nodesWithCreateErrors := make(map[string][]*apiv1.Node)
	if o == nil {
		return nodesWithCreateErrors
	}
	for nodeGroupID, nodeGroupInstances := range o.Instances {
		for _, instance := range nodeGroupInstances {
			if instance.Status != nil && instance.Status.State == cloudprovider.InstanceCreating && instance.Status.ErrorInfo != nil {
				nodesWithCreateErrors[nodeGroupID] = append(nodesWithCreateErrors[nodeGroupID], FakeNode(instance, cloudprovider.FakeNodeCreateError))
			}
		}
	}
	return nodesWithCreateErrors
}

// AllTargetSizes returns a newly allocated map containing observed target sizes for both
// running node groups and async upcoming node groups.
func (o *Observation) AllTargetSizes() map[string]int {
	if o == nil {
		return map[string]int{}
	}
	result := make(map[string]int, len(o.TargetSizes)+len(o.UpcomingNodeGroupTargetSizes))
	for id, size := range o.TargetSizes {
		result[id] = size
	}
	for id, size := range o.UpcomingNodeGroupTargetSizes {
		result[id] = size
	}
	return result
}

// CalculateUpcomingNodes calculates how many upcoming nodes there are in a node group
// based on its readiness stats and target size.
// The returned value may be negative if existing nodes outnumber targetSize.
func CalculateUpcomingNodes(readiness Readiness, targetSize int) int {
	return targetSize - (len(readiness.Ready) + len(readiness.Unready) + len(readiness.Suspended) + len(readiness.LongUnregistered))
}

// FakeNode creates a fake node with Name and ProviderID populated and FakeNodeReasonAnnotation added.
func FakeNode(instance cloudprovider.Instance, reason string) *apiv1.Node {
	return &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: instance.Id,
			Annotations: map[string]string{
				cloudprovider.FakeNodeReasonAnnotation: reason,
			},
		},
		Spec: apiv1.NodeSpec{
			ProviderID: instance.Id,
		},
	}
}
