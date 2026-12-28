/*
Copyright 2025 The Kubernetes Authors.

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

package test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/rand"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	fakek8s "sigs.k8s.io/cluster-autoscaler/pkg/utils/fake"
	testutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

const (
	defaultMinSize = 0
	defaultMaxSize = 1000
)

// CloudProvider is a fake implementation of the cloudprovider interface for testing.
type CloudProvider struct {
	sync.RWMutex
	groups    map[string]cloudprovider.NodeGroup
	minLimits map[string]int64
	maxLimits map[string]int64
	// nodeToGroup tracks which node name belongs to which group ID.
	nodeToGroup map[string]string
	// nodeGroupForNodeWorksForDeletedNodes controls the behavior of CloudProvider.NodeGroupForNode(), so that different behaviors can be tested:
	// - [default] If false, NodeGroupForNode() returns the NodeGroup based on the CloudProvider.nodeToGroup map, which means it doesn't work for deleted Nodes.
	// - If true, NodeGroupForNode() returns the NodeGroup based on Node.ProviderID, which means it works for deleted Nodes.
	nodeGroupForNodeWorksForDeletedNodes bool
	// hasInstanceImplemented controls the behavior of CloudProvider.HasInstance(), so that different behaviors can be tested:
	// - [default] If false, HasInstance() is implemented and responds true for Nodes tracked by the fake CloudProvider until they're deleted via DeleteNodes().
	// - If true, HasInstance() always returns the ErrNotImplemented error. This is supported by CA, HasInstance() is an optional method.
	hasInstanceNotImplemented bool // The field is negated so that the default behavior with the field being false is "HasInstance() is implemented".
	// deleteNodesEnforcesMinSize controls the behavior of NodeGroup.DeleteNodes(), so that different behaviors can be tested:
	// - [default] If false, DeleteNodes() deletes the Nodes regardless of the min size of the NodeGroup.
	// - If true, DeleteNodes() fails if deleting the Nodes would bring the target size of the NodeGroup below its min size, like many cloud provider
	//   implementations do. NodeGroup.ForceDeleteNodes() ignores the min size either way.
	deleteNodesEnforcesMinSize bool
	// targetSizeCached controls the behavior of NodeGroup.TargetSize(), so that different behaviors can be tested:
	// - [default] If false, TargetSize() returns the current target size of the NodeGroup.
	// - If true, TargetSize() returns a cached target size, like cloud provider implementations that cache the target sizes of their node groups do. The
	//   cached target size is dropped when CloudProvider.Refresh() is called and when an operation changing the NodeGroup is requested, but not when the
	//   operation takes effect: a target size cached while the operation is in progress stays stale until the next CloudProvider.Refresh().
	targetSizeCached bool
	// cachedTargetSizes maps NodeGroup id -> cached target size, see targetSizeCached.
	cachedTargetSizes map[string]int

	// k8s is thread-safe, can be safely accessed without the CloudProvider mutex.
	k8s *fakek8s.Kubernetes
}

// CloudProviderOption defines a function to configure the CloudProvider.
type CloudProviderOption func(*CloudProvider)

// NewCloudProvider creates a new instance of the fake CloudProvider.
func NewCloudProvider(k8s *fakek8s.Kubernetes) *CloudProvider {
	return &CloudProvider{
		groups:            make(map[string]cloudprovider.NodeGroup),
		nodeToGroup:       make(map[string]string),
		cachedTargetSizes: make(map[string]int),
		minLimits: map[string]int64{
			cloudprovider.ResourceNameCores:  0,
			cloudprovider.ResourceNameMemory: 0,
		},
		maxLimits: map[string]int64{
			// Set to a effectively infinite number for tests.
			// TODO: The fake cloud provider shouldn't have its own limits configuration for CPU and memory, it should honor AutoscalingOptions.MaxCoresTotal/MaxMemoryTotal.
			cloudprovider.ResourceNameCores:  1000000,
			cloudprovider.ResourceNameMemory: 1000000 * units.GiB,
		},
		k8s: k8s,
	}
}

// NodeGroups returns all node groups configured in the fake CloudProvider.
func (c *CloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	c.Lock()
	defer c.Unlock()
	var res []cloudprovider.NodeGroup
	for _, g := range c.groups {
		res = append(res, g)
	}
	return res
}

// NodeGroupForNode returns the node group that a given node belongs to.
// The method behaves differently based on the CloudProvider.nodeGroupForNodeWorksForDeletedNodes field,
// so that different behaviors can be tested (see the comment on the field for more details).
func (c *CloudProvider) NodeGroupForNode(ctx context.Context, node *apiv1.Node) (cloudprovider.NodeGroup, error) {
	c.Lock()
	defer c.Unlock()

	if c.nodeGroupForNodeWorksForDeletedNodes {
		groupId, err := groupIdFromNodeProviderId(node.Spec.ProviderID)
		if err != nil {
			return nil, err
		}
		return c.groups[groupId], nil
	}

	_, groupId, ok := c.trackedNode(node)
	if !ok {
		return nil, nil
	}
	return c.groups[groupId], nil
}

// HasInstance returns true if the given node is managed by this cloud provider, until the Node is deleted via DeleteNodes().
// The method behaves differently based on the CloudProvider.nodeGroupForNodeWorksForDeletedNodes field,
// so that different behaviors can be tested (see the comment on the field for more details).
func (c *CloudProvider) HasInstance(ctx context.Context, node *apiv1.Node) (bool, error) {
	c.Lock()
	defer c.Unlock()

	if c.hasInstanceNotImplemented {
		return false, cloudprovider.ErrNotImplemented
	}

	_, _, found := c.trackedNode(node)
	return found, nil
}

// trackedNode returns the name and group ID under which the given Node is tracked in CloudProvider.nodeToGroup. CA identifies instances
// that aren't registered as Nodes by their instance ID only (their Node objects are synthetic, with the instance ID as the name), so if the
// name of the Node isn't tracked, the method falls back to the Node name and group ID encoded in its ProviderID, see providerIdForNode().
// Should be called with the CloudProvider mutex already locked.
func (c *CloudProvider) trackedNode(node *apiv1.Node) (nodeName, groupId string, ok bool) {
	if groupId, ok := c.nodeToGroup[node.Name]; ok {
		return node.Name, groupId, true
	}
	if parsedGroupId, parsedNodeName, err := parseNodeProviderId(node.Spec.ProviderID); err == nil {
		if trackedGroup, ok := c.nodeToGroup[parsedNodeName]; ok && trackedGroup == parsedGroupId {
			return parsedNodeName, trackedGroup, true
		}
	}
	return "", "", false
}

// GetResourceLimiter generates a new limiter based on our current internal maps.
func (c *CloudProvider) GetResourceLimiter(ctx context.Context) (*cloudprovider.ResourceLimiter, error) {
	c.Lock()
	defer c.Unlock()
	return cloudprovider.NewResourceLimiter(c.minLimits, c.maxLimits), nil
}

// GPULabel returns the label used to identify GPU types in this provider.
func (c *CloudProvider) GPULabel(ctx context.Context) string { return "gpu-label" }

// GetAvailableGPUTypes returns a map of all GPU types available in this provider.
func (c *CloudProvider) GetAvailableGPUTypes(ctx context.Context) map[string]struct{} { return nil }

// GetNodeGpuConfig returns the GPU configuration for a specific node.
func (c *CloudProvider) GetNodeGpuConfig(ctx context.Context, node *apiv1.Node) *cloudprovider.GpuConfig {
	return nil
}

// Cleanup performs any necessary teardown of the CloudProvider.
func (c *CloudProvider) Cleanup(ctx context.Context) error { return nil }

// Refresh updates the internal state of the CloudProvider.
func (c *CloudProvider) Refresh(ctx context.Context) error {
	c.Lock()
	defer c.Unlock()
	clear(c.cachedTargetSizes)
	return nil
}

// Name returns the name of the cloud provider.
func (c *CloudProvider) Name() string { return "Provider" }

// Pricing returns the pricing model associated with the provider.
func (c *CloudProvider) Pricing(ctx context.Context) (cloudprovider.PricingModel, errors.AutoscalerError) {
	return nil, cloudprovider.ErrNotImplemented
}

// GetAvailableMachineTypes returns the machine types supported by the provider.
func (c *CloudProvider) GetAvailableMachineTypes(ctx context.Context) ([]string, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// NewNodeGroup creates a new node group based on the provided specifications.
func (c *CloudProvider) NewNodeGroup(ctx context.Context, machineType string, labels map[string]string, systemLabels map[string]string,
	taints []apiv1.Taint, extraResources map[string]resource.Quantity) (cloudprovider.NodeGroup, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// NodeGroupOption is a function that configures a NodeGroup during creation.
type NodeGroupOption func(*NodeGroup)

// WithNode adds a single initial node to the group and
// automatically sets the group's template based on that node.
func WithNode(templateNode *apiv1.Node) NodeGroupOption {
	return func(n *NodeGroup) {
		n.setTemplateFromNodeAndPods(templateNode)
		addedNode := n.addNodeFromTemplate(templateNode.Name)
		if n.provider.k8s != nil {
			n.provider.k8s.AddNode(addedNode)
		}
	}
}

// WithNodes configures the provided Node as the template for the NodeGroup, and adds nodeCount copies of the template to the NodeGroup.
func WithNodes(templateNode *apiv1.Node, nodeCount int) NodeGroupOption {
	return func(n *NodeGroup) {
		n.setTemplateFromNodeAndPods(templateNode)
		for i := range nodeCount {
			addedNode := n.addNodeFromTemplate(fmt.Sprintf("%s-node-%d", n.id, i))
			if n.provider.k8s != nil {
				n.provider.k8s.AddNode(addedNode)
			}
		}
	}
}

// WithNGSize sets the minimum and maximum size of the node group.
func WithNGSize(min, max int) NodeGroupOption {
	return func(n *NodeGroup) {
		n.minSize = min
		n.maxSize = max

	}
}

// WithTemplate sets the node template for the node group.
func WithTemplate(template *framework.NodeInfo) NodeGroupOption {
	return func(n *NodeGroup) {
		n.template = template
	}
}

// WithNodeGarbageCollectionDelay can be used to simulate Node objects hanging around in the K8s API for some time after their VMs are deleted.
func WithNodeGarbageCollectionDelay(delay time.Duration) NodeGroupOption {
	return func(n *NodeGroup) {
		n.nodeGarbageCollectionDelay = delay
	}
}

// WithNodeRegistrationDelay can be used to simulate Node objects taking some time to appear in the K8s API after their VMs are created.
func WithNodeRegistrationDelay(delay time.Duration) NodeGroupOption {
	return func(n *NodeGroup) {
		n.nodeRegistrationDelay = delay
	}
}

// WithNodeReadinessDelay can be used to simulate Node objects taking some time to transition to Ready after they appear in the K8s API. If not used, the Nodes
// will appear as Ready immediately after registration.
func WithNodeReadinessDelay(delay time.Duration) NodeGroupOption {
	return func(n *NodeGroup) {
		n.nodeReadinessDelay = delay
	}
}

// WithOptions sets the NodeGroupAutoscalingOptions for the node group.
func WithOptions(opts *config.NodeGroupAutoscalingOptions) NodeGroupOption {
	return func(n *NodeGroup) {
		n.opts = opts
	}
}

// WithDeleteNodesDelay can be used to simulate the cloud provider taking some time to delete nodes: DeleteNodes and ForceDeleteNodes block for
// the delay before taking effect, like cloud provider implementations that wait for the deletion to complete do.
func WithDeleteNodesDelay(delay time.Duration) NodeGroupOption {
	return func(n *NodeGroup) {
		n.deleteNodesDelay = delay
	}
}

// WithIncreaseSizeDelay can be used to simulate the cloud provider taking some time to increase the size of the node group: IncreaseSize blocks
// for the delay before taking effect.
func WithIncreaseSizeDelay(delay time.Duration) NodeGroupOption {
	return func(n *NodeGroup) {
		n.increaseSizeDelay = delay
	}
}

// WithFailedInstances adds count instances that the cloud provider failed to create (e.g. because of a stockout) to the node group. Like in
// real cloud providers, the failed instances count towards the target size of the node group, are reported with a create error and never
// register as Nodes; they stay in the node group until deleted via DeleteNodes.
func WithFailedInstances(count int) NodeGroupOption {
	return func(n *NodeGroup) {
		n.addFailedInstances(count)
	}
}

// WithIncreaseSizeFailedInstances can be used to simulate the cloud provider failing to create some of the instances that IncreaseSize asks
// for: the first count instances requested via IncreaseSize are added to the node group as failed instances (see WithFailedInstances) instead
// of nodes.
func WithIncreaseSizeFailedInstances(count int) NodeGroupOption {
	return func(n *NodeGroup) {
		n.increaseSizeFailedInstances = count
	}
}

// AddNodeGroup is a helper for tests to add a group with its template.
func (c *CloudProvider) AddNodeGroup(id string, opts ...NodeGroupOption) *NodeGroup {
	c.Lock()
	defer c.Unlock()

	group := &NodeGroup{
		id:         id,
		minSize:    defaultMinSize,
		maxSize:    defaultMaxSize,
		targetSize: 0,
		instances:  make(map[string]cloudprovider.InstanceStatus),
		provider:   c,
	}

	for _, opt := range opts {
		opt(group)
	}
	c.groups[id] = group

	return group
}

// GetNodeGroup is a helper for tests to get a node group.
func (c *CloudProvider) GetNodeGroup(id string) cloudprovider.NodeGroup {
	c.Lock()
	defer c.Unlock()
	return c.groups[id]
}

// AddNode connects a node name to a group ID.
func (c *CloudProvider) AddNode(groupId string, node *apiv1.Node) {
	c.Lock()
	defer c.Unlock()
	c.nodeToGroup[node.Name] = groupId
}

// SetResourceLimit allows the test to reach in and change the limits.
func (c *CloudProvider) SetResourceLimit(resource string, min, max int64) {
	c.Lock()
	defer c.Unlock()
	c.minLimits[resource] = min
	c.maxLimits[resource] = max
}

// ConfigureNodeGroupForNodeBehavior configures the behavior of CloudProvider.NodeGroupForNode(). See the comment on CloudProvider.nodeGroupForNodeWorksForDeletedNodes for more details.
func (c *CloudProvider) ConfigureNodeGroupForNodeBehavior(worksForDeletedNodes bool) {
	c.Lock()
	defer c.Unlock()
	c.nodeGroupForNodeWorksForDeletedNodes = worksForDeletedNodes
}

// ConfigureHasInstanceBehavior configures the behavior of CloudProvider.HasInstance(). See the comment on CloudProvider.hasInstanceNotImplemented for more details.
func (c *CloudProvider) ConfigureHasInstanceBehavior(notImplemented bool) {
	c.Lock()
	defer c.Unlock()
	// The field is negated so that the default behavior with the field being false is "HasInstance() is implemented". The argument to this method is also negated so that
	// they match 1-1 and the comment on the field works for this method as well.
	c.hasInstanceNotImplemented = notImplemented
}

// ConfigureDeleteNodesBehavior configures the behavior of NodeGroup.DeleteNodes(). See the comment on CloudProvider.deleteNodesEnforcesMinSize for more details.
func (c *CloudProvider) ConfigureDeleteNodesBehavior(enforcesMinSize bool) {
	c.Lock()
	defer c.Unlock()
	c.deleteNodesEnforcesMinSize = enforcesMinSize
}

// ConfigureTargetSizeBehavior configures the behavior of NodeGroup.TargetSize(). See the comment on CloudProvider.targetSizeCached for more details.
func (c *CloudProvider) ConfigureTargetSizeBehavior(cached bool) {
	c.Lock()
	defer c.Unlock()
	c.targetSizeCached = cached
}

// cachedTargetSize returns the target size that NodeGroup.TargetSize() should return for the NodeGroup with the given id and current target size.
func (c *CloudProvider) cachedTargetSize(id string, currentTargetSize int) int {
	c.Lock()
	defer c.Unlock()
	return c.cachedTargetSizeLocked(id, currentTargetSize)
}

// cachedTargetSizeLocked is like cachedTargetSize, but expects the CloudProvider mutex to be already locked.
func (c *CloudProvider) cachedTargetSizeLocked(id string, currentTargetSize int) int {
	if !c.targetSizeCached {
		return currentTargetSize
	}
	if _, found := c.cachedTargetSizes[id]; !found {
		c.cachedTargetSizes[id] = currentTargetSize
	}
	return c.cachedTargetSizes[id]
}

// dropCachedTargetSize drops the cached target size of the NodeGroup with the given id, if any.
func (c *CloudProvider) dropCachedTargetSize(id string) {
	c.Lock()
	defer c.Unlock()
	delete(c.cachedTargetSizes, id)
}

// NodeGroup is a fake implementation of the cloudprovider.NodeGroup interface for testing.
type NodeGroup struct {
	sync.RWMutex
	id         string
	minSize    int
	maxSize    int
	targetSize int
	template   *framework.NodeInfo
	// instances maps instanceID -> status.
	instances map[string]cloudprovider.InstanceStatus
	provider  *CloudProvider

	// nodeGarbageCollectionDelay can be used to simulate Node objects hanging around in the K8s API for some time after their VMs are deleted.
	nodeGarbageCollectionDelay time.Duration
	// nodeRegistrationDelay can be used to simulate Node objects taking some time to appear in the K8s API after their VMs are created.
	nodeRegistrationDelay time.Duration
	// nodeReadinessDelay can be used to simulate Node objects taking some time to transition to Ready after they appear in the K8s API. If unset,
	// the Nodes will appear as Ready immediately after registration.
	nodeReadinessDelay time.Duration
	// deleteNodesErr, if non-nil, is returned by DeleteNodes and ForceDeleteNodes without deleting any nodes.
	deleteNodesErr error
	// deleteNodesDelay can be used to simulate the cloud provider taking some time to delete nodes. DeleteNodes and ForceDeleteNodes block for
	// the delay before taking effect.
	deleteNodesDelay time.Duration
	// increaseSizeDelay can be used to simulate the cloud provider taking some time to increase the size of the node group. IncreaseSize blocks
	// for the delay before taking effect.
	increaseSizeDelay time.Duration
	// increaseSizeFailedInstances is the number of instances that the cloud provider is yet to fail to create in IncreaseSize, see
	// WithIncreaseSizeFailedInstances.
	increaseSizeFailedInstances int
	// failedInstancesAdded is the number of failed instances ever added to the node group. It keeps their names unique.
	failedInstancesAdded int
	opts                 *config.NodeGroupAutoscalingOptions
}

// MaxSize returns the maximum size of the node group.
func (n *NodeGroup) MaxSize(ctx context.Context) int {
	return n.maxSize
}

// MinSize returns the minimum size of the node group.
func (n *NodeGroup) MinSize(ctx context.Context) int {
	return n.minSize
}

// AtomicIncreaseSize is a version of IncreaseSize that increases the size of the node group atomically.
func (n *NodeGroup) AtomicIncreaseSize(ctx context.Context, delta int) error {
	return n.IncreaseSize(ctx, delta)
}

// DeleteNodes removes specific nodes from the node group and updates the internal mapping.
// The method behaves differently based on the CloudProvider.deleteNodesEnforcesMinSize field,
// so that different behaviors can be tested (see the comment on the field for more details).
func (n *NodeGroup) DeleteNodes(ctx context.Context, nodes []*apiv1.Node) error {
	return n.deleteNodes(nodes, true)
}

// deleteNodes removes specific nodes from the node group and updates the internal mapping.
// If enforceMinSize is true and the CloudProvider is configured to enforce the min size of its NodeGroups in DeleteNodes(),
// it returns an error without deleting any nodes if deleting them would bring the target size (as returned by TargetSize()) below its min size.
func (n *NodeGroup) deleteNodes(nodes []*apiv1.Node, enforceMinSize bool) error {
	n.Lock()
	n.provider.Lock()

	if n.deleteNodesErr != nil {
		err := n.deleteNodesErr
		n.provider.Unlock()
		n.Unlock()
		return err
	}

	if enforceMinSize && n.provider.deleteNodesEnforcesMinSize {
		targetSize := n.provider.cachedTargetSizeLocked(n.id, n.targetSize)
		if targetSize-len(nodes) < n.minSize {
			err := fmt.Errorf("min size of node group %s reached, %d nodes will not be deleted (target size: %d, min size: %d)", n.id, len(nodes), targetSize, n.minSize)
			n.provider.Unlock()
			n.Unlock()
			return err
		}
	}

	delete(n.provider.cachedTargetSizes, n.id)

	if n.deleteNodesDelay > 0 {
		delay := n.deleteNodesDelay
		n.provider.Unlock()
		n.Unlock()
		simulateCloudOperationDelay(delay)
		n.Lock()
		n.provider.Lock()
	}
	defer n.Unlock()
	defer n.provider.Unlock()

	deletedCount := 0
	for _, node := range nodes {
		if nodeName, groupId, exists := n.provider.trackedNode(node); exists && groupId == n.id {
			delete(n.provider.nodeToGroup, nodeName)
			delete(n.instances, node.Spec.ProviderID)
			deletedCount++
		} else {
			fmt.Printf("Warning: node %s not found in group %s or already deleted.", node.Name, n.id)
		}
	}

	if n.targetSize >= deletedCount {
		n.targetSize -= deletedCount
	} else {
		n.targetSize = 0
	}

	// Remove the Nodes from the K8s fake if it's configured.
	if n.provider.k8s == nil {
		return nil
	}
	if n.nodeGarbageCollectionDelay == 0 {
		// No delays configured, synchronously delete the Nodes from the K8s fake.
		for _, node := range nodes {
			n.provider.k8s.DeleteNode(node.Name)
		}
	} else {
		// Node garbage collection delay is configured, handle deleting the Nodes from the K8s fake asynchronously.
		// The K8s fake is thread safe, so we don't need the provider lock to access it - should be safe to use in a goroutine.
		go simulateK8sApiNodeDeletion(n.provider.k8s, nodes, n.nodeGarbageCollectionDelay)
	}

	return nil
}

// ForceDeleteNodes deletes nodes regardless of the min size of the node group.
func (n *NodeGroup) ForceDeleteNodes(ctx context.Context, nodes []*apiv1.Node) error {
	return n.deleteNodes(nodes, false)
}

// DecreaseTargetSize reduces the target size of the node group by the specified delta, which is negative as per the cloudprovider.NodeGroup contract.
func (n *NodeGroup) DecreaseTargetSize(ctx context.Context, delta int) error {
	n.provider.dropCachedTargetSize(n.id)
	n.Lock()
	defer n.Unlock()
	n.targetSize += delta
	return nil
}

// Id returns the unique identifier of the node group.
func (n *NodeGroup) Id() string {
	return n.id
}

// Debug returns a string representation of the node group's current state.
func (n *NodeGroup) Debug(ctx context.Context) string {
	return fmt.Sprintf("NodeGroup{id: %s, targetSize: %d}", n.id, n.targetSize)
}

// Nodes returns a list of all instances currently existing in this node group.
func (n *NodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	n.provider.Lock()
	defer n.provider.Unlock()

	var instances []cloudprovider.Instance
	for id, status := range n.instances {
		instances = append(instances, cloudprovider.Instance{
			Id:     id,
			Status: &status,
		})
	}
	return instances, nil
}

// Exist returns true if the node group currently exists in the cloud provider.
func (n *NodeGroup) Exist(ctx context.Context) bool {
	return true
}

// Create creates the node group in the cloud provider (not implemented).
func (n *NodeGroup) Create(ctx context.Context) (cloudprovider.NodeGroup, error) {
	return nil, cloudprovider.ErrNotImplemented
}

// Delete deletes the node group from the cloud provider (not implemented).
func (n *NodeGroup) Delete(ctx context.Context) error {
	return cloudprovider.ErrNotImplemented
}

// Autoprovisioned returns true if the node group is autoprovisioned.
func (n *NodeGroup) Autoprovisioned(ctx context.Context) bool {
	return false
}

// GetOptions returns autoscaling options specific to this node group.
func (n *NodeGroup) GetOptions(ctx context.Context, defaults config.NodeGroupAutoscalingOptions) (*config.NodeGroupAutoscalingOptions, error) {
	n.RLock()
	defer n.RUnlock()
	return n.opts, nil
}

// SetOptions sets autoscaling options for this node group.
func (n *NodeGroup) SetOptions(opts *config.NodeGroupAutoscalingOptions) {
	n.Lock()
	defer n.Unlock()
	n.opts = opts
}

// SetTargetSize sets target size for group.
func (n *NodeGroup) SetTargetSize(size int) {
	n.Lock()
	defer n.Unlock()
	n.targetSize = size
}

// SetDeleteNodesError sets the error that DeleteNodes and ForceDeleteNodes return for this node group.
// Passing nil clears the error.
func (n *NodeGroup) SetDeleteNodesError(err error) {
	n.Lock()
	defer n.Unlock()
	n.deleteNodesErr = err
}

// TargetSize returns the target size of the node group.
// The method behaves differently based on the CloudProvider.targetSizeCached field,
// so that different behaviors can be tested (see the comment on the field for more details).
func (n *NodeGroup) TargetSize(ctx context.Context) (int, error) {
	n.Lock()
	defer n.Unlock()
	return n.provider.cachedTargetSize(n.id, n.targetSize), nil
}

// IncreaseSize adds nodes to the node group and updates internal instance mapping.
func (n *NodeGroup) IncreaseSize(ctx context.Context, delta int) error {
	n.provider.dropCachedTargetSize(n.id)
	simulateCloudOperationDelay(n.increaseSizeDelay)
	n.Lock()
	defer n.Unlock()

	if n.targetSize+delta > n.maxSize {
		return fmt.Errorf("size too large")
	}
	if n.template == nil || n.template.Node() == nil {
		return fmt.Errorf("node group %s has no template to create new nodes", n.id)
	}

	n.provider.Lock()
	defer n.provider.Unlock()

	var newNodes []*apiv1.Node
	for i := 0; i < delta; i++ {
		if n.increaseSizeFailedInstances > 0 {
			n.increaseSizeFailedInstances--
			n.addFailedInstances(1)
			continue
		}
		nodeName := fmt.Sprintf("%s-node-%s", n.id, rand.String(4))
		newNode := n.addNodeFromTemplate(nodeName)
		newNodes = append(newNodes, newNode)
	}

	// Add the new Nodes to the K8s fake if it's configured.
	if n.provider.k8s == nil {
		return nil
	}
	if n.nodeRegistrationDelay == 0 && n.nodeReadinessDelay == 0 {
		// No delays configured, synchronously add the Nodes as Ready to the K8s fake.
		for _, node := range newNodes {
			testutils.IsReady(true)(node)
			n.provider.k8s.AddNode(node)
		}
	} else {
		// Node registration/readiness delays are configured, handle adding the Nodes to the K8s fake asynchronously.
		// The K8s fake is thread safe, so we don't need the provider lock to access it - should be safe to use in a goroutine.
		go simulateK8sApiNodeRegistration(n.provider.k8s, newNodes, n.nodeRegistrationDelay, n.nodeReadinessDelay)
	}

	return nil
}

// TemplateNodeInfo returns the template node information for this node group.
func (n *NodeGroup) TemplateNodeInfo(ctx context.Context) (*framework.NodeInfo, error) {
	n.Lock()
	defer n.Unlock()
	if n.template == nil {
		return nil, cloudprovider.ErrNotImplemented
	}
	return n.template, nil
}

// GetTargetSize returns the current target size as a raw integer (helper method).
func (n *NodeGroup) GetTargetSize() int {
	n.Lock()
	defer n.Unlock()
	return n.targetSize
}

// simulateCloudOperationDelay blocks for the delay configured for a cloud provider operation, if any. It should be called without holding the
// NodeGroup mutex, so that only the caller of the delayed operation is blocked. (Under testing/synctest the sleep uses the bubble's fake clock,
// which only advances while every goroutine in the bubble is durably blocked, and waiting for a mutex doesn't count as durably blocked.)
func simulateCloudOperationDelay(delay time.Duration) {
	if delay > 0 {
		time.Sleep(delay)
	}
}

// setTemplateFromNodeAndPods configures the result of TemplateNodeInfo() based on a copy of the provided Node and the provided Pods.
// Should be called with the NodeGroup mutex already locked, or during NodeGroup object initialization without the lock.
func (n *NodeGroup) setTemplateFromNodeAndPods(node *apiv1.Node, pods ...*apiv1.Pod) {
	templateNode := cloneNodeForNodeGroup(node, n.id, fmt.Sprintf("%s-template", n.id))
	n.template = framework.NewTestNodeInfo(templateNode, pods...)
}

// addNode adds a deep-copy of the provided Node to this NodeGroup and its CloudProvider. The added Node is returned from the method.
// Should be called with the NodeGroup mutex already locked, or during NodeGroup object initialization without the lock.
func (n *NodeGroup) addNodeFromTemplate(nodeName string) *apiv1.Node {
	node := cloneNodeForNodeGroup(n.template.Node(), n.id, nodeName)
	n.instances[node.Spec.ProviderID] = cloudprovider.InstanceStatus{State: cloudprovider.InstanceRunning}
	n.provider.nodeToGroup[node.Name] = n.id
	n.targetSize += 1
	return node
}

// addFailedInstances adds count instances that the cloud provider failed to create to the node group, see WithFailedInstances.
// Should be called during NodeGroup object initialization without the locks, or with the NodeGroup and CloudProvider mutexes already locked.
func (n *NodeGroup) addFailedInstances(count int) {
	for range count {
		nodeName := fmt.Sprintf("%s-failed-%d", n.id, n.failedInstancesAdded)
		n.failedInstancesAdded++
		n.instances[providerIdForNode(n.id, nodeName)] = cloudprovider.InstanceStatus{
			State: cloudprovider.InstanceCreating,
			ErrorInfo: &cloudprovider.InstanceErrorInfo{
				ErrorClass:   cloudprovider.OutOfResourcesErrorClass,
				ErrorCode:    "STOCKOUT",
				ErrorMessage: "the cloud provider failed to create the instance",
			},
		}
		n.provider.nodeToGroup[nodeName] = n.id
		n.targetSize += 1
	}
}

// cloneNodeForNodeGroup returns a deep-copy of the provided templateNode, to be tracked by the fake CloudProvider/NodeGroup.
// Any Node used with the fake CloudProvider should go through this function.
func cloneNodeForNodeGroup(templateNode *apiv1.Node, ngName, nodeName string) *apiv1.Node {
	node := templateNode.DeepCopy()
	node.Name = nodeName
	node.Spec.ProviderID = providerIdForNode(ngName, nodeName)
	return node
}

// providerIdForNode returns the Spec.ProviderID (and the instance ID) of the given Node of the given NodeGroup.
func providerIdForNode(ngName, nodeName string) string {
	return fmt.Sprintf("fake-provider/%s/%s", ngName, nodeName)
}

// groupIdFromNodeProviderId parses the Spec.ProviderID set by cloneNodeForNodeGroup() and extracts the NodeGroup id from it.
func groupIdFromNodeProviderId(nodeProviderId string) (string, error) {
	groupId, _, err := parseNodeProviderId(nodeProviderId)
	return groupId, err
}

// parseNodeProviderId parses the Spec.ProviderID set by cloneNodeForNodeGroup() and extracts the NodeGroup id and the Node name from it.
func parseNodeProviderId(nodeProviderId string) (groupId string, nodeName string, err error) {
	parts := strings.Split(nodeProviderId, "/")
	if len(parts) != 3 {
		return "", "", fmt.Errorf("parseNodeProviderId(): nodeProviderId should be in the format <provider_name>/<ng_id>/<node_name>, got %s", nodeProviderId)
	}
	return parts[1], parts[2], nil
}

func simulateK8sApiNodeDeletion(k8s *fakek8s.Kubernetes, nodes []*apiv1.Node, garbageCollectionDelay time.Duration) {
	if garbageCollectionDelay > 0 {
		// If configured, simulate a delay between the VM deletion call and the Nodes disappearing.
		time.Sleep(garbageCollectionDelay)
	}

	for _, node := range nodes {
		k8s.DeleteNode(node.Name)
	}
}

func simulateK8sApiNodeRegistration(k8s *fakek8s.Kubernetes, nodes []*apiv1.Node, registrationDelay, readinessDelay time.Duration) {
	if registrationDelay > 0 {
		// If configured, simulate a delay between the VM creation call and the Node registering in the K8s API.
		time.Sleep(registrationDelay)
	}

	// If no readinessDelay is configured, the Nodes just start as Ready. Otherwise, they start as not-Ready, and are updated to Ready after readinessDelay.
	nodesInitiallyReady := readinessDelay == 0
	for _, node := range nodes {
		testutils.IsReady(nodesInitiallyReady)(node)
		k8s.AddNode(node)
	}

	if readinessDelay == 0 {
		return
	}
	// If configured, simulate a delay between the Node registering in the K8s API and the Node becoming Ready.
	time.Sleep(readinessDelay)
	for _, node := range nodes {
		// We injected the Node object to the API earlier, so something could be reading it asynchronously - we need to deep copy before modifying the readiness.
		nodeCopy := node.DeepCopy()
		testutils.IsReady(true)(nodeCopy)
		k8s.UpdateNode(nodeCopy)
	}
}
