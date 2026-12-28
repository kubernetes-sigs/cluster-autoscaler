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

package inmemory

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	fakecloudprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/test/integration"
	synctestutils "sigs.k8s.io/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	// minSize is the min size of the node group in the node group min size tests.
	minSize              = 2
	maxNodeProvisionTime = 10 * time.Second
)

// extraInstances are instances that count towards the target size of their node group, but aren't and
// won't become nodes. The autoscaler deletes them, which decreases the target size of the node group.
type extraInstances struct {
	name string
	// setUp adds the node group "ng" with healthyNodes ready nodes, each running a pod that keeps it from
	// being unneeded, and count extra instances. It returns the node group and the pods, in node order.
	setUp func(fakes *integration.FakeSet, healthyNodes, count int, opts ...fakecloudprovider.NodeGroupOption) (*fakecloudprovider.NodeGroup, []*apiv1.Pod)
	// deletedAfter is how long after the autoscaler first observes the instances it deletes them.
	deletedAfter time.Duration
}

var (
	// unregisteredInstances are instances whose nodes aren't registered in the cluster.
	unregisteredInstances = extraInstances{
		name: "unregistered instances",
		setUp: func(fakes *integration.FakeSet, healthyNodes, count int, opts ...fakecloudprovider.NodeGroupOption) (*fakecloudprovider.NodeGroup, []*apiv1.Pod) {
			ng, pins := addNodeGroupWithPinnedNodes(fakes, "ng", healthyNodes+count, minSize, opts...)
			// count nodes disappear from the cluster while their instances stay in the cloud provider.
			for _, pin := range pins[healthyNodes:] {
				fakes.K8s.DeletePod(pin.Namespace, pin.Name)
				fakes.K8s.DeleteNode(pin.Spec.NodeName)
			}
			return ng, pins[:healthyNodes]
		},
		// Instances are deleted once they've been unregistered for longer than maxNodeProvisionTime.
		deletedAfter: maxNodeProvisionTime,
	}
	// failedInstances are instances that the cloud provider failed to create.
	failedInstances = extraInstances{
		name: "instances with create errors",
		setUp: func(fakes *integration.FakeSet, healthyNodes, count int, opts ...fakecloudprovider.NodeGroupOption) (*fakecloudprovider.NodeGroup, []*apiv1.Pod) {
			opts = append(opts, fakecloudprovider.WithFailedInstances(count))
			return addNodeGroupWithPinnedNodes(fakes, "ng", healthyNodes, minSize, opts...)
		},
		// Instances with create errors are deleted as soon as they're observed.
		deletedAfter: 0,
	}
)

// TestScaleDown_RespectsMinSizeWhenDeletingExtraInstances verifies that a node group isn't scaled down
// below its min size when its nodes become unneeded in the iteration in which the autoscaler deletes
// unregistered instances, or instances with create errors, of the node group: the instances that are
// being deleted must not be taken for nodes that keep the node group above its min size. Nodes above
// the min size are scaled down, and so are the nodes of other node groups.
func TestScaleDown_RespectsMinSizeWhenDeletingExtraInstances(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testScaleDownRespectsMinSizeWhenDeletingExtraInstances(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testScaleDownRespectsMinSizeWhenDeletingExtraInstances(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	for _, extra := range []extraInstances{unregisteredInstances, failedInstances} {
		// surplusNodes is the number of healthy nodes above the min size of the node group.
		for _, surplusNodes := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s, %d surplus nodes", extra.name, surplusNodes), func(t *testing.T) {
				options := integration.NewTestConfig().WithOverrides(
					deletionMode,
					integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
					// Nodes can be scaled down in the iteration in which they become unneeded.
					integration.WithScaleDownUnneededTime(0),
				).ResolveOptions()
				infra := integration.SetupInfrastructure(t)
				fakes := infra.Fakes
				fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)

				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := test.GetTestContextWithCancel(t)
					defer synctestutils.TearDown(cancel)

					autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
					require.NoError(t, err)

					ng, pins := extra.setUp(fakes, minSize+surplusNodes, 2)
					healthyNodes := pinnedNodeNames(pins)
					// An unrelated node group, whose unneeded node is scaled down in the meantime.
					otherNg, otherPins := addNodeGroupWithPinnedNodes(fakes, "other-ng", 1, 0)

					if extra.deletedAfter > 0 {
						// The autoscaler observes the extra instances.
						synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					}
					// All the nodes become empty, and thus unneeded.
					unpin(fakes, pins)
					unpin(fakes, otherPins)

					// The autoscaler deletes the extra instances, and scales down unneeded nodes in the same
					// iteration.
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, extra.deletedAfter+time.Second)
					assertNodeGroupSize(ctx, t, otherNg, 0, 0, "the unneeded node of the unrelated node group should be scaled down")

					// The node group is left with min size nodes, all of them from the original healthy nodes: a
					// node group scaled down below its min size would have been scaled back up with new nodes.
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the extra instances and the surplus nodes should be deleted")
					assertSomeOfNodes(t, fakes, healthyNodes, minSize, "only the surplus nodes should be scaled down")

					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
					assertSomeOfNodes(t, fakes, healthyNodes, minSize, "the node group should stay at its min size")
				})
			})
		}
	}
}

// TestScaleDown_RespectsMinSizeWhileNodeDeletionInFlight verifies that a node group isn't scaled down
// below its min size when the autoscaler deletes an unregistered instance of the node group while the
// scale-down of one of its nodes is in flight: neither the node that is being scaled down nor the
// unregistered instance may be taken for a node that keeps the node group above its min size.
func TestScaleDown_RespectsMinSizeWhileNodeDeletionInFlight(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testScaleDownRespectsMinSizeWhileNodeDeletionInFlight(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testScaleDownRespectsMinSizeWhileNodeDeletionInFlight(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	const (
		unneededTime = time.Second
		// nodeDeletionTime is how long the scale-down of a node stays in flight.
		nodeDeletionTime = time.Minute
	)
	options := integration.NewTestConfig().WithOverrides(
		deletionMode,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		integration.WithScaleDownUnneededTime(unneededTime),
		func(options *config.AutoscalingOptions) {
			options.NodeDeletionBatcherInterval = nodeDeletionTime
		},
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group has one node above its min size and one unregistered instance.
		ng, pins := unregisteredInstances.setUp(fakes, minSize+1, 1)
		nodes := pinnedNodeNames(pins)
		nodesToKeep := nodes[:minSize]

		// The surplus node becomes unneeded. Its scale-down starts, and stays in flight for
		// nodeDeletionTime.
		unpin(fakes, pins[minSize:])
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, unneededTime+time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+2, minSize+2, "the scale-down of the surplus node should be in flight")
		assertNodesBeingDeleted(t, fakes, nodes, 1, "the surplus node should be scaled down")
		assertNodesIntact(t, fakes, nodesToKeep, "only the surplus node should be scaled down")

		// Another node becomes unneeded. By the time it has been unneeded for unneededTime, the autoscaler
		// deletes the unregistered instance. The node must not be scaled down: with the surplus node and
		// the unregistered instance gone, the node group is at its min size.
		unpin(fakes, pins[:1])
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+1, minSize+1, "the unregistered instance should be deleted")
		assertNodesBeingDeleted(t, fakes, nodes, 1, "no other node should be scaled down")
		assertNodesIntact(t, fakes, nodesToKeep, "no other node should be scaled down")

		// The scale-down of the surplus node completes.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, nodeDeletionTime)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the surplus node should be deleted")
		assertOnlyNodes(t, fakes, nodesToKeep, "only the surplus node should be scaled down")

		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
		assertOnlyNodes(t, fakes, nodesToKeep, "the node group should stay at its min size")
	})
}

// TestScaleDown_NodeDeletionInFlightFailsWhenNodeGroupReachesMinSize verifies that a node whose
// scale-down is in flight isn't deleted if its node group reaches its min size in the meantime, because
// the autoscaler deletes an unregistered instance of the node group: the cloud provider refuses to
// delete a node of a node group that is at its min size.
func TestScaleDown_NodeDeletionInFlightFailsWhenNodeGroupReachesMinSize(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testScaleDownNodeDeletionInFlightFailsWhenNodeGroupReachesMinSize(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testScaleDownNodeDeletionInFlightFailsWhenNodeGroupReachesMinSize(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	const (
		unneededTime = time.Second
		// nodeDeletionTime is how long the scale-down of a node stays in flight.
		nodeDeletionTime = time.Minute
	)
	options := integration.NewTestConfig().WithOverrides(
		deletionMode,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		integration.WithScaleDownUnneededTime(unneededTime),
		func(options *config.AutoscalingOptions) {
			options.NodeDeletionBatcherInterval = nodeDeletionTime
		},
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)
	// The cloud provider refuses to delete nodes of a node group that is at its min size.
	fakes.CloudProvider.ConfigureDeleteNodesBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group has min size nodes and one unregistered instance, which counts towards its
		// target size.
		ng, pins := unregisteredInstances.setUp(fakes, minSize, 1)
		nodes := pinnedNodeNames(pins)

		// A node becomes unneeded. Its scale-down starts, because the target size of the node group is
		// above its min size, and stays in flight for nodeDeletionTime.
		unpin(fakes, pins[:1])
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, unneededTime+time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+1, minSize+1, "the scale-down of the unneeded node should be in flight")
		assertNodesBeingDeleted(t, fakes, nodes, 1, "the unneeded node should be scaled down")

		// The autoscaler deletes the unregistered instance, which leaves the node group at its min size.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the unregistered instance should be deleted")

		// The cloud provider refuses to delete the node: its scale-down fails.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, nodeDeletionTime)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node shouldn't be deleted")
		assertOnlyNodes(t, fakes, nodes, "the node shouldn't be deleted")

		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
		assertOnlyNodes(t, fakes, nodes, "the node group should stay at its min size")
	})
}

// forEachDeletionMode runs test with the unregistered instances and the instances with create errors deleted
// synchronously, in the main loop of the autoscaler, and with them deleted asynchronously. The test passes
// deletionMode on to the options of its autoscaler.
func forEachDeletionMode(t *testing.T, test func(t *testing.T, deletionMode integration.AutoscalingOptionOverride)) {
	t.Run("synchronous deletion", func(t *testing.T) {
		test(t, integration.WithAsyncNodesCleanup(false))
	})
	t.Run("asynchronous deletion", func(t *testing.T) {
		test(t, integration.WithAsyncNodesCleanup(true))
	})
}

// forEachNodeGroupForNodeBehavior runs test with both supported behaviors of CloudProvider.NodeGroupForNode()
// for nodes that the cloud provider has deleted: returning their node group, and returning nil. The
// behaviors differ for the instance of a deleted node as well: the autoscaler takes it for an unregistered
// instance, and asks for its node group, for as long as its instance cache lists it. The test passes
// worksForDeletedNodes on to its fake cloud provider.
func forEachNodeGroupForNodeBehavior(t *testing.T, test func(t *testing.T, worksForDeletedNodes bool)) {
	t.Run("NodeGroupForNode works for deleted nodes", func(t *testing.T) {
		test(t, true)
	})
	t.Run("NodeGroupForNode returns nil for deleted nodes", func(t *testing.T) {
		test(t, false)
	})
}

// addNodeGroupWithPinnedNodes adds a node group with nodeCount ready nodes, each running a pod that keeps
// it from being unneeded, and returns the node group and the pinning pods, in node order.
func addNodeGroupWithPinnedNodes(fakes *integration.FakeSet, id string, nodeCount, minSize int, opts ...fakecloudprovider.NodeGroupOption) (*fakecloudprovider.NodeGroup, []*apiv1.Pod) {
	template := test.BuildTestNode(id+"-node", 1000, 1000, test.IsReady(true))
	opts = append([]fakecloudprovider.NodeGroupOption{fakecloudprovider.WithNodes(template, nodeCount), fakecloudprovider.WithNGSize(minSize, 10)}, opts...)
	ng := fakes.CloudProvider.AddNodeGroup(id, opts...)
	var pins []*apiv1.Pod
	for i := range nodeCount {
		pin := test.BuildScheduledTestPod(fmt.Sprintf("%s-pin-%d", id, i), 600, 100, fmt.Sprintf("%s-node-%d", id, i))
		fakes.K8s.AddPod(pin)
		pins = append(pins, pin)
	}
	return ng, pins
}

// unpin deletes the given pinning pods, making their nodes empty and thus unneeded.
func unpin(fakes *integration.FakeSet, pins []*apiv1.Pod) {
	for _, pin := range pins {
		fakes.K8s.DeletePod(pin.Namespace, pin.Name)
	}
}

// pinnedNodeNames returns the names of the nodes the given pods are pinning.
func pinnedNodeNames(pins []*apiv1.Pod) []string {
	var names []string
	for _, pin := range pins {
		names = append(names, pin.Spec.NodeName)
	}
	return names
}

// assertNodeGroupSize asserts the target size and the number of instances of the node group.
func assertNodeGroupSize(ctx context.Context, t *testing.T, ng *fakecloudprovider.NodeGroup, wantTargetSize, wantInstances int, msg string) {
	t.Helper()
	nodes, err := ng.Nodes(ctx)
	require.NoError(t, err)
	assert.Equal(t, wantTargetSize, ng.GetTargetSize(), "%s: target size", msg)
	assert.Equal(t, wantInstances, len(nodes), "%s: instances", msg)
}

// assertOnlyNodes asserts that exactly the given nodes exist and none of them is being deleted by the
// autoscaler.
func assertOnlyNodes(t *testing.T, fakes *integration.FakeSet, want []string, msg string) {
	t.Helper()
	existing, beingDeleted := nodesByDeletionState(fakes)
	want = slices.Sorted(slices.Values(want))
	assert.Equal(t, want, existing, "%s: nodes", msg)
	assert.Empty(t, beingDeleted, "%s: nodes being deleted", msg)
}

// assertSomeOfNodes asserts that wantCount of the given nodes, and no other nodes, exist, and that none of
// them is being deleted by the autoscaler.
func assertSomeOfNodes(t *testing.T, fakes *integration.FakeSet, candidates []string, wantCount int, msg string) {
	t.Helper()
	existing, beingDeleted := nodesByDeletionState(fakes)
	assert.Subset(t, candidates, existing, "%s: nodes", msg)
	assert.Len(t, existing, wantCount, "%s: nodes", msg)
	assert.Empty(t, beingDeleted, "%s: nodes being deleted", msg)
}

// assertNodesIntact asserts that the given nodes exist and aren't being deleted by the autoscaler.
func assertNodesIntact(t *testing.T, fakes *integration.FakeSet, want []string, msg string) {
	t.Helper()
	existing, beingDeleted := nodesByDeletionState(fakes)
	for _, name := range want {
		assert.Contains(t, existing, name, "%s: node %s should exist", msg, name)
		assert.NotContains(t, beingDeleted, name, "%s: node %s shouldn't be deleted", msg, name)
	}
}

// assertNodesBeingDeleted asserts that all the given nodes exist and that exactly wantCount of them are
// being deleted by the autoscaler.
func assertNodesBeingDeleted(t *testing.T, fakes *integration.FakeSet, nodes []string, wantCount int, msg string) {
	t.Helper()
	existing, beingDeleted := nodesByDeletionState(fakes)
	assert.Subset(t, existing, nodes, "%s: nodes", msg)
	assert.Subset(t, nodes, beingDeleted, "%s: nodes being deleted", msg)
	assert.Len(t, beingDeleted, wantCount, "%s: nodes being deleted", msg)
}

// nodesByDeletionState returns the sorted names of all nodes, and of the nodes being deleted by the
// autoscaler (tainted with ToBeDeletedByClusterAutoscaler).
func nodesByDeletionState(fakes *integration.FakeSet) (existing, beingDeleted []string) {
	for _, node := range fakes.K8s.Nodes().Items {
		existing = append(existing, node.Name)
		if taints.HasToBeDeletedTaint(&node) {
			beingDeleted = append(beingDeleted, node.Name)
		}
	}
	slices.Sort(existing)
	slices.Sort(beingDeleted)
	return existing, beingDeleted
}
