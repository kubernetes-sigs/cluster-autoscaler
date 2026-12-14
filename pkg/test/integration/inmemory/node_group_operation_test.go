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
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	fakecloudprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/test/integration"
	synctestutils "sigs.k8s.io/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	// extraInstanceCount is the number of extra instances that the node group operation in flight deletes.
	extraInstanceCount = 2
	// operationTime is how long the cloud provider takes to delete instances of a node group, i.e. how
	// long a node group operation stays in flight.
	operationTime = 10 * time.Minute
)

// asyncDeletion makes the autoscaler delete unregistered instances and instances with create errors
// asynchronously, which is what keeps a node group operation in flight across iterations.
var asyncDeletion = integration.WithAsyncNodesCleanup(true)

// scaleDownTiming tells when the healthy nodes of the node group become removable, relative to the
// iteration that starts the node group operation.
type scaleDownTiming struct {
	name         string
	unneededTime time.Duration
}

var scaleDownTimings = []scaleDownTiming{
	// The healthy nodes become removable in the iteration that starts the operation.
	{name: "scale-down in the same iteration", unneededTime: 0},
	// The healthy nodes become removable in a later iteration, while the operation is still in flight.
	{name: "scale-down in a later iteration", unneededTime: time.Minute},
}

// TestScaleDown_BlocksNodeGroupWhileOperationInFlight verifies that scale-down skips a node group
// while the deletion of its unregistered instances, or of its instances with create errors, is in
// flight - both in the iteration that starts the deletion and in later iterations - while other node
// groups continue to scale down normally. Once the deletion completes, surplus unneeded nodes scale
// down and the node group stays at its min size.
func TestScaleDown_BlocksNodeGroupWhileOperationInFlight(t *testing.T) {
	for _, extra := range []extraInstances{unregisteredInstances, failedInstances} {
		for _, sd := range scaleDownTimings {
			// surplusNodes is the number of healthy nodes above the min size, which become removable once
			// the operation completes.
			for _, surplusNodes := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s, %s, %d surplus nodes", extra.name, sd.name, surplusNodes), func(t *testing.T) {
					testScaleDownWhileNodeGroupOperationInFlight(t, extra, sd, surplusNodes)
				})
			}
		}
	}
}

func testScaleDownWhileNodeGroupOperationInFlight(t *testing.T, extra extraInstances, sd scaleDownTiming, surplusNodes int) {
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		integration.WithScaleDownUnneededTime(sd.unneededTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	// Unregistered instances have no Node objects, CA identifies them by their instance IDs only.
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		// Let any cloud provider operations possibly started by the last iteration complete before tearing
		// down, so that a failure doesn't leave the bubble deadlocked.
		defer synctestutils.AdvanceTime(operationTime + time.Second)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		healthyNodeCount := minSize + surplusNodes
		ng, pins := extra.setUp(fakes, healthyNodeCount, extraInstanceCount, fakecloudprovider.WithDeleteNodesDelay(operationTime))
		healthyNodes := pinnedNodeNames(pins)

		// An unrelated node group whose unneeded node must still scale down while ng is blocked.
		otherNg, otherPins := addNodeGroupWithPinnedNodes(fakes, "other-ng", 1, 0)

		if extra.deletedAfter > 0 {
			// The autoscaler observes the extra instances.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		}
		// All healthy nodes in both node groups become empty, and thus unneeded, right before the operation starts.
		unpin(fakes, pins)
		unpin(fakes, otherPins)

		// The operation starts in the background and stays in flight for operationTime. Scale-down
		// must skip ng (even if it has surplus nodes above minSize), while other-ng scales down normally.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, extra.deletedAfter+time.Second)
		if sd.unneededTime > 0 {
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, sd.unneededTime+time.Second)
		}
		assertNodeGroupSize(ctx, t, otherNg, 0, 0, "unrelated node group should still scale down while ng is blocked")
		assertNodeGroupSize(ctx, t, ng, healthyNodeCount+extraInstanceCount, healthyNodeCount+extraInstanceCount, "the operation should still be in flight")
		assertOnlyNodes(t, fakes, healthyNodes, "no healthy node of ng should be deleted while the operation is in flight")

		// The operation completes.
		synctestutils.AdvanceTime(operationTime + time.Second)
		assertNodeGroupSize(ctx, t, ng, healthyNodeCount, healthyNodeCount, "the operation should have completed")
		assertOnlyNodes(t, fakes, healthyNodes, "healthy nodes should remain intact when the operation completes")

		// In subsequent iterations, ng is unblocked: any surplus nodes scale down and ng settles at minSize.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		if sd.unneededTime > 0 {
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, sd.unneededTime+time.Second)
		}
		synctestutils.AdvanceTime(operationTime + time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "surplus nodes should be removed once unblocked")
		assertSomeOfNodes(t, fakes, healthyNodes, minSize, "only surplus nodes should be removed")

		// The node group stays at its min size.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
		assertSomeOfNodes(t, fakes, healthyNodes, minSize, "the node group should stay at its min size")
	})
}

// TestScaleDown_RespectsMinSizeWhileScaleDownDeletionAndNodeGroupOperationInFlight verifies that
// when a scale-down deletion is already in flight on a node group and the deletion of an
// unregistered instance starts on the same node group, no additional healthy nodes are deleted while
// either operation is in flight, and the node group settles at its min size once both complete.
func TestScaleDown_RespectsMinSizeWhileScaleDownDeletionAndNodeGroupOperationInFlight(t *testing.T) {
	const unneededTime = time.Second
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		integration.WithScaleDownUnneededTime(unneededTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		defer synctestutils.AdvanceTime(operationTime + time.Second)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group has minSize+1 healthy nodes and 1 unregistered instance (target size = minSize+2).
		ng, healthyPins := unregisteredInstances.setUp(fakes, minSize+1, 1, fakecloudprovider.WithDeleteNodesDelay(operationTime))
		allNodes := pinnedNodeNames(healthyPins)
		nodesToKeep := allNodes[:minSize]
		unpin(fakes, healthyPins[minSize:])

		// The autoscaler observes the node group (including the unregistered instance) and removes the unneeded
		// surplus node once it's unneeded for unneededTime (before maxNodeProvisionTime elapses).
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, unneededTime+time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+2, minSize+2, "the scale-down deletion should be in flight")
		assertNodesBeingDeleted(t, fakes, allNodes, 1, "the unneeded surplus node should be deleted")
		assertNodesIntact(t, fakes, nodesToKeep, "only the unneeded surplus node should be deleted")

		// One of the remaining nodes becomes unneeded too, and the deletion of the unregistered instance starts
		// once maxNodeProvisionTime elapses. No other node may be deleted while the deletion is in flight.
		unpin(fakes, healthyPins[:1])
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+2, minSize+2, "both deletions should be in flight")
		assertNodesBeingDeleted(t, fakes, allNodes, 1, "no other node should be deleted while the operation is in flight")
		assertNodesIntact(t, fakes, nodesToKeep, "no other node should be deleted while the operation is in flight")

		// Both deletions complete.
		synctestutils.AdvanceTime(operationTime + time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "both deletions should have completed")
		assertOnlyNodes(t, fakes, nodesToKeep, "only the unneeded surplus node should be deleted")

		// The node group stays at its min size.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
		assertOnlyNodes(t, fakes, nodesToKeep, "the node group should stay at its min size")
	})
}

// TestScaleDown_SkipsNodeGroupUntilCloudProviderRefreshAfterOperation verifies that scale-down keeps
// skipping a node group until the first cloud provider refresh after the deletion of its unregistered
// instance completes. Cloud providers can cache the target sizes of their node groups between
// refreshes: if the deletion completes in the middle of an iteration, the target size that the
// autoscaler sees for the rest of the iteration still counts the deleted instance, so it can't tell
// whether the node group is above its min size.
func TestScaleDown_SkipsNodeGroupUntilCloudProviderRefreshAfterOperation(t *testing.T) {
	const (
		// deletionTime is how long the cloud provider takes to delete an instance of the node group.
		deletionTime = 30 * time.Second
		// scaleUpTime is how long the cloud provider takes to scale up the other node group.
		scaleUpTime = 30 * time.Second
	)
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		// Nodes can be scaled down in the iteration in which they become unneeded.
		integration.WithScaleDownUnneededTime(0),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	// Unregistered instances have no Node objects, CA identifies them by their instance IDs only.
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)
	// The cloud provider caches the target sizes of its node groups between refreshes, and refuses to
	// delete nodes of a node group that is at its min size.
	fakes.CloudProvider.ConfigureTargetSizeBehavior(true)
	fakes.CloudProvider.ConfigureDeleteNodesBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		defer synctestutils.AdvanceTime(deletionTime + scaleUpTime)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group has min size nodes and one unregistered instance.
		ng, pins := unregisteredInstances.setUp(fakes, minSize, 1, fakecloudprovider.WithDeleteNodesDelay(deletionTime))
		nodes := pinnedNodeNames(pins)
		// Another node group, with a node that has no room for another pod.
		otherTemplate := test.BuildTestNode("other-ng-node", 1000, 1000, test.IsReady(true))
		otherTemplate.Labels = map[string]string{"node-group": "other-ng"}
		otherNg := fakes.CloudProvider.AddNodeGroup("other-ng", fakecloudprovider.WithNodes(otherTemplate, 1), fakecloudprovider.WithNGSize(1, 10), fakecloudprovider.WithIncreaseSizeDelay(scaleUpTime))
		fakes.K8s.AddPod(test.BuildScheduledTestPod("other-ng-pod", 600, 100, "other-ng-node-0"))

		// The autoscaler starts deleting the unregistered instance once it has been unregistered for
		// maxNodeProvisionTime. The deletion completes deletionTime later.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime+time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize+1, minSize+1, "the deletion of the unregistered instance should be in flight")

		// The nodes of the node group become unneeded, and a pending pod needs a node of the other node
		// group.
		unpin(fakes, pins)
		pendingPod := test.BuildTestPod("pending-pod", 600, 100, test.MarkUnschedulable())
		pendingPod.Spec.NodeSelector = map[string]string{"node-group": "other-ng"}
		fakes.K8s.AddPod(pendingPod)

		// The next iteration starts while the deletion is in flight, so the cloud provider caches the
		// target size that still counts the unregistered instance. The iteration scales up the other node
		// group, which takes scaleUpTime: the deletion completes in the meantime. Scale-down, which runs
		// next in the same iteration, must still skip the node group: by its cached target size the node
		// group is above its min size, while it actually is at its min size.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, deletionTime-scaleUpTime/2)
		assertNodeGroupSize(ctx, t, otherNg, 2, 2, "the other node group should be scaled up")
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the deletion of the unregistered instance should have completed")
		assertNodesIntact(t, fakes, nodes, "the nodes shouldn't be scaled down in the iteration in which the deletion completes")

		// The cloud provider is refreshed in the next iteration, so the node group is no longer skipped:
		// it is at its min size.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.AdvanceTime(deletionTime + time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
		assertNodesIntact(t, fakes, nodes, "the node group should stay at its min size")
	})
}

// TestScaleDown_DoesNotDeleteNodeWhileNodeGroupOperationInProgress verifies that a node whose scale-down
// was already in flight when the deletion of an unregistered instance of its node group started isn't
// deleted until the first cloud provider refresh after the deletion completes: the target size of the
// node group, which the cloud provider checks before deleting the node, may still count the
// unregistered instance. Afterwards the node is scaled down only if the node group is above its min
// size.
func TestScaleDown_DoesNotDeleteNodeWhileNodeGroupOperationInProgress(t *testing.T) {
	const (
		unneededTime = time.Second
		// nodeDeletionTime is how long the scale-down of a node stays in flight before the autoscaler
		// asks the cloud provider to delete the node.
		nodeDeletionTime = time.Minute
	)
	for _, tc := range []struct {
		name string
		// deletionTime is how long the cloud provider takes to delete an instance of the node group.
		deletionTime time.Duration
	}{
		// The cloud provider isn't refreshed between the end of the deletion and the deletion of the node.
		{name: "deletion of the unregistered instance has completed", deletionTime: 45 * time.Second},
		{name: "deletion of the unregistered instance is in flight", deletionTime: 75 * time.Second},
	} {
		// surplusNodes is the number of healthy nodes above the min size.
		for _, surplusNodes := range []int{0, 1} {
			t.Run(fmt.Sprintf("%s, %d surplus nodes", tc.name, surplusNodes), func(t *testing.T) {
				options := integration.NewTestConfig().WithOverrides(
					asyncDeletion,
					integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
					integration.WithScaleDownUnneededTime(unneededTime),
					func(options *config.AutoscalingOptions) {
						options.NodeDeletionBatcherInterval = nodeDeletionTime
					},
				).ResolveOptions()
				infra := integration.SetupInfrastructure(t)
				fakes := infra.Fakes
				// Unregistered instances have no Node objects, CA identifies them by their instance IDs only.
				fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)
				// The cloud provider caches the target sizes of its node groups between refreshes, and refuses
				// to delete nodes of a node group that is at its min size.
				fakes.CloudProvider.ConfigureTargetSizeBehavior(true)
				fakes.CloudProvider.ConfigureDeleteNodesBehavior(true)

				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := test.GetTestContextWithCancel(t)
					defer synctestutils.TearDown(cancel)
					defer synctestutils.AdvanceTime(nodeDeletionTime + tc.deletionTime)

					autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
					require.NoError(t, err)

					// The node group has one unregistered instance, which counts towards its target size.
					healthyNodeCount := minSize + surplusNodes
					ng, pins := unregisteredInstances.setUp(fakes, healthyNodeCount, 1, fakecloudprovider.WithDeleteNodesDelay(tc.deletionTime))
					nodes := pinnedNodeNames(pins)

					// A node becomes unneeded. Its scale-down starts, because the target size of the node group
					// is above its min size, and stays in flight for nodeDeletionTime.
					unpin(fakes, pins[:1])
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, unneededTime+time.Second)
					assertNodesBeingDeleted(t, fakes, nodes, 1, "the unneeded node should be scaled down")

					// The autoscaler starts deleting the unregistered instance, which takes deletionTime.
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime)
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					assertNodeGroupSize(ctx, t, ng, healthyNodeCount+1, healthyNodeCount+1, "the deletion of the unregistered instance should be in flight")

					// The scale-down of the node gets to the point of deleting the node before the first
					// iteration that refreshes the cloud provider after the deletion of the unregistered
					// instance. The node must not be deleted: a cloud provider that goes by a target size that
					// still counts the unregistered instance would delete it even from a node group that is
					// left at its min size.
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, nodeDeletionTime)
					assertNodesIntact(t, fakes, nodes, "the node shouldn't be deleted while the node group has an operation in progress")

					// Once the deletion of the unregistered instance has completed and the cloud provider has
					// been refreshed, the node is scaled down again if the node group is above its min size.
					synctestutils.AdvanceTime(tc.deletionTime + time.Second)
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, unneededTime+time.Second)
					synctestutils.AdvanceTime(nodeDeletionTime + tc.deletionTime + time.Minute)
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
					assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should be left at its min size")
					assertOnlyNodes(t, fakes, nodes[surplusNodes:], "only a node above the min size should be scaled down")
				})
			})
		}
	}
}

// TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUpWhileRemovalInFlight is the variant of
// TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUp in which the removal of the unregistered
// instance is still in flight at the deadline of the scale-up request. The instance that is being
// removed is still listed by the cloud provider then, but the request must not time out because of it.
func TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUpWhileRemovalInFlight(t *testing.T) {
	const (
		// scanInterval is the time between two ordinary autoscaler iterations.
		scanInterval         = 10 * time.Second
		maxNodeProvisionTime = 15 * time.Minute
		// scaleUpGap is the time between the two scale-ups of the node group.
		scaleUpGap = 5 * time.Minute
		// removalTime is how long the cloud provider takes to delete the unregistered instance.
		removalTime = 2 * scaleUpGap
	)
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	// Unregistered instances have no Node objects, CA identifies them by their instance IDs only.
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		defer synctestutils.AdvanceTime(removalTime + time.Second)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// A node group with one node, which has no room for another pod.
		ng, pins := addNodeGroupWithPinnedNodes(fakes, "ng", 1, 0, fakecloudprovider.WithDeleteNodesDelay(removalTime))
		initialNode := pins[0].Spec.NodeName
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)

		// First scale-up: a pending pod gets a new instance, which never registers as a node.
		firstPod := test.BuildTestPod("first-pod", 600, 100, test.MarkUnschedulable())
		fakes.K8s.AddPod(firstPod)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the first pending pod should get a new instance")
		fakes.K8s.DeleteNode(onlyNodeOtherThan(t, fakes, initialNode))
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)

		// Second scale-up, scaleUpGap after the first one: another pending pod gets a new instance,
		// which registers as a node.
		secondPod := test.BuildTestPod("second-pod", 600, 100, test.MarkUnschedulable())
		fakes.K8s.AddPod(secondPod)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scaleUpGap)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the second pending pod should get a new instance")
		registeredNode := onlyNodeOtherThan(t, fakes, initialNode)
		fakes.K8s.DeletePod(secondPod.Namespace, secondPod.Name)
		fakes.K8s.AddPod(test.BuildScheduledTestPod(secondPod.Name, 600, 100, registeredNode))
		fakes.K8s.DeletePod(firstPod.Namespace, firstPod.Name)

		// The removal of the first instance starts in the background, and takes removalTime.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime-scaleUpGap+scanInterval)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the removal of the unregistered instance should be in flight")

		// The deadline of the scale-up request passes while the removal is in flight: nothing changes.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scaleUpGap)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the fulfilled scale-up shouldn't be reverted at its deadline")

		// The removal completes: the node group is left with its 2 registered nodes.
		synctestutils.AdvanceTime(removalTime)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the node group should be left with its 2 registered nodes")
		assertOnlyNodes(t, fakes, []string{initialNode, registeredNode}, "the registered nodes should stay")
	})
}

// TestDeleteCreatedNodesWithErrors_DoesNotRevertScaleUpWhileDeletionInFlight is the variant of
// TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUpWhileRemovalInFlight for an instance that
// the cloud provider failed to create: the deletion of the failed instance is still in flight at the
// deadline of the scale-up request that asked for it. The failed instance still counts towards the
// target size of the node group then, but the request must not time out because of it: the deletion
// takes the instance out of the target size, which must not be decreased twice.
func TestDeleteCreatedNodesWithErrors_DoesNotRevertScaleUpWhileDeletionInFlight(t *testing.T) {
	const (
		maxNodeProvisionTime = 15 * time.Minute
		// deletionTime is how long the cloud provider takes to delete the failed instance.
		deletionTime = 2 * maxNodeProvisionTime
	)
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		defer synctestutils.AdvanceTime(deletionTime + time.Second)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group is below its min size of 3, so the autoscaler scales it up by 2 nodes. The
		// cloud provider fails to create one of the 2 instances.
		ng, pins := addNodeGroupWithPinnedNodes(fakes, "ng", 1, 3, fakecloudprovider.WithIncreaseSizeFailedInstances(1), fakecloudprovider.WithDeleteNodesDelay(deletionTime))
		initialNode := pins[0].Spec.NodeName
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the node group should be scaled up to its min size")
		newNode := onlyNodeOtherThan(t, fakes, initialNode)

		// The autoscaler starts deleting the failed instance in the background.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the deletion of the failed instance should be in flight")

		// The deadline of the scale-up request passes while the deletion is in flight: nothing changes.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the scale-up shouldn't be reverted at its deadline")

		// The deletion completes: the node group is left with its 2 nodes.
		synctestutils.AdvanceTime(deletionTime)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the node group should be left with its 2 nodes")
		assertOnlyNodes(t, fakes, []string{initialNode, newNode}, "the nodes should stay")

		// The scale-up isn't reverted afterwards either: the node group, which is below its min size
		// again, is scaled up by the one node that it is missing.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the node group should be scaled up to its min size again")
	})
}

// TestFixNodeGroupSize_SkipsNodeGroupWhileOperationInFlight verifies that the target size of a node
// group isn't fixed while the deletion of its unregistered instance is in flight: the size that the
// target size would be decreased to doesn't account for the deletion. The target size is fixed once
// the deletion completes.
func TestFixNodeGroupSize_SkipsNodeGroupWhileOperationInFlight(t *testing.T) {
	options := integration.NewTestConfig().WithOverrides(
		asyncDeletion,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	// Unregistered instances have no Node objects, CA identifies them by their instance IDs only.
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(true)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)
		defer synctestutils.AdvanceTime(operationTime + time.Second)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// The node group has 2 nodes, 1 unregistered instance, and a target size of 4: the cloud provider
		// never created the 4th instance.
		ng, _ := unregisteredInstances.setUp(fakes, 2, 1, fakecloudprovider.WithDeleteNodesDelay(operationTime))
		ng.SetTargetSize(4)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// After maxNodeProvisionTime the autoscaler starts deleting the unregistered instance. The target
		// size is not fixed in the meantime.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime+time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 4, 3, "the target size shouldn't be fixed while the deletion is in flight")

		// The deletion completes.
		synctestutils.AdvanceTime(operationTime + time.Second)
		assertNodeGroupSize(ctx, t, ng, 3, 2, "the deletion of the unregistered instance should have completed")

		// The target size has been off by the instance that was never created for maxNodeProvisionTime
		// since the deletion: it is fixed.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime+time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the target size should be fixed once the deletion completes")
	})
}

// TestScaleUp_BlocksNodeGroupWhileOperationInFlight verifies that both pod-driven scale-up and
// ScaleUpToNodeGroupMinSize skip a node group while the deletion of its instances with create errors
// is in flight (including in the iteration that starts the deletion), while other node groups scale
// up normally. Once the deletion completes, the node group can scale up again.
func TestScaleUp_BlocksNodeGroupWhileOperationInFlight(t *testing.T) {
	t.Run("pod-driven scale-up", func(t *testing.T) {
		options := integration.NewTestConfig().WithOverrides(asyncDeletion).ResolveOptions()
		infra := integration.SetupInfrastructure(t)
		fakes := infra.Fakes

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := test.GetTestContextWithCancel(t)
			defer synctestutils.TearDown(cancel)
			defer synctestutils.AdvanceTime(operationTime + time.Second)

			autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
			require.NoError(t, err)

			// ng1 has a failed instance, which the autoscaler starts deleting in the first iteration.
			ng1Template := test.BuildTestNode("ng1-node", 1000, 1000, test.IsReady(true))
			ng1Template.Labels = map[string]string{"node-group": "ng1"}
			ng1 := fakes.CloudProvider.AddNodeGroup(
				"ng1",
				fakecloudprovider.WithNodes(ng1Template, 1),
				fakecloudprovider.WithNGSize(1, 10),
				fakecloudprovider.WithDeleteNodesDelay(operationTime),
				fakecloudprovider.WithFailedInstances(1),
			)
			fakes.K8s.AddPod(test.BuildScheduledTestPod("ng1-pin-0", 600, 100, "ng1-node-0"))
			ng2, _ := addNodeGroupWithPinnedNodes(fakes, "ng2", 1, 1)

			// A pending pod that only fits on a new node of ng1, and one that fits on a new node of either
			// node group.
			ng1Pod := test.BuildTestPod("pending-ng1-pod", 800, 100, test.MarkUnschedulable())
			ng1Pod.Spec.NodeSelector = map[string]string{"node-group": "ng1"}
			fakes.K8s.AddPod(ng1Pod)
			fakes.K8s.AddPod(test.BuildTestPod("pending-pod", 800, 100, test.MarkUnschedulable()))

			// First iteration: starts deleting the failed instance on ng1. ng1 must not scale up in the
			// same iteration, while ng2 scales up for the pod that fits on its nodes: the pod doesn't wait
			// for the failed instance, which still counts towards the target size of ng1.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng1, 2, 2, "ng1 should not scale up in the iteration starting deletion")
			assertNodeGroupSize(ctx, t, ng2, 2, 2, "ng2 should scale up normally")

			// Second iteration while deletion is still in flight: ng1 must still not scale up.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng1, 2, 2, "ng1 should remain blocked while deletion is in flight")

			// Deletion completes: target size drops to 1 (only the healthy node remains).
			synctestutils.AdvanceTime(operationTime + time.Second)
			assertNodeGroupSize(ctx, t, ng1, 1, 1, "failed instance deletion should have completed")

			// Next iteration: ng1 is unblocked and scales up for the pod that only fits on its nodes.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng1, 2, 2, "ng1 should scale up once the operation completes")
			assertNodeGroupSize(ctx, t, ng2, 2, 2, "ng2 shouldn't change")
		})
	})

	t.Run("scale up to node group min size", func(t *testing.T) {
		options := integration.NewTestConfig().WithOverrides(asyncDeletion).ResolveOptions()
		infra := integration.SetupInfrastructure(t)
		fakes := infra.Fakes

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := test.GetTestContextWithCancel(t)
			defer synctestutils.TearDown(cancel)
			defer synctestutils.AdvanceTime(operationTime + time.Second)

			autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
			require.NoError(t, err)

			// ng has minSize=3, 1 healthy node and 1 failed instance (targetSize=2 < minSize=3).
			ng, _ := addNodeGroupWithPinnedNodes(fakes, "ng", 1, 3, fakecloudprovider.WithDeleteNodesDelay(operationTime), fakecloudprovider.WithFailedInstances(1))

			// First iteration: starts deleting the failed instance. ScaleUpToNodeGroupMinSize must skip ng.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng, 2, 2, "ScaleUpToNodeGroupMinSize should skip ng in the iteration starting deletion")

			// Second iteration while deletion is still in flight: still skipped.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng, 2, 2, "ScaleUpToNodeGroupMinSize should skip ng while deletion is in flight")

			// Deletion completes: target size drops to 1.
			synctestutils.AdvanceTime(operationTime + time.Second)
			assertNodeGroupSize(ctx, t, ng, 1, 1, "failed instance deletion should have completed")

			// Next iteration: ng is unblocked and scales up to its min size of 3.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng, 3, 3, "ng should scale up to minSize once the operation completes")
		})
	})
}

// TestScaleUp_DoesNotWaitForFailedInstanceWhileOperationInFlight verifies that a pending pod doesn't
// wait for an instance that the cloud provider failed to create while the deletion of the instance is
// in flight. The failed instance still counts towards the target size of its node group, and the
// scale-up request that asked for it doesn't time out in the meantime, but the instance must not be
// taken for an upcoming node: the pod gets a node from another node group, also once the node group
// of the failed instance is no longer backed off.
func TestScaleUp_DoesNotWaitForFailedInstanceWhileOperationInFlight(t *testing.T) {
	const (
		// nodeGroupBackoff is how long a node group is backed off after a failed scale-up.
		nodeGroupBackoff     = 5 * time.Minute
		maxNodeProvisionTime = 15 * time.Minute
		// deletionTime is how long the cloud provider takes to delete the failed instance.
		deletionTime = time.Hour
	)
	for _, tc := range []struct {
		name string
		// podPendingAfter is how long after the deletion of the failed instance starts the pod is pending.
		podPendingAfter time.Duration
	}{
		{name: "node group is backed off", podPendingAfter: time.Minute},
		{name: "node group is no longer backed off", podPendingAfter: nodeGroupBackoff + time.Minute},
		{name: "scale-up request is past its deadline", podPendingAfter: maxNodeProvisionTime + time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := integration.NewTestConfig().WithOverrides(
				asyncDeletion,
				integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
				withNodeGroupBackoff(nodeGroupBackoff),
			).ResolveOptions()
			infra := integration.SetupInfrastructure(t)
			fakes := infra.Fakes

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := test.GetTestContextWithCancel(t)
				defer synctestutils.TearDown(cancel)
				defer synctestutils.AdvanceTime(deletionTime + time.Second)

				autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
				require.NoError(t, err)

				// ng1 is below its min size of 3, so the autoscaler scales it up by 2 nodes. The cloud
				// provider fails to create one of the 2 instances. The new node has no room for another pod.
				ng1, _ := addNodeGroupWithPinnedNodes(fakes, "ng1", 1, 3, fakecloudprovider.WithIncreaseSizeFailedInstances(1), fakecloudprovider.WithDeleteNodesDelay(deletionTime))
				ng2, _ := addNodeGroupWithPinnedNodes(fakes, "ng2", 1, 1)
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				assertNodeGroupSize(ctx, t, ng1, 3, 3, "ng1 should be scaled up to its min size")
				fakes.K8s.AddPod(test.BuildScheduledTestPod("ng1-pin-1", 600, 100, onlyNodeOtherThan(t, fakes, "ng1-node-0", "ng2-node-0")))

				// The autoscaler starts deleting the failed instance in the background.
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				assertNodeGroupSize(ctx, t, ng1, 3, 3, "the deletion of the failed instance should be in flight")

				// A pod that fits on a new node of either node group is pending: it gets a node from ng2.
				synctestutils.AdvanceTime(tc.podPendingAfter)
				fakes.K8s.AddPod(test.BuildTestPod("pending-pod", 800, 100, test.MarkUnschedulable()))
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				assertNodeGroupSize(ctx, t, ng1, 3, 3, "ng1 shouldn't change while the deletion is in flight")
				assertNodeGroupSize(ctx, t, ng2, 2, 2, "the pending pod should get a node from ng2")
			})
		})
	}
}
