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
	"errors"
	"slices"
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

// withNodeGroupBackoff sets how long a node group is backed off after a failed scale-up.
func withNodeGroupBackoff(backoff time.Duration) integration.AutoscalingOptionOverride {
	return func(options *config.AutoscalingOptions) {
		options.InitialNodeGroupBackoffDuration = backoff
		options.MaxNodeGroupBackoffDuration = backoff
		options.NodeGroupBackoffResetTimeout = backoff
	}
}

// TestDeleteCreatedNodesWithErrors_NodeGroupIsScaledUpAgain verifies that the autoscaler deletes the
// instances that the cloud provider failed to create, and then scales their node group up again, for
// pending pods or to its min size. Other node groups are scaled up as well.
func TestDeleteCreatedNodesWithErrors_NodeGroupIsScaledUpAgain(t *testing.T) {
	forEachDeletionMode(t, testDeleteCreatedNodesWithErrorsNodeGroupIsScaledUpAgain)
}

func testDeleteCreatedNodesWithErrorsNodeGroupIsScaledUpAgain(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
	t.Run("scale-up for pending pods", func(t *testing.T) {
		options := integration.NewTestConfig().WithOverrides(deletionMode).ResolveOptions()
		infra := integration.SetupInfrastructure(t)
		fakes := infra.Fakes

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := test.GetTestContextWithCancel(t)
			defer synctestutils.TearDown(cancel)

			autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
			require.NoError(t, err)

			// Two node groups with one node each, which has no room for another pod. The first node group
			// also has an instance that the cloud provider failed to create.
			failedTemplate := test.BuildTestNode("failed-ng-node", 1000, 1000, test.IsReady(true))
			failedTemplate.Labels = map[string]string{"node-group": "failed-ng"}
			failedNg := fakes.CloudProvider.AddNodeGroup("failed-ng", fakecloudprovider.WithNodes(failedTemplate, 1), fakecloudprovider.WithNGSize(1, 10), fakecloudprovider.WithFailedInstances(1))
			fakes.K8s.AddPod(test.BuildScheduledTestPod("failed-ng-pod", 600, 100, "failed-ng-node-0"))
			healthyTemplate := test.BuildTestNode("healthy-ng-node", 1000, 1000, test.IsReady(true))
			healthyTemplate.Labels = map[string]string{"node-group": "healthy-ng"}
			healthyNg := fakes.CloudProvider.AddNodeGroup("healthy-ng", fakecloudprovider.WithNodes(healthyTemplate, 1), fakecloudprovider.WithNGSize(1, 10))
			fakes.K8s.AddPod(test.BuildScheduledTestPod("healthy-ng-pod", 600, 100, "healthy-ng-node-0"))

			// A pending pod for each node group.
			for _, nodeGroup := range []string{"failed-ng", "healthy-ng"} {
				pod := test.BuildTestPod("pending-pod-"+nodeGroup, 600, 100, test.MarkUnschedulable())
				pod.Spec.NodeSelector = map[string]string{"node-group": nodeGroup}
				fakes.K8s.AddPod(pod)
			}

			// The autoscaler deletes the failed instance, and scales up one node group per iteration.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, failedNg, 2, 2, "the pending pod should get a node instead of the failed instance")
			assertNodeGroupSize(ctx, t, healthyNg, 2, 2, "the pending pod of the healthy node group should get a node")
			require.Len(t, fakes.K8s.Nodes().Items, 4, "the failed instance should be deleted")
		})
	})

	t.Run("scale-up to the node group min size", func(t *testing.T) {
		options := integration.NewTestConfig().WithOverrides(deletionMode).ResolveOptions()
		infra := integration.SetupInfrastructure(t)
		fakes := infra.Fakes

		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := test.GetTestContextWithCancel(t)
			defer synctestutils.TearDown(cancel)

			autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
			require.NoError(t, err)

			// A node group below its min size of 3: it has 1 node and 1 instance that the cloud provider
			// failed to create.
			ng, _ := addNodeGroupWithPinnedNodes(fakes, "ng", 1, 3, fakecloudprovider.WithFailedInstances(1))

			// The autoscaler deletes the failed instance and scales the node group up to its min size, with
			// nodes instead of the failed instance.
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
			assertNodeGroupSize(ctx, t, ng, 3, 3, "the node group should be scaled up to its min size")
			require.Len(t, fakes.K8s.Nodes().Items, 3, "the node group should be scaled up to its min size with nodes")
		})
	})
}

// TestRemoveOldUnregisteredNodes_BacksOffNodeGroup verifies that when the autoscaler removes an instance
// that hasn't registered as a node within maxNodeProvisionTime, it backs off the node group: a pending
// pod gets a node from another node group.
func TestRemoveOldUnregisteredNodes_BacksOffNodeGroup(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testRemoveOldUnregisteredNodesBacksOffNodeGroup(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testRemoveOldUnregisteredNodesBacksOffNodeGroup(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	// nodeGroupBackoff outlasts the test, so that a backed off node group stays backed off.
	const nodeGroupBackoff = time.Hour
	options := integration.NewTestConfig().WithOverrides(
		deletionMode,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
		withNodeGroupBackoff(nodeGroupBackoff),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// A node group with 2 small nodes and a node group with 1 big node. The nodes have no room for the
		// pending pod below.
		smallNg, smallPins := addNodeGroupWithPinnedNodes(fakes, "small-ng", 2, 0)
		bigNode := test.BuildTestNode("big-ng-node-0", 4000, 4000, test.IsReady(true))
		bigNg := fakes.CloudProvider.AddNodeGroup("big-ng", fakecloudprovider.WithNode(bigNode), fakecloudprovider.WithNGSize(1, 10))
		fakes.K8s.AddPod(test.BuildScheduledTestPod("big-ng-pod", 3600, 100, "big-ng-node-0"))
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// A small node disappears from the cluster while its instance stays in the cloud provider, i.e. the
		// instance becomes unregistered.
		fakes.K8s.DeletePod(smallPins[1].Namespace, smallPins[1].Name)
		fakes.K8s.DeleteNode(smallPins[1].Spec.NodeName)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)

		// The instance has been unregistered for maxNodeProvisionTime: the autoscaler removes it and backs
		// off the node group.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime+time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		assertNodeGroupSize(ctx, t, smallNg, 1, 1, "the unregistered instance should be removed")

		// A pending pod that fits on a new node of either node group. The small nodes waste less, so the
		// pod would get one, if their node group wasn't backed off.
		fakes.K8s.AddPod(test.BuildTestPod("pending-pod", 600, 100, test.MarkUnschedulable()))
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Minute)
		assertNodeGroupSize(ctx, t, smallNg, 1, 1, "the backed off node group shouldn't be scaled up")
		assertNodeGroupSize(ctx, t, bigNg, 2, 2, "the pending pod should get a node from the node group that isn't backed off")
	})
}

// TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUp verifies that removing an instance that
// hasn't registered as a node within maxNodeProvisionTime doesn't make the autoscaler revert the part of
// the same scale-up request that was fulfilled.
//
// A node group is scaled up twice, scaleUpGap apart. The second scale-up extends the scale-up request
// of the first one: there is a single request for 2 nodes, whose deadline is maxNodeProvisionTime after
// the second scale-up. The instance added by the first scale-up never registers, the instance added by
// the second one does. The first instance has been unregistered for maxNodeProvisionTime, and is
// removed, scaleUpGap before the deadline of the request:
//
//	scale-up 1     scale-up 2                             removal            request deadline
//	    |--------------|--------------------------------------|------------------|
//	       scaleUpGap    maxNodeProvisionTime - scaleUpGap         scaleUpGap
//
// The removal takes the removed instance out of the request, which leaves the node that registered:
// the request is fulfilled. So nothing should happen at its deadline: the request must not time out,
// and the node that registered must not be reverted out of the target size of the node group.
func TestRemoveOldUnregisteredNodes_DoesNotRevertFulfilledScaleUp(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testRemoveOldUnregisteredNodesDoesNotRevertFulfilledScaleUp(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testRemoveOldUnregisteredNodesDoesNotRevertFulfilledScaleUp(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	const (
		// scanInterval is the time between two ordinary autoscaler iterations.
		scanInterval         = 10 * time.Second
		maxNodeProvisionTime = 15 * time.Minute
		// scaleUpGap is the time between the two scale-ups of the node group.
		scaleUpGap = 5 * time.Minute
	)
	options := integration.NewTestConfig().WithOverrides(
		deletionMode,
		integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
	).ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes
	fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// A node group with one node, which has no room for another pod.
		ng, pins := addNodeGroupWithPinnedNodes(fakes, "ng", 1, 0)
		initialNode := pins[0].Spec.NodeName
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)

		// First scale-up: a pending pod gets a new instance, which never registers as a node.
		firstPod := test.BuildTestPod("first-pod", 600, 100, test.MarkUnschedulable())
		fakes.K8s.AddPod(firstPod)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the first pending pod should get a new instance")
		// The fake cloud provider registers the node of a new instance right away. Remove the node
		// before the autoscaler can observe it: as far as the autoscaler can tell, the instance never
		// registers.
		fakes.K8s.DeleteNode(onlyNodeOtherThan(t, fakes, initialNode))
		// The autoscaler observes the unregistered instance. The first pod waits for it.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the first pending pod should wait for the unregistered instance")

		// Second scale-up, scaleUpGap after the first one: another pending pod gets a new instance,
		// which registers as a node. The scale-up request now covers both instances, and its deadline
		// is maxNodeProvisionTime from now.
		secondPod := test.BuildTestPod("second-pod", 600, 100, test.MarkUnschedulable())
		fakes.K8s.AddPod(secondPod)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scaleUpGap)
		assertNodeGroupSize(ctx, t, ng, 3, 3, "the second pending pod should get a new instance")
		registeredNode := onlyNodeOtherThan(t, fakes, initialNode)
		// The second pod is scheduled on the new node. The first pod is deleted, so that nothing
		// needs another node from now on.
		fakes.K8s.DeletePod(secondPod.Namespace, secondPod.Name)
		fakes.K8s.AddPod(test.BuildScheduledTestPod(secondPod.Name, 600, 100, registeredNode))
		fakes.K8s.DeletePod(firstPod.Namespace, firstPod.Name)

		// The first instance has been unregistered for maxNodeProvisionTime: the autoscaler removes
		// it, which leaves only the node that registered in the scale-up request.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, maxNodeProvisionTime-scaleUpGap+scanInterval)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the unregistered instance should be removed")

		// The deadline of the scale-up request passes. The request was fulfilled by the node that
		// registered, so nothing changes.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scaleUpGap)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, scanInterval)
		assertNodeGroupSize(ctx, t, ng, 2, 2, "the fulfilled scale-up shouldn't be reverted at its deadline")
		assertOnlyNodes(t, fakes, []string{initialNode, registeredNode}, "the registered nodes should stay")
	})
}

// TestDeleteExtraInstances_RetriesAfterTransientDeleteError verifies that when deleting unregistered
// instances, or instances with create errors, fails with a transient cloud provider error, the autoscaler
// retries and deletes them on the next iteration once the error clears.
func TestDeleteExtraInstances_RetriesAfterTransientDeleteError(t *testing.T) {
	forEachDeletionMode(t, func(t *testing.T, deletionMode integration.AutoscalingOptionOverride) {
		forEachNodeGroupForNodeBehavior(t, func(t *testing.T, nodeGroupForNodeWorksForDeletedNodes bool) {
			testDeleteExtraInstancesRetriesAfterTransientDeleteError(t, deletionMode, nodeGroupForNodeWorksForDeletedNodes)
		})
	})
}

func testDeleteExtraInstancesRetriesAfterTransientDeleteError(t *testing.T, deletionMode integration.AutoscalingOptionOverride, nodeGroupForNodeWorksForDeletedNodes bool) {
	for _, extra := range []extraInstances{unregisteredInstances, failedInstances} {
		t.Run(extra.name, func(t *testing.T) {
			options := integration.NewTestConfig().WithOverrides(
				deletionMode,
				integration.WithMaxNodeProvisionTime(maxNodeProvisionTime),
			).ResolveOptions()
			infra := integration.SetupInfrastructure(t)
			fakes := infra.Fakes
			fakes.CloudProvider.ConfigureNodeGroupForNodeBehavior(nodeGroupForNodeWorksForDeletedNodes)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := test.GetTestContextWithCancel(t)
				defer synctestutils.TearDown(cancel)

				autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
				require.NoError(t, err)

				ng, pins := extra.setUp(fakes, minSize, 1)
				nodes := pinnedNodeNames(pins)
				ng.SetDeleteNodesError(errors.New("transient cloud provider error"))

				if extra.deletedAfter > 0 {
					// The autoscaler observes the extra instance.
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				}

				// The first deletion attempt fails: the extra instance stays in the node group.
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, extra.deletedAfter+time.Second)
				assertNodeGroupSize(ctx, t, ng, minSize+1, minSize+1, "the extra instance should remain after a failed deletion")
				assertOnlyNodes(t, fakes, nodes, "the healthy nodes should stay")

				// Once the cloud provider stops failing, the next iteration retries and deletes the extra instance.
				ng.SetDeleteNodesError(nil)
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the extra instance should be deleted on retry")
				assertOnlyNodes(t, fakes, nodes, "the healthy nodes should stay")

				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
				assertNodeGroupSize(ctx, t, ng, minSize, minSize, "the node group should stay at its min size")
				assertOnlyNodes(t, fakes, nodes, "the node group should stay at its min size")
			})
		})
	}
}

// onlyNodeOtherThan returns the name of the only node that isn't one of the given nodes.
func onlyNodeOtherThan(t *testing.T, fakes *integration.FakeSet, nodes ...string) string {
	t.Helper()
	var others []string
	for _, node := range fakes.K8s.Nodes().Items {
		if !slices.Contains(nodes, node.Name) {
			others = append(others, node.Name)
		}
	}
	require.Len(t, others, 1, "expected exactly one node other than %v", nodes)
	return others[0]
}
