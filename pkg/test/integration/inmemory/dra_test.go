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
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	fakecloudprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/test/integration"
	synctestutils "sigs.k8s.io/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestStaticAutoscaler_ScheduledPodWithMissingResourceClaim verifies that a scheduled pod
// referencing a deleted DRA ResourceClaim (e.g., stuck Terminating after GC deleted the claim)
// does not abort RunOnce() or block scale-up and scale-down (including Actuator.createSnapshot
// when scaling down the node hosting the long-terminating pod).
func TestStaticAutoscaler_ScheduledPodWithMissingResourceClaim(t *testing.T) {
	options := integration.NewTestConfig().
		WithOverrides(integration.WithScaleDownUnneededTime(time.Minute)).
		ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// Node hosting a long-terminating pod whose DRA ResourceClaim has already been deleted.
		// Setting DeletionTimestamp past the long-terminating threshold lets dra-ng-node-0 itself
		// scale down, exercising Actuator.createSnapshot directly with this pod on the deleted node.
		draNode := test.BuildTestNode("dra-ng-node-0", 1000, 1000, test.IsReady(true))
		fakes.CloudProvider.AddNodeGroup("dra-ng", fakecloudprovider.WithNode(draNode))

		deletedAt := metav1.NewTime(time.Now().Add(-2 * time.Minute))
		terminatingPod := test.BuildTestPod("stuck-terminating-dra-pod", 100, 100,
			test.WithNodeName(draNode.Name),
			test.WithResourceClaim("channel", "deleted-claim-abc", "channel-template"),
		)
		terminatingPod.DeletionTimestamp = &deletedAt
		fakes.K8s.AddPod(terminatingPod)

		// Separate scale-up node group and pending pod to confirm scale-up still succeeds.
		scaleUpTemplate := test.BuildTestNode("scale-up-ng-template", 1000, 1000,
			test.IsReady(true),
			test.WithNodeLabels(map[string]string{"pool": "scale-up"}),
		)
		fakes.CloudProvider.AddNodeGroup("scale-up-ng", fakecloudprovider.WithTemplate(framework.NewTestNodeInfo(scaleUpTemplate)))

		pendingPod := test.BuildTestPod("pending-pod", 500, 500, test.MarkUnschedulable())
		pendingPod.Spec.NodeSelector = map[string]string{"pool": "scale-up"}
		fakes.K8s.AddPod(pendingPod)

		// Separate empty node group to confirm unrelated scale-down still succeeds.
		emptyNode := test.BuildTestNode("empty-ng-node-0", 1000, 1000, test.IsReady(true))
		fakes.CloudProvider.AddNodeGroup("empty-ng", fakecloudprovider.WithNode(emptyNode))

		// First loop: RunOnce() succeeds, scale-up adds a node, and both dra-ng-node-0 and empty-ng-node-0 are marked unneeded.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		scaleUpSize, err := fakes.CloudProvider.GetNodeGroup("scale-up-ng").TargetSize(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, scaleUpSize, "CA should scale up for the unrelated pending pod")

		// After unneeded time elapses, both empty-ng-node-0 and dra-ng-node-0 should scale down.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Minute+time.Second)
		emptySize, err := fakes.CloudProvider.GetNodeGroup("empty-ng").TargetSize(ctx)
		require.NoError(t, err)
		assert.Equal(t, 0, emptySize, "CA should scale down the unrelated empty node")

		draSize, err := fakes.CloudProvider.GetNodeGroup("dra-ng").TargetSize(ctx)
		require.NoError(t, err)
		assert.Equal(t, 0, draSize, "CA should scale down the node hosting the long-terminating pod with a missing claim")
	})
}

// TestStaticAutoscaler_ScaleDownNodeWithMissingResourceClaimPod verifies that scale-down simulation
// cleanly handles a node hosting a non-terminating replicated pod whose DRA ResourceClaim is missing:
// RunOnce() succeeds and the node is not scaled down because the pod cannot be rescheduled without
// its ResourceClaim.
func TestStaticAutoscaler_ScaleDownNodeWithMissingResourceClaimPod(t *testing.T) {
	options := integration.NewTestConfig().
		WithOverrides(integration.WithScaleDownUnneededTime(time.Minute)).
		ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := test.GetTestContextWithCancel(t)
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		// Two underutilized nodes in the same node group; node-0 hosts a replicated pod referencing a missing ResourceClaim.
		node0 := test.BuildTestNode("ng-node-0", 1000, 1000, test.IsReady(true))
		node1 := test.BuildTestNode("ng-node-1", 1000, 1000, test.IsReady(true))
		fakes.CloudProvider.AddNodeGroup("ng", fakecloudprovider.WithNode(node0), fakecloudprovider.WithNode(node1))

		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "dra-rs",
				Namespace: "default",
				UID:       "dra-rs-uid",
			},
			Spec: appsv1.ReplicaSetSpec{Replicas: ptr.To(int32(1))},
		}
		_, err = fakes.KubeClient.AppsV1().ReplicaSets(rs.Namespace).Create(ctx, rs, metav1.CreateOptions{})
		require.NoError(t, err)

		podWithMissingClaim := test.BuildTestPod("dra-pod", 100, 100,
			test.WithNodeName(node0.Name),
			test.WithControllerOwnerRef(rs.Name, "ReplicaSet", rs.UID),
			test.WithResourceClaim("channel", "missing-claim-xyz", "channel-template"),
		)
		fakes.K8s.AddPod(podWithMissingClaim)

		// Keep node-1 occupied enough to be a destination candidate without itself scaling down,
		// so scale-down simulation attempts to move podWithMissingClaim from node-0 to node-1.
		busyPod := test.BuildTestPod("busy-pod", 600, 600,
			test.WithNodeName(node1.Name),
			test.WithControllerOwnerRef(rs.Name, "ReplicaSet", rs.UID),
		)
		fakes.K8s.AddPod(busyPod)

		// Run multiple loops past ScaleDownUnneededTime: RunOnce() must succeed and node-0 must stay
		// because the pod with a missing ResourceClaim cannot be rescheduled onto node-1.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, time.Minute+time.Second)

		size, err := fakes.CloudProvider.GetNodeGroup("ng").TargetSize(ctx)
		require.NoError(t, err)
		assert.Equal(t, 2, size, "node hosting pod with missing ResourceClaim should not scale down")

		// Verify node-0 is still present in the cluster.
		var nodeNames []string
		for _, n := range fakes.K8s.Nodes().Items {
			nodeNames = append(nodeNames, n.Name)
		}
		assert.ElementsMatch(t, []string{node0.Name, node1.Name}, nodeNames)
	})
}
