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
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	policyv1beta1 "k8s.io/api/policy/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientgotesting "k8s.io/client-go/testing"
	fakecloudprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	"sigs.k8s.io/cluster-autoscaler/pkg/test/integration"
	synctestutils "sigs.k8s.io/cluster-autoscaler/pkg/test/integration/synctest"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	actuationTestUnneededTime = 1 * time.Minute
	actuationStepDuration     = 10 * time.Second
)

// TestActuation_AtomicNodeGroupBatchedDrainWithPdbRecovery verifies that atomic node groups
// are drained in PDB-constrained batches so that each batch gets a fresh MaxPodEvictionTime
// window, while still draining nodes in parallel within the allowed PDB budget.
func TestActuation_AtomicNodeGroupBatchedDrainWithPdbRecovery(t *testing.T) {
	const (
		pdbRecoveryDuration = 80 * time.Second
		maxPodEvictionTime  = 2 * time.Minute
	)

	testCases := []struct {
		name               string
		disruptionsAllowed int32
		// expectedDrainLoops is the number of 10s steps after StartDeletion needed for all
		// batches to finish draining and deleting the group.
		// - With budget=1 across 3 nodes and 80s recovery: Batch 1 evicts at 0s, Batch 2 at 80s,
		//   Batch 3 at 160s -> 17 loops (170s), which exceeds the 2m MaxPodEvictionTime window.
		// - With budget=2 across 3 nodes and 80s recovery: Batch 1 evicts 2 pods in parallel at 0s,
		//   Batch 2 evicts the 3rd pod at 80s -> 9 loops (90s), proving parallel drain within budget.
		expectedDrainLoops int
	}{
		{
			name:               "budget of 1 across 3 nodes drains in 3 sequential batches",
			disruptionsAllowed: 1,
			expectedDrainLoops: 17,
		},
		{
			name:               "budget of 2 across 3 nodes drains 2 nodes in parallel then 1",
			disruptionsAllowed: 2,
			expectedDrainLoops: 9,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			testConfig := integration.NewTestConfig().
				WithOverrides(
					integration.WithScaleDownUnneededTime(actuationTestUnneededTime),
					func(o *config.AutoscalingOptions) {
						o.MaxPodEvictionTime = maxPodEvictionTime
					},
				)

			options := testConfig.ResolveOptions()
			infra := integration.SetupInfrastructure(t)
			fakes := infra.Fakes

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer synctestutils.TearDown(cancel)

				autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
				assert.NoError(t, err)

				var mu sync.Mutex
				var recoveryTimes []time.Time
				fakes.KubeClient.PrependReactor("create", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
					createAction, podName, ok := extractPodEviction(action)
					if !ok {
						return false, nil, nil
					}
					mu.Lock()
					defer mu.Unlock()
					now := time.Now()
					kept := recoveryTimes[:0]
					for _, rt := range recoveryTimes {
						if now.Before(rt) {
							kept = append(kept, rt)
						}
					}
					recoveryTimes = kept
					if int32(len(recoveryTimes)) >= tc.disruptionsAllowed {
						return true, nil, apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 1)
					}
					recoveryTimes = append(recoveryTimes, now.Add(pdbRecoveryDuration))
					_ = fakes.KubeClient.Tracker().Delete(
						schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"},
						action.GetNamespace(),
						podName,
					)
					return true, createAction.GetObject(), nil
				})

				destNode := test.BuildTestNode("dest-node", 10000, 10000, test.IsReady(true))
				fakes.K8s.AddNode(destNode)

				aTemplate := test.BuildTestNode("node-a", 1000, 1000, test.IsReady(true))
				atomicOpts := options.NodeGroupDefaults
				atomicOpts.ZeroOrMaxNodeScaling = true
				fakes.CloudProvider.AddNodeGroup("ng-atomic",
					fakecloudprovider.WithNodes(aTemplate, 3),
					fakecloudprovider.WithNGOptions(&atomicOpts),
				)

				maxUnavailable := intstr.FromInt32(tc.disruptionsAllowed)
				pdb := &policyv1.PodDisruptionBudget{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "app-pdb",
						Namespace: "default",
					},
					Spec: policyv1.PodDisruptionBudgetSpec{
						MaxUnavailable: &maxUnavailable,
						Selector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"app": "test"},
						},
					},
					Status: policyv1.PodDisruptionBudgetStatus{
						DisruptionsAllowed: tc.disruptionsAllowed,
					},
				}
				_, err = fakes.KubeClient.PolicyV1().PodDisruptionBudgets("default").Create(ctx, pdb, metav1.CreateOptions{})
				assert.NoError(t, err)

				createReplicaSet(ctx, t, fakes, "rs-a", 3)
				for i, nodeName := range []string{"ng-atomic-node-0", "ng-atomic-node-1", "ng-atomic-node-2"} {
					pod := test.SetRSPodSpec(test.BuildScheduledTestPod("pod-a-"+string(rune('0'+i)), 100, 100, nodeName), "rs-a")
					pod.Labels = map[string]string{"app": "test"}
					fakes.K8s.AddPod(pod)
				}

				// Mark nodes unneeded, then advance past unneededTime to trigger StartDeletion.
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
				synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationTestUnneededTime+time.Second)

				for range tc.expectedDrainLoops {
					synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
				}

				finalSizeA, err := fakes.CloudProvider.GetNodeGroup("ng-atomic").TargetSize(ctx)
				assert.NoError(t, err)
				assert.Equal(t, 0, finalSizeA, "Atomic node group should scale down completely across PDB-constrained drain batches")
			})
		})
	}
}

// TestActuation_AtomicNodeGroupBatchedDrainStopsOnFailure verifies that when an earlier PDB-constrained
// drain batch fails for an atomic node group, subsequent batches do not start evicting pods, ToBeDeleted
// taints are cleaned up on all nodes, and the group can scale down cleanly in a subsequent attempt.
func TestActuation_AtomicNodeGroupBatchedDrainStopsOnFailure(t *testing.T) {
	const maxPodEvictionTime = 2 * time.Minute

	testConfig := integration.NewTestConfig().
		WithOverrides(
			integration.WithScaleDownUnneededTime(actuationTestUnneededTime),
			func(o *config.AutoscalingOptions) {
				o.MaxPodEvictionTime = maxPodEvictionTime
			},
		)

	options := testConfig.ResolveOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		assert.NoError(t, err)

		var mu sync.Mutex
		failBatch1 := true
		firstPod := ""
		evictionAttempts := map[string]int{}
		fakes.KubeClient.PrependReactor("create", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
			createAction, podName, ok := extractPodEviction(action)
			if !ok {
				return false, nil, nil
			}
			mu.Lock()
			if firstPod == "" {
				firstPod = podName
			}
			evictionAttempts[podName]++
			shouldFail := failBatch1 && podName == firstPod
			mu.Unlock()
			if shouldFail {
				return true, nil, apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 1)
			}
			_ = fakes.KubeClient.Tracker().Delete(
				schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"},
				action.GetNamespace(),
				podName,
			)
			return true, createAction.GetObject(), nil
		})

		destNode := test.BuildTestNode("dest-node", 10000, 10000, test.IsReady(true))
		fakes.K8s.AddNode(destNode)

		aTemplate := test.BuildTestNode("node-a", 1000, 1000, test.IsReady(true))
		atomicOpts := options.NodeGroupDefaults
		atomicOpts.ZeroOrMaxNodeScaling = true
		fakes.CloudProvider.AddNodeGroup("ng-atomic",
			fakecloudprovider.WithNodes(aTemplate, 3),
			fakecloudprovider.WithNGOptions(&atomicOpts),
		)

		maxUnavailable := intstr.FromInt32(1)
		pdb := &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "app-pdb",
				Namespace: "default",
			},
			Spec: policyv1.PodDisruptionBudgetSpec{
				MaxUnavailable: &maxUnavailable,
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "test"},
				},
			},
			Status: policyv1.PodDisruptionBudgetStatus{
				DisruptionsAllowed: 1,
			},
		}
		_, err = fakes.KubeClient.PolicyV1().PodDisruptionBudgets("default").Create(ctx, pdb, metav1.CreateOptions{})
		assert.NoError(t, err)

		createReplicaSet(ctx, t, fakes, "rs-a", 3)
		for i, nodeName := range []string{"ng-atomic-node-0", "ng-atomic-node-1", "ng-atomic-node-2"} {
			pod := test.SetRSPodSpec(test.BuildScheduledTestPod("pod-a-"+string(rune('0'+i)), 100, 100, nodeName), "rs-a")
			pod.Labels = map[string]string{"app": "test"}
			fakes.K8s.AddPod(pod)
		}

		// Mark nodes unneeded, then advance past unneededTime to trigger StartDeletion.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationTestUnneededTime+time.Second)

		// Advance just past MaxPodEvictionTime (130s) so Batch 1 times out and aborts the group,
		// without waiting another full unneededTime yet.
		synctest.Wait()
		time.Sleep(maxPodEvictionTime + actuationStepDuration)
		synctest.Wait()

		sizeAfterFailure, err := fakes.CloudProvider.GetNodeGroup("ng-atomic").TargetSize(ctx)
		assert.NoError(t, err)
		assert.Equal(t, 3, sizeAfterFailure, "Atomic node group must not scale down when Batch 1 drain fails")

		mu.Lock()
		assert.NotEmpty(t, firstPod, "Batch 1 should have attempted pod eviction")
		assert.Greater(t, evictionAttempts[firstPod], 0, "Batch 1 pod should have had eviction attempted")
		assert.Len(t, evictionAttempts, 1, "Subsequent batches must not evict pods after Batch 1 failed")
		failBatch1 = false
		mu.Unlock()

		for _, nodeName := range []string{"ng-atomic-node-0", "ng-atomic-node-1", "ng-atomic-node-2"} {
			node, err := fakes.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			if assert.NoError(t, err) {
				assert.False(t, taints.HasToBeDeletedTaint(node), "ToBeDeleted taint should be cleaned up on %s", nodeName)
			}
		}

		// Verify all deletion tracking was cleaned up by allowing eviction to succeed and confirming
		// the atomic group scales down in the next cycle.
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationTestUnneededTime+time.Second)
		synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)

		finalSizeA, err := fakes.CloudProvider.GetNodeGroup("ng-atomic").TargetSize(ctx)
		assert.NoError(t, err)
		assert.Equal(t, 0, finalSizeA, "Atomic node group should scale down once eviction succeeds")
	})
}

// TestActuation_AtomicNodeGroupBatchedDrainSkipsRecreatedPods verifies that a pod recreated under
// the same name on a different node, while its node waits for a later drain batch, is not evicted:
//   - if the batch has already read the pods of its nodes, the eviction of the original pod is
//     rejected because of the UID precondition, and the original pod is treated as gone,
//   - if the batch hasn't started yet, it reads the pods of its nodes again when it starts and
//     doesn't try to evict the pod at all.
func TestActuation_AtomicNodeGroupBatchedDrainSkipsRecreatedPods(t *testing.T) {
	options := batchedDrainTestOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		evictions, batchPods := startBatchedDrain(ctx, t, fakes, autoscaler, options.NodeGroupDefaults)
		secondBatchPod, thirdBatchPod := batchPods[1], batchPods[2]

		// Recreate the pods of the second and the third batch on the destination node, the way
		// a StatefulSet controller recreates a deleted pod: same name, new UID.
		recreatedUIDs := map[string]types.UID{}
		for _, name := range []string{secondBatchPod, thirdBatchPod} {
			fakes.K8s.DeletePod(apiv1.NamespaceDefault, name)
			recreated := batchedDrainTestPod(name, "dest-node")
			recreated.UID = types.UID("recreated-" + name)
			fakes.K8s.AddPod(recreated)
			recreatedUIDs[name] = recreated.UID
		}

		// Run until the PDB has recovered twice, so that it's not the PDB that keeps the
		// recreated pods from being evicted.
		for range int(2*batchedDrainTestPdbRecovery/actuationStepDuration) + 1 {
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
		}

		finalSize, err := fakes.CloudProvider.GetNodeGroup("ng-atomic").TargetSize(ctx)
		assert.NoError(t, err)
		assert.Equal(t, 0, finalSize, "Atomic node group should scale down, the pods of its remaining nodes are gone")

		for name, uid := range recreatedUIDs {
			pod, err := fakes.KubeClient.CoreV1().Pods(apiv1.NamespaceDefault).Get(ctx, name, metav1.GetOptions{})
			if assert.NoError(t, err, "Recreated pod %s should still exist", name) {
				assert.Equal(t, uid, pod.UID, "Recreated pod %s should not be replaced", name)
			}
		}
		assert.Equal(t, []types.UID{types.UID(batchPods[0])}, evictions.evictedPodUIDs(), "Only the pod of the first batch should be evicted")
		assert.Positive(t, evictions.conflictCount(secondBatchPod), "Eviction of the original pod of the second batch should be rejected because of the UID precondition")
		assert.Zero(t, evictions.attemptCount(thirdBatchPod), "Third batch should read the pods of its node again and not try to evict the recreated pod")
	})
}

// TestActuation_AtomicNodeGroupBatchedDrainStopsOnNewBlockingPod verifies that a batch checks again
// that its nodes can be drained when it starts: if a pod that blocks the drain was bound to one of
// its nodes in the meantime, no pods are evicted from the nodes of the batch and the scale down of
// the whole group is rolled back.
func TestActuation_AtomicNodeGroupBatchedDrainStopsOnNewBlockingPod(t *testing.T) {
	options := batchedDrainTestOptions()
	infra := integration.SetupInfrastructure(t)
	fakes := infra.Fakes

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer synctestutils.TearDown(cancel)

		autoscaler, _, err := integration.DefaultAutoscalingBuilder(options, infra).Build(ctx)
		require.NoError(t, err)

		evictions, batchPods := startBatchedDrain(ctx, t, fakes, autoscaler, options.NodeGroupDefaults)
		thirdBatchPod := batchPods[2]

		// Bind a pod that must not be evicted to the node of the third batch.
		blockingPod := batchedDrainTestPod("blocking-pod", batchedDrainTestNodeOf(thirdBatchPod))
		blockingPod.Annotations = map[string]string{drain.PodSafeToEvictKey: "false"}
		fakes.K8s.AddPod(blockingPod)

		// The second batch evicts its pod once the PDB recovers. The third batch starts after that.
		for range int(batchedDrainTestPdbRecovery/actuationStepDuration) + 2 {
			synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
		}

		finalSize, err := fakes.CloudProvider.GetNodeGroup("ng-atomic").TargetSize(ctx)
		assert.NoError(t, err)
		assert.Equal(t, 3, finalSize, "Atomic node group must not scale down when a node of a later batch can't be drained anymore")

		assert.Equal(t, []types.UID{types.UID(batchPods[0]), types.UID(batchPods[1])}, evictions.evictedPodUIDs(), "Only the pods of the first two batches should be evicted")
		assert.Zero(t, evictions.attemptCount(thirdBatchPod), "No pods should be evicted from the node with the blocking pod")
		assert.Zero(t, evictions.attemptCount(blockingPod.Name), "The blocking pod should not be evicted")

		for _, nodeName := range []string{"ng-atomic-node-0", "ng-atomic-node-1", "ng-atomic-node-2"} {
			node, err := fakes.KubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
			if assert.NoError(t, err) {
				assert.False(t, taints.HasToBeDeletedTaint(node), "ToBeDeleted taint should be cleaned up on %s", nodeName)
			}
		}
	})
}

const batchedDrainTestPdbRecovery = 80 * time.Second

var podsResource = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}

func batchedDrainTestOptions() config.AutoscalingOptions {
	return integration.NewTestConfig().
		WithOverrides(
			integration.WithScaleDownUnneededTime(actuationTestUnneededTime),
			func(o *config.AutoscalingOptions) {
				o.MaxPodEvictionTime = 2 * time.Minute
			},
		).ResolveOptions()
}

// batchedDrainTestPod returns a replicated pod covered by the PDB created by startBatchedDrain.
func batchedDrainTestPod(name, nodeName string) *apiv1.Pod {
	pod := test.SetRSPodSpec(test.BuildScheduledTestPod(name, 100, 100, nodeName), "rs-a")
	pod.Labels = map[string]string{"app": "test"}
	return pod
}

// batchedDrainTestNodeOf returns the name of the atomic node that a pod created by
// startBatchedDrain runs on.
func batchedDrainTestNodeOf(podName string) string {
	return strings.Replace(podName, "pod-a-", "ng-atomic-node-", 1)
}

// startBatchedDrain sets up an atomic node group with 3 nodes, a pod on each of them and a PDB
// that allows 1 disruption, so that the nodes are drained in 3 batches. It runs the autoscaler
// until the scale down of the group starts. At that point the first batch has evicted its pod,
// the second batch has read the pods of its node and waits for the PDB to recover, and the third
// batch hasn't started. Returns the fake eviction API and the names of the pods by batch.
func startBatchedDrain(ctx context.Context, t *testing.T, fakes *integration.FakeSet, autoscaler core.Autoscaler, nodeGroupDefaults config.NodeGroupAutoscalingOptions) (*fakeEvictionAPI, [3]string) {
	t.Helper()

	evictions := &fakeEvictionAPI{
		fakes:       fakes,
		pdbRecovery: batchedDrainTestPdbRecovery,
		attempts:    map[string]int{},
		conflicts:   map[string]int{},
	}
	fakes.KubeClient.PrependReactor("create", "pods", evictions.react)

	fakes.K8s.AddNode(test.BuildTestNode("dest-node", 10000, 10000, test.IsReady(true)))

	atomicOpts := nodeGroupDefaults
	atomicOpts.ZeroOrMaxNodeScaling = true
	fakes.CloudProvider.AddNodeGroup("ng-atomic",
		fakecloudprovider.WithNodes(test.BuildTestNode("node-a", 1000, 1000, test.IsReady(true)), 3),
		fakecloudprovider.WithNGOptions(&atomicOpts),
	)

	maxUnavailable := intstr.FromInt32(1)
	pdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "app-pdb", Namespace: apiv1.NamespaceDefault},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &maxUnavailable,
			Selector:       &metav1.LabelSelector{MatchLabels: map[string]string{"app": "test"}},
		},
		Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 1},
	}
	_, err := fakes.KubeClient.PolicyV1().PodDisruptionBudgets(apiv1.NamespaceDefault).Create(ctx, pdb, metav1.CreateOptions{})
	require.NoError(t, err)

	createReplicaSet(ctx, t, fakes, "rs-a", 3)
	podNames := []string{"pod-a-0", "pod-a-1", "pod-a-2"}
	for _, name := range podNames {
		fakes.K8s.AddPod(batchedDrainTestPod(name, batchedDrainTestNodeOf(name)))
	}

	// Mark nodes unneeded, then advance past unneededTime to trigger StartDeletion.
	synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationStepDuration)
	synctestutils.MustRunOnceAfter(ctx, t, autoscaler, actuationTestUnneededTime+time.Second)

	var batchPods [3]string
	evicted := evictions.evictedPodUIDs()
	for _, name := range podNames {
		switch {
		case len(evicted) == 1 && evicted[0] == types.UID(name):
			batchPods[0] = name
		case evictions.attemptCount(name) > 0:
			batchPods[1] = name
		default:
			batchPods[2] = name
		}
	}
	require.NotContains(t, batchPods, "", "Expected one pod evicted by the first batch, one waiting for the PDB in the second batch and one not attempted yet")
	return evictions, batchPods
}

// fakeEvictionAPI emulates the parts of the eviction API that the batched drain relies on: the UID
// precondition, and a PDB that allows a single disruption and recovers pdbRecovery after it.
type fakeEvictionAPI struct {
	fakes       *integration.FakeSet
	pdbRecovery time.Duration

	mu sync.Mutex
	// pdbRecoversAt is the time when the PDB allows the next disruption.
	pdbRecoversAt time.Time
	// attempts and conflicts count all eviction requests and the ones rejected because of the
	// UID precondition, by pod name.
	attempts  map[string]int
	conflicts map[string]int
	// evicted has UIDs of the evicted pods.
	evicted []types.UID
}

func (f *fakeEvictionAPI) react(action clientgotesting.Action) (bool, runtime.Object, error) {
	createAction, podName, ok := extractPodEviction(action)
	if !ok {
		return false, nil, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[podName]++

	obj, err := f.fakes.KubeClient.Tracker().Get(podsResource, action.GetNamespace(), podName)
	if err != nil {
		return true, nil, apierrors.NewNotFound(podsResource.GroupResource(), podName)
	}
	pod := obj.(*apiv1.Pod)
	if uid := evictionPreconditionUID(createAction.GetObject()); uid != "" && uid != pod.UID {
		f.conflicts[podName]++
		return true, nil, apierrors.NewConflict(podsResource.GroupResource(), podName, fmt.Errorf("the UID in the precondition (%s) does not match the UID in record (%s)", uid, pod.UID))
	}
	if time.Now().Before(f.pdbRecoversAt) {
		return true, nil, apierrors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 1)
	}
	f.pdbRecoversAt = time.Now().Add(f.pdbRecovery)
	f.evicted = append(f.evicted, pod.UID)
	_ = f.fakes.KubeClient.Tracker().Delete(podsResource, action.GetNamespace(), podName)
	return true, createAction.GetObject(), nil
}

func (f *fakeEvictionAPI) attemptCount(podName string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts[podName]
}

func (f *fakeEvictionAPI) conflictCount(podName string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conflicts[podName]
}

func (f *fakeEvictionAPI) evictedPodUIDs() []types.UID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]types.UID(nil), f.evicted...)
}

func evictionPreconditionUID(eviction runtime.Object) types.UID {
	var deleteOptions *metav1.DeleteOptions
	switch eviction := eviction.(type) {
	case *policyv1beta1.Eviction:
		deleteOptions = eviction.DeleteOptions
	case *policyv1.Eviction:
		deleteOptions = eviction.DeleteOptions
	}
	if deleteOptions == nil || deleteOptions.Preconditions == nil || deleteOptions.Preconditions.UID == nil {
		return ""
	}
	return *deleteOptions.Preconditions.UID
}

func extractPodEviction(action clientgotesting.Action) (clientgotesting.CreateAction, string, bool) {
	if action.GetSubresource() != "eviction" {
		return nil, "", false
	}
	createAction, ok := action.(clientgotesting.CreateAction)
	if !ok {
		return nil, "", false
	}
	switch eviction := createAction.GetObject().(type) {
	case *policyv1beta1.Eviction:
		return createAction, eviction.Name, eviction.Name != ""
	case *policyv1.Eviction:
		return createAction, eviction.Name, eviction.Name != ""
	default:
		return nil, "", false
	}
}
