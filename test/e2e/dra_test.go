//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/e2e-framework/klient"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/yaml"
)

const (
	// draDriverName must match the driver of draTemplateSliceFile. DraCustomResourcesProcessor
	// keeps a new node unready until it publishes as many pools of each template driver as the
	// template has.
	draDriverName       = "dra.e2e.example.com"
	draSliceLabelKey    = "dra-e2e-driver"
	draPodClaimName     = "device-claim"
	draClaimRequestName = "req-0"

	// draTemplateSliceFile holds the devices of a testCfg.DRANodeGroup node. The Makefile hands
	// it to the kwok provider as the group's template ResourceSlice, so CA can scale the group
	// up from zero. All DRA tests share it: after the first scale-up CA caches the template of
	// a real node for the rest of its lifetime, so per-test devices would leak between tests.
	draTemplateSliceFile = "testdata/dra-template-slice.yaml"
)

// draTestEnv manages a dedicated KWOK node group, which starts empty, and a background
// reconciler that attaches the template devices to any nodes CA scales up.
type draTestEnv struct {
	nodeGroup       string
	deviceClasses   []*resourcev1.DeviceClass
	claimTemplates  []*resourcev1.ResourceClaimTemplate
	cancelWatcher   context.CancelFunc
	watcherDone     chan struct{}
	stopWatcherOnce sync.Once
}

func newDRATestEnv() *draTestEnv {
	return &draTestEnv{
		nodeGroup: testCfg.DRANodeGroup,
	}
}

// setup starts a background reconciler that publishes the template devices for every node
// CA scales up in testCfg.DRANodeGroup, the way the kubelet plugin of a real DRA driver would.
func (d *draTestEnv) setup(ctx context.Context, t *testing.T, client klient.Client) {
	t.Helper()

	if err := resourcev1.AddToScheme(client.Resources().GetScheme()); err != nil {
		t.Fatalf("failed to register resource.k8s.io/v1 scheme: %v", err)
	}
	devices, err := draTemplateDevices()
	if err != nil {
		t.Fatalf("failed to load the DRA template devices: %v", err)
	}

	// Clean any leftover ResourceSlices from previous runs.
	deleteDRAResourceSlices(ctx, client)

	// Start a background reconciler that creates ResourceSlices for any KWOK nodes created
	// when CA scales up testCfg.DRANodeGroup. Use a dedicated klient.Client because
	// klient.Client.Resources() mutates its namespace field and is not thread-safe.
	reconcilerClient, err := klient.New(client.RESTConfig())
	if err != nil {
		t.Fatalf("failed to create client for DRA ResourceSlice reconciler: %v", err)
	}
	watcherCtx, cancel := context.WithCancel(ctx)
	d.cancelWatcher = cancel
	d.watcherDone = make(chan struct{})
	go func() {
		defer close(d.watcherDone)
		reconcileDRAResourceSlices(watcherCtx, reconcilerClient, d.nodeGroup, devices)
	}()
	// Ensure the reconciler goroutine is always stopped even if a subsequent Setup step fails with t.Fatal.
	t.Cleanup(d.stopWatcher)
}

func (d *draTestEnv) stopWatcher() {
	d.stopWatcherOnce.Do(func() {
		d.cancelWatcher()
		<-d.watcherDone
	})
}

func (d *draTestEnv) createDeviceClass(ctx context.Context, t *testing.T, client klient.Client, name, celExpr string) *resourcev1.DeviceClass {
	t.Helper()
	dc := &resourcev1.DeviceClass{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
		Spec: resourcev1.DeviceClassSpec{
			Selectors: []resourcev1.DeviceSelector{
				{
					CEL: &resourcev1.CELDeviceSelector{
						Expression: celExpr,
					},
				},
			},
		},
	}
	if err := client.Resources().Create(ctx, dc); err != nil {
		t.Fatalf("failed to create DeviceClass %s: %v", name, err)
	}
	d.deviceClasses = append(d.deviceClasses, dc)
	return dc
}

func (d *draTestEnv) createClaimTemplate(ctx context.Context, t *testing.T, client klient.Client, name, namespace, deviceClassName string, count int64) *resourcev1.ResourceClaimTemplate {
	t.Helper()
	rct := &resourcev1.ResourceClaimTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: resourcev1.ResourceClaimTemplateSpec{
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{
						{
							Name: draClaimRequestName,
							Exactly: &resourcev1.ExactDeviceRequest{
								DeviceClassName: deviceClassName,
								AllocationMode:  resourcev1.DeviceAllocationModeExactCount,
								Count:           count,
							},
						},
					},
				},
			},
		},
	}
	if err := client.Resources().Create(ctx, rct); err != nil {
		t.Fatalf("failed to create ResourceClaimTemplate %s: %v", name, err)
	}
	d.claimTemplates = append(d.claimTemplates, rct)
	return rct
}

func (d *draTestEnv) teardown(ctx context.Context, client klient.Client, pods []*corev1.Pod, replicaSets []*appsv1.ReplicaSet) {
	d.stopWatcher()

	for _, rs := range replicaSets {
		// Use Foreground propagation so waiting for the ReplicaSet to disappear guarantees
		// all of its owned pods have also been deleted.
		_ = client.Resources().Delete(ctx, rs, resources.WithDeletePropagation(string(metav1.DeletePropagationForeground)))
	}
	_ = waitForReplicaSetsDeleted(ctx, client, replicaSets, testCfg.PodDeletionTimeout)

	for _, pod := range pods {
		_ = client.Resources().Delete(ctx, pod)
	}
	_ = WaitForPodsDeleted(ctx, client, pods, testCfg.PodDeletionTimeout)

	for _, rct := range d.claimTemplates {
		_ = client.Resources().Delete(ctx, rct)
	}
	for _, dc := range d.deviceClasses {
		_ = client.Resources().Delete(ctx, dc)
	}

	_ = CleanUpNodeGroup(ctx, client, d.nodeGroup)
	deleteDRAResourceSlices(ctx, client)
}

func waitForReplicaSetsDeleted(ctx context.Context, client klient.Client, replicaSets []*appsv1.ReplicaSet, timeout time.Duration) error {
	return wait.For(func(ctx context.Context) (done bool, err error) {
		for _, rs := range replicaSets {
			current := &appsv1.ReplicaSet{}
			err := client.Resources().Get(ctx, rs.Name, rs.Namespace, current)
			if err == nil {
				return false, nil
			}
			if !apierrors.IsNotFound(err) {
				return false, err
			}
		}
		return true, nil
	}, wait.WithTimeout(timeout), wait.WithInterval(1*time.Second), wait.WithImmediate(), wait.WithContext(ctx))
}

func newDRATestPod(name, namespace, claimTemplateName string) *corev1.Pod {
	pod := NewTestPod(name, namespace)
	pod.Spec.NodeSelector = map[string]string{
		testCfg.NodeGroupLabelKey: testCfg.DRANodeGroup,
	}
	pod.Spec.ResourceClaims = []corev1.PodResourceClaim{
		{
			Name:                      draPodClaimName,
			ResourceClaimTemplateName: ptr.To(claimTemplateName),
		},
	}
	pod.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{
		{
			Name: draPodClaimName,
		},
	}
	return pod
}

func newDRATestReplicaSet(name, namespace string, replicas int32, claimTemplateName, labelKey, labelVal string) *appsv1.ReplicaSet {
	rs := NewTestReplicaSet(name, namespace, replicas, 0.05, 0.02, labelKey, labelVal)
	rs.Spec.Template.Spec.NodeSelector = map[string]string{
		testCfg.NodeGroupLabelKey: testCfg.DRANodeGroup,
	}
	rs.Spec.Template.Spec.ResourceClaims = []corev1.PodResourceClaim{
		{
			Name:                      draPodClaimName,
			ResourceClaimTemplateName: ptr.To(claimTemplateName),
		},
	}
	rs.Spec.Template.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{
		{
			Name: draPodClaimName,
		},
	}
	return rs
}

// draTemplateDevices returns the devices of the template ResourceSlice in draTemplateSliceFile.
func draTemplateDevices() ([]resourcev1.Device, error) {
	data, err := os.ReadFile(draTemplateSliceFile)
	if err != nil {
		return nil, err
	}
	slice := &resourcev1.ResourceSlice{}
	if err := yaml.UnmarshalStrict(data, slice); err != nil {
		return nil, fmt.Errorf("failed to decode %s: %w", draTemplateSliceFile, err)
	}
	if slice.Spec.Driver != draDriverName {
		return nil, fmt.Errorf("%s has driver %q, want %q", draTemplateSliceFile, slice.Spec.Driver, draDriverName)
	}
	return slice.Spec.Devices, nil
}

func ensureNodeResourceSlice(ctx context.Context, client klient.Client, node *corev1.Node, devices []resourcev1.Device) error {
	copiedDevices := make([]resourcev1.Device, len(devices))
	for i := range devices {
		devices[i].DeepCopyInto(&copiedDevices[i])
	}

	slice := &resourcev1.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name: node.Name + "-slice",
			Labels: map[string]string{
				draSliceLabelKey: draDriverName,
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: "v1",
					Kind:       "Node",
					Name:       node.Name,
					UID:        node.UID,
				},
			},
		},
		Spec: resourcev1.ResourceSliceSpec{
			Driver:   draDriverName,
			NodeName: ptr.To(node.Name),
			Pool: resourcev1.ResourcePool{
				Name:               node.Name + "-pool",
				Generation:         1,
				ResourceSliceCount: 1,
			},
			Devices: copiedDevices,
		},
	}
	err := client.Resources().Create(ctx, slice)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func reconcileDRAResourceSlices(ctx context.Context, client klient.Client, nodeGroup string, devices []resourcev1.Device) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	reconcileOnce := func() {
		nodeList := &corev1.NodeList{}
		if err := client.Resources().List(ctx, nodeList); err != nil {
			return
		}
		sliceList := &resourcev1.ResourceSliceList{}
		if err := client.Resources().List(ctx, sliceList); err != nil {
			return
		}
		existingSlices := make(map[string]struct{}, len(sliceList.Items))
		for i := range sliceList.Items {
			existingSlices[sliceList.Items[i].Name] = struct{}{}
		}
		for i := range nodeList.Items {
			node := &nodeList.Items[i]
			if node.Labels[testCfg.NodeGroupLabelKey] != nodeGroup || node.DeletionTimestamp != nil {
				continue
			}
			if _, exists := existingSlices[node.Name+"-slice"]; exists {
				continue
			}
			_ = ensureNodeResourceSlice(ctx, client, node, devices)
		}
	}

	reconcileOnce()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reconcileOnce()
		}
	}
}

func deleteDRAResourceSlices(ctx context.Context, client klient.Client) {
	sliceList := &resourcev1.ResourceSliceList{}
	if err := client.Resources().List(ctx, sliceList); err != nil {
		return
	}
	for i := range sliceList.Items {
		s := &sliceList.Items[i]
		if s.Labels[draSliceLabelKey] == draDriverName || s.Spec.Driver == draDriverName {
			_ = client.Resources().Delete(ctx, s)
		}
	}
}

func TestDRAScaleUpAndScaleDownEmptyNode(t *testing.T) {
	ns := testEnv.EnvConf().Namespace()
	draEnv := newDRATestEnv()
	dcName := envconf.RandomName("dra-class", 14)
	rctName := envconf.RandomName("dra-rct", 14)
	pod := newDRATestPod("dra-basic-pod", ns, rctName)

	feature := features.New("DRA Scale Up And Scale Down Empty Node").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.setup(ctx, t, client)
			draEnv.createDeviceClass(ctx, t, client, dcName, fmt.Sprintf("device.driver == %q", draDriverName))
			draEnv.createClaimTemplate(ctx, t, client, rctName, ns, dcName, 1)
			return ctx
		}).
		Assess("scale up from zero for DRA pod and scale down empty node after deletion", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}

			if err := client.Resources().Create(ctx, pod); err != nil {
				t.Fatalf("failed to create DRA pod: %v", err)
			}

			if err := WaitForPodEvent(ctx, client, pod, "TriggeredScaleUp", testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("TriggeredScaleUp event not found: %v", err)
			}

			// The node group starts empty, so this scale-up is planned from the template devices.
			if err := WaitForNodesReady(ctx, client, draEnv.nodeGroup, 1, testCfg.NodeReadyTimeout); err != nil {
				t.Fatalf("cluster did not scale up to 1 node in %s: %v", draEnv.nodeGroup, err)
			}

			if err := WaitForPodScheduled(ctx, client, pod, testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("DRA pod was not scheduled: %v", err)
			}

			// Delete the DRA pod and verify CA scales the empty DRA node back down to zero.
			if err := client.Resources().Delete(ctx, pod); err != nil {
				t.Fatalf("failed to delete DRA pod: %v", err)
			}
			if err := WaitForPodDeleted(ctx, client, pod, testCfg.PodDeletionTimeout); err != nil {
				t.Fatalf("DRA pod was not deleted: %v", err)
			}

			if err := WaitForNodeCount(ctx, client, draEnv.nodeGroup, 0, testCfg.ScaleDownTimeout); err != nil {
				t.Fatalf("empty DRA node was not scaled down to zero: %v", err)
			}

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.teardown(ctx, client, []*corev1.Pod{pod}, nil)
			return ctx
		}).
		Feature()

	testEnv.Test(t, feature)
}

func TestDRAScaleUpMultiplePodsBinpacking(t *testing.T) {
	ns := testEnv.EnvConf().Namespace()
	draEnv := newDRATestEnv()
	dcName := envconf.RandomName("dra-class", 14)
	rctName := envconf.RandomName("dra-rct", 14)

	// Each node exposes 2 devices and each pod requests 1 device, so 3 pods require exactly
	// 2 new nodes.
	var pods []*corev1.Pod
	for i := 1; i <= 3; i++ {
		pods = append(pods, newDRATestPod(fmt.Sprintf("dra-binpack-pod-%d", i), ns, rctName))
	}

	feature := features.New("DRA Scale Up Multiple Pods Binpacking").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.setup(ctx, t, client)
			draEnv.createDeviceClass(ctx, t, client, dcName, fmt.Sprintf("device.driver == %q", draDriverName))
			draEnv.createClaimTemplate(ctx, t, client, rctName, ns, dcName, 1)
			return ctx
		}).
		Assess("binpack 3 single-device pods onto exactly 2 new two-device nodes", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}

			for _, pod := range pods {
				if err := client.Resources().Create(ctx, pod); err != nil {
					t.Fatalf("failed to create pod %s: %v", pod.Name, err)
				}
			}

			if err := WaitForNodesReady(ctx, client, draEnv.nodeGroup, 2, testCfg.NodeReadyTimeout); err != nil {
				t.Fatalf("cluster did not scale up to 2 nodes in %s: %v", draEnv.nodeGroup, err)
			}

			if err := WaitForPodsScheduled(ctx, client, pods, testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("DRA pods were not scheduled: %v", err)
			}

			if err := WaitForNodeCountConsistently(ctx, client, draEnv.nodeGroup, 2, testCfg.NoScaleUpWindow); err != nil {
				t.Fatalf("unexpected node count change after DRA binpacking scale-up: %v", err)
			}

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.teardown(ctx, client, pods, nil)
			return ctx
		}).
		Feature()

	testEnv.Test(t, feature)
}

func TestDRAScaleUpUnsatisfiableClaim(t *testing.T) {
	ns := testEnv.EnvConf().Namespace()
	draEnv := newDRATestEnv()
	dcName := envconf.RandomName("dra-class", 14)
	rctName := envconf.RandomName("dra-rct", 14)
	pod := newDRATestPod("dra-unsatisfiable-pod", ns, rctName)

	feature := features.New("DRA Scale Up Unsatisfiable Claim").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			// The template devices offer model="gpu-a", while the DeviceClass requires model="gpu-b".
			draEnv.setup(ctx, t, client)
			celExpr := fmt.Sprintf("device.driver == %q && device.attributes[%q].model == %q", draDriverName, draDriverName, "gpu-b")
			draEnv.createDeviceClass(ctx, t, client, dcName, celExpr)
			draEnv.createClaimTemplate(ctx, t, client, rctName, ns, dcName, 1)
			return ctx
		}).
		Assess("do not scale up when no template device satisfies the DRA claim", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}

			if err := client.Resources().Create(ctx, pod); err != nil {
				t.Fatalf("failed to create DRA pod: %v", err)
			}

			if err := WaitForPodEvent(ctx, client, pod, "NotTriggerScaleUp", testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("NotTriggerScaleUp event not found: %v", err)
			}

			if err := WaitForNodeCountConsistently(ctx, client, draEnv.nodeGroup, 0, testCfg.NoScaleUpWindow); err != nil {
				t.Fatalf("cluster unexpectedly scaled up for unsatisfiable DRA claim: %v", err)
			}

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.teardown(ctx, client, []*corev1.Pod{pod}, nil)
			return ctx
		}).
		Feature()

	testEnv.Test(t, feature)
}

func TestDRAScaleDownDrainRelocation(t *testing.T) {
	ns := testEnv.EnvConf().Namespace()
	draEnv := newDRATestEnv()
	dcName := envconf.RandomName("dra-class", 14)
	rctName := envconf.RandomName("dra-rct", 14)

	const (
		rsLabelKey = "app"
		rsLabelVal = "dra-drain-rs"
	)

	// Each node exposes 2 devices. We place:
	// 1. fillerPod (1 device) -> triggers Node A (1 node total).
	// 2. ReplicaSet with 1 replica (1 device, safe-to-evict=true) -> lands on Node A (2/2 devices).
	// 3. Scale ReplicaSet to 2 replicas -> triggers Node B (2 nodes total), 2nd replica lands on Node B (1/2 devices).
	// 4. Delete fillerPod -> Node A and Node B each run 1 ReplicaSet pod (1/2 = 0.5 <= scale-down threshold).
	// 5. CA drains one node, relocates its DRA pod onto the other DRA node, and scales down to 1 node.
	fillerPod := newDRATestPod("dra-drain-filler", ns, rctName)
	rs := newDRATestReplicaSet("dra-drain-rs", ns, 1, rctName, rsLabelKey, rsLabelVal)

	feature := features.New("DRA Scale Down Drain And Relocation").
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.setup(ctx, t, client)
			draEnv.createDeviceClass(ctx, t, client, dcName, fmt.Sprintf("device.driver == %q", draDriverName))
			draEnv.createClaimTemplate(ctx, t, client, rctName, ns, dcName, 1)
			return ctx
		}).
		Assess("drain underutilized DRA node and relocate pod onto another DRA node", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}

			// Step 1: Create fillerPod to scale up Node A from zero.
			if err := client.Resources().Create(ctx, fillerPod); err != nil {
				t.Fatalf("failed to create filler pod: %v", err)
			}
			if err := WaitForNodesReady(ctx, client, draEnv.nodeGroup, 1, testCfg.NodeReadyTimeout); err != nil {
				t.Fatalf("cluster did not scale up to 1 node: %v", err)
			}
			if err := WaitForPodScheduled(ctx, client, fillerPod, testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("filler pod was not scheduled: %v", err)
			}

			// Step 2: Create ReplicaSet with 1 replica; it fits on Node A's second device.
			if err := client.Resources().Create(ctx, rs); err != nil {
				t.Fatalf("failed to create ReplicaSet: %v", err)
			}
			if err := WaitForPodsWithLabelScheduled(ctx, client, ns, rsLabelKey, rsLabelVal, 1, testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("first ReplicaSet DRA pod was not scheduled: %v", err)
			}

			// Step 3: Scale ReplicaSet to 2 replicas; Node A is full (2/2 devices), so CA adds Node B.
			err = wait.For(func(ctx context.Context) (bool, error) {
				current := &appsv1.ReplicaSet{}
				if err := client.Resources().Get(ctx, rs.Name, rs.Namespace, current); err != nil {
					return false, err
				}
				current.Spec.Replicas = ptr.To(int32(2))
				err := client.Resources().Update(ctx, current)
				if apierrors.IsConflict(err) {
					return false, nil
				}
				return err == nil, err
			}, wait.WithTimeout(15*time.Second), wait.WithInterval(200*time.Millisecond), wait.WithImmediate(), wait.WithContext(ctx))
			if err != nil {
				t.Fatalf("failed to scale ReplicaSet to 2 replicas: %v", err)
			}

			if err := WaitForNodesReady(ctx, client, draEnv.nodeGroup, 2, testCfg.NodeReadyTimeout); err != nil {
				t.Fatalf("cluster did not scale up to 2 nodes: %v", err)
			}
			if err := WaitForPodsWithLabelScheduled(ctx, client, ns, rsLabelKey, rsLabelVal, 2, testCfg.PodSchedulingTimeout); err != nil {
				t.Fatalf("second ReplicaSet DRA pod was not scheduled: %v", err)
			}

			// Step 4: Delete fillerPod so both DRA nodes have 1/2 devices allocated (50% <= threshold).
			if err := client.Resources().Delete(ctx, fillerPod); err != nil {
				t.Fatalf("failed to delete filler pod: %v", err)
			}
			if err := WaitForPodDeleted(ctx, client, fillerPod, testCfg.PodDeletionTimeout); err != nil {
				t.Fatalf("filler pod was not deleted: %v", err)
			}

			// Step 5: Wait for CA to drain one DRA node and scale down from 2 nodes to 1.
			if err := WaitForNodeCount(ctx, client, draEnv.nodeGroup, 1, testCfg.ScaleDownTimeout); err != nil {
				t.Fatalf("cluster did not consolidate DRA nodes from 2 to 1: %v", err)
			}

			// Verify both ReplicaSet pods are scheduled on the single remaining DRA node.
			err = wait.For(func(ctx context.Context) (bool, error) {
				podList := &corev1.PodList{}
				if err := client.Resources(ns).List(ctx, podList); err != nil {
					return false, err
				}
				scheduledNodes := map[string]int{}
				scheduledCount := 0
				for _, p := range podList.Items {
					if p.Labels[rsLabelKey] == rsLabelVal && p.DeletionTimestamp == nil && p.Spec.NodeName != "" {
						scheduledNodes[p.Spec.NodeName]++
						scheduledCount++
					}
				}
				return scheduledCount == 2 && len(scheduledNodes) == 1, nil
			}, wait.WithTimeout(testCfg.PodSchedulingTimeout), wait.WithInterval(1*time.Second), wait.WithImmediate(), wait.WithContext(ctx))
			if err != nil {
				t.Fatalf("expected both ReplicaSet DRA pods to be consolidated onto one node: %v", err)
			}

			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			client, err := cfg.NewClient()
			if err != nil {
				t.Fatal(err)
			}
			draEnv.teardown(ctx, client, []*corev1.Pod{fillerPod}, []*appsv1.ReplicaSet{rs})
			return ctx
		}).
		Feature()

	testEnv.Test(t, feature)
}
