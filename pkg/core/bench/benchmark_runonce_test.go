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

package bench

import (
	"context"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"runtime/trace"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	apimachineryruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	apimachinerywatch "k8s.io/apimachinery/pkg/watch"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	k8s_testing "k8s.io/client-go/testing"
	"k8s.io/component-base/featuregate"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/features"
	ctrl "sigs.k8s.io/controller-runtime"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/builder"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core"
	"sigs.k8s.io/cluster-autoscaler/pkg/debuggingsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/test/integration"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func init() {
	// Bump the default channel size of fake watchers (from default of 100)
	// to avoid "panic: channel full" during large benchmarks.
	// When simulating thousands of node deletions, corresponding delete events
	// are written synchronously to the watcher's result channel. Since tests
	// don't always actively drain these events synchronously, a larger channel
	// buffer prevents the channel from filling up and causing benchmark failures.
	apimachinerywatch.DefaultChanSize = 20000
}

// Benchmark evaluates the performance of the Cluster Autoscaler's primary control loop (RunOnce).
//
// It's intended for:
// 1.  Comparative Analysis: Detect performance regressions or improvements in core logic.
// 2.  Regression Testing: Ensure key scalability metrics (time complexity) remain stable.
// 3.  Profiling: Provide a noise-free environment for CPU profiling of the RunOnce loop.
//
// To achieve stable and reproducible results, this benchmark introduces several synthetic
// conditions that differ from a production environment:
//
// -   Fake Client & Provider: API latency, network conditions, and rate limits are completely absent.
// -   Synthetic Workloads: Pods and Nodes are homogeneous or algorithmically generated, which
//     may not fully represent the complexity of real-world cluster states.
// -   Garbage Collection is DISABLED during the timed RunOnce execution. This eliminates
//     memory management noise but means results do not reflect GC overhead or pause times.
// -   klog is SILENCED to remove I/O and locking overhead. Real-world logging costs are ignored.
// -   Event Recording is a NO-OP. The cost of generating and sending events is excluded.
//
// Because of these simplifications, absolute timing numbers from this benchmark should NOT
// be interpreted as expected production latency. They are strictly relative metrics for
// comparing code versions.

const (
	nodeCPU   = 10000
	nodeMem   = 10000
	maxNGSize = 10000
	maxCores  = nodeCPU * maxNGSize
	maxMem    = nodeMem * maxNGSize

	ngName = "ng1"
)

var (
	runOnceCpuProfile = flag.String("profile-cpu", "", "If set, the benchmark writes a CPU profile to this file, covering the RunOnce execution during the first iteration.")
	runOnceTrace      = flag.String("trace", "", "If set, the benchmark writes an execution trace to this file, covering the RunOnce execution during the first iteration.")
	withGC            = flag.Bool("gc", true, "If set to false, the benchmark disables garbage collection to stabilize the runtime.")
)

type scenario struct {
	// setup initializes the cluster state before the benchmarked RunOnce call.
	setup func(*integration.FakeSet) error
	// verify checks the cluster state after the RunOnce call to ensure correctness.
	verify func(*integration.FakeSet) error
	// config allows overriding default autoscaling options for this scenario.
	config func(*config.AutoscalingOptions)
	// warmupLoops is the number of untimed RunOnce calls made on the same autoscaler before the
	// benchmarked one, to measure a steady-state loop (with whatever state is reused across
	// loops) rather than the first loop after startup.
	warmupLoops int
}

// run executes the benchmark for a given scenario. It handles environment stabilization,
// profiling, and repeated execution of the RunOnce loop.
func (s scenario) run(b *testing.B) {
	b.StopTimer()

	if !flag.Parsed() {
		flag.Parse()
	}

	// Silence klog during benchmark to avoid output noise and focus on performance.
	// It is recommended to occasionally re-enable logging during development to verify that
	// the benchmarked code isn't producing unexpected log messages.
	klog.LogToStderr(false)
	klog.SetOutput(io.Discard)
	ctrl.SetLogger(klog.Background())

	// Set scheduler feature gates from the options, the same as the CA binary does at startup.
	opts := defaultCAOptions()
	if s.config != nil {
		s.config(&opts)
	}
	setFeatureGate(b, features.InterPodAffinityHostnameFastPath, opts.InterPodAffinityHostnameFastPath)

	if !*withGC {
		// Disable automatic Garbage Collection during the timed portion of the benchmark
		// to minimize variance and ensure that CPU profiles focus on the RunOnce logic.
		// This approach prioritizes identifying performance regressions in the core
		// logic over measuring absolute throughput in a production-like GC environment.
		oldGC := debug.SetGCPercent(-1)
		defer debug.SetGCPercent(oldGC)
	}

	var fProf, fTrace *os.File
	if *runOnceCpuProfile != "" {
		var err error
		fProf, err = os.Create(*runOnceCpuProfile)
		if err != nil {
			b.Fatalf("Failed to create cpu profile file: %v", err)
		}
		defer func() {
			if err := fProf.Close(); err != nil {
				b.Errorf("Failed to close cpu profile file: %v", err)
			}
		}()
	}
	if *runOnceTrace != "" {
		var err error
		fTrace, err = os.Create(*runOnceTrace)
		if err != nil {
			b.Fatalf("Failed to create trace file: %v", err)
		}
		defer func() {
			if err := fTrace.Close(); err != nil {
				b.Errorf("Failed to close trace file: %v", err)
			}
		}()
	}

	for i := 0; i < b.N; i++ {
		s.runIteration(b, i, fProf, fTrace)
	}
}

func (s scenario) runIteration(b *testing.B, i int, fProf, fTrace *os.File) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clusterFakes := newClusterFakes()
	if err := s.setup(clusterFakes); err != nil {
		b.Fatalf("setup failed: %v", err)
	}
	autoscaler := newAutoscaler(ctx, b, s, clusterFakes)
	for range s.warmupLoops {
		if err := autoscaler.RunOnce(b.Context(), time.Now().Add(10*time.Second)); err != nil {
			b.Fatalf("warm-up RunOnce failed: %v", err)
		}
	}

	// Manually trigger GC before the timed section to ensure a clean state
	// for each iteration.
	runtime.GC()

	if i == 0 {
		if fProf != nil {
			if err := pprof.StartCPUProfile(fProf); err != nil {
				b.Fatalf("Failed to start cpu profile: %v", err)
			}
		}
		if fTrace != nil {
			if err := trace.Start(fTrace); err != nil {
				b.Fatalf("Failed to start trace: %v", err)
			}
		}
	}

	b.StartTimer()
	err := autoscaler.RunOnce(b.Context(), time.Now().Add(10*time.Second))
	b.StopTimer()

	if i == 0 {
		if fProf != nil {
			pprof.StopCPUProfile()
		}
		if fTrace != nil {
			trace.Stop()
		}
	}

	if err != nil {
		b.Fatalf("RunOnce failed: %v", err)
	}

	if s.verify != nil {
		if err := s.verify(clusterFakes); err != nil {
			b.Fatalf("verify failed: %v", err)
		}
	}
}

// setFeatureGate sets a feature gate on the default gate until the benchmark finishes. It's used
// instead of featuretesting.SetFeatureGateDuringTest, which logs every change through b.Logf,
// and benchmarks always print that output.
func setFeatureGate(b *testing.B, f featuregate.Feature, value bool) {
	gate := utilfeature.DefaultMutableFeatureGate
	if gate.Enabled(f) == value {
		return
	}
	setter := gate.(featuregate.MutableFeatureGateWithLogger)
	wasSet := gate.ExplicitlySet(f)
	// The zero value klog.Logger discards everything.
	if err := setter.SetFromMapWithLogger(klog.Logger{}, map[string]bool{string(f): value}); err != nil {
		b.Fatalf("Failed to set feature gate %s=%v: %v", f, value, err)
	}
	b.Cleanup(func() {
		var err error
		if wasSet {
			err = setter.SetFromMapWithLogger(klog.Logger{}, map[string]bool{string(f): !value})
		} else {
			err = gate.ResetFeatureValueToDefault(f)
		}
		if err != nil {
			b.Errorf("Failed to restore feature gate %s: %v", f, err)
		}
	})
}

// newClusterFakes initializes a fake cluster with predefined resource limits.
func newClusterFakes() *integration.FakeSet {
	clusterFakes := integration.NewSimpleFakeSet()
	clusterFakes.CloudProvider.SetResourceLimit(cloudprovider.ResourceNameCores, 0, maxCores)
	clusterFakes.CloudProvider.SetResourceLimit(cloudprovider.ResourceNameMemory, 0, maxMem)
	return clusterFakes
}

// newAutoscaler constructs a core.Autoscaler instance configured for the given scenario.
func newAutoscaler(ctx context.Context, b *testing.B, s scenario, clusterFakes *integration.FakeSet) core.Autoscaler {
	opts := defaultCAOptions()
	if s.config != nil {
		s.config(&opts)
	}

	ds := debuggingsnapshot.NewDebuggingSnapshotter(false)
	mgr := integration.MustCreateControllerRuntimeMgr(b)

	ftkc := &fastTaintingKubeClient{taintedNodes: make(map[string]bool)}
	ftkc.registerReactors(clusterFakes.KubeClient)

	kubeClients := ca_context.NewAutoscalingKubeClients(ctx, opts, clusterFakes.KubeClient, clusterFakes.InformerFactory)
	kubeClients.Recorder = &noOpRecorder{}

	wrappedCloudProvider := &fastScaleUpCloudProvider{
		CloudProvider: clusterFakes.CloudProvider,
	}

	a, _, err := builder.New(opts).
		WithDebuggingSnapshotter(ds).
		WithManager(mgr).
		WithKubeClient(clusterFakes.KubeClient).
		WithAutoscalingKubeClients(kubeClients).
		WithInformerFactory(clusterFakes.InformerFactory).
		WithCloudProvider(wrappedCloudProvider).
		WithPodObserver(clusterFakes.PodObserver).Build(ctx)
	if err != nil {
		b.Fatalf("Failed to build: %v", err)
	}
	return a
}

// noOpRecorder is a dummy implementation of record.EventRecorder that discards all events.
// Benchmark workloads generate a lot of events in a short period
// which results in event drops and noise in the logs.
type noOpRecorder struct{}

func (n *noOpRecorder) Event(_ apimachineryruntime.Object, _, _, _ string)                    {}
func (n *noOpRecorder) Eventf(_ apimachineryruntime.Object, _, _, _ string, _ ...interface{}) {}
func (n *noOpRecorder) AnnotatedEventf(_ apimachineryruntime.Object, _ map[string]string, _, _, _ string, _ ...interface{}) {
}

// defaultCAOptions returns the standard autoscaling configuration used as a baseline for benchmarks.
func defaultCAOptions() config.AutoscalingOptions {
	opts := config.DefaultAutoscalingOptions()
	opts.NodeGroupDefaults.ScaleDownUnneededTime = 1 * time.Minute
	opts.NodeGroupDefaults.ScaleDownUnreadyTime = 1 * time.Minute
	opts.MaxBinpackingTime = 60 * time.Second
	opts.MaxNodeGroupBinpackingDuration = 60 * time.Second
	opts.MaxCoresTotal = maxCores
	opts.MaxMemoryTotal = maxMem
	opts.MaxNodesTotal = maxNGSize
	// Disable the post-taint sleep so background node deletion goroutines from one
	// RunOnce iteration do not wake up during the next one and skew results.
	opts.NodeDeleteDelayAfterTaint = 0
	// In a homogeneous benchmark environment, any node is a valid fit.
	// Higher parallelism causes a race condition where multiple workers perform
	// redundant Filter checks before the first success can trigger cancellation.
	// This introduces lock contention on CycleState and massive variance (±20%)
	// depending on Go scheduler non-determinism. We set it to 1 to ensure
	// deterministic, sequential evaluation and stable profiling results.
	opts.PredicateParallelism = 1
	opts.WriteStatusConfigMap = false
	return opts
}

// fastScaleUpNodeGroup does not simulate a real scale up by creating new Node objects.
// Instead, it only increases the artificial targetSize counter in the fake cloud provider.
// This is used in benchmarks to eliminate the noise introduced by node object creation
// and management in the fake cloud provider, which is not relevant for evaluating
// the autoscaler's scale-up logic and target size calculations.
type fastScaleUpNodeGroup struct {
	*testprovider.NodeGroup
}

func (f *fastScaleUpNodeGroup) IncreaseSize(ctx context.Context, delta int) error {
	return f.DecreaseTargetSize(ctx, -delta)
}

// fastScaleUpCloudProvider is a wrapper around the fake cloud provider that uses
// fastScaleUpNodeGroup to bypass node creation during scale-up, reducing CPU profile noise.
type fastScaleUpCloudProvider struct {
	*testprovider.CloudProvider
}

func (f *fastScaleUpCloudProvider) NodeGroups(ctx context.Context) []cloudprovider.NodeGroup {
	groups := f.CloudProvider.NodeGroups(ctx)
	result := make([]cloudprovider.NodeGroup, len(groups))
	for i, g := range groups {
		ng := g.(*testprovider.NodeGroup)
		fg := &fastScaleUpNodeGroup{NodeGroup: ng}
		result[i] = fg
	}
	return result
}

func (f *fastScaleUpCloudProvider) GetNodeGroup(id string) *fastScaleUpNodeGroup {
	g := f.CloudProvider.GetNodeGroup(id)
	if g == nil {
		return nil
	}
	ng := g.(*testprovider.NodeGroup)
	fg := &fastScaleUpNodeGroup{NodeGroup: ng}
	return fg
}

// fastTaintingKubeClient tracks nodes that were artificially tainted in-memory to bypass
// the overhead of full API server round-trips and complex object tracking in the fake client.
type fastTaintingKubeClient struct {
	mu           sync.Mutex
	taintedNodes map[string]bool
}

func (c *fastTaintingKubeClient) registerReactors(client *fake.Clientset) {
	fake := &client.Fake
	fake.PrependReactor("update", "nodes", func(action k8s_testing.Action) (handled bool, ret apimachineryruntime.Object, err error) {
		node := action.(k8s_testing.UpdateAction).GetObject().(*corev1.Node)
		if taints.HasToBeDeletedTaint(node) {
			c.mu.Lock()
			c.taintedNodes[node.Name] = true
			c.mu.Unlock()
		}
		return true, node, nil
	})

	fake.PrependReactor("get", "nodes", func(action k8s_testing.Action) (handled bool, ret apimachineryruntime.Object, err error) {
		name := action.(k8s_testing.GetAction).GetName()
		c.mu.Lock()
		isTainted := c.taintedNodes[name]
		c.mu.Unlock()

		if !isTainted {
			return false, nil, nil
		}

		obj, err := client.Tracker().Get(action.GetResource(), action.GetNamespace(), name)
		if err != nil {
			return true, nil, err
		}
		node := obj.(*corev1.Node).DeepCopy()
		if !taints.HasToBeDeletedTaint(node) {
			node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
				Key:    taints.ToBeDeletedTaint,
				Value:  fmt.Sprint(time.Now().Unix()),
				Effect: corev1.TaintEffectNoSchedule,
			})
		}
		return true, node, nil
	})

	fake.PrependReactor("list", "nodes", func(action k8s_testing.Action) (handled bool, ret apimachineryruntime.Object, err error) {
		gvr := action.GetResource()
		ns := action.GetNamespace()
		gvk := schema.GroupVersionKind{Group: "", Version: "v1", Kind: "Node"}
		obj, err := client.Tracker().List(gvr, gvk, ns)
		if err != nil {
			return true, nil, err
		}
		list := obj.(*corev1.NodeList).DeepCopy()
		c.mu.Lock()
		defer c.mu.Unlock()
		for i := range list.Items {
			node := &list.Items[i]
			if c.taintedNodes[node.Name] {
				if !taints.HasToBeDeletedTaint(node) {
					node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{
						Key:    taints.ToBeDeletedTaint,
						Value:  fmt.Sprint(time.Now().Unix()),
						Effect: corev1.TaintEffectNoSchedule,
					})
				}
			}
		}
		return true, list, nil
	})
}

// setupScaleUp prepares a scenario that triggers a scale-up for the specified number of nodes
// by creating a corresponding number of unschedulable pods.
// Each node is designed to fit 50 pods.
//
// For simplicity, this scenario uses a single node group where both pods and nodes are homogeneous.
// The pods are created individually without a controller (e.g., Deployment or ReplicaSet),
// ensuring they do not follow the optimized scale-up path for pod groups.
func setupScaleUp(nodes int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithTemplate(framework.NewNodeInfo(nTemplate, nil)),
			testprovider.WithNGSize(0, maxNGSize),
		)

		const podsPerNode = 50
		for i := range nodes * podsPerNode {
			podName := fmt.Sprintf("pod-%d", i)
			cpu := int64(nodeCPU / podsPerNode)
			mem := int64(nodeMem / podsPerNode)
			pod := BuildTestPod(podName, cpu, mem, MarkUnschedulable())
			clusterFakes.K8s.AddPod(pod)
		}
		return nil
	}
}

// setupScaleUpDRA prepares a scenario that triggers a scale-up for the specified number of nodes
// by creating a corresponding number of unschedulable pods requesting DRA resources.
func setupScaleUpDRA(nodes int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		deviceClass := &resourceapi.DeviceClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "default-class",
			},
		}
		_, err := clusterFakes.KubeClient.ResourceV1().DeviceClasses().Create(context.Background(), deviceClass, metav1.CreateOptions{})
		if err != nil {
			return err
		}

		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		const podsPerNode = 8
		devices := make([]resourceapi.Device, podsPerNode)
		for j := 0; j < podsPerNode; j++ {
			devices[j] = resourceapi.Device{Name: fmt.Sprintf("gpu-%d", j)}
		}

		driverName := "gpu.nvidia.com"
		nodeNameStr := "n-template"
		nodeSlice := &resourceapi.ResourceSlice{
			ObjectMeta: metav1.ObjectMeta{
				Name: "rs-template",
				UID:  "rs-template-uid",
			},
			Spec: resourceapi.ResourceSliceSpec{
				NodeName: &nodeNameStr,
				Driver:   driverName,
				Pool: resourceapi.ResourcePool{
					Name:               "n-template",
					ResourceSliceCount: 1,
				},
				Devices: devices,
			},
		}

		clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithTemplate(framework.NewNodeInfo(nTemplate, []*resourceapi.ResourceSlice{nodeSlice})),
			testprovider.WithNGSize(0, maxNGSize),
		)

		totalPods := nodes * podsPerNode
		for i := 0; i < totalPods; i++ {
			podName := fmt.Sprintf("pod-dra-%d", i)
			claimName := fmt.Sprintf("claim-%d", i)
			// Allocate half of the available cpu and mem resources.
			// This is an extra check if DRA logic works correctly.
			// To make the DRA devices the deciding factor of scale up.
			cpu := int64(nodeCPU / (podsPerNode * 2))
			mem := int64(nodeMem / (podsPerNode * 2))

			pod := BuildTestPod(podName, cpu, mem, MarkUnschedulable(), WithResourceClaim(claimName, claimName, ""))

			expression := fmt.Sprintf(`device.driver == "%s"`, driverName)
			claim := &resourceapi.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      claimName,
					Namespace: "default",
					UID:       types.UID(claimName),
				},
				Spec: resourceapi.ResourceClaimSpec{
					Devices: resourceapi.DeviceClaim{
						Requests: []resourceapi.DeviceRequest{
							{
								Name: "req-0",
								Exactly: &resourceapi.ExactDeviceRequest{
									DeviceClassName: "default-class",
									Selectors:       []resourceapi.DeviceSelector{{CEL: &resourceapi.CELDeviceSelector{Expression: expression}}},
									AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
									Count:           1,
								},
							},
						},
					},
				},
			}

			clusterFakes.K8s.AddPod(pod)

			_, err = clusterFakes.KubeClient.ResourceV1().ResourceClaims("default").Create(context.Background(), claim, metav1.CreateOptions{})
			if err != nil {
				return err
			}
		}
		return nil
	}
}

// labelNodeHostnames sets a unique kubernetes.io/hostname label on every existing node, so that
// hostname-scoped (anti)affinity terms can match on them. Simulated scale-up nodes get theirs
// from the node template sanitizer.
func labelNodeHostnames(clusterFakes *integration.FakeSet) {
	for _, node := range clusterFakes.K8s.Nodes().Items {
		node.Labels[corev1.LabelHostname] = node.Name
		clusterFakes.K8s.UpdateNode(&node)
	}
}

// setupScaleUpAntiAffinity prepares a large stable cluster with resident anti-affinity pods and
// a mixed pending burst: schedulable pods that fit on existing free capacity, and spread pods
// with required hostname anti-affinity to each other that fit only on new nodes. Every simulated
// placement reads the affinity node lists, and every spread pod placed during binpacking updates
// them, all against a cluster-sized node list.
func setupScaleUpAntiAffinity(existingNodes, schedulablePods, spreadPods int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		ng := clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithNodes(nTemplate, existingNodes),
			testprovider.WithNGSize(0, maxNGSize),
		)
		labelNodeHostnames(clusterFakes)

		// One filler pod per node at 60% utilisation, leaving 40% free.
		for i := range existingNodes {
			podName := fmt.Sprintf("pod-fill-%d", i)
			pod := BuildTestPod(podName, int64(nodeCPU*6/10), int64(nodeMem*6/10))
			pod.Spec.NodeName = fmt.Sprintf("%s-node-%d", ng.Id(), i)
			clusterFakes.K8s.AddPod(pod)
		}

		// Resident anti-affinity pods on every 20th node keep the affinity node lists non-empty.
		antiAffinityLabels := map[string]string{"app": "anti-affinity-app"}
		for i := 0; i < existingNodes; i += 20 {
			podName := fmt.Sprintf("pod-aa-%d", i)
			pod := BuildTestPod(podName, int64(nodeCPU/10), int64(nodeMem/10),
				WithLabels(antiAffinityLabels), WithPodHostnameAntiAffinity(antiAffinityLabels))
			pod.Spec.NodeName = fmt.Sprintf("%s-node-%d", ng.Id(), i)
			clusterFakes.K8s.AddPod(pod)
		}

		// Pending pods at 1% of node resources each. They fit on existing free capacity, so
		// they are filtered out as schedulable rather than triggering a scale-up.
		for i := range schedulablePods {
			podName := fmt.Sprintf("pod-pending-%d", i)
			pod := BuildTestPod(podName, int64(nodeCPU/100), int64(nodeMem/100), MarkUnschedulable())
			clusterFakes.K8s.AddPod(pod)
		}

		// Pending spread pods at 45% of node resources with required hostname anti-affinity to
		// each other. They don't fit in the 40% free on existing nodes, and the anti-affinity
		// allows only one per new node, so each spread pod scales up one node.
		spreadLabels := map[string]string{"app": "spread-app"}
		for i := range spreadPods {
			podName := fmt.Sprintf("pod-spread-%d", i)
			pod := BuildTestPod(podName, int64(nodeCPU*45/100), int64(nodeMem*45/100), MarkUnschedulable(),
				WithLabels(spreadLabels), WithPodHostnameAntiAffinity(spreadLabels))
			clusterFakes.K8s.AddPod(pod)
		}
		return nil
	}
}

// setupScaleDown60Percent prepares a scenario where the workload is reduced such
// that it fits on 40% of the existing nodes, triggering a 60% scale-down.
// Each node starts with 40 pods, each consuming 1% of the node's resources,
// resulting in 40% utilization per node.
func setupScaleDown60Percent(nodesCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		ng := clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithNodes(nTemplate, nodesCount),
			testprovider.WithNGSize(0, maxNGSize),
		)

		// Create 40 pods per node.
		// Each pod uses 1% of a node's resources, leading to 40% utilization.
		for i := range nodesCount * 40 {
			podName := fmt.Sprintf("pod-%d", i)
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i%nodesCount) // testprovider.WithNodes() names Nodes in this format.
			cpu := int64(nodeCPU / 100)
			mem := int64(nodeMem / 100)
			pod := BuildTestPod(podName, cpu, mem)
			pod.Spec.NodeName = nodeName
			if pod.Annotations == nil {
				pod.Annotations = make(map[string]string)
			}
			pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "true"
			clusterFakes.K8s.AddPod(pod)
		}

		return nil
	}
}

// setupScaleDownAntiAffinity prepares a scale-down scenario on a large cluster where every 10th
// node hosts a non-evictable pod with required hostname anti-affinity, so the affinity node
// lists are read and invalidated for every pod rescheduled during drain simulation, against a
// cluster-sized node list. Another 10% of nodes host an evictable anti-affinity pod, so pods with
// anti-affinity are also moved during drain simulation.
func setupScaleDownAntiAffinity(nodesCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		ng := clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithNodes(nTemplate, nodesCount),
			testprovider.WithNGSize(0, maxNGSize),
		)
		labelNodeHostnames(clusterFakes)

		// Create 20 pods per node.
		// Each pod uses 1% of a node's resources, leading to 20% utilization.
		for i := range nodesCount * 20 {
			podName := fmt.Sprintf("pod-%d", i)
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i%nodesCount)
			cpu := int64(nodeCPU / 100)
			mem := int64(nodeMem / 100)
			pod := BuildTestPod(podName, cpu, mem)
			pod.Spec.NodeName = nodeName
			if pod.Annotations == nil {
				pod.Annotations = make(map[string]string)
			}
			pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "true"
			clusterFakes.K8s.AddPod(pod)
		}

		// Anti-affinity pods use 20% of node resources and aren't safe-to-evict,
		// so their nodes are never scaled down.
		antiAffinityLabels := map[string]string{"app": "anti-affinity-app"}
		for i := 0; i < nodesCount; i += 10 {
			podName := fmt.Sprintf("pod-aa-%d", i)
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i)
			pod := BuildTestPod(podName, int64(nodeCPU/5), int64(nodeMem/5),
				WithLabels(antiAffinityLabels), WithPodHostnameAntiAffinity(antiAffinityLabels))
			pod.Spec.NodeName = nodeName
			clusterFakes.K8s.AddPod(pod)
		}

		// Evictable anti-affinity pods use 1% of node resources and sit on drainable nodes, so
		// they're rescheduled during drain simulation, at most one per destination node.
		evictableAntiAffinityLabels := map[string]string{"app": "evictable-anti-affinity-app"}
		for i := 5; i < nodesCount; i += 10 {
			podName := fmt.Sprintf("pod-eaa-%d", i)
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i)
			pod := BuildTestPod(podName, int64(nodeCPU/100), int64(nodeMem/100),
				WithLabels(evictableAntiAffinityLabels), WithPodHostnameAntiAffinity(evictableAntiAffinityLabels))
			pod.Spec.NodeName = nodeName
			pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "true"
			clusterFakes.K8s.AddPod(pod)
		}
		return nil
	}
}

// setupScaleDownDRA60Percent prepares a scenario where the workload is reduced such
// that it fits on 40% of the existing nodes, triggering a 60% scale-down, using DRA.
// Each node starts with 4 pods and has 10 DRA devices, meaning 40% device utilization.
func setupScaleDownDRA60Percent(nodesCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		deviceClass := &resourceapi.DeviceClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: "default-class",
			},
		}
		_, err := clusterFakes.KubeClient.ResourceV1().DeviceClasses().Create(context.Background(), deviceClass, metav1.CreateOptions{})
		if err != nil {
			return err
		}

		nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
		SetNodeReadyState(nTemplate, true, time.Now())

		ng := clusterFakes.CloudProvider.AddNodeGroup(ngName,
			testprovider.WithNodes(nTemplate, nodesCount),
			testprovider.WithNGSize(0, maxNGSize),
		)

		driverName := "gpu.nvidia.com"
		const devicesPerNode = 10
		const podsPerNode = 4

		// Create ResourceSlice for each node.
		for i := 0; i < nodesCount; i++ {
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i)

			devices := make([]resourceapi.Device, devicesPerNode)
			for j := 0; j < devicesPerNode; j++ {
				devices[j] = resourceapi.Device{Name: fmt.Sprintf("gpu-%d", j)}
			}

			nodeSlice := &resourceapi.ResourceSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: fmt.Sprintf("rs-%s", nodeName),
					UID:  types.UID(fmt.Sprintf("rs-%s-uid", nodeName)),
				},
				Spec: resourceapi.ResourceSliceSpec{
					NodeName: &nodeName,
					Driver:   driverName,
					Pool: resourceapi.ResourcePool{
						Name:               nodeName,
						ResourceSliceCount: 1,
					},
					Devices: devices,
				},
			}

			_, err = clusterFakes.KubeClient.ResourceV1().ResourceSlices().Create(context.Background(), nodeSlice, metav1.CreateOptions{})
			if err != nil {
				return err
			}
		}

		// Create 4 pods per node.
		// Each pod uses 1 DRA device, with CPU and Mem configured such that DRA remains the deciding factor of scale down.
		for i := range nodesCount * podsPerNode {
			podName := fmt.Sprintf("pod-dra-%d", i)
			nodeName := fmt.Sprintf("%s-node-%d", ng.Id(), i%nodesCount)
			claimName := fmt.Sprintf("claim-%d", i)

			// Allocate half of the available cpu and mem resources when packed with max devices.
			// To make the DRA devices the deciding factor of scale down.
			cpu := int64(nodeCPU / (devicesPerNode * 2))
			mem := int64(nodeMem / (devicesPerNode * 2))

			pod := BuildTestPod(podName, cpu, mem, WithResourceClaim(claimName, claimName, ""))
			pod.Spec.NodeName = nodeName
			if pod.Annotations == nil {
				pod.Annotations = make(map[string]string)
			}
			pod.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] = "true"

			expression := fmt.Sprintf(`device.driver == "%s"`, driverName)
			claim := &resourceapi.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{
					Name:      claimName,
					Namespace: "default",
					UID:       types.UID(claimName),
				},
				Spec: resourceapi.ResourceClaimSpec{
					Devices: resourceapi.DeviceClaim{
						Requests: []resourceapi.DeviceRequest{
							{
								Name: "req-0",
								Exactly: &resourceapi.ExactDeviceRequest{
									DeviceClassName: "default-class",
									Selectors:       []resourceapi.DeviceSelector{{CEL: &resourceapi.CELDeviceSelector{Expression: expression}}},
									AllocationMode:  resourceapi.DeviceAllocationModeExactCount,
									Count:           1,
								},
							},
						},
					},
				},
				Status: resourceapi.ResourceClaimStatus{
					Allocation: &resourceapi.AllocationResult{
						Devices: resourceapi.DeviceAllocationResult{
							Results: []resourceapi.DeviceRequestAllocationResult{
								{
									Driver:  driverName,
									Request: "req-0",
									Pool:    nodeName,
									Device:  fmt.Sprintf("gpu-%d", i/nodesCount), // distribute devices per node
								},
							},
						},
						NodeSelector: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchFields: []corev1.NodeSelectorRequirement{
									{
										Key:      "metadata.name",
										Operator: corev1.NodeSelectorOpIn,
										Values:   []string{nodeName},
									},
								},
							}},
						},
					},
					ReservedFor: []resourceapi.ResourceClaimConsumerReference{
						{
							APIGroup: "",
							Resource: "pods",
							Name:     podName,
							UID:      types.UID(podName),
						},
					},
				},
			}

			clusterFakes.K8s.AddPod(pod)

			_, err = clusterFakes.KubeClient.ResourceV1().ResourceClaims("default").Create(context.Background(), claim, metav1.CreateOptions{})
			if err != nil {
				return err
			}
		}

		return nil
	}
}

const (
	poolLabel        = "example.com/pool"
	excludedPool     = "excluded"
	antiAffinityApps = 20
)

// withPodHostnameTopologySpread adds a hostname topology spread constraint (maxSkew 1,
// DoNotSchedule) on the pods matching labels, the alternative to WithPodHostnameAntiAffinity for
// spreading replicas over nodes. It makes the PodTopologySpread PreFilter count the pods of every
// node.
func withPodHostnameTopologySpread(labels map[string]string) func(*corev1.Pod) {
	return func(pod *corev1.Pod) {
		pod.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{
			MaxSkew:           1,
			TopologyKey:       corev1.LabelHostname,
			WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector:     &metav1.LabelSelector{MatchLabels: maps.Clone(labels)},
		}}
	}
}

// addFullNodesWithAntiAffinityPods adds nodesCount nodes with the given labels to the ngName node
// group, each filled with podsPerNode pods (using all of its resources) spread over
// antiAffinityApps apps with hostname anti-affinity. Nodes get their own hostname label, like
// real nodes.
func addFullNodesWithAntiAffinityPods(clusterFakes *integration.FakeSet, nodesCount, podsPerNode int, labels map[string]string) {
	nTemplate := BuildTestNode("n-template", nodeCPU, nodeMem)
	// Nodes that became ready less than a minute ago aren't used as templates for their node
	// group, see MixedTemplateNodeInfoProvider.
	SetNodeReadyState(nTemplate, true, time.Now().Add(-2*time.Minute))
	maps.Copy(nTemplate.Labels, labels)
	clusterFakes.CloudProvider.AddNodeGroup(ngName,
		testprovider.WithNodes(nTemplate, nodesCount),
		testprovider.WithNGSize(0, maxNGSize),
	)
	labelNodeHostnames(clusterFakes)

	for i := range nodesCount * podsPerNode {
		appLabels := map[string]string{"app": fmt.Sprintf("app-%d", i%antiAffinityApps)}
		pod := BuildTestPod(fmt.Sprintf("pod-%d", i), int64(nodeCPU/podsPerNode), int64(nodeMem/podsPerNode),
			WithNodeName(fmt.Sprintf("%s-node-%d", ngName, i/podsPerNode)), WithLabels(appLabels), WithPodHostnameAntiAffinity(appLabels))
		// The fake client doesn't set ResourceVersions, the API server always does.
		pod.ResourceVersion = "1"
		clusterFakes.K8s.AddPod(pod)
	}
}

// setupScaleUpExcludedNodeGroups prepares a scale-up in a cluster where most pods use hostname
// anti-affinity and most node groups can't be used by the pending pods: their template nodes
// carry a label the pending pods exclude with a required node affinity (e.g. another node pool,
// instance type or architecture).
//
// The existing nodes are full, and the pending pods are pendingApps ReplicaSets of
// replicasPerApp pods spread one per node by pendingPodSpread (WithPodHostnameAntiAffinity or
// withPodHostnameTopologySpread), so the scale-up adds replicasPerApp nodes to ngName. A pending
// pod uses 1/20 of a node, so with fewer than 20 apps, the scale-up would add fewer nodes if
// pendingPodSpread didn't spread them.
func setupScaleUpExcludedNodeGroups(nodesCount, excludedNodeGroups, pendingApps, replicasPerApp int, pendingPodSpread func(labels map[string]string) func(*corev1.Pod)) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		addFullNodesWithAntiAffinityPods(clusterFakes, nodesCount, 10, map[string]string{poolLabel: "general"})

		for i := range excludedNodeGroups {
			template := BuildTestNode(fmt.Sprintf("excluded-template-%d", i), nodeCPU, nodeMem)
			SetNodeReadyState(template, true, time.Now())
			template.Labels[poolLabel] = excludedPool
			clusterFakes.CloudProvider.AddNodeGroup(excludedNodeGroupName(i),
				testprovider.WithTemplate(framework.NewNodeInfo(template, nil)),
				testprovider.WithNGSize(0, maxNGSize),
			)
		}

		for app := range pendingApps {
			appName := fmt.Sprintf("pending-app-%d", app)
			appLabels := map[string]string{"app": appName}
			for r := range replicasPerApp {
				pod := BuildTestPod(fmt.Sprintf("%s-%d", appName, r), nodeCPU/20, nodeMem/20, MarkUnschedulable(),
					WithControllerOwnerRef(appName, "ReplicaSet", types.UID(appName)), WithLabels(appLabels), pendingPodSpread(appLabels))
				pod.ResourceVersion = "1"
				if pod.Spec.Affinity == nil {
					pod.Spec.Affinity = &corev1.Affinity{}
				}
				pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{{Key: poolLabel, Operator: corev1.NodeSelectorOpNotIn, Values: []string{excludedPool}}},
					}}},
				}
				clusterFakes.K8s.AddPod(pod)
			}
		}
		return nil
	}
}

// excludedNodeGroupName returns the name of the i-th node group that
// setupScaleUpExcludedNodeGroups adds for the excluded pool.
func excludedNodeGroupName(i int) string {
	return fmt.Sprintf("excluded-%d", i)
}

// setupSteadyState prepares a cluster with nothing to do: nodes are full, so there is nothing
// to scale down, and there are no pending pods. Combined with warmupLoops, it measures the
// fixed per-loop cost of building the cluster snapshot and evaluating scale-down candidates.
func setupSteadyState(nodesCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		addFullNodesWithAntiAffinityPods(clusterFakes, nodesCount, 10, nil)
		return nil
	}
}

// setupSteadyStateDaemonSets prepares a cluster with nothing to do, nodeGroups node groups and
// daemonSetCount DaemonSets. Only ngName has nodes (full, so there is nothing to scale down).
// The other node groups are empty: their template nodes come from the cloud provider without
// DaemonSet pods, so every loop works out which DaemonSets would run on each of them.
//
// Like real node pools, the templates differ in architecture, pool label and pool taint. The
// DaemonSets tolerate the pool taints and select nodes with a required node affinity: 4 in 5
// exclude one of the pools, the others run on all of them.
func setupSteadyStateDaemonSets(nodesCount, nodeGroups, daemonSetCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		addFullNodesWithAntiAffinityPods(clusterFakes, nodesCount, 10, map[string]string{poolLabel: "general", corev1.LabelArchStable: "amd64"})

		const pools = 4
		for i := range nodeGroups - 1 {
			pool := fmt.Sprintf("pool-%d", i%pools)
			template := BuildTestNode(fmt.Sprintf("pool-template-%d", i), nodeCPU, nodeMem)
			SetNodeReadyState(template, true, time.Now())
			template.Labels[corev1.LabelArchStable] = []string{"amd64", "arm64"}[i%2]
			template.Labels[poolLabel] = pool
			template.Spec.Taints = []corev1.Taint{{Key: poolLabel, Value: pool, Effect: corev1.TaintEffectNoSchedule}}
			clusterFakes.CloudProvider.AddNodeGroup(fmt.Sprintf("pool-ng-%d", i),
				testprovider.WithTemplate(framework.NewNodeInfo(template, nil)),
				testprovider.WithNGSize(0, maxNGSize),
			)
		}

		for i := range daemonSetCount {
			name := fmt.Sprintf("ds-%d", i)
			podLabels := map[string]string{"app": name}
			podSpec := BuildTestPod(name, nodeCPU/100, nodeMem/100).Spec
			podSpec.Tolerations = []corev1.Toleration{{Key: poolLabel, Operator: corev1.TolerationOpExists}}
			podSpec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"amd64", "arm64"}},
						{Key: poolLabel, Operator: corev1.NodeSelectorOpNotIn, Values: []string{fmt.Sprintf("pool-%d", i%(pools+1))}},
					},
				}}},
			}}
			ds := &appsv1.DaemonSet{
				// The fake client doesn't set Generation, the API server always does.
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kube-system", UID: types.UID(name), Generation: 1},
				Spec: appsv1.DaemonSetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: podLabels},
					Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: podLabels}, Spec: podSpec},
				},
			}
			if _, err := clusterFakes.KubeClient.AppsV1().DaemonSets(ds.Namespace).Create(context.Background(), ds, metav1.CreateOptions{}); err != nil {
				return err
			}
		}
		return nil
	}
}

// verifyTargetSize returns a verification function that checks if the node group's target size
// matches the expected value.
func verifyTargetSize(expectedTargetSize int) func(*integration.FakeSet) error {
	return verifyNodeGroupTargetSize(ngName, expectedTargetSize)
}

// verifyNodeGroupTargetSize returns a verification function that checks if the target size of
// the nodeGroup node group matches the expected value.
func verifyNodeGroupTargetSize(nodeGroup string, expectedTargetSize int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		ng := clusterFakes.CloudProvider.GetNodeGroup(nodeGroup)
		if ng == nil {
			return fmt.Errorf("nodegroup %s not found", nodeGroup)
		}
		targetSize, err := ng.TargetSize(context.Background())
		if err != nil {
			return err
		}
		if targetSize != expectedTargetSize {
			return fmt.Errorf("expected target size %d for nodegroup %s, got %d", expectedTargetSize, nodeGroup, targetSize)
		}
		return nil
	}
}

// verifyExcludedNodeGroupsNotScaledUp returns a verification function that checks that the
// excludedNodeGroups node groups of setupScaleUpExcludedNodeGroups exist and still have a target
// size of 0.
func verifyExcludedNodeGroupsNotScaledUp(excludedNodeGroups int) func(*integration.FakeSet) error {
	verifiers := make([]func(*integration.FakeSet) error, excludedNodeGroups)
	for i := range excludedNodeGroups {
		verifiers[i] = verifyNodeGroupTargetSize(excludedNodeGroupName(i), 0)
	}
	return verifyAll(verifiers...)
}

// verifyToBeDeleted returns a verification function that checks if the number of nodes
// marked with the ToBeDeleted taint matches the expected count.
func verifyToBeDeleted(expectedDeletedSize int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		nodes := clusterFakes.K8s.Nodes()
		toBeDeleted := 0
		for _, n := range nodes.Items {
			if taints.HasToBeDeletedTaint(&n) {
				toBeDeleted++
			}
		}

		if toBeDeleted == expectedDeletedSize {
			return nil
		}

		return fmt.Errorf("invalid number of deleted nodes, got: %v, expected: %v", toBeDeleted, expectedDeletedSize)
	}
}

// verifyDaemonSetsListed returns a verification function that checks that the informers the
// autoscaler reads from list the expected number of DaemonSets, so that a scenario relying on
// them doesn't silently measure a cluster without any.
func verifyDaemonSetsListed(expectedCount int) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		daemonSets, err := clusterFakes.InformerFactory.Apps().V1().DaemonSets().Lister().List(labels.Everything())
		if err != nil {
			return err
		}
		if len(daemonSets) != expectedCount {
			return fmt.Errorf("expected %d DaemonSets, got %d", expectedCount, len(daemonSets))
		}
		return nil
	}
}

// verifyAll returns a verification function that runs each of verifiers in turn and returns the
// first error.
func verifyAll(verifiers ...func(*integration.FakeSet) error) func(*integration.FakeSet) error {
	return func(clusterFakes *integration.FakeSet) error {
		for _, verify := range verifiers {
			if err := verify(clusterFakes); err != nil {
				return err
			}
		}
		return nil
	}
}

func BenchmarkRunOnceScaleUp(b *testing.B) {
	s := scenario{
		setup:  setupScaleUp(1000),
		verify: verifyTargetSize(1000),
		config: func(opts *config.AutoscalingOptions) {
			opts.MaxNodesPerScaleUp = maxNGSize
			// Disable scaledown to isolate scaleup behavior in
			// BenchmarkRunOnceScaleUp* benchmarks for more accurate results.
			opts.ScaleDownEnabled = false
		},
	}
	s.run(b)
}

func BenchmarkRunOnceScaleUpDRA(b *testing.B) {
	s := scenario{
		setup:  setupScaleUpDRA(500),
		verify: verifyTargetSize(500),
		config: func(opts *config.AutoscalingOptions) {
			opts.MaxNodesPerScaleUp = maxNGSize
			// Disable scaledown to isolate scaleup behavior in
			// BenchmarkRunOnceScaleUp* benchmarks for more accurate results.
			opts.ScaleDownEnabled = false
		},
	}
	s.run(b)
}

func BenchmarkRunOnceScaleUpAntiAffinity(b *testing.B) {
	const existingNodes = 3000
	const schedulablePods = 5000
	const spreadPods = 500
	s := scenario{
		setup:  setupScaleUpAntiAffinity(existingNodes, schedulablePods, spreadPods),
		verify: verifyTargetSize(existingNodes + spreadPods),
		config: func(opts *config.AutoscalingOptions) {
			opts.MaxNodesPerScaleUp = maxNGSize
			opts.InterPodAffinityHostnameFastPath = true
			// Disable scaledown to isolate scaleup behavior in
			// BenchmarkRunOnceScaleUp* benchmarks for more accurate results.
			opts.ScaleDownEnabled = false
		},
	}
	s.run(b)
}

func BenchmarkRunOnceScaleDown(b *testing.B) {
	s := scenario{
		setup:  setupScaleDown60Percent(2000),
		verify: verifyToBeDeleted(1200),
		config: func(opts *config.AutoscalingOptions) {
			opts.NodeGroupDefaults.ScaleDownUnneededTime = 0
			opts.MaxScaleDownParallelism = 2000
			opts.MaxDrainParallelism = 2000
			opts.ScaleDownDelayAfterAdd = 0
			opts.ScaleDownNonEmptyCandidatesCount = 2000
			opts.ScaleDownSimulationTimeout = 60 * time.Second
		},
	}
	s.run(b)
}

func BenchmarkRunOnceScaleDownAntiAffinity(b *testing.B) {
	s := scenario{
		setup: setupScaleDownAntiAffinity(2000),
		// 1800 drainable nodes at 20%, plus 200 evictable anti-affinity pods at 1%, repack into 242 of them
		// + spare capacity on the non-evictable anti-affinity nodes -> 1558 drained.
		verify: verifyToBeDeleted(1558),
		config: func(opts *config.AutoscalingOptions) {
			opts.NodeGroupDefaults.ScaleDownUnneededTime = 0
			opts.MaxScaleDownParallelism = 2000
			opts.MaxDrainParallelism = 2000
			opts.ScaleDownDelayAfterAdd = 0
			opts.ScaleDownNonEmptyCandidatesCount = 2000
			opts.ScaleDownSimulationTimeout = 60 * time.Second
			opts.InterPodAffinityHostnameFastPath = true
		},
	}
	s.run(b)
}

func BenchmarkRunOnceScaleDownDRA(b *testing.B) {
	s := scenario{
		setup:  setupScaleDownDRA60Percent(800),
		verify: verifyToBeDeleted(480),
		config: func(opts *config.AutoscalingOptions) {
			opts.NodeGroupDefaults.ScaleDownUnneededTime = 0
			opts.MaxScaleDownParallelism = 2000
			opts.MaxDrainParallelism = 2000
			opts.ScaleDownDelayAfterAdd = 0
			opts.ScaleDownNonEmptyCandidatesCount = 2000
			opts.ScaleDownSimulationTimeout = 60 * time.Second
		},
	}
	s.run(b)
}

// BenchmarkRunOnceScaleUpExcludedNodeGroups measures a scale-up where 100 node groups can't be
// used by the pending pods because of their node affinity, with the InterPodAffinityHostnameFastPath
// gate off.
func BenchmarkRunOnceScaleUpExcludedNodeGroups(b *testing.B) {
	const nodes, excludedNodeGroups, pendingApps, replicasPerApp = 500, 100, 10, 20
	s := scenario{
		setup:  setupScaleUpExcludedNodeGroups(nodes, excludedNodeGroups, pendingApps, replicasPerApp, WithPodHostnameAntiAffinity),
		verify: verifyAll(verifyTargetSize(nodes+replicasPerApp), verifyExcludedNodeGroupsNotScaledUp(excludedNodeGroups)),
		config: func(opts *config.AutoscalingOptions) {
			// Disable scaledown to isolate scaleup behavior in
			// BenchmarkRunOnceScaleUp* benchmarks for more accurate results.
			opts.ScaleDownEnabled = false
			opts.MaxNodesPerScaleUp = maxNGSize
			// Most of the cost is in InterPodAffinity's PreFilter, which the fast path removes.
			opts.InterPodAffinityHostnameFastPath = false
		},
	}
	s.run(b)
}

// BenchmarkRunOnceScaleUpExcludedNodeGroupsTopologySpread is BenchmarkRunOnceScaleUpExcludedNodeGroups
// with the pending pods spread over nodes by a topology spread constraint instead of anti-affinity,
// and with the InterPodAffinityHostnameFastPath gate on (--enable-inter-pod-affinity-hostname-fast-path).
// The fast path removes most of the InterPodAffinity PreFilter cost of the existing pods'
// hostname anti-affinity, but not the PodTopologySpread PreFilter one.
func BenchmarkRunOnceScaleUpExcludedNodeGroupsTopologySpread(b *testing.B) {
	const nodes, excludedNodeGroups, pendingApps, replicasPerApp = 500, 100, 10, 20
	s := scenario{
		setup:  setupScaleUpExcludedNodeGroups(nodes, excludedNodeGroups, pendingApps, replicasPerApp, withPodHostnameTopologySpread),
		verify: verifyAll(verifyTargetSize(nodes+replicasPerApp), verifyExcludedNodeGroupsNotScaledUp(excludedNodeGroups)),
		config: func(opts *config.AutoscalingOptions) {
			// Disable scaledown to isolate scaleup behavior in
			// BenchmarkRunOnceScaleUp* benchmarks for more accurate results.
			opts.ScaleDownEnabled = false
			opts.MaxNodesPerScaleUp = maxNGSize
			opts.InterPodAffinityHostnameFastPath = true
		},
	}
	s.run(b)
}

// BenchmarkRunOnceSteadyState measures a loop with nothing to do, after a first loop on the
// same autoscaler: the fixed cost paid on every loop.
func BenchmarkRunOnceSteadyState(b *testing.B) {
	s := scenario{
		setup:       setupSteadyState(2000),
		verify:      verifyToBeDeleted(0),
		warmupLoops: 1,
		config: func(opts *config.AutoscalingOptions) {
			opts.ScaleDownEnabled = true
			opts.ScaleDownDelayAfterAdd = 0
			opts.NodeGroupDefaults.ScaleDownUnneededTime = 0
		},
	}
	s.run(b)
}

// BenchmarkRunOnceSteadyStateDaemonSets measures a loop with nothing to do, after a first loop
// on the same autoscaler, in a cluster with 400 node groups (all but one empty) and 50
// DaemonSets: the fixed cost of building template nodes on every loop.
func BenchmarkRunOnceSteadyStateDaemonSets(b *testing.B) {
	const nodes, nodeGroups, daemonSets = 100, 400, 50
	s := scenario{
		setup:       setupSteadyStateDaemonSets(nodes, nodeGroups, daemonSets),
		verify:      verifyAll(verifyToBeDeleted(0), verifyDaemonSetsListed(daemonSets)),
		warmupLoops: 1,
		config: func(opts *config.AutoscalingOptions) {
			opts.ScaleDownEnabled = true
			opts.ScaleDownDelayAfterAdd = 0
			opts.NodeGroupDefaults.ScaleDownUnneededTime = 0
		},
	}
	s.run(b)
}
