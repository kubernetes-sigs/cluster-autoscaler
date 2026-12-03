/*
Copyright 2024 The Kubernetes Authors.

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

package framework

import (
	"context"
	"fmt"
	"testing"
	"unsafe"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/klog/v2"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	scheduler_config_latest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	schedulerimpl "k8s.io/kubernetes/pkg/scheduler/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestNodeInfo(t *testing.T) {
	nodeName := "test-node"
	node := test.BuildTestNode(nodeName, 1000, 1024)
	pods := []*apiv1.Pod{
		// Use pods requesting host-ports to make sure that NodeInfo fields other than node and Pods also
		// get set correctly (in this case - the UsedPorts field).
		test.BuildTestPod("hostport-pod-0", 100, 16, test.WithHostPort(1337)),
		test.BuildTestPod("hostport-pod-1", 100, 16, test.WithHostPort(1338)),
		test.BuildTestPod("hostport-pod-2", 100, 16, test.WithHostPort(1339)),
		test.BuildTestPod("regular-pod-0", 100, 16),
		test.BuildTestPod("regular-pod-1", 100, 16),
		test.BuildTestPod("regular-pod-2", 100, 16),
	}
	schedulerNodeInfo := newSchedNodeInfo(node, pods)
	slices := []*resourceapi.ResourceSlice{
		{
			ObjectMeta: v1.ObjectMeta{
				Name: "test-node-slice-0",
			},
			Spec: resourceapi.ResourceSliceSpec{
				NodeName: &nodeName,
				Driver:   "test.driver.com",
				Pool:     resourceapi.ResourcePool{Name: nodeName, Generation: 13, ResourceSliceCount: 2},
				Devices:  []resourceapi.Device{{Name: "device-0"}, {Name: "device-1"}},
			}},
		{
			ObjectMeta: v1.ObjectMeta{
				Name: "test-node-slice-1",
			},
			Spec: resourceapi.ResourceSliceSpec{
				NodeName: &nodeName,
				Driver:   "test.driver.com",
				Pool:     resourceapi.ResourcePool{Name: nodeName, Generation: 13, ResourceSliceCount: 2},
				Devices:  []resourceapi.Device{{Name: "device-2"}, {Name: "device-3"}},
			},
		},
	}

	for _, tc := range []struct {
		testName                string
		modFn                   func() *NodeInfo
		wantSchedNodeInfo       *schedulerimpl.NodeInfo
		wantLocalResourceSlices []*resourceapi.ResourceSlice
		wantPods                []*PodInfo
	}{
		{
			testName: "wrapping via NewNodeInfo",
			modFn: func() *NodeInfo {
				return NewNodeInfo(node, nil, testPodInfos(pods, false)...)
			},
			wantSchedNodeInfo: schedulerNodeInfo,
			wantPods:          testPodInfos(pods, false),
		},
		{
			testName: "wrapping via NewNodeInfo with DRA objects",
			modFn: func() *NodeInfo {
				return NewNodeInfo(node, slices, testPodInfos(pods, true)...)
			},
			wantSchedNodeInfo:       schedulerNodeInfo,
			wantLocalResourceSlices: slices,
			wantPods:                testPodInfos(pods, true),
		},
		{
			testName: "wrapping via NewTestNodeInfo",
			modFn: func() *NodeInfo {
				return NewTestNodeInfo(node, pods...)
			},
			wantSchedNodeInfo: schedulerNodeInfo,
			wantPods:          testPodInfos(pods, false),
		},
		{
			testName: "wrapping via SetNode+AddPod",
			modFn: func() *NodeInfo {
				result := NewNodeInfo(nil, nil)
				result.SetNode(node)
				for _, pod := range pods {
					result.AddPod(NewPodInfo(pod, nil))
				}
				return result
			},
			wantSchedNodeInfo: schedulerNodeInfo,
			wantPods:          testPodInfos(pods, false),
		},
		{
			testName: "wrapping via SetNode+AddPod with DRA objects",
			modFn: func() *NodeInfo {
				result := NewNodeInfo(nil, nil)
				result.LocalResourceSlices = slices
				result.SetNode(node)
				for _, podInfo := range testPodInfos(pods, true) {
					result.AddPod(podInfo)
				}
				return result
			},
			wantSchedNodeInfo:       schedulerNodeInfo,
			wantLocalResourceSlices: slices,
			wantPods:                testPodInfos(pods, true),
		},
		{
			testName: "removing pods",
			modFn: func() *NodeInfo {
				result := NewNodeInfo(node, slices, testPodInfos(pods, true)...)
				for _, pod := range []*apiv1.Pod{pods[0], pods[2], pods[4]} {
					if err := result.RemovePod(klog.Background(), pod); err != nil {
						t.Errorf("RemovePod unexpected error: %v", err)
					}
				}
				return result
			},
			wantSchedNodeInfo:       newSchedNodeInfo(node, []*apiv1.Pod{pods[1], pods[3], pods[5]}),
			wantLocalResourceSlices: slices,
			wantPods:                testPodInfos([]*apiv1.Pod{pods[1], pods[3], pods[5]}, true),
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			wrappedNodeInfo := tc.modFn()
			// Assert that the scheduler NodeInfo object is as expected.
			nodeInfoCmpOpts := NodeInfoCmpOptions()
			if diff := cmp.Diff(tc.wantSchedNodeInfo, wrappedNodeInfo.NodeInfo, nodeInfoCmpOpts...); diff != "" {
				t.Errorf("Scheduler Node Info output differs from expected, diff (-want +got): %s", diff)
			}
			// Assert that the Node() method matches the scheduler object.
			if diff := cmp.Diff(tc.wantSchedNodeInfo.Node(), wrappedNodeInfo.Node()); diff != "" {
				t.Errorf("Node() output differs from expected, diff  (-want +got): %s", diff)
			}
			// Assert that LocalResourceSlices are as expected.
			if diff := cmp.Diff(tc.wantLocalResourceSlices, wrappedNodeInfo.LocalResourceSlices); diff != "" {
				t.Errorf("LocalResourceSlices differ from expected, diff  (-want +got): %s", diff)
			}
			if diff := cmp.Diff(tc.wantPods, wrappedNodeInfo.Pods(), nodeInfoCmpOpts...); diff != "" {
				t.Errorf("Pods() output differs from expected, diff (-want +got): %s", diff)
			}
		})
	}
}

func TestDeepCopyNodeInfo(t *testing.T) {
	nodeName := "node"
	node := test.BuildTestNode(nodeName, 1000, 1000)
	pods := []*PodInfo{
		NewPodInfo(test.BuildTestPod("p1", 80, 0, test.WithNodeName(node.Name)), nil),
		NewPodInfo(test.BuildTestPod("p2", 80, 0, test.WithNodeName(node.Name)), []*resourceapi.ResourceClaim{
			{ObjectMeta: v1.ObjectMeta{Name: "claim1"}, Spec: resourceapi.ResourceClaimSpec{Devices: resourceapi.DeviceClaim{Requests: []resourceapi.DeviceRequest{{Name: "req1"}}}}},
			{ObjectMeta: v1.ObjectMeta{Name: "claim2"}, Spec: resourceapi.ResourceClaimSpec{Devices: resourceapi.DeviceClaim{Requests: []resourceapi.DeviceRequest{{Name: "req2"}}}}},
		}),
	}
	slices := []*resourceapi.ResourceSlice{
		{ObjectMeta: v1.ObjectMeta{Name: "slice1"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &nodeName}},
		{ObjectMeta: v1.ObjectMeta{Name: "slice2"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &nodeName}},
	}

	for _, tc := range []struct {
		testName string
		nodeInfo *NodeInfo
	}{
		{
			testName: "empty NodeInfo",
			nodeInfo: NewNodeInfo(nil, nil),
		},
		{
			testName: "NodeInfo with only Node set",
			nodeInfo: NewNodeInfo(node, nil),
		},
		{
			testName: "NodeInfo with only Pods set",
			nodeInfo: NewNodeInfo(nil, nil, pods...),
		},
		{
			testName: "NodeInfo with both Node and Pods set",
			nodeInfo: NewNodeInfo(node, nil, pods...),
		},
		{
			testName: "NodeInfo with Node, ResourceSlices, and Pods set",
			nodeInfo: NewNodeInfo(node, slices, pods...),
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			// Verify that the contents are identical after copying.
			nodeInfoCopy := tc.nodeInfo.DeepCopy()
			if diff := cmp.Diff(tc.nodeInfo, nodeInfoCopy, NodeInfoCmpOptions()...); diff != "" {
				t.Errorf("nodeInfo differs after DeepCopyNodeInfo, diff (-want +got): %s", diff)
			}

			// Verify that the object addresses changed in the copy.
			if tc.nodeInfo == nodeInfoCopy {
				t.Error("nodeInfo address identical after DeepCopyNodeInfo")
			}
			if tc.nodeInfo.NodeInfo == nodeInfoCopy.NodeInfo {
				t.Error("schedulerimpl.NodeInfo address identical after DeepCopyNodeInfo")
			}
			for i := range len(tc.nodeInfo.LocalResourceSlices) {
				if tc.nodeInfo.LocalResourceSlices[i] == nodeInfoCopy.LocalResourceSlices[i] {
					t.Errorf("%d-th LocalResourceSlice address identical after DeepCopyNodeInfo", i)
				}
			}
			for podIndex := range len(tc.nodeInfo.Pods()) {
				oldPodInfo := tc.nodeInfo.Pods()[podIndex]
				newPodInfo := nodeInfoCopy.Pods()[podIndex]
				if oldPodInfo == newPodInfo {
					t.Errorf("%d-th PodInfo address identical after DeepCopyNodeInfo", podIndex)
				}
				if oldPodInfo.Pod == newPodInfo.Pod {
					t.Errorf("%d-th PodInfo.Pod address identical after DeepCopyNodeInfo", podIndex)
				}
				for claimIndex := range len(newPodInfo.NeededResourceClaims) {
					if oldPodInfo.NeededResourceClaims[claimIndex] == newPodInfo.NeededResourceClaims[claimIndex] {
						t.Errorf("%d-th PodInfo - %d-th NeededResourceClaim address identical after DeepCopyNodeInfo", podIndex, claimIndex)
					}
				}
			}
		})
	}
}

func TestNodeInfoResourceClaims(t *testing.T) {
	node := test.BuildTestNode("node", 1000, 1000)
	pods := []*apiv1.Pod{
		test.BuildTestPod("pod-0", 100, 16),
		test.BuildTestPod("pod-1", 100, 16),
		test.BuildTestPod("pod-2", 100, 16),
	}

	for _, tc := range []struct {
		testName   string
		nodeInfo   *NodeInfo
		wantClaims []*resourceapi.ResourceClaim
	}{
		{
			testName:   "no pods",
			nodeInfo:   NewNodeInfo(node, nil),
			wantClaims: nil,
		},
		{
			testName:   "pods but no claims",
			nodeInfo:   NewNodeInfo(node, nil, testPodInfos(pods, false)...),
			wantClaims: nil,
		},
		{
			testName: "pods with claims, shared claims are not repeated",
			nodeInfo: NewNodeInfo(node, nil, testPodInfos(pods, true)...),
			wantClaims: []*resourceapi.ResourceClaim{
				testClaim("pod-0-claim-0"),
				testClaim("pod-0-claim-1"),
				testClaim("pod-0-claim-2"),
				testClaim("pod-1-claim-0"),
				testClaim("pod-1-claim-1"),
				testClaim("pod-1-claim-2"),
				testClaim("pod-2-claim-0"),
				testClaim("pod-2-claim-1"),
				testClaim("pod-2-claim-2"),
				testClaim("shared-claim-0"),
				testClaim("shared-claim-1"),
				testClaim("shared-claim-2"),
			},
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			claims := tc.nodeInfo.ResourceClaims()
			ignoreClaimOrder := cmpopts.SortSlices(func(c1, c2 *resourceapi.ResourceClaim) bool { return c1.Name < c2.Name })
			if diff := cmp.Diff(tc.wantClaims, claims, ignoreClaimOrder, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("NodeInfo.ResourceClaims(): unexpected output (-want +got): %s", diff)
			}
		})
	}
}

func testPodInfos(pods []*apiv1.Pod, addClaims bool) []*PodInfo {
	var result []*PodInfo
	for _, pod := range pods {
		podInfo := NewPodInfo(pod, nil)
		if addClaims {
			for i := range 3 {
				podInfo.NeededResourceClaims = append(podInfo.NeededResourceClaims, testClaim(fmt.Sprintf("%s-claim-%d", pod.Name, i)))
				podInfo.NeededResourceClaims = append(podInfo.NeededResourceClaims, testClaim(fmt.Sprintf("shared-claim-%d", i)))
			}
		}
		result = append(result, podInfo)
	}
	return result
}

func testClaim(claimName string) *resourceapi.ResourceClaim {
	return &resourceapi.ResourceClaim{
		ObjectMeta: v1.ObjectMeta{Name: claimName, UID: types.UID(claimName)},
		Spec: resourceapi.ResourceClaimSpec{
			Devices: resourceapi.DeviceClaim{
				Requests: []resourceapi.DeviceRequest{
					{Name: "request-0"},
					{Name: "request-1"},
				},
			},
		},
	}
}

func newSchedNodeInfo(node *apiv1.Node, pods []*apiv1.Pod) *schedulerimpl.NodeInfo {
	result := schedulerimpl.NewNodeInfo(pods...)
	result.SetNode(node)
	return result
}

func TestPodInfoCalculateResourceParity(t *testing.T) {
	restartAlways := apiv1.ContainerRestartPolicyAlways
	pods := []*apiv1.Pod{
		test.BuildTestPod("single", 250, 512000),
		test.BuildTestPod("zero-req", 0, 0),
		test.BuildTestPod("missing-req", -1, -1),
		{
			ObjectMeta: v1.ObjectMeta{Name: "multi-sidecar-init"},
			Spec: apiv1.PodSpec{
				Containers: []apiv1.Container{
					{
						Name: "c1",
						Resources: apiv1.ResourceRequirements{
							Requests: apiv1.ResourceList{
								apiv1.ResourceCPU:              resource.MustParse("100m"),
								apiv1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
							},
						},
					},
					{
						Name: "c2",
						Resources: apiv1.ResourceRequirements{
							Requests: apiv1.ResourceList{
								apiv1.ResourceMemory: resource.MustParse("256Mi"),
								"nvidia.com/gpu":     resource.MustParse("1"),
							},
						},
					},
				},
				InitContainers: []apiv1.Container{
					{
						Name:          "sidecar",
						RestartPolicy: &restartAlways,
						Resources: apiv1.ResourceRequirements{
							Requests: apiv1.ResourceList{
								apiv1.ResourceCPU:    resource.MustParse("50m"),
								apiv1.ResourceMemory: resource.MustParse("64Mi"),
							},
						},
					},
					{
						Name: "init-big",
						Resources: apiv1.ResourceRequirements{
							Requests: apiv1.ResourceList{
								apiv1.ResourceCPU:    resource.MustParse("400m"),
								apiv1.ResourceMemory: resource.MustParse("512Mi"),
							},
						},
					},
				},
			},
		},
		{
			ObjectMeta: v1.ObjectMeta{Name: "overhead-pod"},
			Spec: apiv1.PodSpec{
				Overhead: apiv1.ResourceList{
					apiv1.ResourceCPU:    resource.MustParse("50m"),
					apiv1.ResourceMemory: resource.MustParse("32Mi"),
				},
				Containers: []apiv1.Container{
					{
						Name: "c1",
						Resources: apiv1.ResourceRequirements{
							Requests: apiv1.ResourceList{
								apiv1.ResourceCPU:    resource.MustParse("100m"),
								apiv1.ResourceMemory: resource.MustParse("128Mi"),
							},
						},
					},
				},
			},
		},
	}

	for _, pod := range pods {
		t.Run(pod.Name, func(t *testing.T) {
			pi := NewPodInfo(pod, nil)
			want := pi.PodInfo.CalculateResource()
			got := pi.CalculateResource()
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("PodInfo.CalculateResource() mismatch (-want +got): %s", diff)
			}
			// Verify cached second call matches too.
			got2 := pi.CalculateResource()
			if diff := cmp.Diff(want, got2); diff != "" {
				t.Errorf("PodInfo.CalculateResource() cached mismatch (-want +got): %s", diff)
			}
		})
	}
}

func TestNodeInfoSnapshotAndBundledNilMapSafety(t *testing.T) {
	node := test.BuildTestNode("node-a", 4000, 8192)
	restartAlways := apiv1.ContainerRestartPolicyAlways

	hostPortPod := test.BuildTestPod("hp-pod", 100, 128, test.WithHostPort(8080))
	initHostPortPod := test.BuildTestPod("init-hp-pod", 100, 128)
	initHostPortPod.Spec.InitContainers = []apiv1.Container{
		{
			Name:          "sidecar",
			RestartPolicy: &restartAlways,
			Ports:         []apiv1.ContainerPort{{HostPort: 9090, Protocol: apiv1.ProtocolTCP}},
		},
	}
	pvcPod := test.BuildTestPod("pvc-pod", 100, 128)
	pvcPod.Spec.Volumes = []apiv1.Volume{
		{
			Name: "data",
			VolumeSource: apiv1.VolumeSource{
				PersistentVolumeClaim: &apiv1.PersistentVolumeClaimVolumeSource{ClaimName: "claim-1"},
			},
		},
	}
	regularPod := test.BuildTestPod("reg-pod", 100, 128)

	// 1. Nil-node constructors must always produce non-zero Generation.
	if g := NewNodeInfoBundled(nil, nil).GetGeneration(); g == 0 {
		t.Fatalf("NewNodeInfoBundled(nil, nil) produced zero Generation")
	}
	if g := NewNodeInfoFromTemplate(nil, nil, nil, nil).GetGeneration(); g == 0 {
		t.Fatalf("NewNodeInfoFromTemplate(nil, nil, nil, nil) produced zero Generation")
	}

	// 2. Verify AddPod, AddPodInfo, and RemovePod safely materialize UsedPorts & PVCRefCounts
	// on NewNodeInfoBundled, Snapshot, and NewNodeInfoFromTemplate (both fast and fallback).
	templateRegular := NewNodeInfo(node, nil, NewPodInfo(regularPod, nil))
	templateHostPort := NewNodeInfo(node, nil, NewPodInfo(hostPortPod, nil))

	constructors := map[string]func() *NodeInfo{
		"bundled": func() *NodeInfo {
			return NewNodeInfoBundled(node, nil)
		},
		"snapshot": func() *NodeInfo {
			return NewNodeInfoBundled(node, nil).Snapshot().(*NodeInfo)
		},
		"from-template-fast": func() *NodeInfo {
			return NewNodeInfoFromTemplate(templateRegular, node, nil, []schedulerinterface.PodInfo{NewPodInfo(regularPod, nil)})
		},
		"from-template-fallback": func() *NodeInfo {
			return NewNodeInfoFromTemplate(templateHostPort, node, nil, []schedulerinterface.PodInfo{NewPodInfo(hostPortPod, nil)})
		},
	}

	for name, ctor := range constructors {
		t.Run(name, func(t *testing.T) {
			ni := ctor()
			if ni.GetGeneration() == 0 {
				t.Fatalf("%s: expected non-zero Generation", name)
			}
			if ni.ImageStates != nil {
				t.Fatalf("%s: expected nil ImageStates, got %v", name, ni.ImageStates)
			}
			// Add and remove HostPort container pod, sidecar initContainer HostPort pod, and PVC pod.
			for _, p := range []*apiv1.Pod{hostPortPod, initHostPortPod, pvcPod} {
				if name == "from-template-fallback" && p == hostPortPod {
					// Already added by fallback path; remove and re-add via AddPodInfo.
					if err := ni.RemovePod(klog.Background(), p); err != nil {
						t.Fatalf("%s: RemovePod(%s) failed: %v", name, p.Name, err)
					}
					ni.AddPodInfo(NewPodInfo(p, nil))
					continue
				}
				ni.AddPod(NewPodInfo(p, nil))
				if err := ni.RemovePod(klog.Background(), p); err != nil {
					t.Fatalf("%s: RemovePod(%s) failed: %v", name, p.Name, err)
				}
			}
			// Removing a PVC pod from a NodeInfo whose PVCRefCounts was nil must not panic.
			emptyNI := NewNodeInfoBundled(node, nil)
			_ = emptyNI.RemovePod(klog.Background(), pvcPod)

			// NodeInfoCmpOptions must equate nil lazy maps with upstream NewNodeInfo empty maps.
			want := NewNodeInfo(node, nil)
			got := NewNodeInfoBundled(node, nil)
			if diff := cmp.Diff(want, got, NodeInfoCmpOptions()...); diff != "" {
				t.Errorf("NodeInfoCmpOptions mismatch between NewNodeInfo and NewNodeInfoBundled (-want +got): %s", diff)
			}
		})
	}
}

func TestPrepareFastFilterGuards(t *testing.T) {
	unschedPod := test.BuildTestPod("unsched", 100, 128)
	unschedPod.Status.Conditions = []apiv1.PodCondition{
		{Type: apiv1.PodScheduled, Status: apiv1.ConditionFalse, Reason: apiv1.PodReasonUnschedulable},
	}
	if isPodResizeDeferred(unschedPod) {
		t.Errorf("expected isPodResizeDeferred=false for PodScheduled=False pod")
	}

	deferredResizePod := test.BuildTestPod("deferred-resize", 100, 128)
	deferredResizePod.Status.Conditions = []apiv1.PodCondition{
		{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonDeferred},
	}
	if !isPodResizeDeferred(deferredResizePod) {
		t.Errorf("expected isPodResizeDeferred=true for PodResizePending/Deferred pod even with empty Spec.NodeName")
	}

	infeasibleResizePod := test.BuildTestPod("infeasible-resize", 100, 128)
	infeasibleResizePod.Status.Conditions = []apiv1.PodCondition{
		{Type: apiv1.PodResizePending, Status: apiv1.ConditionTrue, Reason: apiv1.PodReasonInfeasible},
	}
	if isPodResizeDeferred(infeasibleResizePod) {
		t.Errorf("expected isPodResizeDeferred=false for PodResizePending/Infeasible pod")
	}

	if podHasComparisonToleration([]apiv1.Toleration{{Key: "k", Operator: apiv1.TolerationOpEqual, Value: "v"}}) {
		t.Errorf("expected podHasComparisonToleration=false for Equal toleration")
	}
	if !podHasComparisonToleration([]apiv1.Toleration{{Key: "k", Operator: apiv1.TolerationOpLt, Value: "5"}}) {
		t.Errorf("expected podHasComparisonToleration=true for Lt toleration")
	}
	if !podHasComparisonToleration([]apiv1.Toleration{{Key: "k", Operator: apiv1.TolerationOpGt, Value: "5"}}) {
		t.Errorf("expected podHasComparisonToleration=true for Gt toleration")
	}
}

func TestPodInfoCachedCPUMemoryRequests(t *testing.T) {
	standardPod := test.BuildTestPod("std", 250, 128*1024*1024)
	if cpu, mem, ok := NewPodInfo(standardPod, nil).CachedCPUMemoryRequests(); !ok || cpu != 250 || mem != 128*1024*1024 {
		t.Fatalf("standardPod CachedCPUMemoryRequests() = (%d, %d, %v), want (250, %d, true)", cpu, mem, ok, 128*1024*1024)
	}

	subMilliCPUPod := &apiv1.Pod{
		ObjectMeta: v1.ObjectMeta{Name: "sub-milli-cpu"},
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{{
				Name: "c1",
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{
						apiv1.ResourceCPU:    resource.MustParse("500u"),
						apiv1.ResourceMemory: resource.MustParse("64Mi"),
					},
				},
			}},
		},
	}
	if _, _, ok := NewPodInfo(subMilliCPUPod, nil).CachedCPUMemoryRequests(); ok {
		t.Fatalf("subMilliCPUPod CachedCPUMemoryRequests() unexpectedly returned ok=true")
	}

	subByteMemPod := &apiv1.Pod{
		ObjectMeta: v1.ObjectMeta{Name: "sub-byte-mem"},
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{{
				Name: "c1",
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{
						apiv1.ResourceCPU:    resource.MustParse("100m"),
						apiv1.ResourceMemory: resource.MustParse("500m"),
					},
				},
			}},
		},
	}
	if _, _, ok := NewPodInfo(subByteMemPod, nil).CachedCPUMemoryRequests(); ok {
		t.Fatalf("subByteMemPod CachedCPUMemoryRequests() unexpectedly returned ok=true")
	}
}

func TestCachedPodResourceSizeAndBundleLifecycle(t *testing.T) {
	if sz := unsafe.Sizeof(cachedPodResource{}); sz > 64 {
		t.Fatalf("sizeof(cachedPodResource) = %d, want <= 64 bytes", sz)
	}

	node := test.BuildTestNode("bundle-node", 4000, 8192)
	node.Status.DeclaredFeatures = []string{"RestartAllContainersOnContainerExits"}
	dsPod := test.BuildTestPod("ds-pod", 100, 128)
	extraPod := test.BuildTestPod("extra-pod", 200, 256)

	// SnapshotInto + Reset preserves podsBuf reuse and resets fields cleanly.
	src := NewNodeInfo(node, nil, NewPodInfo(dsPod, nil))
	var snapBundle NodeInfoBundle
	cloned := SnapshotInto(&snapBundle, src, 4)
	if cloned.Node() != node || len(cloned.Pods()) != 1 || cloned.GetGeneration() != src.GetGeneration() {
		t.Fatalf("SnapshotInto mismatch: node=%v pods=%d gen=%d", cloned.Node(), len(cloned.Pods()), cloned.GetGeneration())
	}
	cloned.AddPod(NewPodInfo(extraPod, nil))
	if len(cloned.Pods()) != 2 || len(src.Pods()) != 1 {
		t.Fatalf("SnapshotInto mutation leaked: cloned=%d src=%d", len(cloned.Pods()), len(src.Pods()))
	}
	snapBundle.Reset(128)
	if snapBundle.ca.NodeInfo != nil || snapBundle.sched.Node() != nil || snapBundle.podsBuf == nil {
		t.Fatalf("Reset did not clear NodeInfo or retain bounded podsBuf")
	}
	// Empty source SnapshotInto keeps Pods nil while retaining podsBuf.
	emptySrc := NewNodeInfo(node, nil)
	emptyClone := SnapshotInto(&snapBundle, emptySrc, 4)
	if emptyClone.NodeInfo.Pods != nil || len(emptyClone.Pods()) != 0 {
		t.Fatalf("expected nil Pods on empty SnapshotInto, got %v", emptyClone.NodeInfo.Pods)
	}

	// InitFromTemplate + ResetPreservingNode skips SetNode while refreshing Allocatable/DeclaredFeatures/Generation.
	template := NewNodeInfo(node, nil, NewPodInfo(dsPod, nil))
	var slotBundle NodeInfoBundle
	slotNode := *node
	slotNode.Name = "sanitized-0"
	ni1 := slotBundle.InitFromTemplate(template, &slotNode, nil, []schedulerinterface.PodInfo{template.Pods()[0]})
	gen1 := ni1.GetGeneration()
	if gen1 == 0 || ni1.Node() != &slotNode || ni1.Allocatable.MilliCPU != 4000 {
		t.Fatalf("InitFromTemplate #1 invalid state: gen=%d alloc=%v", gen1, ni1.Allocatable)
	}
	if !ni1.DeclaredFeatures.Equal(template.DeclaredFeatures) {
		t.Fatalf("InitFromTemplate #1 DeclaredFeatures mismatch")
	}

	keptPods := slotBundle.ResetPreservingNode(128)
	if slotBundle.sched.Node() != &slotNode {
		t.Fatalf("ResetPreservingNode dropped bound node pointer")
	}
	if len(keptPods) != 0 || cap(keptPods) == 0 {
		t.Fatalf("ResetPreservingNode did not return cleared reusable pods slice")
	}
	slotNode = *node
	slotNode.Name = "sanitized-1"
	ni2 := slotBundle.InitFromTemplate(template, &slotNode, nil, append(keptPods, template.Pods()[0]))
	if ni2.GetGeneration() == 0 || ni2.GetGeneration() == gen1 {
		t.Fatalf("InitFromTemplate #2 did not advance Generation: gen1=%d gen2=%d", gen1, ni2.GetGeneration())
	}
	if ni2.Node().Name != "sanitized-1" || ni2.Allocatable.MilliCPU != 4000 || ni2.ImageStates != nil {
		t.Fatalf("InitFromTemplate #2 unexpected state: name=%s alloc=%v", ni2.Node().Name, ni2.Allocatable)
	}
	if !ni2.DeclaredFeatures.Equal(template.DeclaredFeatures) {
		t.Fatalf("InitFromTemplate #2 DeclaredFeatures mismatch")
	}

	// InitGhost produces an empty-pod NodeInfo with non-zero Generation.
	var ghostBundle NodeInfoBundle
	ghostNode := *node
	ghostNI := ghostBundle.InitGhost(template, &ghostNode, nil, nil)
	if ghostNI.Node() != &ghostNode || len(ghostNI.Pods()) != 0 || ghostNI.GetGeneration() == 0 {
		t.Fatalf("InitGhost invalid state: pods=%d gen=%d", len(ghostNI.Pods()), ghostNI.GetGeneration())
	}
}

type noopNodeInfoLister struct {
	schedulerinterface.NodeInfoLister
}

func (noopNodeInfoLister) HavePodsWithRequiredAntiAffinityList() ([]schedulerinterface.NodeInfo, error) {
	return nil, nil
}

type noopSharedLister struct {
	schedulerinterface.SharedLister
}

func (noopSharedLister) NodeInfos() schedulerinterface.NodeInfoLister {
	return noopNodeInfoLister{}
}

func TestFlattenedNodeSelectorAndDirectResourceReqs(t *testing.T) {
	// Verify computeFastPodResourceReqs direct-key fast path across single/multi/init/scalar/negative pods.
	singleStd := &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{{
				Name: "c0",
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{
						apiv1.ResourceCPU:              resource.MustParse("250m"),
						apiv1.ResourceMemory:           resource.MustParse("512Mi"),
						apiv1.ResourceEphemeralStorage: resource.MustParse("1Gi"),
					},
				},
			}},
		},
	}
	cpu, mem, eph, scalars, ok := computeFastPodResourceReqs(singleStd)
	if !ok || cpu != 250 || mem != 512*1024*1024 || eph != 1024*1024*1024 || len(scalars) != 0 {
		t.Fatalf("singleStd unexpected: cpu=%d mem=%d eph=%d scalars=%v ok=%v", cpu, mem, eph, scalars, ok)
	}

	singleScalar := &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{{
				Name: "c0",
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{
						apiv1.ResourceCPU:                    resource.MustParse("1"),
						apiv1.ResourceMemory:                 resource.MustParse("2Gi"),
						apiv1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
					},
				},
			}},
		},
	}
	cpu, mem, eph, scalars, ok = computeFastPodResourceReqs(singleScalar)
	if !ok || cpu != 1000 || mem != 2*1024*1024*1024 || eph != 0 || scalars["nvidia.com/gpu"] != 2 {
		t.Fatalf("singleScalar unexpected: cpu=%d mem=%d eph=%d scalars=%v ok=%v", cpu, mem, eph, scalars, ok)
	}

	negExtra := &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{{
				Name: "c0",
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{
						apiv1.ResourceCPU:                   resource.MustParse("100m"),
						apiv1.ResourceName("example.com/x"): resource.MustParse("-1"),
					},
				},
			}},
		},
	}
	if _, _, _, _, ok := computeFastPodResourceReqs(negExtra); ok {
		t.Fatalf("expected negative extra resource to fall back (ok=false)")
	}

	multiWithInit := &apiv1.Pod{
		Spec: apiv1.PodSpec{
			Containers: []apiv1.Container{
				{Name: "c0", Resources: apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("200m"), apiv1.ResourceMemory: resource.MustParse("100")}}},
				{Name: "c1", Resources: apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("300m"), apiv1.ResourceMemory: resource.MustParse("200"), apiv1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}}},
			},
			InitContainers: []apiv1.Container{
				{Name: "i0", Resources: apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("800m"), apiv1.ResourceMemory: resource.MustParse("50")}}},
			},
		},
	}
	cpu, mem, eph, scalars, ok = computeFastPodResourceReqs(multiWithInit)
	if !ok || cpu != 800 || mem != 300 || eph != 0 || scalars["nvidia.com/gpu"] != 1 {
		t.Fatalf("multiWithInit unexpected: cpu=%d mem=%d eph=%d scalars=%v ok=%v", cpu, mem, eph, scalars, ok)
	}

	// Verify inline (<=2) and overflow (>2) flattened NodeSelector matching and Reset().
	handle, err := NewTestFrameworkHandle()
	if err != nil {
		t.Fatalf("NewTestFrameworkHandle: %v", err)
	}
	lister := noopSharedLister{}
	nodeMatch := &apiv1.Node{
		ObjectMeta: v1.ObjectMeta{
			Name:   "n1",
			Labels: map[string]string{"a": "1", "b": "2", "c": "3"},
		},
	}
	nodeMiss := &apiv1.Node{
		ObjectMeta: v1.ObjectMeta{
			Name:   "n2",
			Labels: map[string]string{"a": "1", "b": "2", "c": "wrong"},
		},
	}

	var st FastPodFilterState
	podInline := &apiv1.Pod{Spec: apiv1.PodSpec{NodeSelector: map[string]string{"a": "1", "b": "2"}}}
	if !handle.PrepareFastFilterInto(context.Background(), podInline, lister, false, false, &st) {
		t.Fatalf("expected inline NodeSelector pod to use fast filter")
	}
	if st.nodeSelectorLen != 2 || len(st.nodeSelectorOverflow) != 0 {
		t.Fatalf("expected inline storage for 2 selectors, got len=%d overflow=%d", st.nodeSelectorLen, len(st.nodeSelectorOverflow))
	}
	if !st.matchNodeAffinity(nodeMatch) || !st.matchNodeAffinity(nodeMiss) {
		t.Fatalf("expected inline 2-key selector to match both nodes")
	}

	podOverflow := &apiv1.Pod{Spec: apiv1.PodSpec{NodeSelector: map[string]string{"a": "1", "b": "2", "c": "3"}}}
	if !handle.PrepareFastFilterInto(context.Background(), podOverflow, lister, false, false, &st) {
		t.Fatalf("expected overflow NodeSelector pod to use fast filter")
	}
	if st.nodeSelectorLen != 3 || len(st.nodeSelectorOverflow) != 3 {
		t.Fatalf("expected overflow storage for 3 selectors, got len=%d overflow=%d", st.nodeSelectorLen, len(st.nodeSelectorOverflow))
	}
	if !st.matchNodeAffinity(nodeMatch) || st.matchNodeAffinity(nodeMiss) {
		t.Fatalf("unexpected overflow 3-key selector match results")
	}

	st.Reset()
	if st.pod != nil || st.hasNodeSelector || st.nodeSelectorLen != 0 || st.nodeSelectorOverflow != nil {
		t.Fatalf("Reset did not clear FastPodFilterState cleanly")
	}
}

func TestNewHandleNoDRAFastStubAndDirectNodeInfoLifecycle(t *testing.T) {
	// 1. !draEnabled handle uses fastNoDRADynamicResources, sets Framework == NoDRAFramework,
	// preserves DefaultProfileFastPath, and rejects DRA pods with UnschedulableAndUnresolvable.
	defaultConfig, err := scheduler_config_latest.Default()
	if err != nil {
		t.Fatalf("scheduler_config_latest.Default: %v", err)
	}
	noDRAHandle, err := NewHandle(
		context.Background(),
		informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0),
		defaultConfig,
		false,
		true,
	)
	if err != nil {
		t.Fatalf("NewHandle(draEnabled=false): %v", err)
	}
	if !noDRAHandle.DefaultProfileFastPath {
		t.Fatalf("expected DefaultProfileFastPath=true when draEnabled=false")
	}
	if noDRAHandle.Framework != noDRAHandle.NoDRAFramework {
		t.Fatalf("expected Framework == NoDRAFramework when draEnabled=false")
	}
	// The no-DRA DynamicResources stub must skip pods without claims (and skip everything when the DRA feature is off).
	noClaimPod := test.BuildTestPod("no-claim-pod", 100, 128)
	if _, st := (&fastNoDRADynamicResources{}).PreFilter(context.Background(), nil, noClaimPod, nil); st.Code() != schedulerinterface.Skip {
		t.Fatalf("expected Skip from disabled no-DRA stub PreFilter, got %v", st.Code())
	}

	// 2. AddPodInfoDirect + BumpGeneration parity with schedulerimpl.NodeInfo.AddPodInfo.
	node := test.BuildTestNode("direct-node", 4000, 8192)
	pods := []*apiv1.Pod{
		test.BuildTestPod("reg-1", 250, 1024),
		test.BuildTestPod("aff-1", 100, 512, test.WithPodAffinity(map[string]string{"app": "a"}, apiv1.LabelHostname)),
		test.BuildTestPod("anti-host", 100, 512, test.WithPodAntiAffinity(map[string]string{"app": "b"}, apiv1.LabelHostname)),
		test.BuildTestPod("anti-zone", 100, 512, test.WithPodAntiAffinity(map[string]string{"app": "c"}, "topology.kubernetes.io/zone")),
		test.BuildTestPod("hp-1", 50, 256, test.WithHostPort(8080)),
		test.BuildTestPod("pvc-1", 50, 256, test.WithPVC("claim-a")),
	}

	ref := schedulerimpl.NewNodeInfo()
	ref.SetNode(node)
	var b NodeInfoBundle
	direct := b.InitFromNode(node, nil, nil)
	direct.NodeInfo.Pods = b.TakePodsBuf(len(pods))
	needBump := false
	hostnameFastPath := utilfeature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath)
	for _, p := range pods {
		pi := NewPodInfo(p, nil)
		ref.AddPodInfo(pi)
		if direct.AddPodInfoDirect(pi, hostnameFastPath) {
			needBump = true
		}
	}
	if needBump {
		direct.BumpGeneration()
	}
	if diff := cmp.Diff(ref, direct.NodeInfo, NodeInfoCmpOptions()...); diff != "" {
		t.Fatalf("AddPodInfoDirect mismatch vs schedulerimpl.NodeInfo.AddPodInfo (-want +got): %s", diff)
	}

	// 3. DetachPods / InitFromNode reuse / PutPodsBuf ping-pong + in-place Allocatable mutation detection.
	detached := b.DetachPods()
	if len(detached) != len(pods) {
		t.Fatalf("DetachPods len=%d, want %d", len(detached), len(pods))
	}
	genBefore := direct.GetGeneration()
	reused := b.InitFromNode(node, nil, nil)
	if reused.GetGeneration() == genBefore || reused.Allocatable.MilliCPU != 4000 {
		t.Fatalf("InitFromNode reuse failed: genBefore=%d genAfter=%d alloc=%v", genBefore, reused.GetGeneration(), reused.Allocatable)
	}
	b.PutPodsBuf(detached, 256)
	if detached[0] != nil {
		t.Fatalf("PutPodsBuf must clear live elements of detached slice")
	}
	reusedBuf := b.TakePodsBuf(len(pods))
	if cap(reusedBuf) != cap(detached) || len(reusedBuf) != 0 {
		t.Fatalf("TakePodsBuf did not reuse pooled slice: got cap=%d len=%d, want cap=%d", cap(reusedBuf), len(reusedBuf), cap(detached))
	}

	// Mutate node.Status.Allocatable in place and verify InitFromNode refreshes Allocatable via SetNode.
	node.Status.Allocatable[apiv1.ResourceCPU] = resource.MustParse("8")
	refreshed := b.InitFromNode(node, nil, nil)
	if refreshed.Allocatable.MilliCPU != 8000 {
		t.Fatalf("InitFromNode did not detect in-place Allocatable change: got %d, want 8000", refreshed.Allocatable.MilliCPU)
	}
}
