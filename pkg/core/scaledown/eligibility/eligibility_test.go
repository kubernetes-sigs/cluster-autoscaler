/*
Copyright 2022 The Kubernetes Authors.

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

package eligibility

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/unremovable"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type optionsPatch func(options *config.AutoscalingOptions)

func defaultOptions() *config.AutoscalingOptions {
	opts := config.DefaultAutoscalingOptions()
	opts.DynamicResourceAllocationEnabled = false
	return &opts
}

func applyOptionsPatches(opts *config.AutoscalingOptions, patches ...optionsPatch) {
	for _, patch := range patches {
		if patch != nil {
			patch(opts)
		}
	}
}

func withIgnoreDaemonSetsUtilization(v bool) optionsPatch {
	return func(o *config.AutoscalingOptions) {
		o.NodeGroupDefaults.IgnoreDaemonSetsUtilization = v
	}
}

func withScaleDownUnreadyEnabled(v bool) optionsPatch {
	return func(o *config.AutoscalingOptions) {
		o.ScaleDownUnreadyEnabled = v
	}
}

func withScaleDownUtilizationThreshold(v float64) optionsPatch {
	return func(o *config.AutoscalingOptions) {
		o.NodeGroupDefaults.ScaleDownUtilizationThreshold = v
	}
}

func withDRAEnabled(v bool) optionsPatch {
	return func(o *config.AutoscalingOptions) {
		o.DynamicResourceAllocationEnabled = v
	}
}

type testCase struct {
	desc        string
	nodes       []*apiv1.Node
	pods        []*apiv1.Pod
	draSnapshot *drasnapshot.Snapshot

	wantUnneeded    []string
	wantUnremovable []*simulator.UnremovableNode

	optsPatches   []optionsPatch
	nodeGroupOpts *config.NodeGroupAutoscalingOptions
	// nodeGroupTargetSize overrides the target size of the custom-options node group.
	// Defaults to len(nodes) when zero.
	nodeGroupTargetSize int
	// nodeGroupTargetSizeErr, if set, is returned when the target size of the custom-options
	// node group is read.
	nodeGroupTargetSizeErr error
	// nodeGroupNodesErr, if set, is returned when the instances of the custom-options node
	// group are listed.
	nodeGroupNodesErr error
}

// suite is a group of testCases that share the same default option patches.
type suite struct {
	name     string
	patches  []optionsPatch
	testCase []testCase
}

// applySuite injects suite-level patches in front of each test's patches
// and appends the suite name to desc.
// Patch order matters:
//  1. suite-level patches are applied FIRST
//     (these define the default behavior/config for the whole suite)
//  2. test-case patches are appended AFTER suite patches
//     (these are intended to override the suite defaults for a specific test)
//
// This means: if both the suite and the test case patch the same option,
// the test-case patch wins because it runs later.
// Example:
//   - suite sets IgnoreDaemonSetsUtilization=true
//   - a specific test wants IgnoreDaemonSetsUtilization=false
//     -> put withIgnoreDaemonSetsUtilization(false) in tc.optsPatches
//     -> it overrides the suite's default.
func applySuite(s suite) []testCase {
	out := make([]testCase, 0, len(s.testCase))
	for _, tc := range s.testCase {
		ntc := tc
		if s.name != "" {
			ntc.desc = ntc.desc + " " + s.name
		}
		ntc.optsPatches = append(append([]optionsPatch{}, s.patches...), tc.optsPatches...)
		out = append(out, ntc)
	}
	return out
}

func getTestCases(now time.Time) []testCase {
	regularNode := BuildTestNode("regular", 1000, 10)
	SetNodeReadyState(regularNode, true, time.Time{})

	justDeletedNode := BuildTestNode("justDeleted", 1000, 10)
	justDeletedNode.Spec.Taints = []apiv1.Taint{{Key: taints.ToBeDeletedTaint, Value: strconv.FormatInt(now.Unix()-30, 10)}}
	SetNodeReadyState(justDeletedNode, true, time.Time{})

	noScaleDownNode := BuildTestNode("noScaleDown", 1000, 10)
	noScaleDownNode.Annotations = map[string]string{ScaleDownDisabledKey: "true"}
	SetNodeReadyState(noScaleDownNode, true, time.Time{})

	unreadyNode := BuildTestNode("unready", 1000, 10)
	SetNodeReadyState(unreadyNode, false, time.Time{})

	bigPod := BuildTestPod("bigPod", 600, 0)
	bigPod.Spec.NodeName = "regular"

	smallPod := BuildTestPod("smallPod", 100, 0)
	smallPod.Spec.NodeName = "regular"

	dsPod := BuildTestPod("dsPod", 500, 0, WithDSController())
	dsPod.Spec.NodeName = "regular"

	mixedMigNode := BuildTestNode("mixed-mig", 1000, 1000, IsReady(true))
	for resourceName, quantity := range (apiv1.ResourceList{
		"nvidia.com/mig-1g.5gb":  resource.MustParse("2"),
		"nvidia.com/mig-2g.10gb": resource.MustParse("1"),
	}) {
		mixedMigNode.Status.Capacity[resourceName] = quantity
		mixedMigNode.Status.Allocatable[resourceName] = quantity
	}
	migPod := BuildTestPod("mig-pod", 100, 100, WithNodeName(mixedMigNode.Name))
	migPod.Spec.Containers[0].Resources.Requests["nvidia.com/mig-2g.10gb"] = resource.MustParse("1")

	atomicNode1 := BuildTestNode("atomic1", 1000, 10)
	SetNodeReadyState(atomicNode1, true, time.Time{})
	atomicNode2 := BuildTestNode("atomic2", 1000, 10)
	SetNodeReadyState(atomicNode2, true, time.Time{})
	atomicNode3 := BuildTestNode("atomic3", 1000, 10)
	SetNodeReadyState(atomicNode3, true, time.Time{})
	atomicNode4 := BuildTestNode("atomic4", 1000, 10)
	SetNodeReadyState(atomicNode4, true, time.Time{})

	atomicUtilizedPod := BuildTestPod("atomicUtilizedPod", 600, 0)
	atomicUtilizedPod.Spec.NodeName = "atomic2"

	brokenUtilNode := BuildTestNode("regular", 0, 0)
	resourceSliceNodeName := "regular"
	regularNodeIncompleteResourceSlice := &resourceapi.ResourceSlice{
		ObjectMeta: metav1.ObjectMeta{Name: "regularNodeIncompleteResourceSlice", UID: "regularNodeIncompleteResourceSlice"},
		Spec: resourceapi.ResourceSliceSpec{
			Driver:   "driver.foo.com",
			NodeName: &resourceSliceNodeName,
			Pool: resourceapi.ResourcePool{
				Name:               "regular-pool",
				ResourceSliceCount: 999,
			},
			Devices: []resourceapi.Device{{Name: "dev1"}},
		},
	}

	// Base cases: run with default options.
	baseCases := []testCase{
		{
			desc:            "regular node stays",
			nodes:           []*apiv1.Node{regularNode},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{},
		},
		{
			desc:            "recently deleted node is filtered out",
			nodes:           []*apiv1.Node{regularNode, justDeletedNode},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{{Node: justDeletedNode, Reason: simulator.CurrentlyBeingDeleted}},
		},
		{
			desc:            "marked no scale down is filtered out",
			nodes:           []*apiv1.Node{noScaleDownNode, regularNode},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{{Node: noScaleDownNode, Reason: simulator.ScaleDownDisabledAnnotation}},
		},
		{
			desc:            "highly utilized node is filtered out",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{bigPod},
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: regularNode, Reason: simulator.NotUnderutilized}},
		},
		{
			desc:            "mixed MIG node with a busy profile is filtered out",
			nodes:           []*apiv1.Node{mixedMigNode},
			pods:            []*apiv1.Pod{migPod},
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: mixedMigNode, Reason: simulator.NotUnderutilized}},
		},
		{
			desc:            "underutilized node stays",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{smallPod},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{},
		},
		{
			desc:            "node is filtered out if utilization can't be calculated",
			nodes:           []*apiv1.Node{brokenUtilNode},
			pods:            []*apiv1.Pod{smallPod},
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: brokenUtilNode, Reason: simulator.UnexpectedError}},
		},
		{
			desc:            "unready node stays",
			nodes:           []*apiv1.Node{unreadyNode},
			wantUnneeded:    []string{"unready"},
			wantUnremovable: []*simulator.UnremovableNode{},
		},
		{
			desc:            "unready node is filtered oud when scale-down of unready is disabled",
			nodes:           []*apiv1.Node{unreadyNode},
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: unreadyNode, Reason: simulator.ScaleDownUnreadyDisabled}},
			optsPatches:     []optionsPatch{withScaleDownUnreadyEnabled(false)},
		},
		{
			desc:         "atomic node group: underutilized nodes in incomplete atomic group are filtered out",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2},
			pods:         []*apiv1.Pod{atomicUtilizedPod},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode2, Reason: simulator.NotUnderutilized},
				{Node: atomicNode1, Reason: simulator.AtomicScaleDownFailed},
			},
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:            "atomic node group: all underutilized nodes stay",
			nodes:           []*apiv1.Node{atomicNode1, atomicNode2},
			wantUnneeded:    []string{"atomic1", "atomic2"},
			wantUnremovable: []*simulator.UnremovableNode{},
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:                "atomic node group with AllowNonAtomicScaleUpToMax: all registered nodes unneeded, target size higher, nodes stay",
			nodes:               []*apiv1.Node{atomicNode1, atomicNode2},
			wantUnneeded:        []string{"atomic1", "atomic2"},
			wantUnremovable:     []*simulator.UnremovableNode{},
			nodeGroupTargetSize: 3,
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling:       true,
				AllowNonAtomicScaleUpToMax: true,
			},
		},
		{
			desc:         "atomic node group without AllowNonAtomicScaleUpToMax: all registered nodes unneeded, target size higher, nodes are filtered out",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode1, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode2, Reason: simulator.AtomicScaleDownFailed},
			},
			nodeGroupTargetSize: 3,
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:         "atomic node group: all underutilized nodes are filtered out when the target size can't be read",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode1, Reason: simulator.UnexpectedError},
				{Node: atomicNode2, Reason: simulator.UnexpectedError},
			},
			nodeGroupTargetSizeErr: errors.New("target size error"),
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:         "atomic node group: underutilized nodes in incomplete atomic group are filtered out when the target size can't be read",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2},
			pods:         []*apiv1.Pod{atomicUtilizedPod},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode2, Reason: simulator.NotUnderutilized},
				{Node: atomicNode1, Reason: simulator.UnexpectedError},
			},
			nodeGroupTargetSizeErr: errors.New("target size error"),
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:         "atomic node group without AllowNonAtomicScaleUpToMax: more unneeded nodes than target size, not all registered nodes unneeded, nodes are filtered out",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2, atomicNode3, atomicNode4},
			pods:         []*apiv1.Pod{atomicUtilizedPod},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode2, Reason: simulator.NotUnderutilized},
				{Node: atomicNode1, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode3, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode4, Reason: simulator.AtomicScaleDownFailed},
			},
			nodeGroupTargetSize: 2,
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:         "atomic node group with AllowNonAtomicScaleUpToMax: more unneeded nodes than target size, not all registered nodes unneeded, nodes are filtered out",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2, atomicNode3, atomicNode4},
			pods:         []*apiv1.Pod{atomicUtilizedPod},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode2, Reason: simulator.NotUnderutilized},
				{Node: atomicNode1, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode3, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode4, Reason: simulator.AtomicScaleDownFailed},
			},
			nodeGroupTargetSize: 2,
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling:       true,
				AllowNonAtomicScaleUpToMax: true,
			},
		},
		{
			desc:                "atomic node group without AllowNonAtomicScaleUpToMax: all registered nodes unneeded, target size lower, nodes stay",
			nodes:               []*apiv1.Node{atomicNode1, atomicNode2, atomicNode3},
			wantUnneeded:        []string{"atomic1", "atomic2", "atomic3"},
			wantUnremovable:     []*simulator.UnremovableNode{},
			nodeGroupTargetSize: 2,
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:         "atomic node group: more unneeded nodes than target size, registered nodes can't be counted, nodes are filtered out",
			nodes:        []*apiv1.Node{atomicNode1, atomicNode2, atomicNode3},
			wantUnneeded: []string{},
			wantUnremovable: []*simulator.UnremovableNode{
				{Node: atomicNode1, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode2, Reason: simulator.AtomicScaleDownFailed},
				{Node: atomicNode3, Reason: simulator.AtomicScaleDownFailed},
			},
			nodeGroupTargetSize: 2,
			nodeGroupNodesErr:   errors.New("nodes error"),
			nodeGroupOpts: &config.NodeGroupAutoscalingOptions{
				ZeroOrMaxNodeScaling: true,
			},
		},
		{
			desc:            "Node is not filtered out because of DRA issues if DRA is disabled",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{smallPod},
			draSnapshot:     drasnapshot.NewSnapshot(nil, map[string][]*resourceapi.ResourceSlice{"regular": {regularNodeIncompleteResourceSlice}}, nil, nil),
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{},
		},
		{
			desc:            "Node is filtered out because of DRA issues if DRA is enabled",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{smallPod},
			draSnapshot:     drasnapshot.NewSnapshot(nil, map[string][]*resourceapi.ResourceSlice{"regular": {regularNodeIncompleteResourceSlice}}, nil, nil),
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: regularNode, Reason: simulator.UnexpectedError}},
			optsPatches:     []optionsPatch{withDRAEnabled(true)},
		},
	}

	// DaemonSet sensitivity cases, only run when withIgnoreDaemonSetsUtilization(true).
	daemonsetSpecialCases := []testCase{
		{
			desc:            "high utilization daemonsets node stays",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{smallPod, dsPod},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{},
		},
		{
			desc:            "high utilization daemonsets node is filtered out, when IgnoreDaemonSets is disabled",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{smallPod, dsPod},
			wantUnneeded:    []string{},
			wantUnremovable: []*simulator.UnremovableNode{{Node: regularNode, Reason: simulator.NotUnderutilized}},
			optsPatches:     []optionsPatch{withIgnoreDaemonSetsUtilization(false)},
		},
		{
			desc:            "only daemonsets pods on this node (threshold=0)",
			nodes:           []*apiv1.Node{regularNode},
			pods:            []*apiv1.Pod{dsPod},
			wantUnneeded:    []string{"regular"},
			wantUnremovable: []*simulator.UnremovableNode{},
			optsPatches:     []optionsPatch{withScaleDownUtilizationThreshold(0)},
		},
	}

	suites := []suite{
		{
			name:     "[base]",
			patches:  nil,
			testCase: baseCases,
		},
		{
			name:     "[ignore-daemonsets=true]",
			patches:  []optionsPatch{withIgnoreDaemonSetsUtilization(true)},
			testCase: append(baseCases, daemonsetSpecialCases...),
		},
	}

	var all []testCase
	for _, s := range suites {
		all = append(all, applySuite(s)...)
	}

	return all
}

// errorNodeGroup is a node group that fails to return its target size or its instances.
type errorNodeGroup struct {
	cloudprovider.NodeGroup
	targetSizeErr error
	nodesErr      error
}

func (ng *errorNodeGroup) TargetSize(ctx context.Context) (int, error) {
	if ng.targetSizeErr != nil {
		return 0, ng.targetSizeErr
	}
	return ng.NodeGroup.TargetSize(ctx)
}

func (ng *errorNodeGroup) Nodes(ctx context.Context) ([]cloudprovider.Instance, error) {
	if ng.nodesErr != nil {
		return nil, ng.nodesErr
	}
	return ng.NodeGroup.Nodes(ctx)
}

func TestFilterOutUnremovable(t *testing.T) {
	now := time.Now()
	for _, tc := range getTestCases(now) {
		tc := tc
		t.Run(tc.desc, func(t *testing.T) {
			t.Parallel()

			options := defaultOptions()
			applyOptionsPatches(options, tc.optsPatches...)
			s := nodegroupconfig.NewDefaultNodeGroupConfigProcessor(options.NodeGroupDefaults)
			c := NewChecker(s)
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			if tc.nodeGroupOpts != nil {
				targetSize := tc.nodeGroupTargetSize
				if targetSize == 0 {
					targetSize = len(tc.nodes)
				}
				provider.AddNodeGroupWithCustomOptions("ng1", 0, 10, targetSize, tc.nodeGroupOpts)
				if tc.nodeGroupTargetSizeErr != nil || tc.nodeGroupNodesErr != nil {
					provider.InsertNodeGroup(&errorNodeGroup{NodeGroup: provider.GetNodeGroup("ng1"), targetSizeErr: tc.nodeGroupTargetSizeErr, nodesErr: tc.nodeGroupNodesErr})
				}
			} else {
				provider.AddNodeGroup("ng1", 1, 10, 2)
			}
			for _, n := range tc.nodes {
				provider.AddNode("ng1", n)
			}
			listers := kube_util.NewListerRegistry(kube_util.NewTestNodeLister(tc.nodes), nil, nil, nil, nil, nil, nil, nil, nil)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(*options, &fake.Clientset{}, listers, provider, nil, nil, nil)
			if err != nil {
				t.Fatalf("Could not create autoscaling context: %v", err)
			}
			if err := autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), tc.nodes, tc.pods, drasnapshot.CloneTestSnapshot(tc.draSnapshot), nil); err != nil {
				t.Fatalf("Could not SetClusterState: %v", err)
			}
			unremovableNodes := unremovable.NewNodes()
			gotUnneeded, _, gotUnremovable := c.FilterOutUnremovable(context.Background(), &autoscalingCtx, tc.nodes, now, unremovableNodes)
			if diff := cmp.Diff(tc.wantUnneeded, gotUnneeded); diff != "" {
				t.Errorf("FilterOutUnremovable(): unexpected unneeded (-want +got): %s", diff)
			}
			if diff := cmp.Diff(tc.wantUnremovable, gotUnremovable); diff != "" {
				t.Errorf("FilterOutUnremovable(): unexpected unremovable (-want +got): %s", diff)
			}
		})
	}
}
