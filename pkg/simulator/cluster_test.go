/*
Copyright 2016 The Kubernetes Authors.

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

package simulator

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type simulateNodeRemovalTestConfig struct {
	name        string
	pods        []*apiv1.Pod
	allNodes    []*apiv1.Node
	nodeName    string
	toRemove    *NodeToBeRemoved
	unremovable *UnremovableNode
}

func TestSimulateNodeRemoval(t *testing.T) {
	emptyNode := BuildTestNode("n1", 1000, 2000000)

	// two small pods backed by ReplicaSet
	drainableNode := BuildTestNode("n2", 1000, 2000000)

	// one small pod, not backed by anything
	nonDrainableNode := BuildTestNode("n3", 1000, 2000000)

	// one very large pod
	fullNode := BuildTestNode("n4", 1000, 2000000)

	// noExistNode it doesn't have any node info in the cluster snapshot.
	noExistNode := &apiv1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n5"}}

	SetNodeReadyState(emptyNode, true, time.Time{})
	SetNodeReadyState(drainableNode, true, time.Time{})
	SetNodeReadyState(nonDrainableNode, true, time.Time{})
	SetNodeReadyState(fullNode, true, time.Time{})

	replicas := int32(5)
	replicaSets := []*appsv1.ReplicaSet{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rs",
				Namespace: "default",
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &replicas,
			},
		},
	}
	rsLister, err := kube_util.NewTestReplicaSetLister(replicaSets)
	assert.NoError(t, err)
	registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, rsLister, nil)

	ownerRefs := GenerateOwnerReferences("rs", "ReplicaSet", "extensions/v1beta1", "")

	// Pods for the basic drain/capacity test cases.
	drainableReplicaPodA := BuildTestPod("drainable-rs-pod-a", 100, 100000)
	drainableReplicaPodA.OwnerReferences = ownerRefs
	drainableReplicaPodA.Spec.NodeName = drainableNode.Name

	drainableReplicaPodB := BuildTestPod("drainable-rs-pod-b", 100, 100000)
	drainableReplicaPodB.OwnerReferences = ownerRefs
	drainableReplicaPodB.Spec.NodeName = drainableNode.Name

	standalonePodOnNonDrainable := BuildTestPod("standalone-on-non-drainable", 100, 100000)
	standalonePodOnNonDrainable.Spec.NodeName = nonDrainableNode.Name

	largePodOnFull := BuildTestPod("large-pod-on-full", 1000, 100000)
	largePodOnFull.Spec.NodeName = fullNode.Name

	clusterSnapshot := testsnapshot.NewTestSnapshotOrDie(t)

	topoNode1 := BuildTestNode("topo-n1", 1000, 2000000)
	topoNode2 := BuildTestNode("topo-n2", 1000, 2000000)
	topoNode3 := BuildTestNode("topo-n3", 1000, 2000000)
	topoNode1.Labels = map[string]string{"kubernetes.io/hostname": "topo-n1"}
	topoNode2.Labels = map[string]string{"kubernetes.io/hostname": "topo-n2"}
	topoNode3.Labels = map[string]string{"kubernetes.io/hostname": "topo-n3"}

	SetNodeReadyState(topoNode1, true, time.Time{})
	SetNodeReadyState(topoNode2, true, time.Time{})
	SetNodeReadyState(topoNode3, true, time.Time{})

	// buildTopoPod creates a topology-spread-constrained pod on a given node.
	buildTopoPod := func(name, nodeName string, tsc apiv1.TopologySpreadConstraint) *apiv1.Pod {
		pod := BuildTestPod(name, 100, 100000)
		pod.Labels = map[string]string{"app": "topo-app"}
		pod.OwnerReferences = ownerRefs
		pod.Spec.NodeName = nodeName
		pod.Spec.TopologySpreadConstraints = []apiv1.TopologySpreadConstraint{tsc}
		return pod
	}

	minDomains := int32(2)
	maxSkew := int32(1)
	defaultTSC := apiv1.TopologySpreadConstraint{
		MaxSkew:           maxSkew,
		TopologyKey:       "kubernetes.io/hostname",
		WhenUnsatisfiable: apiv1.DoNotSchedule,
		MinDomains:        &minDomains,
		LabelSelector: &metav1.LabelSelector{
			MatchLabels: map[string]string{"app": "topo-app"},
		},
	}

	// NodeTaintsPolicy: Honor — ghost node's taint excludes it from domain
	// counting, so removal succeeds even with maxSkew=1.
	honorPolicy := apiv1.NodeInclusionPolicyHonor
	honorTSC := defaultTSC
	honorTSC.NodeTaintsPolicy = &honorPolicy

	// Pods for topology-spread test cases (default policy).
	defaultPodN1 := buildTopoPod("default-tsc-pod-n1", topoNode1.Name, defaultTSC)
	defaultPodN2 := buildTopoPod("default-tsc-pod-n2", topoNode2.Name, defaultTSC)
	defaultPodN3 := buildTopoPod("default-tsc-pod-n3", topoNode3.Name, defaultTSC)
	blockerN2 := BuildTestPod("blocker-n2", 100, 100000)
	blockerN2.Spec.NodeName = topoNode2.Name
	blockerN3 := BuildTestPod("blocker-n3", 100, 100000)
	blockerN3.Spec.NodeName = topoNode3.Name

	// Pods for topology-spread test cases (Honor policy).
	honorPodN1 := buildTopoPod("honor-tsc-pod-n1", topoNode1.Name, honorTSC)
	honorPodN2 := buildTopoPod("honor-tsc-pod-n2", topoNode2.Name, honorTSC)
	honorPodN3 := buildTopoPod("honor-tsc-pod-n3", topoNode3.Name, honorTSC)

	tests := []simulateNodeRemovalTestConfig{
		{
			name:        "just an empty node, should be removed",
			nodeName:    emptyNode.Name,
			allNodes:    []*apiv1.Node{emptyNode},
			toRemove:    &NodeToBeRemoved{Node: emptyNode},
			unremovable: nil,
		},
		{
			name:     "just a drainable node, but nowhere for pods to go to",
			pods:     []*apiv1.Pod{drainableReplicaPodA, drainableReplicaPodB},
			nodeName: drainableNode.Name,
			allNodes: []*apiv1.Node{drainableNode},
			toRemove: nil,
			unremovable: &UnremovableNode{
				Node:   drainableNode,
				Reason: NoPlaceToMovePods,
			},
		},
		{
			name:        "drainable node, and a mostly empty node that can take its pods",
			pods:        []*apiv1.Pod{drainableReplicaPodA, drainableReplicaPodB, standalonePodOnNonDrainable},
			nodeName:    drainableNode.Name,
			allNodes:    []*apiv1.Node{drainableNode, nonDrainableNode},
			toRemove:    &NodeToBeRemoved{Node: drainableNode, PodsToReschedule: []*apiv1.Pod{drainableReplicaPodA, drainableReplicaPodB}},
			unremovable: nil,
		},
		{
			name:        "drainable node, and a full node that cannot fit anymore pods",
			pods:        []*apiv1.Pod{drainableReplicaPodA, drainableReplicaPodB, largePodOnFull},
			nodeName:    drainableNode.Name,
			allNodes:    []*apiv1.Node{drainableNode, fullNode},
			toRemove:    nil,
			unremovable: &UnremovableNode{Node: drainableNode, Reason: NoPlaceToMovePods},
		},
		{
			name:        "4 nodes, 1 empty, 1 drainable",
			pods:        []*apiv1.Pod{drainableReplicaPodA, drainableReplicaPodB, standalonePodOnNonDrainable, largePodOnFull},
			nodeName:    emptyNode.Name,
			allNodes:    []*apiv1.Node{emptyNode, drainableNode, fullNode, nonDrainableNode},
			toRemove:    &NodeToBeRemoved{Node: emptyNode},
			unremovable: nil,
		},
		{
			name:     "topology spread constraint test - node unremovable due to phantom zone",
			pods:     []*apiv1.Pod{defaultPodN1, defaultPodN2, defaultPodN3, blockerN2, blockerN3},
			allNodes: []*apiv1.Node{topoNode1, topoNode2, topoNode3},
			nodeName: topoNode1.Name,
			toRemove: nil,
			unremovable: &UnremovableNode{
				Node:   topoNode1,
				Reason: NoPlaceToMovePods,
			},
		},
		{
			name:        "topology spread constraint test - node removable with nodeTaintsPolicy Honor",
			pods:        []*apiv1.Pod{honorPodN1, honorPodN2, honorPodN3},
			allNodes:    []*apiv1.Node{topoNode1, topoNode2, topoNode3},
			nodeName:    topoNode1.Name,
			toRemove:    &NodeToBeRemoved{Node: topoNode1, PodsToReschedule: []*apiv1.Pod{honorPodN1}},
			unremovable: nil,
		},
		{
			name:        "candidate not in clusterSnapshot should be marked unremovable",
			nodeName:    noExistNode.Name,
			allNodes:    []*apiv1.Node{},
			pods:        []*apiv1.Pod{},
			toRemove:    nil,
			unremovable: &UnremovableNode{Node: noExistNode, Reason: NoNodeInfo},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			destinations := make(map[string]bool)
			for _, node := range test.allNodes {
				destinations[node.Name] = true
			}
			clustersnapshot.InitializeClusterSnapshotOrDie(t, clusterSnapshot, test.allNodes, test.pods)
			r := NewRemovalSimulator(registry, clusterSnapshot, testDeleteOptions(), nil, false)
			toRemove, unremovable := r.SimulateNodeRemoval(context.Background(), test.nodeName, destinations, time.Now(), nil)
			assert.Equal(t, test.toRemove, toRemove)
			assert.Equal(t, test.unremovable, unremovable)
		})
	}
}

func TestWithForkedSnapshot(t *testing.T) {
	tests := map[string]struct {
		result        error
		panics        bool
		wantPersisted bool
	}{
		"Success": {wantPersisted: true},
		"Error":   {result: errors.New("simulation failed")},
		"Panic":   {panics: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := BuildTestNode("n1", 1000, 2000000)
			clusterSnapshot := testsnapshot.NewTestSnapshotOrDie(t)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, clusterSnapshot, []*apiv1.Node{node}, nil)
			r := NewRemovalSimulator(nil, clusterSnapshot, testDeleteOptions(), nil, true)
			func() {
				defer func() { _ = recover() }()
				_ = r.withForkedSnapshot(context.Background(), func() error {
					if err := clusterSnapshot.RemoveNodeInfo(context.Background(), node.Name); err != nil {
						t.Fatalf("RemoveNodeInfo() failed: %v", err)
					}
					if tc.panics {
						panic("simulation panicked")
					}
					return tc.result
				})
			}()
			_, err := clusterSnapshot.GetNodeInfo(node.Name)
			if gotPersisted := err != nil; gotPersisted != tc.wantPersisted {
				t.Errorf("node removal persisted = %v, want %v", gotPersisted, tc.wantPersisted)
			}
		})
	}
}

func testDeleteOptions() options.NodeDeleteOptions {
	return options.NodeDeleteOptions{
		SkipNodesWithSystemPods:           true,
		SkipNodesWithLocalStorage:         true,
		SkipNodesWithCustomControllerPods: true,
	}
}

func TestUnremovableReasons(t *testing.T) {
	count := 0
	for r := range UnremovableReasons() {
		assert.NotEqual(t, "Unknown", r.String(), "UnremovableReason %d has no name in String()", int(r))
		count++
	}
	assert.Equal(t, int(unremovableReasonCount), count)
}

// TestUnremovableReasonCountIsLast verifies that unremovableReasonCount is the last constant in its block, so that
// new UnremovableReason values can't be accidentally declared after it and skipped by UnremovableReasons().
func TestUnremovableReasonCountIsLast(t *testing.T) {
	// Tests run with the package directory as the working directory.
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("Glob() failed: %v", err)
	}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("ParseFile(%q) failed: %v", file, err)
		}
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			var names []string
			for _, spec := range gd.Specs {
				for _, n := range spec.(*ast.ValueSpec).Names {
					names = append(names, n.Name)
				}
			}
			if !slices.Contains(names, "unremovableReasonCount") {
				continue
			}
			if last := names[len(names)-1]; last != "unremovableReasonCount" {
				t.Errorf("unremovableReasonCount must be the last constant in its block, but %q follows it; declare new UnremovableReason values above unremovableReasonCount", last)
			}
			return
		}
	}
	t.Fatal("const block with unremovableReasonCount not found")
}

func TestSimulateNodeRemovalCascadingPodsSurviveResetScratch(t *testing.T) {
	n1 := BuildTestNode("n1", 1000, 2000000)
	n2 := BuildTestNode("n2", 1000, 2000000)
	n3 := BuildTestNode("n3", 1000, 2000000)
	SetNodeReadyState(n1, true, time.Time{})
	SetNodeReadyState(n2, true, time.Time{})
	SetNodeReadyState(n3, true, time.Time{})

	replicas := int32(5)
	rsLister, err := kube_util.NewTestReplicaSetLister([]*appsv1.ReplicaSet{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "rs", Namespace: "default"},
			Spec:       appsv1.ReplicaSetSpec{Replicas: &replicas},
		},
	})
	assert.NoError(t, err)
	registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, rsLister, nil)
	ownerRefs := GenerateOwnerReferences("rs", "ReplicaSet", "extensions/v1beta1", "")

	p1 := BuildTestPod("p1", 100, 100000)
	p1.OwnerReferences = ownerRefs
	p1.Spec.NodeName = n1.Name
	p2 := BuildTestPod("p2", 100, 100000)
	p2.OwnerReferences = ownerRefs
	p2.Spec.NodeName = n1.Name
	p3 := BuildTestPod("p3", 100, 100000)
	p3.OwnerReferences = ownerRefs
	p3.Spec.NodeName = n2.Name

	clusterSnapshot := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, clusterSnapshot, []*apiv1.Node{n1, n2, n3}, []*apiv1.Pod{p1, p2, p3})

	clusterSnapshot.Fork()
	r := NewRemovalSimulator(registry, clusterSnapshot, testDeleteOptions(), nil, true)

	// Step 1: remove n1 with only n2 as destination, persisting p1 and p2 onto n2.
	toRemove1, unremovable1 := r.SimulateNodeRemoval(context.Background(), n1.Name, map[string]bool{n2.Name: true}, time.Now(), nil)
	assert.Nil(t, unremovable1)
	assert.NotNil(t, toRemove1)
	assert.Len(t, toRemove1.PodsToReschedule, 2)

	// Step 2: remove n2 with only n3 as destination; n2 now holds p1, p2 (moved from n1) and p3.
	toRemove2, unremovable2 := r.SimulateNodeRemoval(context.Background(), n2.Name, map[string]bool{n3.Name: true}, time.Now(), nil)
	assert.Nil(t, unremovable2)
	assert.NotNil(t, toRemove2)
	assert.Len(t, toRemove2.PodsToReschedule, 3)

	// Revert outer fork and reset RemovalSimulator scratch state (as planner does).
	clusterSnapshot.Revert()
	r.ResetScratch()

	// All returned PodsToReschedule pointers must still have intact names and specs (no use-after-reset).
	gotNames := map[string]bool{}
	for _, pod := range toRemove2.PodsToReschedule {
		assert.NotEmpty(t, pod.Name)
		assert.Len(t, pod.Spec.Containers, 1)
		gotNames[pod.Name] = true
	}
	assert.Equal(t, map[string]bool{"p1": true, "p2": true, "p3": true}, gotNames)

	// Simulator remains reusable after ResetScratch (ghost node re-initialization).
	toRemoveAgain, unremovableAgain := r.SimulateNodeRemoval(context.Background(), n1.Name, map[string]bool{n3.Name: true}, time.Now(), nil)
	assert.Nil(t, unremovableAgain)
	assert.NotNil(t, toRemoveAgain)
	assert.Len(t, toRemoveAgain.PodsToReschedule, 2)
}
