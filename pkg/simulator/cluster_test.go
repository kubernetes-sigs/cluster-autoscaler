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

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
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

func TestSimulateNodeGroupRemoval(t *testing.T) {
	node1 := BuildTestNode("n1", 1000, 2000000)
	node2 := BuildTestNode("n2", 1000, 2000000)
	destNode := BuildTestNode("dest", 2000, 4000000)

	SetNodeReadyState(node1, true, time.Time{})
	SetNodeReadyState(node2, true, time.Time{})
	SetNodeReadyState(destNode, true, time.Time{})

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

	pod1 := BuildTestPod("pod1", 100, 100000)
	pod1.OwnerReferences = ownerRefs
	pod1.Spec.NodeName = node1.Name

	pod2 := BuildTestPod("pod2", 100, 100000)
	pod2.OwnerReferences = ownerRefs
	pod2.Spec.NodeName = node2.Name

	podUnmovable := BuildTestPod("pod-unmovable", 100, 100000)
	podUnmovable.Spec.NodeName = node2.Name

	pdbLabels := map[string]string{"app": "pdb-protected"}
	pdbPod1 := BuildTestPod("pdb-pod1", 100, 100000)
	pdbPod1.OwnerReferences = ownerRefs
	pdbPod1.Labels = pdbLabels
	pdbPod1.Spec.NodeName = node1.Name

	pdbPod2 := BuildTestPod("pdb-pod2", 100, 100000)
	pdbPod2.OwnerReferences = ownerRefs
	pdbPod2.Labels = pdbLabels
	pdbPod2.Spec.NodeName = node2.Name

	pdbWithDisruptionsAllowed := func(allowed int32) []*policyv1.PodDisruptionBudget {
		return []*policyv1.PodDisruptionBudget{
			{
				ObjectMeta: metav1.ObjectMeta{Name: "pdb", Namespace: "default"},
				Spec: policyv1.PodDisruptionBudgetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: pdbLabels},
				},
				Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: allowed},
			},
		}
	}
	pdbWithInvalidSelector := []*policyv1.PodDisruptionBudget{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "invalid-pdb", Namespace: "default"},
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector: &metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: "InvalidOperator"}},
				},
			},
		},
	}
	errSetPdbs := errors.New("set pdbs failed")

	testCases := []struct {
		name                        string
		groupNodes                  []string
		pods                        []*apiv1.Pod
		pdbs                        []*policyv1.PodDisruptionBudget
		pdbTrackerPdbsOverride      []*policyv1.PodDisruptionBudget
		pdbTrackerSetPdbsErr        error
		failSnapshotCommit          bool
		initialDestinations         map[string]bool
		wantUnremovable             bool
		wantUnremovableNode         string
		wantRemovableLen            int
		wantDestinations            map[string]bool
		wantBlockingReason          drain.BlockingPodReason
		wantRisky                   []string
		wantDisruptionsAllowed      map[string]int32
		wantSnapshotPodCounts       map[string]int
		wantRemovedFromSnapshot     []string
		cancelCtx                   bool
		cancelCtxOnNodeSim          string
		cancelCtxOnPdbAccountingPod string
		wantErr                     error
		wantErrMsg                  string
	}{
		{
			name:                    "all nodes in group removable",
			groupNodes:              []string{"n1", "n2"},
			pods:                    []*apiv1.Pod{pod1, pod2},
			initialDestinations:     map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:         false,
			wantRemovableLen:        2,
			wantDestinations:        map[string]bool{"dest": true},
			wantSnapshotPodCounts:   map[string]int{"dest": 2},
			wantRemovedFromSnapshot: []string{"n1", "n2"},
		},
		{
			name:                "node in group unremovable leaves destinations unmodified and rolls back snapshot",
			groupNodes:          []string{"n1", "n2"},
			pods:                []*apiv1.Pod{pod1, podUnmovable},
			initialDestinations: map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:     true,
			wantUnremovableNode: "n2",
			// destinations should be left in their original state
			wantDestinations: map[string]bool{"dest": true, "n1": true, "n2": true},
			// pod1 placement on dest and n1 removal, persisted when simulating n1, should be rolled back
			wantSnapshotPodCounts: map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                "empty group succeeds with empty result",
			groupNodes:          []string{},
			pods:                []*apiv1.Pod{pod1, pod2},
			initialDestinations: map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:     false,
			wantDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
		},
		{
			name:                   "PDB budget sufficient for the whole group, all nodes removable and not risky",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(2),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:        false,
			wantRemovableLen:       2,
			wantDestinations:       map[string]bool{"dest": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 0},
		},
		{
			name:                   "PDB budget exhausted before simulation, first node is blocked",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(0),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:        true,
			wantUnremovableNode:    "n1",
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantBlockingReason:     drain.NotEnoughPdb,
			wantDisruptionsAllowed: map[string]int32{"pdb": 0},
		},
		{
			name:                   "PDB budget exhausted by sibling node in the group, second node is removable but risky",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(1),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:        false,
			wantRemovableLen:       2,
			wantDestinations:       map[string]bool{"dest": true},
			wantRisky:              []string{"n2"},
			wantDisruptionsAllowed: map[string]int32{"pdb": -1},
		},
		{
			name:                   "PDB budget consumed by a node in the group is rolled back when another node is unremovable",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, podUnmovable},
			pdbs:                   pdbWithDisruptionsAllowed(1),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantUnremovable:        true,
			wantUnremovableNode:    "n2",
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 1},
		},
		{
			name:                   "cancelled context aborts simulation without marking nodes unremovable",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(2),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			cancelCtx:              true,
			wantErr:                context.Canceled,
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 2},
			wantSnapshotPodCounts:  map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                   "context cancelled during successful final node simulation rolls back the group",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(2),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			cancelCtxOnNodeSim:     "n2",
			wantErr:                context.Canceled,
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 2},
			wantSnapshotPodCounts:  map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                   "context cancelled during unsuccessful final node simulation does not mark nodes unremovable",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, podUnmovable},
			pdbs:                   pdbWithDisruptionsAllowed(1),
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			cancelCtxOnNodeSim:     "n2",
			wantErr:                context.Canceled,
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 1},
			wantSnapshotPodCounts:  map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                        "context cancelled during final PDB accounting prevents committing the group",
			groupNodes:                  []string{"n1", "n2"},
			pods:                        []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                        pdbWithDisruptionsAllowed(2),
			initialDestinations:         map[string]bool{"dest": true, "n1": true, "n2": true},
			cancelCtxOnPdbAccountingPod: pdbPod2.Name,
			wantErr:                     context.Canceled,
			wantDestinations:            map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed:      map[string]int32{"pdb": 2},
			wantSnapshotPodCounts:       map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                   "PDB tracker setup failure aborts simulation without marking nodes unremovable",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pod1, pod2},
			pdbs:                   pdbWithDisruptionsAllowed(2),
			pdbTrackerPdbsOverride: pdbWithInvalidSelector,
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantErrMsg:             "failed to initialize PDB tracker",
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantSnapshotPodCounts:  map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                 "PDB tracker restore failure after unremovable node is returned as error",
			groupNodes:           []string{"n1", "n2"},
			pods:                 []*apiv1.Pod{pdbPod1, podUnmovable},
			pdbs:                 pdbWithDisruptionsAllowed(1),
			pdbTrackerSetPdbsErr: errSetPdbs,
			initialDestinations:  map[string]bool{"dest": true, "n1": true, "n2": true},
			wantErr:              errSetPdbs,
			wantDestinations:     map[string]bool{"dest": true, "n1": true, "n2": true},
			// The cluster snapshot is still rolled back, only the PDB tracker restore fails.
			wantSnapshotPodCounts: map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
		{
			name:                   "cluster snapshot commit failure rolls back snapshot and PDB tracker",
			groupNodes:             []string{"n1", "n2"},
			pods:                   []*apiv1.Pod{pdbPod1, pdbPod2},
			pdbs:                   pdbWithDisruptionsAllowed(2),
			failSnapshotCommit:     true,
			initialDestinations:    map[string]bool{"dest": true, "n1": true, "n2": true},
			wantErr:                errCommitFailed,
			wantDestinations:       map[string]bool{"dest": true, "n1": true, "n2": true},
			wantDisruptionsAllowed: map[string]int32{"pdb": 2},
			wantSnapshotPodCounts:  map[string]int{"dest": 0, "n1": 1, "n2": 1},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, snapshot, []*apiv1.Node{node1, node2, destNode}, tc.pods)

			destinations := make(map[string]bool, len(tc.initialDestinations))
			for k, v := range tc.initialDestinations {
				destinations[k] = v
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}

			var tracker pdb.RemainingPdbTracker
			if tc.pdbs != nil {
				basicTracker := pdb.NewBasicRemainingPdbTracker()
				assert.NoError(t, basicTracker.SetPdbs(tc.pdbs))
				tracker = basicTracker
				var onRemovePods func([]*apiv1.Pod)
				if tc.cancelCtxOnPdbAccountingPod != "" {
					onRemovePods = func(pods []*apiv1.Pod) {
						for _, p := range pods {
							if p.Name == tc.cancelCtxOnPdbAccountingPod {
								cancel()
							}
						}
					}
				}
				if tc.pdbTrackerPdbsOverride != nil || tc.pdbTrackerSetPdbsErr != nil || onRemovePods != nil {
					tracker = &fakeRemainingPdbTracker{
						RemainingPdbTracker: basicTracker,
						pdbsOverride:        tc.pdbTrackerPdbsOverride,
						setPdbsErr:          tc.pdbTrackerSetPdbsErr,
						onRemovePods:        onRemovePods,
					}
				}
			}

			simulatorSnapshot := snapshot
			if tc.failSnapshotCommit || tc.cancelCtxOnNodeSim != "" {
				failAtDepth := 0
				if tc.failSnapshotCommit {
					// Fail only the commit of the fork created for the whole group (depth 1), not the commits
					// of forks created when simulating individual nodes.
					failAtDepth = 1
				}
				var onGetNodeInfo func(string)
				if tc.cancelCtxOnNodeSim != "" {
					onGetNodeInfo = func(nodeName string) {
						if nodeName == tc.cancelCtxOnNodeSim {
							cancel()
						}
					}
				}
				simulatorSnapshot = &fakeClusterSnapshot{
					ClusterSnapshot:   snapshot,
					failCommitAtDepth: failAtDepth,
					onGetNodeInfo:     onGetNodeInfo,
				}
			}

			r := NewRemovalSimulator(registry, simulatorSnapshot, testDeleteOptions(), nil, true)
			result, err := r.SimulateNodeGroupRemoval(ctx, tc.groupNodes, destinations, time.Now(), tracker)
			removable, unremovable := result.Removable, result.Unremovable
			if tc.wantErrMsg != "" {
				assert.ErrorContains(t, err, tc.wantErrMsg)
			} else {
				assert.ErrorIs(t, err, tc.wantErr)
			}

			if tc.wantUnremovable {
				assert.NotNil(t, unremovable)
				assert.Nil(t, removable)
				if unremovable != nil {
					assert.Equal(t, tc.wantUnremovableNode, unremovable.Node.Name)
				}
				if unremovable != nil && tc.wantBlockingReason != 0 {
					assert.Equal(t, BlockedByPod, unremovable.Reason)
					if assert.NotNil(t, unremovable.BlockingPod) {
						assert.Equal(t, tc.wantBlockingReason, unremovable.BlockingPod.Reason)
					}
				}
			} else {
				assert.Nil(t, unremovable)
				assert.Len(t, removable, tc.wantRemovableLen)
				gotRisky := make([]string, 0, len(removable))
				for _, rm := range removable {
					if rm.IsRisky {
						gotRisky = append(gotRisky, rm.Node.Name)
					}
				}
				if diff := cmp.Diff(tc.wantRisky, gotRisky, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("risky nodes mismatch (-want +got):\n%s", diff)
				}
			}
			if diff := cmp.Diff(tc.wantDestinations, destinations); diff != "" {
				t.Errorf("destinationMap mismatch (-want +got):\n%s", diff)
			}
			if tc.wantDisruptionsAllowed != nil {
				gotDisruptionsAllowed := make(map[string]int32)
				for _, p := range tracker.GetPdbs() {
					gotDisruptionsAllowed[p.Name] = p.Status.DisruptionsAllowed
				}
				if diff := cmp.Diff(tc.wantDisruptionsAllowed, gotDisruptionsAllowed); diff != "" {
					t.Errorf("PDB disruptions allowed mismatch (-want +got):\n%s", diff)
				}
			}
			for nodeName, wantPods := range tc.wantSnapshotPodCounts {
				nodeInfo, err := snapshot.GetNodeInfo(nodeName)
				if assert.NoErrorf(t, err, "node %s should be present in the snapshot", nodeName) {
					assert.Lenf(t, nodeInfo.Pods(), wantPods, "pod count mismatch in the snapshot for node %s", nodeName)
				}
			}
			for _, nodeName := range tc.wantRemovedFromSnapshot {
				_, err := snapshot.GetNodeInfo(nodeName)
				assert.ErrorIsf(t, err, clustersnapshot.ErrNodeNotFound, "node %s should be removed from the snapshot", nodeName)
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

// fakeRemainingPdbTracker wraps a RemainingPdbTracker and allows injecting failures and hooks.
type fakeRemainingPdbTracker struct {
	pdb.RemainingPdbTracker
	// pdbsOverride, if set, is returned by GetPdbs instead of the wrapped tracker's PDBs.
	pdbsOverride []*policyv1.PodDisruptionBudget
	// setPdbsErr, if set, is returned by SetPdbs without modifying the wrapped tracker.
	setPdbsErr error
	// onRemovePods, if set, is invoked after RemovePods mutates the wrapped tracker.
	onRemovePods func([]*apiv1.Pod)
}

func (f *fakeRemainingPdbTracker) GetPdbs() []*policyv1.PodDisruptionBudget {
	if f.pdbsOverride != nil {
		return f.pdbsOverride
	}
	return f.RemainingPdbTracker.GetPdbs()
}

func (f *fakeRemainingPdbTracker) SetPdbs(pdbs []*policyv1.PodDisruptionBudget) error {
	if f.setPdbsErr != nil {
		return f.setPdbsErr
	}
	return f.RemainingPdbTracker.SetPdbs(pdbs)
}

func (f *fakeRemainingPdbTracker) RemovePods(pods []*apiv1.Pod) {
	f.RemainingPdbTracker.RemovePods(pods)
	if f.onRemovePods != nil {
		f.onRemovePods(pods)
	}
}

var errCommitFailed = errors.New("commit failed")

// fakeClusterSnapshot wraps a ClusterSnapshot to inject hooks and failures.
// When failCommitAtDepth > 0, Commit() fails at that fork depth, leaving the snapshot unchanged
// and the fork open, like a failing ClusterSnapshotStore.Commit().
type fakeClusterSnapshot struct {
	clustersnapshot.ClusterSnapshot
	failCommitAtDepth int
	depth             int
	onGetNodeInfo     func(string)
}

func (s *fakeClusterSnapshot) GetNodeInfo(nodeName string) (*framework.NodeInfo, error) {
	if s.onGetNodeInfo != nil {
		s.onGetNodeInfo(nodeName)
	}
	return s.ClusterSnapshot.GetNodeInfo(nodeName)
}

func (s *fakeClusterSnapshot) Fork() {
	s.depth++
	s.ClusterSnapshot.Fork()
}

func (s *fakeClusterSnapshot) Revert() {
	s.depth--
	s.ClusterSnapshot.Revert()
}

func (s *fakeClusterSnapshot) Commit() error {
	if s.failCommitAtDepth > 0 && s.depth == s.failCommitAtDepth {
		return errCommitFailed
	}
	s.depth--
	return s.ClusterSnapshot.Commit()
}
