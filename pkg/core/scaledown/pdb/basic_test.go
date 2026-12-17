/*
Copyright 2023 The Kubernetes Authors.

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

package pdb

import (
	"fmt"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

var (
	one    = intstr.FromInt32(1)
	label1 = "label-1"
	label2 = "label-2"
	pdb1   = &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo",
			Namespace: "ns",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &one,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					label1: "true",
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{
			DisruptionsAllowed: 1,
		},
	}
	pdb2 = &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bar",
			Namespace: "ns",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &one,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					label2: "true",
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{
			DisruptionsAllowed: 2,
		},
	}
	pdb1Copy = &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "foo",
			Namespace: "ns",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &one,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					label1: "true",
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{
			DisruptionsAllowed: 1,
		},
	}
	pdb2Copy = &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bar",
			Namespace: "ns",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &one,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					label2: "true",
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{
			DisruptionsAllowed: 2,
		},
	}
)

func TestBasicCanRemovePods(t *testing.T) {
	testCases := []struct {
		name            string
		podsLabel1      int
		podsLabel2      int
		podsBothLabels  int
		pdbs            []*policyv1.PodDisruptionBudget
		pdbsDisruptions [2]int32
		canDisrupt      bool
		inParallel      bool
	}{
		{
			name:       "No pdbs",
			podsLabel1: 2,
			podsLabel2: 1,
			canDisrupt: true,
			inParallel: true,
		},
		{
			name:            "Not enough pod disruption budgets",
			podsLabel1:      2,
			podsLabel2:      1,
			pdbs:            []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			pdbsDisruptions: [2]int32{1, 0},
			canDisrupt:      false,
			inParallel:      false,
		},
		{
			name:            "Pod disruption budgets is at risk",
			podsLabel1:      2,
			podsLabel2:      1,
			pdbs:            []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			pdbsDisruptions: [2]int32{1, 2},
			canDisrupt:      true,
		},
		{
			name:            "Enough pod disruption budgets",
			podsLabel1:      2,
			podsLabel2:      3,
			pdbs:            []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			pdbsDisruptions: [2]int32{2, 4},
			canDisrupt:      true,
			inParallel:      true,
		},
		{
			name:            "Pod covered with both PDBs can be moved",
			podsLabel1:      1,
			podsLabel2:      1,
			podsBothLabels:  1,
			pdbs:            []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			pdbsDisruptions: [2]int32{1, 1},
			canDisrupt:      true,
			inParallel:      true,
		},
		{
			name:            "Pod covered with both PDBs, is risky",
			podsLabel1:      2,
			podsLabel2:      2,
			podsBothLabels:  1,
			pdbs:            []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			pdbsDisruptions: [2]int32{2, 1},
			canDisrupt:      true,
			inParallel:      false,
		},
	}
	for _, test := range testCases {
		pdb1.Status.DisruptionsAllowed = test.pdbsDisruptions[0]
		pdb2.Status.DisruptionsAllowed = test.pdbsDisruptions[1]
		tracker := NewBasicRemainingPdbTracker()
		assert.NoError(t, tracker.SetPdbs(test.pdbs))
		pods := makePodsWithLabel(label1, test.podsLabel1)
		pods2 := makePodsWithLabel(label2, test.podsLabel2-test.podsBothLabels)
		if test.podsBothLabels > 0 {
			addLabelToPods(pods[:test.podsBothLabels], label2)
		}
		pods = append(pods, pods2...)
		gotDisrupt, inParallel, _ := tracker.CanRemovePods(pods)
		if gotDisrupt != test.canDisrupt || inParallel != test.inParallel {
			t.Errorf("%s: CanDisrupt() return %v, %v, want %v, %v", test.name, gotDisrupt, inParallel, test.canDisrupt, test.inParallel)
		}
	}
}

func TestBasicRemovePods(t *testing.T) {
	testCases := []struct {
		name                   string
		podsLabel1             int
		podsLabel2             int
		podsBothLabels         int
		pdbs                   []*policyv1.PodDisruptionBudget
		updatedPdbs            []*policyv1.PodDisruptionBudget
		pdbsDisruptions        [2]int32
		updatedPdbsDisruptions [2]int32
	}{
		{
			name:                   "Pod covered with both PDBs",
			podsLabel1:             1,
			podsLabel2:             1,
			podsBothLabels:         1,
			pdbs:                   []*policyv1.PodDisruptionBudget{pdb1, pdb2},
			updatedPdbs:            []*policyv1.PodDisruptionBudget{pdb1Copy, pdb2Copy},
			pdbsDisruptions:        [2]int32{1, 1},
			updatedPdbsDisruptions: [2]int32{0, 0},
		},
		{
			name:           "No PDBs",
			pdbs:           []*policyv1.PodDisruptionBudget{},
			updatedPdbs:    []*policyv1.PodDisruptionBudget{},
			podsLabel1:     2,
			podsLabel2:     3,
			podsBothLabels: 1,
		},
	}
	for _, test := range testCases {
		pdb1.Status.DisruptionsAllowed = test.pdbsDisruptions[0]
		pdb2.Status.DisruptionsAllowed = test.pdbsDisruptions[1]
		tracker := NewBasicRemainingPdbTracker()
		assert.NoError(t, tracker.SetPdbs(test.pdbs))
		pods := makePodsWithLabel(label1, test.podsLabel1)
		pods2 := makePodsWithLabel(label2, test.podsLabel2-test.podsBothLabels)
		if test.podsBothLabels > 0 {
			addLabelToPods(pods[:test.podsBothLabels], label2)
		}
		pods = append(pods, pods2...)

		pdb1Copy.Status.DisruptionsAllowed = test.updatedPdbsDisruptions[0]
		pdb2Copy.Status.DisruptionsAllowed = test.updatedPdbsDisruptions[1]
		wantTracker := NewBasicRemainingPdbTracker()
		assert.NoError(t, wantTracker.SetPdbs(test.updatedPdbs))
		tracker.RemovePods(pods)
		if diff := cmp.Diff(wantTracker.GetPdbs(), tracker.GetPdbs()); diff != "" {
			t.Errorf("Update() diff (-want +got):\n%s", diff)
		}
	}
}

func makePodsWithLabel(label string, amount int) []*apiv1.Pod {
	pods := []*apiv1.Pod{}
	for i := 0; i < amount; i++ {
		pod := &apiv1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:            fmt.Sprintf("pod-1-%d", i),
				Namespace:       "ns",
				OwnerReferences: GenerateOwnerReferences("rs", "ReplicaSet", "extensions/v1beta1", ""),
				Labels: map[string]string{
					label: "true",
				},
			},
			Spec: apiv1.PodSpec{},
		}
		pods = append(pods, pod)
	}
	return pods
}

func addLabelToPods(pods []*apiv1.Pod, label string) {
	for _, pod := range pods {
		pod.Labels[label] = "true"
	}
}

func TestBasicRemainingPdbTrackerInvertedIndexAndConcurrency(t *testing.T) {
	// Build >64 PDBs in one namespace (exercising both indexed lookup and >64 heap-fallback counts)
	// including single-label, multi-label sharing a common key, matchExpressions, empty selector,
	// nil selector, and DisruptionsAllowed=0 override.
	pdbs := make([]*policyv1.PodDisruptionBudget, 0, 72)
	for i := 0; i < 65; i++ {
		pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("svc-pdb-%d", i),
				Namespace: "ns-large",
			},
			Spec: policyv1.PodDisruptionBudgetSpec{
				Selector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"tier":                   "backend",
						"app.kubernetes.io/name": fmt.Sprintf("svc-%d", i),
					},
				},
			},
			Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 2},
		})
	}
	// Blocking PDB (DisruptionsAllowed=0) on svc-64 + secondary label
	pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "blocking-pdb",
			Namespace: "ns-large",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"critical": "yes",
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 0},
	})
	// MatchExpressions fallback PDB with DisruptionsAllowed=1
	pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "expr-pdb",
			Namespace: "ns-large",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{Key: "env", Operator: metav1.LabelSelectorOpIn, Values: []string{"prod"}},
				},
			},
		},
		Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 1},
	})
	// Match-all empty selector in another namespace
	pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "all-pdb",
			Namespace: "ns-all",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{},
		},
		Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 1},
	})
	// Nil selector (matches nothing)
	pdbs = append(pdbs, &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "none-pdb",
			Namespace: "ns-large",
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: nil,
		},
		Status: policyv1.PodDisruptionBudgetStatus{DisruptionsAllowed: 0},
	})

	tracker := NewBasicRemainingPdbTracker()
	assert.NoError(t, tracker.SetPdbs(pdbs))

	// GetPdbs preserves exact input order.
	gotPdbs := tracker.GetPdbs()
	assert.Len(t, gotPdbs, len(pdbs))
	for i := range pdbs {
		assert.Equal(t, pdbs[i].Name, gotPdbs[i].Name)
	}

	// Verify multi-key partial match does NOT falsely match.
	partialPod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "partial",
			Namespace: "ns-large",
			Labels:    map[string]string{"tier": "backend"},
		},
	}
	assert.False(t, tracker.HasMatchingPdb(partialPod))
	assert.False(t, tracker.HasBlockingPdb(partialPod))

	// Verify multi-key exact match + expr-pdb match + DisruptionsAllowed=0 override over inParallel=false.
	podA := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-a",
			Namespace: "ns-large",
			Labels:    map[string]string{"tier": "backend", "app.kubernetes.io/name": "svc-10", "env": "prod"},
		},
	}
	podB := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-b",
			Namespace: "ns-large",
			Labels:    map[string]string{"tier": "backend", "app.kubernetes.io/name": "svc-10", "env": "prod"},
		},
	}
	podBlocked := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-blocked",
			Namespace: "ns-large",
			Labels:    map[string]string{"critical": "yes"},
		},
	}
	podMatchAll := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-all",
			Namespace: "ns-all",
		},
	}

	assert.True(t, tracker.HasMatchingPdb(podA))
	assert.False(t, tracker.HasBlockingPdb(podA))
	assert.True(t, tracker.HasBlockingPdb(podBlocked))
	assert.True(t, tracker.HasMatchingPdb(podMatchAll))
	assert.Len(t, tracker.MatchingPdbs(podA), 2)

	// Two pods matching expr-pdb (DisruptionsAllowed=1) -> canRemove=true, inParallel=false.
	canRemove, inParallel, blocking := tracker.CanRemovePods([]*apiv1.Pod{podA, podB})
	assert.True(t, canRemove)
	assert.False(t, inParallel)
	assert.NotNil(t, blocking)

	// Adding podBlocked AFTER podA & podB must override inParallel=false to canRemove=false.
	canRemove, inParallel, blocking = tracker.CanRemovePods([]*apiv1.Pod{podA, podB, podBlocked})
	assert.False(t, canRemove)
	assert.False(t, inParallel)
	assert.Equal(t, podBlocked, blocking.Pod)

	// Concurrent read-only safety under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for iter := 0; iter < 50; iter++ {
				cr, ip, _ := tracker.CanRemovePods([]*apiv1.Pod{podA, podB})
				if !cr || ip {
					t.Errorf("unexpected CanRemovePods(podA, podB): cr=%v ip=%v", cr, ip)
				}
				cr2, ip2, _ := tracker.CanRemovePods([]*apiv1.Pod{podA, podB, podBlocked})
				if cr2 || ip2 {
					t.Errorf("unexpected CanRemovePods(with blocked): cr=%v ip=%v", cr2, ip2)
				}
				if !tracker.HasBlockingPdb(podBlocked) || tracker.HasBlockingPdb(podA) {
					t.Errorf("unexpected HasBlockingPdb result")
				}
				if !tracker.HasMatchingPdb(podMatchAll) {
					t.Errorf("expected match-all PDB to match")
				}
			}
		}()
	}
	wg.Wait()

	// RemovePods must decrement every matching PDB (both svc-pdb-10 and expr-pdb).
	tracker.RemovePods([]*apiv1.Pod{podA})
	assert.True(t, tracker.HasBlockingPdb(podB)) // expr-pdb dropped from 1 to 0
	assert.Equal(t, int32(1), tracker.GetPdbs()[10].Status.DisruptionsAllowed)
	// Original input PDB must NOT have been mutated.
	assert.Equal(t, int32(2), pdbs[10].Status.DisruptionsAllowed)

	// Invalid label key must fail validation via fallback without leaving partial state.
	badPdb := &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "ns"},
		Spec: policyv1.PodDisruptionBudgetSpec{
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"UPPER.PREFIX/key": "val"},
			},
		},
	}
	assert.Error(t, tracker.SetPdbs([]*policyv1.PodDisruptionBudget{badPdb}))
	assert.Nil(t, tracker.GetPdbs())
}
