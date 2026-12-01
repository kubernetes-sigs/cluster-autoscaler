/*
Copyright 2025 The Kubernetes Authors.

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

package kubernetes

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1lister "k8s.io/client-go/listers/core/v1"
	v1policylister "k8s.io/client-go/listers/policy/v1"
	"k8s.io/client-go/tools/cache"
)

func makeTestPod(ns, name, nodeName string, phase apiv1.PodPhase) *apiv1.Pod {
	return &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      name,
		},
		Spec: apiv1.PodSpec{
			NodeName: nodeName,
		},
		Status: apiv1.PodStatus{
			Phase: phase,
		},
	}
}

func makeTestNode(name string, ready bool) *apiv1.Node {
	status := apiv1.ConditionFalse
	if ready {
		status = apiv1.ConditionTrue
	}
	return &apiv1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: apiv1.NodeStatus{
			Conditions: []apiv1.NodeCondition{
				{Type: apiv1.NodeReady, Status: status},
			},
		},
	}
}

func TestCachedAllPodListerInvalidationAndIsolation(t *testing.T) {
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	lister := newCachedAllPodLister(v1lister.NewPodLister(indexer), indexer)

	// Empty cache hit and transition to non-empty.
	got, err := lister.List()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty list, got %v, err=%v", got, err)
	}
	got, err = lister.List()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty cached list, got %v, err=%v", got, err)
	}

	p1 := makeTestPod("default", "p1", "n1", apiv1.PodRunning)
	p2 := makeTestPod("default", "p2", "n1", apiv1.PodRunning)
	pDone := makeTestPod("default", "p-done", "n1", apiv1.PodSucceeded)
	if err := indexer.Add(p1); err != nil {
		t.Fatal(err)
	}
	if err := indexer.Add(p2); err != nil {
		t.Fatal(err)
	}
	if err := indexer.Add(pDone); err != nil {
		t.Fatal(err)
	}

	got, err = lister.List()
	if err != nil || len(got) != 2 {
		t.Fatalf("expected 2 active pods, got %d, err=%v", len(got), err)
	}

	// Mutating the returned slice must not corrupt the cached snapshot.
	got[0] = nil
	got2, err := lister.List()
	if err != nil || len(got2) != 2 || got2[0] == nil || got2[1] == nil {
		t.Fatalf("cached slice was mutated by caller: %+v, err=%v", got2, err)
	}

	// Replace(nil) empties the indexer without invoking index funcs; lister must detect it.
	if err := indexer.Replace(nil, ""); err != nil {
		t.Fatal(err)
	}
	got, err = lister.List()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected empty list after Replace(nil), got %d pods, err=%v", len(got), err)
	}

	// Adding only a succeeded pod must return nil and still invalidate when a running pod is added.
	if err := indexer.Add(pDone); err != nil {
		t.Fatal(err)
	}
	got, err = lister.List()
	if err != nil || len(got) != 0 {
		t.Fatalf("expected 0 active pods when only succeeded pod present, got %d, err=%v", len(got), err)
	}
	if err := indexer.Add(p1); err != nil {
		t.Fatal(err)
	}
	got, err = lister.List()
	if err != nil || len(got) != 1 || got[0].Name != "p1" {
		t.Fatalf("expected [p1] after adding running pod, got %+v, err=%v", got, err)
	}
}

type hookedIndexer struct {
	cache.Indexer
	onGetByKey func(key string)
}

func (h *hookedIndexer) GetByKey(key string) (interface{}, bool, error) {
	if h.onGetByKey != nil {
		h.onGetByKey(key)
	}
	return h.Indexer.GetByKey(key)
}

// TestCachedListTrackerRejectsVersionAdvanceAcrossGetByKey deterministically
// reproduces the Replace(nil)+Add(firstKey) ABA interleaving inside load().
func TestCachedListTrackerRejectsVersionAdvanceAcrossGetByKey(t *testing.T) {
	baseIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	lister := newCachedAllPodLister(v1lister.NewPodLister(baseIndexer), baseIndexer).(*AllPodLister)

	p1 := makeTestPod("default", "p1", "n1", apiv1.PodRunning)
	p2 := makeTestPod("default", "p2", "n1", apiv1.PodRunning)
	if err := baseIndexer.Add(p1); err != nil {
		t.Fatal(err)
	}
	if err := baseIndexer.Add(p2); err != nil {
		t.Fatal(err)
	}

	// Populate cache with [p1, p2].
	got, err := lister.List()
	if err != nil || len(got) != 2 {
		t.Fatalf("expected 2 pods, got %d, err=%v", len(got), err)
	}

	// Identify whichever key was recorded as firstKey.
	snap := lister.cache.snap.Load()
	if snap == nil || !snap.hasRaw {
		t.Fatalf("expected populated snapshot")
	}
	firstPod := p1
	if snap.firstKey == "default/p2" {
		firstPod = p2
	}

	// Intercept GetByKey to simulate concurrent Replace(nil) followed by Add(firstPod)
	// between the initial s.ver check and GetByKey completion.
	hooked := &hookedIndexer{
		Indexer: baseIndexer,
		onGetByKey: func(_ string) {
			if err := baseIndexer.Replace(nil, ""); err != nil {
				t.Errorf("Replace(nil) failed: %v", err)
			}
			if err := baseIndexer.Add(firstPod); err != nil {
				t.Errorf("Add(firstPod) failed: %v", err)
			}
		},
	}
	lister.cache.indexer = hooked

	if items, ok := lister.cache.load(); ok {
		t.Fatalf("ABA bug: load() returned stale cached items %+v despite Replace(nil)+Add(firstKey)", items)
	}

	// Unhook and verify fresh List() sees only firstPod (ghost pod is gone).
	lister.cache.indexer = baseIndexer
	got, err = lister.List()
	if err != nil || len(got) != 1 || got[0].Name != firstPod.Name {
		t.Fatalf("expected only [%s], got %+v, err=%v", firstPod.Name, got, err)
	}
}

// TestCachedListTrackerConcurrentReplaceNilAndAddABA stresses concurrent readers
// against Replace(nil)+Add(firstKey) to verify no deleted ghost pod is ever
// returned after Replace(nil) completes.
func TestCachedListTrackerConcurrentReplaceNilAndAddABA(t *testing.T) {
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	lister := newCachedAllPodLister(v1lister.NewPodLister(indexer), indexer)

	var deletedGen atomic.Int64
	var stop atomic.Bool
	errCh := make(chan string, 1)

	const numReaders = 4
	var wg sync.WaitGroup
	wg.Add(numReaders)
	for r := 0; r < numReaders; r++ {
		go func() {
			defer wg.Done()
			for !stop.Load() {
				minCleanGen := deletedGen.Load()
				pods, err := lister.List()
				if err != nil {
					select {
					case errCh <- fmt.Sprintf("List error: %v", err):
					default:
					}
					return
				}
				for _, p := range pods {
					if p.Labels["role"] == "ghost" {
						var gen int64
						if _, scanErr := fmt.Sscanf(p.Name, "ghost-%d", &gen); scanErr == nil && gen <= minCleanGen {
							select {
							case errCh <- fmt.Sprintf("observed deleted ghost pod %s after deletedGen=%d", p.Name, minCleanGen):
							default:
							}
							return
						}
					}
				}
			}
		}()
	}

	for gen := int64(1); gen <= 200; gen++ {
		pAnchor := makeTestPod("default", "anchor", "n1", apiv1.PodRunning)
		pGhost := makeTestPod("default", fmt.Sprintf("ghost-%d", gen), "n1", apiv1.PodRunning)
		pGhost.Labels = map[string]string{"role": "ghost"}

		if err := indexer.Replace([]interface{}{pAnchor, pGhost}, ""); err != nil {
			t.Fatal(err)
		}
		// Warm the cached snapshot so readers hit the Replace(nil)+Add(anchor) window.
		_, _ = lister.List()

		if err := indexer.Replace(nil, ""); err != nil {
			t.Fatal(err)
		}
		if err := indexer.Add(pAnchor); err != nil {
			t.Fatal(err)
		}
		deletedGen.Store(gen)
	}

	stop.Store(true)
	wg.Wait()

	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}
}

func TestCachedNodeAndPDBListers(t *testing.T) {
	nodeIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	allNodes, readyNodes := newCachedNodeListers(v1lister.NewNodeLister(nodeIndexer), nodeIndexer)

	n1 := makeTestNode("n1", true)
	n2 := makeTestNode("n2", false)
	if err := nodeIndexer.Add(n1); err != nil {
		t.Fatal(err)
	}
	if err := nodeIndexer.Add(n2); err != nil {
		t.Fatal(err)
	}

	all, err := allNodes.List()
	if err != nil || len(all) != 2 {
		t.Fatalf("expected 2 all nodes, got %d, err=%v", len(all), err)
	}
	ready, err := readyNodes.List()
	if err != nil || len(ready) != 1 || ready[0].Name != "n1" {
		t.Fatalf("expected [n1] ready, got %+v, err=%v", ready, err)
	}

	// Update n2 to ready; both listers must reflect the update.
	if err := nodeIndexer.Update(makeTestNode("n2", true)); err != nil {
		t.Fatal(err)
	}
	ready, err = readyNodes.List()
	if err != nil || len(ready) != 2 {
		t.Fatalf("expected 2 ready nodes after update, got %d, err=%v", len(ready), err)
	}

	if err := nodeIndexer.Replace(nil, ""); err != nil {
		t.Fatal(err)
	}
	all, err = allNodes.List()
	if err != nil || len(all) != 0 {
		t.Fatalf("expected 0 all nodes after Replace(nil), got %d, err=%v", len(all), err)
	}
	ready, err = readyNodes.List()
	if err != nil || len(ready) != 0 {
		t.Fatalf("expected 0 ready nodes after Replace(nil), got %d, err=%v", len(ready), err)
	}

	pdbIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	pdbLister := newCachedPodDisruptionBudgetLister(v1policylister.NewPodDisruptionBudgetLister(pdbIndexer), pdbIndexer)
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "pdb-1"}}
	if err := pdbIndexer.Add(pdb); err != nil {
		t.Fatal(err)
	}
	pdbs, err := pdbLister.List()
	if err != nil || len(pdbs) != 1 || pdbs[0].Name != "pdb-1" {
		t.Fatalf("expected [pdb-1], got %+v, err=%v", pdbs, err)
	}
	if err := pdbIndexer.Replace(nil, ""); err != nil {
		t.Fatal(err)
	}
	pdbs, err = pdbLister.List()
	if err != nil || len(pdbs) != 0 {
		t.Fatalf("expected 0 pdbs after Replace(nil), got %d, err=%v", len(pdbs), err)
	}
}
