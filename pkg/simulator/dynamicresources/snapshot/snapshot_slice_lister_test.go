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

package snapshot

import (
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	draapi "k8s.io/dynamic-resource-allocation/api"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// convertedSlicesDiffOpts are the cmp options needed to compare lists of ResourceSlices returned by snapshotSliceLister.
var convertedSlicesDiffOpts = []cmp.Option{
	cmpopts.EquateEmpty(),
	test.IgnoreObjectOrder[*draapi.ResourceSlice](),
	// The converted ResourceSlices contain unexported fields, which cmp can't handle by default.
	cmpopts.EquateComparable(draapi.UniqueString{}),
	cmpopts.IgnoreUnexported(draapi.ResourceSlice{}),
}

// convertSlices converts the provided ResourceSlices to the representation returned by snapshotSliceLister.
func convertSlices(t *testing.T, slices []*resourceapi.ResourceSlice) []*draapi.ResourceSlice {
	t.Helper()
	var result []*draapi.ResourceSlice
	for _, slice := range slices {
		converted := &draapi.ResourceSlice{}
		if err := draapi.Convert_v1_ResourceSlice_To_api_ResourceSlice(slice, converted, nil); err != nil {
			t.Fatalf("couldn't convert ResourceSlice %s: %v", slice.Name, err)
		}
		result = append(result, converted)
	}
	return result
}

func TestSnapshotSliceListerList(t *testing.T) {
	var (
		n1Name       = "n1"
		n2Name       = "n2"
		trueValue    = true
		localSlice1  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-1", UID: "local-slice-1"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
		localSlice2  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-2", UID: "local-slice-2"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
		localSlice3  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-3", UID: "local-slice-3"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n2Name}}
		localSlice4  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-4", UID: "local-slice-4"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n2Name}}
		globalSlice1 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-1", UID: "global-slice-1"}, Spec: resourceapi.ResourceSliceSpec{AllNodes: &trueValue}}
		globalSlice2 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-2", UID: "global-slice-2"}, Spec: resourceapi.ResourceSliceSpec{AllNodes: &trueValue}}
		globalSlice3 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-3", UID: "global-slice-3"}, Spec: resourceapi.ResourceSliceSpec{NodeSelector: &apiv1.NodeSelector{}}}
	)

	for _, tc := range []struct {
		testName     string
		localSlices  map[string][]*resourceapi.ResourceSlice
		globalSlices []*resourceapi.ResourceSlice
		wantSlices   []*resourceapi.ResourceSlice
	}{
		{
			testName:   "no slices in snapshot",
			wantSlices: []*resourceapi.ResourceSlice{},
		},
		{
			testName: "local slices in snapshot",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {localSlice1, localSlice2},
				"n2": {localSlice3, localSlice4},
			},
			wantSlices: []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3, localSlice4},
		},
		{
			testName:     "global slices in snapshot",
			globalSlices: []*resourceapi.ResourceSlice{globalSlice1, globalSlice2, globalSlice3},
			wantSlices:   []*resourceapi.ResourceSlice{globalSlice1, globalSlice2, globalSlice3},
		},
		{
			testName: "global and local slices in snapshot",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {localSlice1, localSlice2},
				"n2": {localSlice3, localSlice4},
			},
			globalSlices: []*resourceapi.ResourceSlice{globalSlice1, globalSlice2, globalSlice3},
			wantSlices:   []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3, localSlice4, globalSlice1, globalSlice2, globalSlice3},
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			snapshot := NewSnapshot(nil, tc.localSlices, tc.globalSlices, nil)
			var resourceSliceLister = snapshot.ResourceSlices()
			slices, err := resourceSliceLister.ListWithDeviceTaintRules()
			if err != nil {
				t.Fatalf("snapshotSliceLister.List(): got unexpected error: %v", err)
			}
			if diff := cmp.Diff(convertSlices(t, tc.wantSlices), slices, convertedSlicesDiffOpts...); diff != "" {
				t.Errorf("snapshotSliceLister.List(): unexpected output (-want +got): %s", diff)
			}
		})
	}
}

func TestSnapshotSliceListerListReusesConvertedSlices(t *testing.T) {
	var (
		n1Name      = "n1"
		n2Name      = "n2"
		trueValue   = true
		n1Slice     = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "n1-slice", UID: "n1-slice"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
		newN1Slice  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "new-n1-slice", UID: "new-n1-slice"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
		n2Slice     = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "n2-slice", UID: "n2-slice"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n2Name}}
		globalSlice = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice", UID: "global-slice"}, Spec: resourceapi.ResourceSliceSpec{AllNodes: &trueValue}}
	)

	snapshot := NewSnapshot(nil, map[string][]*resourceapi.ResourceSlice{"n1": {n1Slice}}, []*resourceapi.ResourceSlice{globalSlice}, nil)
	lister := snapshot.ResourceSlices()

	// The listed objects are compared by identity, to verify that they are reused instead of being converted again.
	sameObjects := cmp.Comparer(func(a, b *draapi.ResourceSlice) bool { return a == b })
	slicesByName := func(listed []*draapi.ResourceSlice) map[string]*draapi.ResourceSlice {
		result := make(map[string]*draapi.ResourceSlice, len(listed))
		for _, slice := range listed {
			result[slice.Name] = slice
		}
		return result
	}
	listSlices := func(wantNames ...string) map[string]*draapi.ResourceSlice {
		t.Helper()
		listed, err := lister.ListWithDeviceTaintRules()
		if err != nil {
			t.Fatalf("snapshotSliceLister.List(): got unexpected error: %v", err)
		}
		result := slicesByName(listed)
		if diff := cmp.Diff(sets.New(wantNames...), sets.KeySet(result)); diff != "" {
			t.Fatalf("snapshotSliceLister.List(): unexpected slices listed (-want +got): %s", diff)
		}
		return result
	}

	// The slices should only be converted once, even if they're first listed concurrently.
	var wg sync.WaitGroup
	concurrentLists := make([][]*draapi.ResourceSlice, 10)
	concurrentErrs := make([]error, len(concurrentLists))
	for i := range concurrentLists {
		wg.Go(func() { concurrentLists[i], concurrentErrs[i] = lister.ListWithDeviceTaintRules() })
	}
	wg.Wait()
	baseSlices := listSlices("global-slice", "n1-slice")
	for i, listed := range concurrentLists {
		if concurrentErrs[i] != nil {
			t.Fatalf("snapshotSliceLister.List(): got unexpected error: %v", concurrentErrs[i])
		}
		if diff := cmp.Diff(baseSlices, slicesByName(listed), sameObjects); diff != "" {
			t.Errorf("snapshotSliceLister.List(): slices listed concurrently weren't reused (-want +got): %s", diff)
		}
	}

	// Slices changed in a fork should be converted, without converting the unchanged slices again.
	snapshot.Fork()
	snapshot.RemoveNodeResourceSlices("n1")
	if err := snapshot.AddNodeResourceSlices("n1", []*resourceapi.ResourceSlice{newN1Slice}); err != nil {
		t.Fatalf("Snapshot.AddNodeResourceSlices(): got unexpected error: %v", err)
	}
	if err := snapshot.AddNodeResourceSlices("n2", []*resourceapi.ResourceSlice{n2Slice}); err != nil {
		t.Fatalf("Snapshot.AddNodeResourceSlices(): got unexpected error: %v", err)
	}
	forkedSlices := listSlices("global-slice", "n2-slice", "new-n1-slice")
	if forkedSlices["global-slice"] != baseSlices["global-slice"] {
		t.Errorf("snapshotSliceLister.List(): slice not changed in a fork wasn't reused")
	}
	if diff := cmp.Diff(forkedSlices, listSlices("global-slice", "n2-slice", "new-n1-slice"), sameObjects); diff != "" {
		t.Errorf("snapshotSliceLister.List(): slices changed in a fork weren't reused (-want +got): %s", diff)
	}

	// Reverting the fork should bring back the slices converted before the fork.
	snapshot.Revert()
	if diff := cmp.Diff(baseSlices, listSlices("global-slice", "n1-slice"), sameObjects); diff != "" {
		t.Errorf("snapshotSliceLister.List(): slices weren't reused after reverting a fork (-want +got): %s", diff)
	}

	// Committing a fork should keep the slices converted in the fork.
	snapshot.Fork()
	if err := snapshot.AddNodeResourceSlices("n2", []*resourceapi.ResourceSlice{n2Slice}); err != nil {
		t.Fatalf("Snapshot.AddNodeResourceSlices(): got unexpected error: %v", err)
	}
	forkedSlices = listSlices("global-slice", "n1-slice", "n2-slice")
	snapshot.Commit()
	if diff := cmp.Diff(forkedSlices, listSlices("global-slice", "n1-slice", "n2-slice"), sameObjects); diff != "" {
		t.Errorf("snapshotSliceLister.List(): slices weren't reused after committing a fork (-want +got): %s", diff)
	}
}
