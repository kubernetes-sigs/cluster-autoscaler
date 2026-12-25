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
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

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
			wantDRASlices := toTestDRASlices(t, tc.wantSlices)
			if diff := cmp.Diff(wantDRASlices, slices, draSliceCmpOpts()...); diff != "" {
				t.Errorf("snapshotSliceLister.List(): unexpected output (-want +got): %s", diff)
			}
		})
	}
}

func TestSnapshotSliceListerListWithDeviceTaintRules(t *testing.T) {
	noExecuteTaint := resourceapi.DeviceTaint{
		Key:    "example.com/unhealthy",
		Value:  "true",
		Effect: resourceapi.DeviceTaintEffectNoExecute,
	}
	noScheduleTaint := resourceapi.DeviceTaint{
		Key:    "example.com/maintenance",
		Effect: resourceapi.DeviceTaintEffectNoSchedule,
	}
	existingTaint := resourceapi.DeviceTaint{
		Key:    "example.com/preexisting",
		Effect: resourceapi.DeviceTaintEffectNoSchedule,
	}

	makeSlice := func(name, nodeName, driver, pool string, devices ...resourceapi.Device) *resourceapi.ResourceSlice {
		return &resourceapi.ResourceSlice{
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
			Spec: resourceapi.ResourceSliceSpec{
				Driver:   driver,
				NodeName: ptr.To(nodeName),
				Pool:     resourceapi.ResourcePool{Name: pool, Generation: 1, ResourceSliceCount: 1},
				Devices:  devices,
			},
		}
	}

	for _, tc := range []struct {
		testName    string
		localSlices map[string][]*resourceapi.ResourceSlice
		addedSlices map[string][]*resourceapi.ResourceSlice
		taintRules  []*resourceapi.DeviceTaintRule
		wantSlices  []*resourceapi.ResourceSlice
	}{
		{
			testName: "empty DeviceSelector matches all devices",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{Name: "gpu-0"})},
			},
			taintRules: []*resourceapi.DeviceTaintRule{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "taint-all"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: &resourceapi.DeviceTaintSelector{},
						Taint:          noExecuteTaint,
					},
				},
			},
			wantSlices: []*resourceapi.ResourceSlice{
				makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{Name: "gpu-0", Taints: []resourceapi.DeviceTaint{noExecuteTaint}}),
			},
		},
		{
			testName: "nil DeviceSelector matches no devices",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{Name: "gpu-0"})},
			},
			taintRules: []*resourceapi.DeviceTaintRule{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "no-selector"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: nil,
						Taint:          noExecuteTaint,
					},
				},
			},
			wantSlices: []*resourceapi.ResourceSlice{
				makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{Name: "gpu-0"}),
			},
		},
		{
			testName: "driver, pool, and device selectors filter accurately",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{Name: "gpu-0"}, resourceapi.Device{Name: "gpu-1"})},
				"n2": {makeSlice("s2", "n2", "other.example.com", "n2", resourceapi.Device{Name: "gpu-0"})},
			},
			taintRules: []*resourceapi.DeviceTaintRule{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "taint-n1-gpu-0"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: &resourceapi.DeviceTaintSelector{
							Driver: ptr.To("gpu.example.com"),
							Pool:   ptr.To("n1"),
							Device: ptr.To("gpu-0"),
						},
						Taint: noExecuteTaint,
					},
				},
			},
			wantSlices: []*resourceapi.ResourceSlice{
				makeSlice("s1", "n1", "gpu.example.com", "n1",
					resourceapi.Device{Name: "gpu-0", Taints: []resourceapi.DeviceTaint{noExecuteTaint}},
					resourceapi.Device{Name: "gpu-1"},
				),
				makeSlice("s2", "n2", "other.example.com", "n2", resourceapi.Device{Name: "gpu-0"}),
			},
		},
		{
			testName: "multiple rules append to existing device taints",
			localSlices: map[string][]*resourceapi.ResourceSlice{
				"n1": {makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{
					Name:   "gpu-0",
					Taints: append(make([]resourceapi.DeviceTaint, 0, 4), existingTaint),
				})},
			},
			taintRules: []*resourceapi.DeviceTaintRule{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "rule-1"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: &resourceapi.DeviceTaintSelector{Driver: ptr.To("gpu.example.com")},
						Taint:          noExecuteTaint,
					},
				},
				{
					ObjectMeta: metav1.ObjectMeta{Name: "rule-2"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: &resourceapi.DeviceTaintSelector{Driver: ptr.To("gpu.example.com")},
						Taint:          noScheduleTaint,
					},
				},
			},
			wantSlices: []*resourceapi.ResourceSlice{
				makeSlice("s1", "n1", "gpu.example.com", "n1", resourceapi.Device{
					Name:   "gpu-0",
					Taints: []resourceapi.DeviceTaint{existingTaint, noExecuteTaint, noScheduleTaint},
				}),
			},
		},
		{
			testName: "taint rules also apply to dynamically added node slices",
			addedSlices: map[string][]*resourceapi.ResourceSlice{
				"template-n1": {makeSlice("s-tmpl", "template-n1", "gpu.example.com", "template-n1", resourceapi.Device{Name: "gpu-0"})},
			},
			taintRules: []*resourceapi.DeviceTaintRule{
				{
					ObjectMeta: metav1.ObjectMeta{Name: "taint-driver"},
					Spec: resourceapi.DeviceTaintRuleSpec{
						DeviceSelector: &resourceapi.DeviceTaintSelector{Driver: ptr.To("gpu.example.com")},
						Taint:          noExecuteTaint,
					},
				},
			},
			wantSlices: []*resourceapi.ResourceSlice{
				makeSlice("s-tmpl", "template-n1", "gpu.example.com", "template-n1", resourceapi.Device{Name: "gpu-0", Taints: []resourceapi.DeviceTaint{noExecuteTaint}}),
			},
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			origSlices := make(map[string][]*resourceapi.ResourceSlice, len(tc.localSlices))
			for nodeName, s := range tc.localSlices {
				for _, slice := range s {
					origSlices[nodeName] = append(origSlices[nodeName], slice.DeepCopy())
				}
			}

			snapshot := NewSnapshot(nil, tc.localSlices, nil, nil, tc.taintRules...)
			for nodeName, s := range tc.addedSlices {
				if err := snapshot.AddNodeResourceSlices(nodeName, s); err != nil {
					t.Fatalf("AddNodeResourceSlices(%q): unexpected error: %v", nodeName, err)
				}
			}

			gotSlices, err := snapshot.ResourceSlices().ListWithDeviceTaintRules()
			if err != nil {
				t.Fatalf("ListWithDeviceTaintRules(): unexpected error: %v", err)
			}
			wantDRASlices := toTestDRASlices(t, tc.wantSlices)
			if diff := cmp.Diff(wantDRASlices, gotSlices, draSliceCmpOpts()...); diff != "" {
				t.Errorf("ListWithDeviceTaintRules(): unexpected output (-want +got): %s", diff)
			}
			// Input ResourceSlices (which may be shared with the informer cache) must never be mutated.
			if diff := cmp.Diff(origSlices, tc.localSlices, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("ListWithDeviceTaintRules() mutated input ResourceSlices (-want +got): %s", diff)
			}
		})
	}
}
