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

package provider

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

var (
	claim1 = &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim-1", UID: "claim-1"}}
	claim2 = &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim-2", UID: "claim-2"}}
	claim3 = &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim-3", UID: "claim-3"}}

	n1Name    = "n1"
	n2Name    = "n2"
	trueValue = true

	localSlice1  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-1", UID: "local-slice-1"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
	localSlice2  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-2", UID: "local-slice-2"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n1Name}}
	localSlice3  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-3", UID: "local-slice-3"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n2Name}}
	localSlice4  = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "local-slice-4", UID: "local-slice-4"}, Spec: resourceapi.ResourceSliceSpec{NodeName: &n2Name}}
	globalSlice1 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-1", UID: "global-slice-1"}, Spec: resourceapi.ResourceSliceSpec{AllNodes: &trueValue}}
	globalSlice2 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-2", UID: "global-slice-2"}, Spec: resourceapi.ResourceSliceSpec{AllNodes: &trueValue}}
	globalSlice3 = &resourceapi.ResourceSlice{ObjectMeta: metav1.ObjectMeta{Name: "global-slice-3", UID: "global-slice-3"}, Spec: resourceapi.ResourceSliceSpec{NodeSelector: &apiv1.NodeSelector{}}}

	class1 = &resourceapi.DeviceClass{ObjectMeta: metav1.ObjectMeta{Name: "class-1", UID: "class-1"}}
	class2 = &resourceapi.DeviceClass{ObjectMeta: metav1.ObjectMeta{Name: "class-2", UID: "class-2"}}
	class3 = &resourceapi.DeviceClass{ObjectMeta: metav1.ObjectMeta{Name: "class-3", UID: "class-3"}}

	taintRule1 = &resourceapi.DeviceTaintRule{ObjectMeta: metav1.ObjectMeta{Name: "taint-rule-1", UID: "taint-rule-1"}}
	taintRule2 = &resourceapi.DeviceTaintRule{ObjectMeta: metav1.ObjectMeta{Name: "taint-rule-2", UID: "taint-rule-2"}}
)

func TestProviderSnapshot(t *testing.T) {
	for _, tc := range []struct {
		testName               string
		claims                 []*resourceapi.ResourceClaim
		triggerClaimsError     bool
		slices                 []*resourceapi.ResourceSlice
		triggerSlicesError     bool
		classes                []*resourceapi.DeviceClass
		triggerClassesError    bool
		taintRules             []*resourceapi.DeviceTaintRule
		triggerTaintRulesError bool
		wantSnapshot           *drasnapshot.Snapshot
		wantErr                error
	}{
		{
			testName:           "claim lister error results in an error",
			triggerClaimsError: true,
			wantErr:            cmpopts.AnyError,
		},
		{
			testName:           "slices lister error results in an error",
			triggerSlicesError: true,
			wantErr:            cmpopts.AnyError,
		},
		{
			testName:            "classes lister error results in an error",
			triggerClassesError: true,
			wantErr:             cmpopts.AnyError,
		},
		{
			testName:               "taint rules lister error results in an error",
			triggerTaintRulesError: true,
			wantErr:                cmpopts.AnyError,
		},
		{
			testName: "claims are correctly snapshot by id",
			claims:   []*resourceapi.ResourceClaim{claim1, claim2, claim3},
			wantSnapshot: drasnapshot.NewSnapshot(
				map[drasnapshot.ResourceClaimId]*resourceapi.ResourceClaim{
					drasnapshot.GetClaimId(claim1): claim1,
					drasnapshot.GetClaimId(claim2): claim2,
					drasnapshot.GetClaimId(claim3): claim3,
				}, nil, nil, nil),
		},
		{
			testName: "slices are correctly divided and snapshot",
			slices:   []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3, localSlice4, globalSlice1, globalSlice2, globalSlice3},
			wantSnapshot: drasnapshot.NewSnapshot(nil,
				map[string][]*resourceapi.ResourceSlice{
					"n1": {localSlice1, localSlice2},
					"n2": {localSlice3, localSlice4},
				},
				[]*resourceapi.ResourceSlice{globalSlice1, globalSlice2, globalSlice3}, nil),
		},
		{
			testName: "classes are correctly snapshot by name",
			classes:  []*resourceapi.DeviceClass{class1, class2, class3},
			wantSnapshot: drasnapshot.NewSnapshot(nil, nil, nil,
				map[string]*resourceapi.DeviceClass{"class-1": class1, "class-2": class2, "class-3": class3}),
		},
		{
			testName:     "taint rules are correctly snapshot",
			taintRules:   []*resourceapi.DeviceTaintRule{taintRule1, taintRule2},
			wantSnapshot: drasnapshot.NewSnapshot(nil, nil, nil, nil, taintRule1, taintRule2),
		},
		{
			testName:   "everything is correctly snapshot together",
			claims:     []*resourceapi.ResourceClaim{claim1, claim2, claim3},
			slices:     []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3, localSlice4, globalSlice1, globalSlice2, globalSlice3},
			classes:    []*resourceapi.DeviceClass{class1, class2, class3},
			taintRules: []*resourceapi.DeviceTaintRule{taintRule1, taintRule2},
			wantSnapshot: drasnapshot.NewSnapshot(
				map[drasnapshot.ResourceClaimId]*resourceapi.ResourceClaim{
					drasnapshot.GetClaimId(claim1): claim1,
					drasnapshot.GetClaimId(claim2): claim2,
					drasnapshot.GetClaimId(claim3): claim3,
				},
				map[string][]*resourceapi.ResourceSlice{
					"n1": {localSlice1, localSlice2},
					"n2": {localSlice3, localSlice4},
				},
				[]*resourceapi.ResourceSlice{globalSlice1, globalSlice2, globalSlice3},
				map[string]*resourceapi.DeviceClass{"class-1": class1, "class-2": class2, "class-3": class3},
				taintRule1, taintRule2),
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			claimLister := &fakeLister[*resourceapi.ResourceClaim]{objects: tc.claims, triggerErr: tc.triggerClaimsError}
			sliceLister := &fakeLister[*resourceapi.ResourceSlice]{objects: tc.slices, triggerErr: tc.triggerSlicesError}
			classLister := &fakeLister[*resourceapi.DeviceClass]{objects: tc.classes, triggerErr: tc.triggerClassesError}
			taintRuleLister := &fakeLister[*resourceapi.DeviceTaintRule]{objects: tc.taintRules, triggerErr: tc.triggerTaintRulesError}
			provider := NewProvider(claimLister, sliceLister, classLister, taintRuleLister)
			snapshot, err := provider.Snapshot()
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("Provider.Snapshot(): unexpected error (-want +got): %s", diff)
			}
			if diff := cmp.Diff(tc.wantSnapshot, snapshot, drasnapshot.SnapshotFlattenedComparer()); diff != "" {
				t.Fatalf("Provider.Snapshot(): snapshot differs from expected (-want +got): %s", diff)
			}
		})
	}
}

// TestProviderSnapshotDoesNotMutateListerObjects verifies that mutating a Snapshot returned by Provider.Snapshot()
// (before any Fork()) doesn't mutate the ResourceClaim objects returned by the lister, which are shared with the
// informer cache and are meant to be read-only. Regression test for kubernetes-sigs/cluster-autoscaler#37.
func TestProviderSnapshotDoesNotMutateListerObjects(t *testing.T) {
	pod := test.BuildTestPod("pod1", 1, 1, test.WithResourceClaim("a", "claim-1", ""))
	pod.Namespace = "default"
	otherPod := test.BuildTestPod("pod2", 1, 1)
	otherPod.Namespace = "default"

	for _, tc := range []struct {
		name   string
		claim  *resourceapi.ResourceClaim
		mutate func(*drasnapshot.Snapshot) error
	}{
		{
			name:   "ReservePodClaims",
			claim:  &resourceapi.ResourceClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim-1", Namespace: "default", UID: "claim-1"}},
			mutate: func(s *drasnapshot.Snapshot) error { return s.ReservePodClaims(pod) },
		},
		{
			// Reserved only for the Pod, so unreserving also deallocates it in place.
			name: "UnreservePodClaims",
			claim: &resourceapi.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "claim-1", Namespace: "default", UID: "claim-1"},
				Status: resourceapi.ResourceClaimStatus{
					Allocation:  &resourceapi.AllocationResult{},
					ReservedFor: []resourceapi.ResourceClaimConsumerReference{{Resource: "pods", Name: pod.Name, UID: pod.UID}},
				},
			},
			mutate: func(s *drasnapshot.Snapshot) error { return s.UnreservePodClaims(pod) },
		},
		{
			// Not owned by the Pod and reserved for another Pod too, so it's rewritten rather than deleted.
			name: "RemovePodOwnedClaims",
			claim: &resourceapi.ResourceClaim{
				ObjectMeta: metav1.ObjectMeta{Name: "claim-1", Namespace: "default", UID: "claim-1"},
				Status: resourceapi.ResourceClaimStatus{
					Allocation: &resourceapi.AllocationResult{},
					ReservedFor: []resourceapi.ResourceClaimConsumerReference{
						{Resource: "pods", Name: pod.Name, UID: pod.UID},
						{Resource: "pods", Name: otherPod.Name, UID: otherPod.UID},
					},
				},
			},
			mutate: func(s *drasnapshot.Snapshot) error {
				s.RemovePodOwnedClaims(context.Background(), pod)
				return nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origClaim := tc.claim.DeepCopy()

			claimLister := &fakeLister[*resourceapi.ResourceClaim]{objects: []*resourceapi.ResourceClaim{tc.claim}}
			sliceLister := &fakeLister[*resourceapi.ResourceSlice]{}
			classLister := &fakeLister[*resourceapi.DeviceClass]{}
			provider := NewProvider(claimLister, sliceLister, classLister, nil)

			snapshot, err := provider.Snapshot()
			if err != nil {
				t.Fatalf("Provider.Snapshot(): unexpected error: %v", err)
			}

			// No Fork() - the base layer is the top layer here.
			if err := tc.mutate(snapshot); err != nil {
				t.Fatalf("%s(): unexpected error: %v", tc.name, err)
			}

			// Guard against a vacuous pass: the snapshot itself must have changed.
			snapshotClaim, err := snapshot.ResourceClaims().Get("default", "claim-1")
			if err != nil {
				t.Fatalf("ResourceClaims().Get(): unexpected error: %v", err)
			}
			if cmp.Equal(origClaim, snapshotClaim) {
				t.Fatalf("%s() did not change the claim in the snapshot, the test proves nothing", tc.name)
			}

			if diff := cmp.Diff(origClaim, tc.claim); diff != "" {
				t.Errorf("lister-returned claim was mutated by %s() on an unforked snapshot (-want +got): %s", tc.name, diff)
			}
		})
	}
}

// TestNewProviderFromInformers verifies that the interface translation listers created in NewProviderFromInformers correctly return
// all objects in the cluster.
func TestNewProviderFromInformers(t *testing.T) {
	for _, tc := range []struct {
		testName   string
		claims     []*resourceapi.ResourceClaim
		slices     []*resourceapi.ResourceSlice
		classes    []*resourceapi.DeviceClass
		taintRules []*resourceapi.DeviceTaintRule
	}{
		{
			testName: "no objects in informers",
		},
		{
			testName: "ResourceClaims present in informers",
			claims:   []*resourceapi.ResourceClaim{claim1, claim2, claim3},
		},
		{
			testName: "ResourceSlices present in informers",
			slices:   []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3},
		},
		{
			testName: "DeviceClasses present in informers",
			classes:  []*resourceapi.DeviceClass{class1, class2, class3},
		},
		{
			testName:   "DeviceTaintRules present in informers",
			taintRules: []*resourceapi.DeviceTaintRule{taintRule1, taintRule2},
		},
		{
			testName:   "all objects present in informers together",
			claims:     []*resourceapi.ResourceClaim{claim1, claim2, claim3},
			slices:     []*resourceapi.ResourceSlice{localSlice1, localSlice2, localSlice3},
			classes:    []*resourceapi.DeviceClass{class1, class2, class3},
			taintRules: []*resourceapi.DeviceTaintRule{taintRule1, taintRule2},
		},
	} {
		t.Run(tc.testName, func(t *testing.T) {
			var objects []runtime.Object
			for _, claim := range tc.claims {
				objects = append(objects, claim)
			}
			for _, slice := range tc.slices {
				objects = append(objects, slice)
			}
			for _, class := range tc.classes {
				objects = append(objects, class)
			}
			for _, rule := range tc.taintRules {
				objects = append(objects, rule)
			}
			client := fake.NewSimpleClientset(objects...)
			informerFactory := informers.NewSharedInformerFactory(client, 0)
			provider := NewProviderFromInformers(informerFactory)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			informerFactory.Start(ctx.Done())
			informerFactory.WaitForCacheSync(ctx.Done())

			allClaims, err := provider.resourceClaims.ListAll()
			if err != nil {
				t.Fatalf("provider.resourceClaims.ListAll(): got unexpected error %v", err)
			}
			if diff := cmp.Diff(tc.claims, allClaims, test.IgnoreObjectOrder[*resourceapi.ResourceClaim]()); diff != "" {
				t.Errorf("provider.resourceClaims.ListAll(): result differs from expected (-want +got): %s", diff)
			}

			allSlices, err := provider.resourceSlices.ListAll()
			if err != nil {
				t.Fatalf("provider.resourceSlices.ListAll(): got unexpected error %v", err)
			}
			if diff := cmp.Diff(tc.slices, allSlices, test.IgnoreObjectOrder[*resourceapi.ResourceSlice]()); diff != "" {
				t.Errorf("provider.resourceSlices.ListAll(): result differs from expected (-want +got): %s", diff)
			}

			allClasses, err := provider.deviceClasses.ListAll()
			if err != nil {
				t.Fatalf("provider.deviceClasses.ListAll(): got unexpected error %v", err)
			}
			if diff := cmp.Diff(tc.classes, allClasses, test.IgnoreObjectOrder[*resourceapi.DeviceClass]()); diff != "" {
				t.Errorf("provider.deviceClasses.ListAll(): result differs from expected (-want +got): %s", diff)
			}

			allTaintRules, err := provider.deviceTaintRules.ListAll()
			if err != nil {
				t.Fatalf("provider.deviceTaintRules.ListAll(): got unexpected error %v", err)
			}
			if diff := cmp.Diff(tc.taintRules, allTaintRules, test.IgnoreObjectOrder[*resourceapi.DeviceTaintRule]()); diff != "" {
				t.Errorf("provider.deviceTaintRules.ListAll(): result differs from expected (-want +got): %s", diff)
			}
		})
	}
}

func TestNewProviderFromInformersWithoutDeviceTaintRules(t *testing.T) {
	client := fake.NewSimpleClientset(claim1, localSlice1, class1, taintRule1)
	client.PrependReactor("list", "devicetaintrules", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(resourceapi.Resource("devicetaintrules"), "")
	})
	client.PrependWatchReactor("devicetaintrules", func(action k8stesting.Action) (bool, watch.Interface, error) {
		return true, nil, apierrors.NewNotFound(resourceapi.Resource("devicetaintrules"), "")
	})

	informerFactory := informers.NewSharedInformerFactory(client, 0)
	provider := NewProviderFromInformers(informerFactory, WithDeviceTaintRules(false))

	if provider.deviceTaintRules != nil {
		t.Fatalf("expected provider.deviceTaintRules to be nil when disabled")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	informerFactory.Start(ctx.Done())
	synced := informerFactory.WaitForCacheSync(ctx.Done())
	for informerType, ok := range synced {
		if !ok {
			t.Fatalf("informer %v failed to sync", informerType)
		}
	}

	for _, action := range client.Actions() {
		if action.GetResource().Resource == "devicetaintrules" {
			t.Errorf("unexpected API action on devicetaintrules when disabled: %v", action)
		}
	}

	snapshot, err := provider.Snapshot()
	if err != nil {
		t.Fatalf("provider.Snapshot(): unexpected error: %v", err)
	}
	wantSnapshot := drasnapshot.NewSnapshot(
		map[drasnapshot.ResourceClaimId]*resourceapi.ResourceClaim{
			drasnapshot.GetClaimId(claim1): claim1,
		},
		map[string][]*resourceapi.ResourceSlice{
			"n1": {localSlice1},
		},
		nil,
		map[string]*resourceapi.DeviceClass{"class-1": class1},
	)
	if diff := cmp.Diff(wantSnapshot, snapshot, drasnapshot.SnapshotFlattenedComparer()); diff != "" {
		t.Fatalf("provider.Snapshot(): snapshot differs from expected (-want +got): %s", diff)
	}
}

type fakeLister[T any] struct {
	objects    []T
	triggerErr bool
}

func (l *fakeLister[T]) ListAll() ([]T, error) {
	var err error
	if l.triggerErr {
		err = fmt.Errorf("fake test error")
	}
	return l.objects, err
}
