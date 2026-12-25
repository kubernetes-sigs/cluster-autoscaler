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

package snapshot

import (
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	resourceapi "k8s.io/api/resource/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/common"
)

// CloneTestSnapshot creates a deep copy of the provided Snapshot.
// This function is intended for testing purposes only.
func CloneTestSnapshot(snapshot *Snapshot) *Snapshot {
	if snapshot == nil {
		return nil
	}

	cloneString := func(s string) string { return s }
	cloneResourceClaimId := func(rc ResourceClaimId) ResourceClaimId { return rc }
	cloneDeviceClass := func(dc *resourceapi.DeviceClass) *resourceapi.DeviceClass { return dc.DeepCopy() }
	cloneResourceClaim := func(rc *resourceapi.ResourceClaim) *resourceapi.ResourceClaim { return rc.DeepCopy() }
	cloneResourceSlices := func(entry *resourceSliceEntry) *resourceSliceEntry {
		if entry == nil {
			return nil
		}
		clone := make([]*resourceapi.ResourceSlice, len(entry.v1Slices))
		for i := range entry.v1Slices {
			clone[i] = entry.v1Slices[i].DeepCopy()
		}
		return newResourceSliceEntry(clone)
	}

	deviceClasses := common.ClonePatchSet(snapshot.deviceClasses, cloneString, cloneDeviceClass)
	resourceSlices := common.ClonePatchSet(snapshot.resourceSlices, cloneString, cloneResourceSlices)
	resourceClaims := common.ClonePatchSet(snapshot.resourceClaims, cloneResourceClaimId, cloneResourceClaim)
	var deviceTaintRules []*resourceapi.DeviceTaintRule
	if len(snapshot.deviceTaintRules) > 0 {
		deviceTaintRules = make([]*resourceapi.DeviceTaintRule, len(snapshot.deviceTaintRules))
		for i, rule := range snapshot.deviceTaintRules {
			deviceTaintRules[i] = rule.DeepCopy()
		}
	}

	return &Snapshot{
		deviceClasses:    deviceClasses,
		resourceSlices:   resourceSlices,
		resourceClaims:   resourceClaims,
		deviceTaintRules: deviceTaintRules,
	}
}

// SnapshotFlattenedComparer returns a cmp.Option that provides a custom comparer function
// for comparing two *Snapshot objects based on their underlying data maps, it doesn't
// compare the underlying patchsets, instead flattened objects are compared.
// This function is intended for testing purposes only.
func SnapshotFlattenedComparer() cmp.Option {
	return cmp.Comparer(func(a, b *Snapshot) bool {
		if a == nil || b == nil {
			return a == b
		}

		devicesEqual := cmp.Equal(a.deviceClasses.AsMap(), b.deviceClasses.AsMap())
		slicesEqual := cmp.Equal(a.resourceSlices.AsMap(), b.resourceSlices.AsMap(), cmp.Comparer(func(x, y *resourceSliceEntry) bool {
			if x == nil || y == nil {
				return x == y
			}
			return cmp.Equal(x.v1Slices, y.v1Slices)
		}))
		claimsEqual := cmp.Equal(a.resourceClaims.AsMap(), b.resourceClaims.AsMap())
		taintRulesEqual := cmp.Equal(a.deviceTaintRules, b.deviceTaintRules, cmpopts.EquateEmpty(), cmpopts.SortSlices(func(x, y *resourceapi.DeviceTaintRule) bool {
			if x == nil || y == nil {
				return x == nil && y != nil
			}
			return x.Name < y.Name
		}))

		return devicesEqual && slicesEqual && claimsEqual && taintRulesEqual
	})
}
