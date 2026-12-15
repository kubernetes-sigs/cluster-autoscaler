/*
Copyright The Kubernetes Authors.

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
	"iter"

	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/dynamic-resource-allocation/structured"
)

// allocatedStateTracker maintains the set of devices consumed by the ResourceClaims in a
// Snapshot. The scheduler asks for this state in every PreFilter, that is once per pod
// placement attempt, and recomputing it means walking every claim and re-deriving every
// DeviceID. Between two consecutive attempts only a handful of claims change, so the state
// is instead maintained as claims are written and served directly.
//
// The tracker is created by Snapshot.ensureAllocatedStateTracker on the first read, populated from
// every claim effective at that point, and from then on subscribed to the Snapshot's
// ResourceClaims PatchSet via SetOnChange, which calls onClaimChange for every claim whose
// effective value changes - on writes and on Revert alike.
//
// Time Complexities:
//   - newAllocatedStateTracker(claims): O(C * D), once per Snapshot, on the first read.
//   - apply(claimId, claim): O(D).
//   - withdraw(claimId): O(D), over the devices the claim contributed when applied.
//   - onClaimChange(claimId, claim, present): O(D).
//   - allAllocatedDevices() / allocatedState(consumableCapacity): O(1) - the collections are
//     handed over as they are.
//
// Variables used in complexity analysis:
//   - C: The number of ResourceClaims effective in the Snapshot.
//   - D: The number of allocated devices in a single ResourceClaim.
//   - P: The number of modified/deleted entries in a single patch layer.
//
// The work moved onto a write is bounded by the claim being written, never by the size of
// the Snapshot, and it takes the O(C * D) walk off every read but the first. Snapshot.Revert
// is the one operation where the tracker adds work proportional to something other than a
// single claim, and PatchSet.Revert already visits each of the P keys, so the update keeps
// it in the same complexity class with a larger constant.
//
// Withdrawing a claim cannot work by looking at its previous value: Snapshot mutates claims
// in place (see Snapshot.ensureClaimWritable, which hands back the stored object whenever the
// claim already lives in the current patch layer), so by the time a write reaches the tracker
// the old allocation may already be gone. The tracker therefore records what each claim
// contributed when it was applied, and withdraws exactly that.
//
// Entries are reference counted. A device should only ever be consumed by one claim, but
// refcounting means a duplicate does not make the device disappear from the state when just
// one of the claims goes away.
type allocatedStateTracker struct {
	// devices holds the devices claimed exclusively, matching what GatherAllocatedState
	// reports when the DRAConsumableCapacity feature is enabled.
	devices refCountedSet[structured.DeviceID]
	// allDevices holds every allocated device, including the shared ones. This is what
	// ListAllAllocatedDevices reports, and what GatherAllocatedState reports as allocated
	// when the DRAConsumableCapacity feature is disabled.
	allDevices refCountedSet[structured.DeviceID]
	// sharedDeviceIDs holds the (device, share) pairs of the shared devices.
	sharedDeviceIDs refCountedSet[structured.SharedDeviceID]
	// capacity aggregates the consumed capacity of the shared devices.
	capacity structured.ConsumedCapacityCollection

	// contributions records what each claim currently adds to the collections above.
	contributions map[ResourceClaimId]*claimContribution
}

// claimContribution is what a single ResourceClaim adds to the tracked state.
//
// The devices of shared results are kept apart from the dedicated ones rather than in a
// second combined slice: allDevices is the union of the two, and claims using shared devices
// are rare, so the common claim only needs the one slice.
type claimContribution struct {
	// devices are the devices the claim consumes exclusively.
	devices []structured.DeviceID
	// sharedDevices are the devices behind sharedDeviceIDs. They count towards allDevices
	// but not towards devices.
	sharedDevices   []structured.DeviceID
	sharedDeviceIDs []structured.SharedDeviceID
	capacity        []structured.DeviceConsumedCapacity
}

// newAllocatedStateTracker returns a tracker populated from claims, which has to yield
// every ResourceClaim effective in the Snapshot.
func newAllocatedStateTracker(claims iter.Seq[*resourceapi.ResourceClaim]) *allocatedStateTracker {
	t := &allocatedStateTracker{
		devices:         newRefCountedSet[structured.DeviceID](),
		allDevices:      newRefCountedSet[structured.DeviceID](),
		sharedDeviceIDs: newRefCountedSet[structured.SharedDeviceID](),
		capacity:        structured.NewConsumedCapacityCollection(),
		contributions:   map[ResourceClaimId]*claimContribution{},
	}
	for claim := range claims {
		t.apply(GetClaimId(claim), claim)
	}
	return t
}

// onClaimChange updates the contribution of the claim with the given id to match its new
// effective value: claim if present, or none at all otherwise. It has the signature of a
// PatchSet.SetOnChange callback, and like one, it may be called for a claim that didn't
// actually change - re-applying a claim is idempotent.
func (t *allocatedStateTracker) onClaimChange(claimId ResourceClaimId, claim *resourceapi.ResourceClaim, present bool) {
	if !present {
		t.withdraw(claimId)
		return
	}
	t.apply(claimId, claim)
}

// apply records the claim as the current contribution for claimId, withdrawing whatever the
// claim contributed before. A nil claim only withdraws.
func (t *allocatedStateTracker) apply(claimId ResourceClaimId, claim *resourceapi.ResourceClaim) {
	t.withdraw(claimId)
	if claim == nil {
		return
	}

	// Both device set variants are maintained, because which one a caller wants depends on
	// the DRAConsumableCapacity feature gate, and that can be flipped after the Snapshot was
	// created. Deriving them in one pass keeps the DeviceID interning to a single call.
	contribution := &claimContribution{}
	forEachAllocatedResult(claim, func(deviceID structured.DeviceID, result *resourceapi.DeviceRequestAllocationResult) {
		if result.ShareID != nil {
			contribution.sharedDevices = append(contribution.sharedDevices, deviceID)
			contribution.sharedDeviceIDs = append(contribution.sharedDeviceIDs, structured.MakeSharedDeviceID(deviceID, result.ShareID))
			if result.ConsumedCapacity != nil {
				contribution.capacity = append(contribution.capacity,
					ownedDeviceConsumedCapacity(deviceID, result.ConsumedCapacity))
			}
			return
		}

		contribution.devices = append(contribution.devices, deviceID)
	})

	if contribution.isEmpty() {
		// Unallocated claims are the common case - don't keep an entry for them.
		return
	}

	for _, deviceID := range contribution.devices {
		t.devices.insert(deviceID)
		t.allDevices.insert(deviceID)
	}
	for _, deviceID := range contribution.sharedDevices {
		t.allDevices.insert(deviceID)
	}
	for _, sharedDeviceID := range contribution.sharedDeviceIDs {
		t.sharedDeviceIDs.insert(sharedDeviceID)
	}
	for _, deviceCapacity := range contribution.capacity {
		t.capacity.Insert(deviceCapacity)
	}
	t.contributions[claimId] = contribution
}

// forEachAllocatedResult invokes the provided callback for each allocation result in the
// claim, along with the DeviceID derived from it. It does nothing for an unallocated claim.
func forEachAllocatedResult(claim *resourceapi.ResourceClaim, callback func(structured.DeviceID, *resourceapi.DeviceRequestAllocationResult)) {
	if claim.Status.Allocation == nil {
		return
	}
	for resultIndex := range claim.Status.Allocation.Devices.Results {
		result := &claim.Status.Allocation.Devices.Results[resultIndex]
		callback(structured.MakeDeviceID(result.Driver, result.Pool, result.Device), result)
	}
}

// ownedDeviceConsumedCapacity is structured.NewDeviceConsumedCapacity with a deep copy.
func ownedDeviceConsumedCapacity(deviceID structured.DeviceID, capacity map[resourceapi.QualifiedName]resource.Quantity) structured.DeviceConsumedCapacity {
	owned := make(structured.ConsumedCapacity, len(capacity))
	for name, quantity := range capacity {
		q := quantity.DeepCopy()
		owned[name] = &q
	}
	return structured.DeviceConsumedCapacity{DeviceID: deviceID, ConsumedCapacity: owned}
}

// withdraw removes whatever the claim with the given id currently contributes.
func (t *allocatedStateTracker) withdraw(claimId ResourceClaimId) {
	contribution, found := t.contributions[claimId]
	if !found {
		return
	}

	for _, deviceID := range contribution.devices {
		t.devices.remove(deviceID)
		t.allDevices.remove(deviceID)
	}
	for _, deviceID := range contribution.sharedDevices {
		t.allDevices.remove(deviceID)
	}
	for _, sharedDeviceID := range contribution.sharedDeviceIDs {
		t.sharedDeviceIDs.remove(sharedDeviceID)
	}
	for _, deviceCapacity := range contribution.capacity {
		t.capacity.Remove(deviceCapacity)
	}
	delete(t.contributions, claimId)
}

// allAllocatedDevices returns every allocated device, including shared ones. The returned
// set is the tracker's own and must not be modified - see
// snapshotClaimTracker.ListAllAllocatedDevices.
func (t *allocatedStateTracker) allAllocatedDevices() sets.Set[structured.DeviceID] {
	return t.allDevices.set
}

// allocatedState returns the tracked state. The returned collections are the tracker's own
// and must not be modified - see snapshotClaimTracker.GatherAllocatedState.
func (t *allocatedStateTracker) allocatedState(consumableCapacity bool) *structured.AllocatedState {
	if !consumableCapacity {
		// With DRAConsumableCapacity off, shared devices are reported as ordinary allocated
		// ones and sharing is not reported at all. The two empty collections are freshly
		// allocated rather than borrowed, but callers should not rely on that distinction.
		return &structured.AllocatedState{
			AllocatedDevices:         t.allDevices.set,
			AllocatedSharedDeviceIDs: sets.New[structured.SharedDeviceID](),
			AggregatedCapacity:       structured.NewConsumedCapacityCollection(),
		}
	}
	return &structured.AllocatedState{
		AllocatedDevices:         t.devices.set,
		AllocatedSharedDeviceIDs: t.sharedDeviceIDs.set,
		AggregatedCapacity:       t.capacity,
	}
}

func (c *claimContribution) isEmpty() bool {
	return len(c.devices) == 0 && len(c.sharedDevices) == 0 && len(c.sharedDeviceIDs) == 0 && len(c.capacity) == 0
}

// refCountedSet is a set that only drops an element once every insert of it has been removed.
// The set itself is kept materialized so that it can be handed to the scheduler without
// copying.
type refCountedSet[T comparable] struct {
	set       sets.Set[T]
	refCounts map[T]int
}

func newRefCountedSet[T comparable]() refCountedSet[T] {
	return refCountedSet[T]{set: sets.New[T](), refCounts: map[T]int{}}
}

func (s refCountedSet[T]) insert(item T) {
	s.refCounts[item]++
	if s.refCounts[item] == 1 {
		s.set.Insert(item)
	}
}

func (s refCountedSet[T]) remove(item T) {
	count := s.refCounts[item]
	if count <= 1 {
		delete(s.refCounts, item)
		s.set.Delete(item)
		return
	}
	s.refCounts[item] = count - 1
}
