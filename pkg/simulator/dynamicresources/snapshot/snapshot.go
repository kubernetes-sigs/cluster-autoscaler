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
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	draapi "k8s.io/dynamic-resource-allocation/api"
	resourceclaim "k8s.io/dynamic-resource-allocation/resourceclaim"
	"k8s.io/klog/v2"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/common"
	drautils "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/utils"
)

var (
	// ErrResourceClaimNameUnresolved is returned when a Pod's ResourceClaimTemplate reference
	// has no resolved ResourceClaim name in the Pod status.
	ErrResourceClaimNameUnresolved = errors.New("couldn't determine ResourceClaim name")
	// ErrResourceClaimNotFound is returned when a ResourceClaim referenced by a Pod
	// isn't tracked in the Snapshot.
	ErrResourceClaimNotFound = errors.New("couldn't find ResourceClaim in the snapshot")
)

// ResourceClaimId is a unique identifier for a ResourceClaim.
type ResourceClaimId struct {
	Name      string
	Namespace string
}

// GetClaimId returns the unique identifier for a ResourceClaim.
func GetClaimId(claim *resourceapi.ResourceClaim) ResourceClaimId {
	return ResourceClaimId{Name: claim.Name, Namespace: claim.Namespace}
}

// TODO(https://github.com/kubernetes-sigs/cluster-autoscaler/issues/191): cache converted
// draapi.ResourceSlice objects across snapshots/loops in provider (keyed by UID and
// ResourceVersion) and reuse them on ghost-node re-add instead of converting once per snapshot.
type resourceSliceEntry struct {
	v1Slices []*resourceapi.ResourceSlice

	convertOnce sync.Once
	draSlices   []*draapi.ResourceSlice
	convertErr  error
}

func newResourceSliceEntry(slices []*resourceapi.ResourceSlice) *resourceSliceEntry {
	return &resourceSliceEntry{v1Slices: slices}
}

func (e *resourceSliceEntry) toDRASlices(taintRules []*resourceapi.DeviceTaintRule) ([]*draapi.ResourceSlice, error) {
	e.convertOnce.Do(func() {
		if len(e.v1Slices) == 0 {
			return
		}
		e.draSlices = make([]*draapi.ResourceSlice, len(e.v1Slices))
		for i, slice := range e.v1Slices {
			var out draapi.ResourceSlice
			if err := draapi.Convert_v1_ResourceSlice_To_api_ResourceSlice(slice, &out, nil); err != nil {
				e.draSlices = nil
				e.convertErr = fmt.Errorf("converting ResourceSlice %s: %w", slice.Name, err)
				return
			}
			applyDeviceTaintRules(&out, taintRules)
			e.draSlices[i] = &out
		}
	})
	return e.draSlices, e.convertErr
}

// applyDeviceTaintRules applies matching DeviceTaintRules to devices in slice,
// following the same selector semantics as k8s.io/dynamic-resource-allocation/resourceslice/tracker.
func applyDeviceTaintRules(slice *draapi.ResourceSlice, taintRules []*resourceapi.DeviceTaintRule) {
	if len(taintRules) == 0 || len(slice.Spec.Devices) == 0 {
		return
	}
	for _, rule := range taintRules {
		if rule == nil || rule.Spec.DeviceSelector == nil {
			continue
		}
		sel := rule.Spec.DeviceSelector
		if sel.Driver != nil && *sel.Driver != slice.Spec.Driver.String() {
			continue
		}
		if sel.Pool != nil && *sel.Pool != slice.Spec.Pool.Name.String() {
			continue
		}
		for i := range slice.Spec.Devices {
			if sel.Device != nil && *sel.Device != slice.Spec.Devices[i].Name.String() {
				continue
			}
			// Clip before appending so we never mutate a backing array shared with
			// the read-only v1.ResourceSlice from the informer cache.
			slice.Spec.Devices[i].Taints = append(slices.Clip(slice.Spec.Devices[i].Taints), rule.Spec.Taint)
		}
	}
}

// Snapshot contains a snapshot of all DRA objects taken at a ~single point in time. The Snapshot should be
// obtained via the Provider. Then, it can be modified using the exposed methods, to simulate scheduling actions
// in the cluster.
type Snapshot struct {
	resourceClaims   *common.PatchSet[ResourceClaimId, *resourceapi.ResourceClaim]
	resourceSlices   *common.PatchSet[string, *resourceSliceEntry]
	deviceClasses    *common.PatchSet[string, *resourceapi.DeviceClass]
	deviceTaintRules []*resourceapi.DeviceTaintRule

	// allocatedStateTracker is derived from resourceClaims and maintained as they change, so
	// that the scheduler can be answered without walking every claim on every attempt.
	// It's nil until first needed - access it through ensureAllocatedStateTracker(). A Snapshot
	// can also be built as a struct literal (see CloneTestSnapshot) and leave this nil.
	//
	// Once created, the tracker is subscribed to resourceClaims via SetOnChange, so every
	// change of an effective claim - from any write, or from a Revert - reaches it without
	// the write sites having to know about it.
	allocatedStateTracker *allocatedStateTracker
}

// ensureAllocatedStateTracker returns the tracker holding the state derived from the
// ResourceClaims, creating it if needed. Creating it walks all the claims once, and
// subscribes the tracker to every subsequent change of them.
//
// Until this is first called, the Snapshot pays nothing for the tracker, which is the case
// for the whole life of a snapshot whenever DRA is disabled.
func (s *Snapshot) ensureAllocatedStateTracker() *allocatedStateTracker {
	if s.allocatedStateTracker == nil {
		tracker := newAllocatedStateTracker(s.resourceClaims.Values())
		s.resourceClaims.SetOnChange(tracker.onClaimChange)
		s.allocatedStateTracker = tracker
	}
	return s.allocatedStateTracker
}

// nonNodeLocalResourceSlicesIdentifier is a special key used in the resourceSlices patchSet
// to store ResourceSlices that apply do not apply to specific nodes. The string itself is
// using a value which kubernetes node names cannot possibly have to avoid having collisions.
const nonNodeLocalResourceSlicesIdentifier = "--NON-LOCAL--"

// NewSnapshot returns a Snapshot created from the provided data.
func NewSnapshot(claims map[ResourceClaimId]*resourceapi.ResourceClaim, nodeLocalSlices map[string][]*resourceapi.ResourceSlice, nonNodeLocalSlices []*resourceapi.ResourceSlice, deviceClasses map[string]*resourceapi.DeviceClass, deviceTaintRules ...*resourceapi.DeviceTaintRule) *Snapshot {
	slices := make(map[string]*resourceSliceEntry, len(nodeLocalSlices)+1)
	for nodeName, nodeSlices := range nodeLocalSlices {
		slices[nodeName] = newResourceSliceEntry(nodeSlices)
	}
	slices[nonNodeLocalResourceSlicesIdentifier] = newResourceSliceEntry(nonNodeLocalSlices)

	claimsPatch := common.NewPatchFromMap(claims)
	slicesPatch := common.NewPatchFromMap(slices)
	devicesPatch := common.NewPatchFromMap(deviceClasses)
	return &Snapshot{
		resourceClaims:   common.NewPatchSet(claimsPatch),
		resourceSlices:   common.NewPatchSet(slicesPatch),
		deviceClasses:    common.NewPatchSet(devicesPatch),
		deviceTaintRules: append([]*resourceapi.DeviceTaintRule(nil), deviceTaintRules...),
	}
}

// NewEmptySnapshot returns a zero initialized Snapshot.
func NewEmptySnapshot() *Snapshot {
	claimsPatch := common.NewPatch[ResourceClaimId, *resourceapi.ResourceClaim]()
	slicesPatch := common.NewPatch[string, *resourceSliceEntry]()
	devicesPatch := common.NewPatch[string, *resourceapi.DeviceClass]()
	return &Snapshot{
		resourceClaims: common.NewPatchSet(claimsPatch),
		resourceSlices: common.NewPatchSet(slicesPatch),
		deviceClasses:  common.NewPatchSet(devicesPatch),
	}
}

// ResourceClaims exposes the Snapshot as schedulerinterface.ResourceClaimTracker, in order to interact with
// the scheduler framework.
func (s *Snapshot) ResourceClaims() schedulerinterface.ResourceClaimTracker {
	return snapshotClaimTracker{snapshot: s}
}

// ResourceSlices exposes the Snapshot as schedulerinterface.ResourceSliceLister, in order to interact with
// the scheduler framework.
func (s *Snapshot) ResourceSlices() schedulerinterface.ResourceSliceLister {
	return snapshotSliceLister{snapshot: s}
}

// DeviceClasses exposes the Snapshot as schedulerinterface.DeviceClassLister, in order to interact with
// the scheduler framework.
func (s *Snapshot) DeviceClasses() schedulerinterface.DeviceClassLister {
	return snapshotClassLister{snapshot: s}
}

// DeviceClassResolver exposes the Snapshot as schedulerinterface.DeviceClassResolver, in order to interact with
// the scheduler framework.
func (s *Snapshot) DeviceClassResolver() schedulerinterface.DeviceClassResolver {
	return newSnapshotDeviceClassResolver(s)
}

// AddClaims adds additional ResourceClaims to the Snapshot. It can be used e.g. if we need to duplicate a Pod that
// owns ResourceClaims. Returns an error if any of the claims is already tracked in the snapshot.
func (s *Snapshot) AddClaims(newClaims []*resourceapi.ResourceClaim) error {
	for _, claim := range newClaims {
		if _, found := s.resourceClaims.FindValue(GetClaimId(claim)); found {
			return fmt.Errorf("claim %s/%s already tracked in the snapshot", claim.Namespace, claim.Name)
		}
	}

	for _, claim := range newClaims {
		s.resourceClaims.SetCurrent(GetClaimId(claim), claim)
	}

	return nil
}

// PodClaims returns ResourceClaims objects for all claims referenced by the Pod. If any of the referenced claims
// isn't tracked in the Snapshot, an error is returned.
func (s *Snapshot) PodClaims(pod *apiv1.Pod) ([]*resourceapi.ResourceClaim, error) {
	return s.findPodClaims(pod, false)
}

// TrackedPodClaims returns ResourceClaim objects for all claims referenced by the Pod that are tracked
// in the Snapshot. Claims whose names cannot be resolved or that aren't tracked in the Snapshot are skipped.
func (s *Snapshot) TrackedPodClaims(pod *apiv1.Pod) []*resourceapi.ResourceClaim {
	claims, _ := s.findPodClaims(pod, true)
	return claims
}

// RemovePodOwnedClaims iterates over all the claims referenced by the Pod, and removes the ones owned by the Pod from the Snapshot.
// Claims referenced by the Pod but not owned by it are not removed, but the Pod's reservation is removed from them.
// This method removes all relevant claims that are in the snapshot, and doesn't error out if any of the claims are missing.
func (s *Snapshot) RemovePodOwnedClaims(ctx context.Context, pod *apiv1.Pod) {
	logger := klog.FromContext(ctx)
	claims, err := s.findPodClaims(pod, true)
	if err != nil {
		logger.Error(err, "Snapshot.RemovePodOwnedClaims ignored an error")
	}

	for _, claim := range claims {
		claimId := GetClaimId(claim)
		// TODO(autoscaler/issues/9570): KEP-5729 changed IsForPod to be able to work
		// with pod groups, re-evaluate whether they need to be considered here.
		if err := resourceclaim.IsForPod(pod, claim, false); err == nil {
			s.resourceClaims.DeleteCurrent(claimId)
			continue
		}

		claim := s.ensureClaimWritable(claim)
		drautils.ClearPodReservationInPlace(claim, pod)
		s.resourceClaims.SetCurrent(claimId, claim)
	}
}

// ReservePodClaims adds a reservation for the provided Pod to all the claims it references. If any of the referenced
// claims isn't tracked in the Snapshot, or if any of the claims are already at maximum reservation count, an error is
// returned.
func (s *Snapshot) ReservePodClaims(pod *apiv1.Pod) error {
	claims, err := s.findPodClaims(pod, false)
	if err != nil {
		return err
	}

	for _, claim := range claims {
		// TODO(autoscaler/issues/9570): KEP-5729 changed IsReservedForPod to be able to work
		// with pod groups, re-evaluate whether they need to be considered here.
		if drautils.ClaimFullyReserved(claim) && !resourceclaim.IsReservedForPod(pod, claim, false) {
			return fmt.Errorf("claim %s/%s already has max number of reservations set, can't add more", claim.Namespace, claim.Name)
		}
	}

	for _, claim := range claims {
		claimId := GetClaimId(claim)
		claim := s.ensureClaimWritable(claim)
		drautils.AddPodReservationInPlace(claim, pod)
		s.resourceClaims.SetCurrent(claimId, claim)
	}

	return nil
}

// UnreservePodClaims removes reservations for the provided Pod from all the claims it references. If any of the referenced
// claims isn't tracked in the Snapshot, an error is returned. If a claim is owned by the pod, or if the claim has no more reservations,
// its allocation is cleared.
func (s *Snapshot) UnreservePodClaims(pod *apiv1.Pod) error {
	claims, err := s.findPodClaims(pod, false)
	if err != nil {
		return err
	}

	for _, claim := range claims {
		claimId := GetClaimId(claim)
		claim := s.ensureClaimWritable(claim)
		drautils.ClearPodReservationInPlace(claim, pod)
		// TODO(autoscaler/issues/9570): KEP-5729 changed IsForPod to be able to work
		// with pod groups, re-evaluate whether they need to be considered here.
		if err := resourceclaim.IsForPod(pod, claim, false); err == nil || !drautils.ClaimInUse(claim) {
			drautils.DeallocateClaimInPlace(claim)
		}

		s.resourceClaims.SetCurrent(claimId, claim)
	}
	return nil
}

// NodeResourceSlices returns all node-local ResourceSlices for the given Node.
func (s *Snapshot) NodeResourceSlices(nodeName string) ([]*resourceapi.ResourceSlice, bool) {
	entry, found := s.resourceSlices.FindValue(nodeName)
	if !found {
		return nil, false
	}
	return entry.v1Slices, true
}

// AddNodeResourceSlices adds additional node-local ResourceSlices to the Snapshot. This should be used whenever a Node with
// node-local ResourceSlices is duplicated in the cluster snapshot.
func (s *Snapshot) AddNodeResourceSlices(nodeName string, slices []*resourceapi.ResourceSlice) error {
	if _, alreadyInSnapshot := s.NodeResourceSlices(nodeName); alreadyInSnapshot {
		return fmt.Errorf("node %q ResourceSlices already present", nodeName)
	}

	s.resourceSlices.SetCurrent(nodeName, newResourceSliceEntry(slices))
	return nil
}

// RemoveNodeResourceSlices removes all node-local ResourceSlices for the Node with the given node name.
// It's a no-op if there aren't any slices to remove.
func (s *Snapshot) RemoveNodeResourceSlices(nodeName string) {
	s.resourceSlices.DeleteCurrent(nodeName)
}

// Commit persists changes done in the topmost layer merging them into the one below it.
func (s *Snapshot) Commit() {
	s.deviceClasses.Commit()
	s.resourceClaims.Commit()
	s.resourceSlices.Commit()
}

// Revert removes the topmost patch layer for all resource types, discarding
// any modifications or deletions recorded there.
func (s *Snapshot) Revert() {
	s.deviceClasses.Revert()
	s.resourceSlices.Revert()
	s.resourceClaims.Revert()
}

// Fork adds a new, empty patch layer to the top of the stack for all
// resource types. Subsequent modifications will be recorded in this
// new layer until Commit() or Revert() are invoked.
func (s *Snapshot) Fork() {
	s.deviceClasses.Fork()
	s.resourceClaims.Fork()
	s.resourceSlices.Fork()
}

// listDeviceClasses retrieves all effective DeviceClasses from the snapshot.
func (s *Snapshot) listDeviceClasses() []*resourceapi.DeviceClass {
	return s.deviceClasses.ValuesSlice()
}

// listResourceClaims retrieves all effective ResourceClaims from the snapshot.
func (s *Snapshot) listResourceClaims() []*resourceapi.ResourceClaim {
	return s.resourceClaims.ValuesSlice()
}

// configureResourceClaim updates or adds a ResourceClaim in the current patch layer.
// This is typically used internally when a claim's state (like allocation) changes.
func (s *Snapshot) configureResourceClaim(claim *resourceapi.ResourceClaim) {
	claimId := ResourceClaimId{Name: claim.Name, Namespace: claim.Namespace}
	s.resourceClaims.SetCurrent(claimId, claim)
}

// getResourceClaim retrieves a specific ResourceClaim by its ID from the snapshot.
func (s *Snapshot) getResourceClaim(claimId ResourceClaimId) (*resourceapi.ResourceClaim, bool) {
	return s.resourceClaims.FindValue(claimId)
}

// listResourceSlices retrieves all effective ResourceSlices from the snapshot in the DRA internal API representation
// with matching DeviceTaintRules applied.
func (s *Snapshot) listResourceSlices() ([]*draapi.ResourceSlice, error) {
	// Values are per-node lists of slices, so flatten them without
	// materializing an intermediate map.
	resourceSlicesList := make([]*draapi.ResourceSlice, 0, s.resourceSlices.Len())
	for entry := range s.resourceSlices.Values() {
		draSlices, err := entry.toDRASlices(s.deviceTaintRules)
		if err != nil {
			return nil, err
		}
		resourceSlicesList = append(resourceSlicesList, draSlices...)
	}

	return resourceSlicesList, nil
}

// getDeviceClass retrieves a specific DeviceClass by its name from the snapshot.
func (s *Snapshot) getDeviceClass(className string) (*resourceapi.DeviceClass, bool) {
	return s.deviceClasses.FindValue(className)
}

// findPodClaims retrieves all ResourceClaim objects referenced by a given pod.
// If ignoreNotTracked is true, claims whose names cannot be resolved or which aren't tracked in the
// snapshot are skipped; otherwise, an error is returned.
func (s *Snapshot) findPodClaims(pod *apiv1.Pod, ignoreNotTracked bool) ([]*resourceapi.ResourceClaim, error) {
	if len(pod.Spec.ResourceClaims) == 0 {
		return nil, nil
	}

	result := make([]*resourceapi.ResourceClaim, 0, len(pod.Spec.ResourceClaims))
	for _, claimRef := range pod.Spec.ResourceClaims {
		claimName := claimRefToName(pod, claimRef)
		if claimName == "" {
			if !ignoreNotTracked {
				return nil, fmt.Errorf(
					"error while obtaining ResourceClaim %s for pod %s/%s: %w",
					claimRef.Name,
					pod.Namespace,
					pod.Name,
					ErrResourceClaimNameUnresolved,
				)
			}

			continue
		}

		claimId := ResourceClaimId{Name: claimName, Namespace: pod.Namespace}
		claim, found := s.resourceClaims.FindValue(claimId)
		if !found {
			if !ignoreNotTracked {
				return nil, fmt.Errorf(
					"error while obtaining ResourceClaim %s for pod %s/%s: %w",
					claimRef.Name,
					pod.Namespace,
					pod.Name,
					ErrResourceClaimNotFound,
				)
			}

			continue
		}

		result = append(result, claim)
	}

	return result, nil
}

// ensureClaimWritable returns a resource claim suitable for inplace modifications,
// in case if requested claim is stored in the current patch - the same object
// is returned, otherwise a deep-copy is created. This is required for resource claim
// state changing operations to implement copy-on-write policy for inplace modifications
// when there's no claim tracked on the current layer of the patchset.
func (s *Snapshot) ensureClaimWritable(claim *resourceapi.ResourceClaim) *resourceapi.ResourceClaim {
	claimId := GetClaimId(claim)
	if s.resourceClaims.InCurrentPatch(claimId) {
		// A Pod can reference the same claim through more than one alias, in which case
		// the caller's claim may still be the base layer's pointer even though this claim
		// id already has a copy in the current patch from an earlier alias. Fetch that
		// copy instead of trusting the caller, or an in-place mutation would land on the
		// base object and survive a Revert.
		current, _ := s.resourceClaims.FindValue(claimId)
		return current
	}

	return claim.DeepCopy()
}

// claimRefToName determines the actual name of a ResourceClaim based on a PodResourceClaim reference.
// It first checks if the name is directly specified in the reference. If not, it looks up the name
// in the pod's status. Returns an empty string if the name cannot be determined.
func claimRefToName(pod *apiv1.Pod, claimRef apiv1.PodResourceClaim) string {
	if claimRef.ResourceClaimName != nil {
		return *claimRef.ResourceClaimName
	}
	for _, claimStatus := range pod.Status.ResourceClaimStatuses {
		if claimStatus.Name == claimRef.Name && claimStatus.ResourceClaimName != nil {
			return *claimStatus.ResourceClaimName
		}
	}
	return ""
}
