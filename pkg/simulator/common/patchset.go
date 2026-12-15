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

package common

import (
	"iter"
	"maps"
)

// PatchSet manages a stack of patches, allowing for fork/revert/commit operations.
// It provides a view of the data as if all patches were applied sequentially.
//
// Alongside the patches, PatchSet maintains the effective map: the key/value pairs
// resulting from applying all the patches in order. The effective map is kept up to
// date by every operation, so read operations are served from it directly and never
// need to traverse the patches.
//
// Time Complexities:
//   - Fork(): O(1).
//   - Commit(): O(P), where P is the number of modified/deleted entries
//     in the current patch or no-op for PatchSet with a single patch.
//   - Revert(): O(P * N), where P is the number of modified/deleted entries
//     in the topmost patch or no-op for PatchSet with a single patch. Each of
//     the P keys is re-resolved from the remaining patches.
//   - FindValue(key), SetCurrent(key, value), DeleteCurrent(key), InCurrentPatch(key), Len(): O(1).
//   - AsMap(), ValuesSlice(), Values(): O(C), where C is the number of effective key/value pairs.
//
// Variables used in complexity analysis:
//   - N: The number of patch layers in the PatchSet.
//   - P: The number of modified/deleted entries in a single patch layer
//
// Callers maintaining state derived from the effective key/value pairs can subscribe to
// every change of them with SetOnChange, instead of hooking each write site themselves.
//
// Read operations never modify the PatchSet, so they can safely run concurrently with each
// other. The PatchSet must not be modified concurrently with any other operation.
type PatchSet[K comparable, V any] struct {
	// patches is a stack of individual modification layers. The base data is
	// at index 0, and subsequent modifications are layered on top.
	patches []*Patch[K, V]

	// effective holds the effective key/value pairs - the result of applying
	// all the patches in order. It's always up to date.
	effective map[K]V

	// onChange, if non-nil, is called after every effective value update or removal.
	// See SetOnChange.
	onChange func(key K, value V, present bool)
}

// NewPatchSet creates a new PatchSet, initializing it with the provided base patches.
// The returned PatchSet has no callback registered, see SetOnChange.
func NewPatchSet[K comparable, V any](patches ...*Patch[K, V]) *PatchSet[K, V] {
	p := &PatchSet[K, V]{
		patches:   patches,
		effective: make(map[K]V, totalKeyCount(patches)),
	}
	for _, patch := range patches {
		maps.Copy(p.effective, patch.modified)
		for key := range patch.deleted {
			delete(p.effective, key)
		}
	}
	return p
}

// Fork adds a new, empty patch layer to the top of the stack.
// Subsequent modifications will be recorded in this new layer.
func (p *PatchSet[K, V]) Fork() {
	p.patches = append(p.patches, NewPatch[K, V]())
}

// Commit merges the topmost patch layer into the one below it.
// If there's only one layer (or none), it's a no-op.
func (p *PatchSet[K, V]) Commit() {
	if len(p.patches) < 2 {
		return
	}

	currentPatch := p.patches[len(p.patches)-1]
	previousPatch := p.patches[len(p.patches)-2]
	mergePatchesInPlace(previousPatch, currentPatch)
	p.patches = p.patches[:len(p.patches)-1]
}

// Revert removes the topmost patch layer.
// Any modifications or deletions recorded in that layer are discarded.
//
// The keys modified or deleted in the dropped layer are exactly the ones whose effective
// value may change, so if a callback is registered with SetOnChange, it is called once for
// each of them, after its effective value has been repaired. The callback may be called for
// a key whose effective value ends up unchanged. During the callback, other keys of the
// dropped layer may not have been repaired yet.
//
// It's a no-op for a PatchSet with a single patch (or none): the base layer is never
// dropped, so the callback is not called at all.
func (p *PatchSet[K, V]) Revert() {
	if len(p.patches) <= 1 {
		return
	}

	currentPatch := p.patches[len(p.patches)-1]
	p.patches = p.patches[:len(p.patches)-1]

	// Only keys modified or deleted in the reverted patch could have changed
	// their effective value - re-resolve them from the remaining patches.
	// The callback is checked once rather than per key, so that a PatchSet
	// without one pays nothing for the option.
	onChange := p.onChange
	if onChange == nil {
		for key := range currentPatch.modified {
			p.repairEffectiveKey(key)
		}
		for key := range currentPatch.deleted {
			p.repairEffectiveKey(key)
		}
		return
	}

	// modified and deleted are disjoint, so every key is reported exactly once.
	for key := range currentPatch.modified {
		value, present := p.repairEffectiveKey(key)
		onChange(key, value, present)
	}
	for key := range currentPatch.deleted {
		value, present := p.repairEffectiveKey(key)
		onChange(key, value, present)
	}
}

// repairEffectiveKey recomputes the effective value of the key from the patches,
// and returns it along with whether the key is present at all.
func (p *PatchSet[K, V]) repairEffectiveKey(key K) (value V, present bool) {
	for i := len(p.patches) - 1; i >= 0; i-- {
		patch := p.patches[i]
		if patch.IsDeleted(key) {
			break
		}
		if value, found := patch.Get(key); found {
			p.effective[key] = value
			return value, true
		}
	}
	delete(p.effective, key)
	return value, false
}

// SetOnChange registers onChange to be called after every change of an effective value,
// replacing any callback registered before. Passing nil removes the callback.
//
// onChange is called with the key and its new effective value, or with the zero value and
// present=false if the key is no longer present:
//   - SetCurrent(key, value) calls onChange(key, value, true), even if the key already had
//     that same value. Values are commonly pointers mutated in place and then set again,
//     so an unchanged value does not mean unchanged contents.
//   - DeleteCurrent(key) calls onChange(key, zero, false), even if the key wasn't present.
//   - Revert() calls it for every key recorded in the dropped layer, see Revert.
//   - Fork() and Commit() never change effective values, so they never call it.
//
// Callers must therefore treat a call as "the effective value of key may have changed, and
// is now (value, present)" - handling it has to be idempotent.
//
// onChange is not called for the key/value pairs already present when it is registered:
// callers are expected to initialize their derived state from Values() first. By the time
// onChange runs for a key, FindValue already returns the new effective value for it.
// onChange must not modify the PatchSet.
//
// Like any other modification, SetOnChange must not be called concurrently with other
// operations on the PatchSet.
func (p *PatchSet[K, V]) SetOnChange(onChange func(key K, value V, present bool)) {
	p.onChange = onChange
}

// FindValue returns the effective value of the key and true if found, or the zero value
// and false if the key is deleted or not present in any patch.
func (p *PatchSet[K, V]) FindValue(key K) (value V, found bool) {
	value, found = p.effective[key]
	return value, found
}

// AsMap returns a newly allocated map with all the effective key/value pairs.
func (p *PatchSet[K, V]) AsMap() map[K]V {
	return maps.Clone(p.effective)
}

// ValuesSlice returns a newly allocated slice with all the effective values
// of the PatchSet, in no particular order.
func (p *PatchSet[K, V]) ValuesSlice() []V {
	values := make([]V, 0, len(p.effective))
	for _, value := range p.effective {
		values = append(values, value)
	}
	return values
}

// Values returns an iterator over all the effective values of the PatchSet,
// in no particular order. The PatchSet must not be modified while iterating.
func (p *PatchSet[K, V]) Values() iter.Seq[V] {
	return maps.Values(p.effective)
}

// Len returns the number of effective key/value pairs in the PatchSet.
func (p *PatchSet[K, V]) Len() int {
	return len(p.effective)
}

// SetCurrent adds or updates a key-value pair in the topmost patch layer.
func (p *PatchSet[K, V]) SetCurrent(key K, value V) {
	if len(p.patches) == 0 {
		p.Fork()
	}

	currentPatch := p.patches[len(p.patches)-1]
	currentPatch.Set(key, value)
	p.effective[key] = value
	if p.onChange != nil {
		p.onChange(key, value, true)
	}
}

// DeleteCurrent marks a key as deleted in the topmost patch layer.
func (p *PatchSet[K, V]) DeleteCurrent(key K) {
	if len(p.patches) == 0 {
		p.Fork()
	}

	currentPatch := p.patches[len(p.patches)-1]
	currentPatch.Delete(key)
	delete(p.effective, key)
	if p.onChange != nil {
		var zero V
		p.onChange(key, zero, false)
	}
}

// InCurrentPatch checks if the key is available in the topmost patch layer.
func (p *PatchSet[K, V]) InCurrentPatch(key K) bool {
	if len(p.patches) == 0 {
		return false
	}

	currentPatch := p.patches[len(p.patches)-1]
	_, found := currentPatch.Get(key)
	return found
}

// totalKeyCount calculates an approximate total number of key-value
// pairs across all patches taking the highest number of records possible
// this calculation does not consider deleted records - thus it is likely
// to be not accurate
func totalKeyCount[K comparable, V any](patches []*Patch[K, V]) int {
	count := 0
	for _, patch := range patches {
		count += len(patch.modified)
	}

	return count
}

// ClonePatchSet creates a deep copy of a PatchSet object with the same patch layers
// structure, while copying keys and values using cloneKey and cloneValue functions
// provided.
//
// The callback registered with SetOnChange, if any, is intentionally not copied. It
// typically updates state owned by whoever registered it on the original PatchSet, and
// changes to the clone must not leak into that state. The clone starts with no callback,
// and its owner can register its own.
//
// This function is intended for testing purposes only.
func ClonePatchSet[K comparable, V any](ps *PatchSet[K, V], cloneKey func(K) K, cloneValue func(V) V) *PatchSet[K, V] {
	if ps == nil {
		return nil
	}

	clonedPatches := make([]*Patch[K, V], 0, len(ps.patches))
	for _, patch := range ps.patches {
		clonedPatch := NewPatch[K, V]()
		for key, value := range patch.modified {
			clonedKey, clonedValue := cloneKey(key), cloneValue(value)
			clonedPatch.Set(clonedKey, clonedValue)
		}

		for key := range patch.deleted {
			clonedKey := cloneKey(key)
			clonedPatch.Delete(clonedKey)
		}

		clonedPatches = append(clonedPatches, clonedPatch)
	}

	// The effective map is built from the cloned patches, so it holds the cloned values.
	return NewPatchSet(clonedPatches...)
}
