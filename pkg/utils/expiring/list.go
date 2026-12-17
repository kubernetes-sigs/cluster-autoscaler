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

package expiring

import (
	"time"

	"k8s.io/utils/clock"
)

type elementWithTimestamp struct {
	value interface{}
	added time.Time
}

// List tracks elements along with their creation times.
// This is essentially a FIFO queue with timestamp on each entry, allowing
// dropping old entries. This struct is not thread safe.
type List struct {
	elems []elementWithTimestamp
	head  int
	clock clock.PassiveClock
}

// NewList creates a new expiring list.
func NewList() *List {
	return newListWithClock(clock.RealClock{})
}

// Warning: This object doesn't support time travel. Subsequent calls to
// clock.Now are expected to return non-decreasing time values.
func newListWithClock(clock clock.PassiveClock) *List {
	return &List{
		clock: clock,
	}
}

// ToSlice converts the underlying list of elements into a slice.
func (e *List) ToSlice() []interface{} {
	n := len(e.elems) - e.head
	ps := make([]interface{}, n)
	for i := 0; i < n; i++ {
		ps[i] = e.elems[e.head+i].value
	}
	return ps
}

// ToSliceWithTimestamp is identical to ToSlice, but additionally returns the
// timestamp of newest entry (or current time if there are no entries).
func (e *List) ToSliceWithTimestamp() ([]interface{}, time.Time) {
	if e.head == len(e.elems) {
		return nil, e.clock.Now()
	}
	return e.ToSlice(), e.elems[len(e.elems)-1].added
}

// RegisterElement adds new element to the list.
func (e *List) RegisterElement(elem interface{}) {
	e.elems = append(e.elems, elementWithTimestamp{value: elem, added: e.clock.Now()})
}

// DropNotNewerThan removes all elements of the list that are older or exactly
// as old as the provided time.
func (e *List) DropNotNewerThan(expiry time.Time) {
	for e.head < len(e.elems) {
		if e.elems[e.head].added.After(expiry) {
			// First not-expired element on the list, skip checking
			// the rest.
			break
		}
		e.elems[e.head] = elementWithTimestamp{}
		e.head++
	}
	if e.head == len(e.elems) {
		if cap(e.elems) > 1024 {
			e.elems = nil
		} else {
			e.elems = e.elems[:0]
		}
		e.head = 0
		return
	}
	if e.head > 0 && e.head*2 >= len(e.elems) {
		remaining := copy(e.elems, e.elems[e.head:])
		clear(e.elems[remaining:])
		e.elems = e.elems[:remaining]
		e.head = 0
	}
}
