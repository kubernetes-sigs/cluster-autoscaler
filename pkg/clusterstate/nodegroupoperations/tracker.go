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

package nodegroupoperations

import (
	"maps"
	"sync"
)

// Tracker tracks the node groups that have an operation in progress: a cloud provider operation that changes the
// size of the node group in the background.
//
// A node group has an operation in progress from the Register call until the first ForgetFinished call after the
// operation finishes. Until then the cloud provider state of the node group, such as its target size, may not
// reflect the operation, so anything that changes the size of the node group should skip it.
//
// A nil Tracker has no operations in progress. Register must not be called on it.
type Tracker struct {
	lock sync.Mutex
	// operations maps the ids of the node groups that have an operation in progress to whether the operation is
	// still running.
	operations map[string]bool
}

// NewTracker creates a Tracker with no operations in progress.
func NewTracker() *Tracker {
	return &Tracker{operations: make(map[string]bool)}
}

// Register registers an operation on the node group. It returns a function that has to be called once the operation
// finishes, or false if the node group already has an operation in progress, in which case another one must not be
// started.
func (t *Tracker) Register(nodeGroupId string) (finished func(), ok bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if _, found := t.operations[nodeGroupId]; found {
		return nil, false
	}
	t.operations[nodeGroupId] = true
	return func() {
		t.lock.Lock()
		defer t.lock.Unlock()
		t.operations[nodeGroupId] = false
	}, true
}

// InProgress returns true if the node group has an operation in progress.
func (t *Tracker) InProgress(nodeGroupId string) bool {
	if t == nil {
		return false
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	_, found := t.operations[nodeGroupId]
	return found
}

// ForgetFinished forgets the operations that have finished. It has to be called right before the cloud provider is
// refreshed: an operation that finishes later may not be reflected in the refreshed cloud provider state, so its
// node group has an operation in progress until the next refresh.
func (t *Tracker) ForgetFinished() {
	if t == nil {
		return
	}
	t.lock.Lock()
	defer t.lock.Unlock()
	maps.DeleteFunc(t.operations, func(_ string, running bool) bool { return !running })
}
