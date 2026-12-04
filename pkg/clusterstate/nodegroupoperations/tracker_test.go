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
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestTracker(t *testing.T) {
	tracker := NewTracker()
	assert.False(t, tracker.InProgress("ng1"))

	finished, ok := tracker.Register("ng1")
	assert.True(t, ok)
	assert.True(t, tracker.InProgress("ng1"))
	assert.False(t, tracker.InProgress("ng2"), "other node groups are not affected")
	_, ok = tracker.Register("ng1")
	assert.False(t, ok, "another operation must not be registered")

	// A running operation is not forgotten.
	tracker.ForgetFinished()
	assert.True(t, tracker.InProgress("ng1"))

	// The operation finished, but nothing has forgotten it yet.
	finished()
	assert.True(t, tracker.InProgress("ng1"))
	_, ok = tracker.Register("ng1")
	assert.False(t, ok, "another operation must not be registered")

	// Only finished operations are forgotten.
	_, ok = tracker.Register("ng2")
	assert.True(t, ok)
	tracker.ForgetFinished()
	assert.False(t, tracker.InProgress("ng1"))
	assert.True(t, tracker.InProgress("ng2"))

	// The next operation on ng1 can be registered.
	_, ok = tracker.Register("ng1")
	assert.True(t, ok)
	assert.True(t, tracker.InProgress("ng1"))
}

func TestTrackerOperationFinishesInBackground(t *testing.T) {
	tracker := NewTracker()
	var operations sync.WaitGroup
	for _, nodeGroupId := range []string{"ng1", "ng2", "ng3"} {
		finished, ok := tracker.Register(nodeGroupId)
		assert.True(t, ok)
		operations.Go(finished)
		// Whether the operation has finished or not, it is in progress until it is forgotten.
		assert.True(t, tracker.InProgress(nodeGroupId))
	}
	operations.Wait()

	tracker.ForgetFinished()
	for _, nodeGroupId := range []string{"ng1", "ng2", "ng3"} {
		assert.False(t, tracker.InProgress(nodeGroupId))
	}
}

func TestNilTracker(t *testing.T) {
	var tracker *Tracker
	assert.False(t, tracker.InProgress("ng1"))
	tracker.ForgetFinished()
	assert.False(t, tracker.InProgress("ng1"))
}
