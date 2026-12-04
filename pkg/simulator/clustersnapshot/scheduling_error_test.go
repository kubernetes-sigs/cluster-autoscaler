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

package clustersnapshot

import (
	"testing"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestSchedulingErrorNilPod(t *testing.T) {
	predErr := NewFailingPredicateError(nil, "NodeResourcesFit", []string{"Insufficient cpu"}, "", "")
	assert.Equal(t, `predicate "NodeResourcesFit" didn't pass (predicateReasons=[Insufficient cpu])`, predErr.Error())
	assert.Equal(t, []string{"Insufficient cpu"}, predErr.Reasons())
	assert.Equal(t, "NodeResourcesFit", predErr.FailingPredicateName())

	noNodesErr := NewNoNodesPassingPredicatesFoundError(nil)
	assert.Equal(t, "couldn't find a matching Node with passing predicates", noNodesErr.Error())

	internalErr := NewSchedulingInternalError(nil, "boom")
	assert.Equal(t, "unexpected error: boom", internalErr.Error())
}

func TestWithoutPod(t *testing.T) {
	pod := &apiv1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "exemplar"}}

	internalErr := NewSchedulingInternalError(pod, "boom")
	assert.Equal(t, "unexpected error: boom", WithoutPod(internalErr).Error())
	assert.Equal(t, "can't schedule pod ns/exemplar: unexpected error: boom", internalErr.Error(), "the original error must not be modified")

	// Everything but the pod is kept, including the details that only Error() renders.
	predErr := WithoutPod(NewFailingPredicateError(pod, "NodeAffinity", nil, "PreFilter filtered the Node out", "debug"))
	assert.Equal(t, `predicate "NodeAffinity" didn't pass (predicateReasons=[]; debugInfo=debug; unexpectedError=PreFilter filtered the Node out)`, predErr.Error())
	assert.Equal(t, FailingPredicateError, predErr.Type())
	assert.Equal(t, "NodeAffinity", predErr.FailingPredicateName())

	assert.Equal(t, "couldn't find a matching Node with passing predicates", WithoutPod(NewNoNodesPassingPredicatesFoundError(pod)).Error())

	podFree := NewSchedulingInternalError(nil, "boom")
	assert.Same(t, podFree, WithoutPod(podFree), "pod-free errors are returned as is")
	assert.Nil(t, WithoutPod(nil))
}
