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

package provreq

import (
	"context"
	"errors"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	provreqfake "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/clientset/versioned/fake"
	listers "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/listers/autoscaling.x-k8s.io/v1"
	v1lister "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/lru"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
)

func TestProvisioningRequestPodsInjector(t *testing.T) {
	now := time.Now()
	minAgo := now.Add(-1 * time.Minute).Add(-1 * time.Second)
	hourAgo := now.Add(-1 * time.Hour)

	accepted := metav1.Condition{
		Type:               v1.Accepted,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(minAgo),
	}
	failed := metav1.Condition{
		Type:               v1.Failed,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(hourAgo),
	}
	provisioned := metav1.Condition{
		Type:               v1.Provisioned,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(hourAgo),
	}
	notProvisioned := metav1.Condition{
		Type:               v1.Provisioned,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.NewTime(hourAgo),
	}
	unknownProvisioned := metav1.Condition{
		Type:               v1.Provisioned,
		Status:             metav1.ConditionUnknown,
		LastTransitionTime: metav1.NewTime(hourAgo),
	}
	notProvisionedRecently := metav1.Condition{
		Type:               v1.Provisioned,
		Status:             metav1.ConditionFalse,
		LastTransitionTime: metav1.NewTime(minAgo),
	}

	podsA := 10
	newProvReqA := testProvisioningRequestWithCondition("new", podsA, v1.ProvisioningClassCheckCapacity)
	newAcceptedProvReqA := testProvisioningRequestWithCondition("new-accepted", podsA, v1.ProvisioningClassCheckCapacity, accepted)
	newProvReqAWithInstance := testProvisioningRequestWithCondition("new-instance", podsA, v1.ProvisioningClassCheckCapacity)
	newProvReqAWithInstance.Spec.Parameters = map[string]v1.Parameter{
		provisioningrequest.CheckCapacityProcessorInstanceKey: "test-instance",
	}
	newProvReqAPrefixed := testProvisioningRequestWithCondition("new-prefixed", podsA, "test-prefix.check-capacity.autoscaling.x-k8s.io")

	podsB := 20
	notProvisionedAcceptedProvReqB := testProvisioningRequestWithCondition("provisioned-false-B", podsB, v1.ProvisioningClassBestEffortAtomicScaleUp, notProvisioned, accepted)
	provisionedAcceptedProvReqB := testProvisioningRequestWithCondition("provisioned-and-accepted", podsB, v1.ProvisioningClassBestEffortAtomicScaleUp, provisioned, accepted)
	failedProvReq := testProvisioningRequestWithCondition("failed", podsA, v1.ProvisioningClassBestEffortAtomicScaleUp, failed)
	notProvisionedRecentlyProvReqB := testProvisioningRequestWithCondition("provisioned-false-recently-B", podsB, v1.ProvisioningClassBestEffortAtomicScaleUp, notProvisionedRecently)
	unknownProvisionedProvReqB := testProvisioningRequestWithCondition("provisioned-unknown-B", podsB, v1.ProvisioningClassBestEffortAtomicScaleUp, unknownProvisioned)
	unknownClass := testProvisioningRequestWithCondition("new-accepted", podsA, "unknown-class", accepted)

	testCases := []struct {
		name                             string
		provReqs                         []*provreqwrapper.ProvisioningRequest
		existingUnsUnschedulablePodCount int
		checkCapacityBatchProcessing     bool
		checkCapacityProcessorInstance   string
		wantUnscheduledPodCount          int
		wantUpdatedConditionName         string
	}{
		{
			name:                     "New ProvisioningRequest, pods are injected and Accepted condition is added",
			provReqs:                 []*provreqwrapper.ProvisioningRequest{newProvReqA, provisionedAcceptedProvReqB},
			wantUnscheduledPodCount:  podsA,
			wantUpdatedConditionName: newProvReqA.Name,
		},
		{
			name:                         "New check capacity ProvisioningRequest with batch processing, pods are injected and Accepted condition is not added",
			provReqs:                     []*provreqwrapper.ProvisioningRequest{newProvReqA, provisionedAcceptedProvReqB},
			checkCapacityBatchProcessing: true,
			wantUnscheduledPodCount:      podsA,
			wantUpdatedConditionName:     newProvReqA.Name,
		},
		{
			name:                     "New ProvisioningRequest, pods are injected and Accepted condition is updated",
			provReqs:                 []*provreqwrapper.ProvisioningRequest{newAcceptedProvReqA, provisionedAcceptedProvReqB},
			wantUnscheduledPodCount:  podsA,
			wantUpdatedConditionName: newAcceptedProvReqA.Name,
		},
		{
			name:     "New ProvisioningRequest with not matching custom prefix, no pods are injected",
			provReqs: []*provreqwrapper.ProvisioningRequest{newProvReqAPrefixed},
		},
		{
			name:                           "New ProvisioningRequest with not matching processor instance, no pods are injected",
			provReqs:                       []*provreqwrapper.ProvisioningRequest{newProvReqA, provisionedAcceptedProvReqB},
			checkCapacityProcessorInstance: "test-instance",
		},
		{
			name:                           "New check capacity ProvisioningRequest with matching processor instance, pods are injected and Accepted condition is added",
			provReqs:                       []*provreqwrapper.ProvisioningRequest{newProvReqAWithInstance, provisionedAcceptedProvReqB},
			checkCapacityProcessorInstance: "test-instance",
			wantUnscheduledPodCount:        podsA,
			wantUpdatedConditionName:       newProvReqAWithInstance.Name,
		},
		{
			name:                           "New ProvisioningRequest with not matching prefix, no pods are injected",
			provReqs:                       []*provreqwrapper.ProvisioningRequest{newProvReqA, provisionedAcceptedProvReqB},
			checkCapacityProcessorInstance: "test-prefix.",
		},
		{
			name:                           "New check capacity ProvisioningRequest with matching prefix, pods are injected and Accepted condition is added",
			provReqs:                       []*provreqwrapper.ProvisioningRequest{newProvReqAPrefixed, provisionedAcceptedProvReqB},
			checkCapacityProcessorInstance: "test-prefix.",
			wantUnscheduledPodCount:        podsA,
			wantUpdatedConditionName:       newProvReqAPrefixed.Name,
		},
		{
			name:                     "Provisioned=False, pods are injected",
			provReqs:                 []*provreqwrapper.ProvisioningRequest{notProvisionedAcceptedProvReqB, failedProvReq},
			wantUnscheduledPodCount:  podsB,
			wantUpdatedConditionName: notProvisionedAcceptedProvReqB.Name,
		},
		{
			name:     "Provisioned=True, no pods are injected",
			provReqs: []*provreqwrapper.ProvisioningRequest{provisionedAcceptedProvReqB, failedProvReq},
		},
		{
			name:     "Provisioned=False, ProvReq is backed off, no pods are injected",
			provReqs: []*provreqwrapper.ProvisioningRequest{notProvisionedRecentlyProvReqB},
		},
		{
			name:     "Provisioned=Unknown, no pods are injected",
			provReqs: []*provreqwrapper.ProvisioningRequest{unknownProvisionedProvReqB, failedProvReq},
		},
		{
			name:     "ProvisionedClass is unknown, no pods are injected",
			provReqs: []*provreqwrapper.ProvisioningRequest{unknownClass, failedProvReq},
		},
		{
			name:                             "Provisioned=False, pods are injected but unschedulable pod list is not overwriten",
			provReqs:                         []*provreqwrapper.ProvisioningRequest{newProvReqA},
			existingUnsUnschedulablePodCount: 50,
			wantUnscheduledPodCount:          podsA + 50,
			wantUpdatedConditionName:         newProvReqA.Name,
		},
	}
	for _, tc := range testCases {
		client := provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, tc.provReqs...)
		backoffTime := lru.New(100)
		backoffTime.Add(key(notProvisionedRecentlyProvReqB), 2*time.Minute)
		injector := ProvisioningRequestPodsInjector{
			initialRetryTime:                   1 * time.Minute,
			maxBackoffTime:                     10 * time.Minute,
			backoffDuration:                    backoffTime,
			clock:                              clock.NewFakePassiveClock(now),
			client:                             client,
			lastProvisioningRequestProcessTime: now,
			checkCapacityBatchProcessing:       tc.checkCapacityBatchProcessing,
			checkCapacityProcessorInstance:     tc.checkCapacityProcessorInstance,
			releasedPicks:                      lru.New(100),
		}
		getUnscheduledPods, err := injector.Process(context.Background(), nil, provreqwrapper.BuildTestPods("ns", "pod", tc.existingUnsUnschedulablePodCount))
		if err != nil {
			t.Errorf("%s failed: injector.Process return error %v", tc.name, err)
		}
		if len(getUnscheduledPods) != tc.wantUnscheduledPodCount {
			t.Errorf("%s failed: injector.Process return %d unscheduled pods, want %d", tc.name, len(getUnscheduledPods), tc.wantUnscheduledPodCount)
		}
		if tc.wantUpdatedConditionName == "" {
			continue
		}
		pr, _ := client.ProvisioningRequestNoCache("ns", tc.wantUpdatedConditionName)
		accepted := apimeta.FindStatusCondition(pr.Status.Conditions, v1.Accepted)
		if tc.checkCapacityBatchProcessing {
			if accepted != nil {
				t.Errorf("%s: injector.Process updated accepted condition for ProvisioningRequest %s, but shouldn't for batch processing", tc.name, tc.wantUpdatedConditionName)
			}
		} else {
			if accepted == nil || accepted.LastTransitionTime != metav1.NewTime(now) {
				t.Errorf("%s: injector.Process hasn't update accepted condition for ProvisioningRequest %s", tc.name, tc.wantUpdatedConditionName)
			}
		}
	}

}

func testProvisioningRequestWithCondition(name string, podCount int, class string, conditions ...metav1.Condition) *provreqwrapper.ProvisioningRequest {
	pr := provreqwrapper.BuildTestProvisioningRequest("ns", name, "10", "100", "", int32(podCount), false, time.Now(), class)
	pr.Status.Conditions = conditions
	return pr
}

func TestGetPodsFromNextRequestRepeatsUnevaluatedPick(t *testing.T) {
	now := time.Now()
	hourAgo := now.Add(-1 * time.Hour)
	backoffTime := now.Add(-90 * time.Second)
	failed := metav1.Condition{Type: v1.Failed, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}
	provisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}
	provisionedAtBackoff := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(backoffTime)}
	notProvisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(now)}
	notProvisionedBeforeBackoff := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(backoffTime)}
	unknownProvisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionUnknown, LastTransitionTime: metav1.NewTime(now)}

	testCases := []struct {
		name                    string
		class                   string
		batch                   bool
		firstPick               []metav1.Condition
		firstPickAfter          []metav1.Condition
		firstDeleted            bool
		firstPodTemplateDeleted bool
		loops                   int
		wantPick                string
		wantFirstFailed         bool
	}{
		{
			name:     "first pick not evaluated - first pick injected again",
			loops:    2,
			wantPick: "first",
		},
		{
			name:           "first pick got Provisioned=True - second injected",
			firstPickAfter: []metav1.Condition{provisioned},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:           "first pick got Provisioned=False - second injected",
			firstPickAfter: []metav1.Condition{notProvisioned},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:           "first pick got Provisioned=Unknown - second injected",
			firstPickAfter: []metav1.Condition{unknownProvisioned},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:           "first pick failed - second injected",
			firstPickAfter: []metav1.Condition{failed},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:         "first pick deleted - second injected",
			firstDeleted: true,
			loops:        2,
			wantPick:     "second",
		},
		{
			name:                    "first pick pod template deleted - first marked failed and second injected",
			firstPodTemplateDeleted: true,
			loops:                   2,
			wantPick:                "second",
			wantFirstFailed:         true,
		},
		{
			name:           "retried first pick got Provisioned=False again - second injected",
			firstPick:      []metav1.Condition{notProvisionedBeforeBackoff},
			firstPickAfter: []metav1.Condition{notProvisioned},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:           "retried first pick got Provisioned=True at same transition time - second injected",
			firstPick:      []metav1.Condition{notProvisionedBeforeBackoff},
			firstPickAfter: []metav1.Condition{provisionedAtBackoff},
			loops:          2,
			wantPick:       "second",
		},
		{
			name:           "retried first pick not evaluated - first pick injected again despite doubled backoff",
			firstPick:      []metav1.Condition{notProvisionedBeforeBackoff},
			firstPickAfter: []metav1.Condition{notProvisionedBeforeBackoff},
			loops:          2,
			wantPick:       "first",
		},
		{
			name:                    "retried first pick pod template deleted - first marked failed and second injected",
			firstPick:               []metav1.Condition{notProvisionedBeforeBackoff},
			firstPickAfter:          []metav1.Condition{notProvisionedBeforeBackoff},
			firstPodTemplateDeleted: true,
			loops:                   2,
			wantPick:                "second",
			wantFirstFailed:         true,
		},
		{
			name:     "first pick not evaluated for max loops - first pick injected again",
			loops:    maxUnevaluatedPicks,
			wantPick: "first",
		},
		{
			name:     "first pick not evaluated over max loops - second injected",
			loops:    maxUnevaluatedPicks + 1,
			wantPick: "second",
		},
		{
			name:     "check capacity batch processing over max loops - first pick not held, injected again as longest waiting",
			class:    v1.ProvisioningClassCheckCapacity,
			batch:    true,
			loops:    maxUnevaluatedPicks + 1,
			wantPick: "first",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			class := v1.ProvisioningClassBestEffortAtomicScaleUp
			if tc.class != "" {
				class = tc.class
			}
			first := testProvisioningRequestCreatedAt("first", hourAgo, class, tc.firstPick...)
			second := testProvisioningRequestCreatedAt("second", now.Add(-1*time.Minute), class)
			injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first, second), clock.NewFakePassiveClock(now))
			injector.checkCapacityBatchProcessing = tc.batch
			if got := pickedProvisioningRequest(t, injector); got != "first" {
				t.Fatalf("first loop picked %q, want %q", got, "first")
			}

			firstAfter := testProvisioningRequestCreatedAt("first", hourAgo, class, tc.firstPickAfter...)
			if tc.firstPodTemplateDeleted {
				firstAfter.PodTemplates = nil
			}
			if tc.firstDeleted {
				firstAfter = nil
			}
			injector.client = provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, firstAfter, second)
			var got string
			for loop := 2; loop <= tc.loops; loop++ {
				got = pickedProvisioningRequest(t, injector)
			}
			if got != tc.wantPick {
				t.Errorf("loop %d picked %q, want %q", tc.loops, got, tc.wantPick)
			}
			if got == "first" {
				updated, err := injector.client.ProvisioningRequestNoCache("ns", "first")
				if err != nil {
					t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
				}
				if apimeta.FindStatusCondition(updated.Status.Conditions, v1.Accepted) != nil {
					t.Errorf("repeat pick rewrote Accepted condition on first ProvisioningRequest: %v", updated.Status.Conditions)
				}
			}
			if tc.wantFirstFailed {
				updated, err := injector.client.ProvisioningRequestNoCache("ns", "first")
				if err != nil {
					t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
				}
				if !apimeta.IsStatusConditionTrue(updated.Status.Conditions, v1.Failed) {
					t.Errorf("first ProvisioningRequest was not marked Failed, conditions: %v", updated.Status.Conditions)
				}
			}
		})
	}
}

func TestGetPodsFromNextRequestPicksLongestWaiting(t *testing.T) {
	now := time.Now()
	hourAgo := now.Add(-1 * time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	failed := metav1.Condition{Type: v1.Failed, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}
	provisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}
	notProvisionedHalfHourAgo := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(now.Add(-30 * time.Minute))}
	notProvisionedTwoHoursAgo := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(twoHoursAgo)}

	testCases := []struct {
		name                  string
		older                 []metav1.Condition
		newerAt               time.Time
		releaseOld            bool
		wantPick              string
		wantOldReleaseRemoved bool
	}{
		{
			name:     "never evaluated - older created injected",
			newerAt:  now,
			wantPick: "older",
		},
		{
			name:     "evaluated after newer was created - newer injected",
			older:    []metav1.Condition{notProvisionedHalfHourAgo},
			newerAt:  hourAgo,
			wantPick: "newer",
		},
		{
			name:     "evaluated before newer was created - older injected",
			older:    []metav1.Condition{notProvisionedTwoHoursAgo},
			newerAt:  hourAgo,
			wantPick: "older",
		},
		{
			name:       "older pick released - newer injected",
			newerAt:    hourAgo,
			releaseOld: true,
			wantPick:   "newer",
		},
		{
			name:                  "older pick released and then provisioned - newer injected and release entry removed",
			older:                 []metav1.Condition{provisioned},
			newerAt:               hourAgo,
			releaseOld:            true,
			wantPick:              "newer",
			wantOldReleaseRemoved: true,
		},
		{
			name:                  "older pick released and then failed - newer injected and release entry removed",
			older:                 []metav1.Condition{failed},
			newerAt:               hourAgo,
			releaseOld:            true,
			wantPick:              "newer",
			wantOldReleaseRemoved: true,
		},
		{
			name:     "same waiting time - first by name injected",
			newerAt:  twoHoursAgo,
			wantPick: "newer",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			older := testProvisioningRequestCreatedAt("older", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, tc.older...)
			newer := testProvisioningRequestCreatedAt("newer", tc.newerAt, v1.ProvisioningClassBestEffortAtomicScaleUp)
			injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, newer, older), clock.NewFakePassiveClock(now))
			if tc.releaseOld {
				injector.releasedPicks.Add(key(older), now)
			}
			if tc.wantOldReleaseRemoved {
				injector.backoffDuration.Add(key(older), 2*time.Minute)
			}
			if got := pickedProvisioningRequest(t, injector); got != tc.wantPick {
				t.Errorf("picked %q, want %q", got, tc.wantPick)
			}
			if _, found := injector.releasedPicks.Get(key(older)); tc.wantOldReleaseRemoved && found {
				t.Errorf("older still in releasedPicks after becoming terminal")
			}
			if _, found := injector.backoffDuration.Get(key(older)); tc.wantOldReleaseRemoved && found {
				t.Errorf("older still in backoffDuration after becoming terminal")
			}
		})
	}

	t.Run("newer terminal PR still cleaned up from caches when older eligible PR is picked", func(t *testing.T) {
		for _, cond := range []metav1.Condition{provisioned, failed} {
			older := testProvisioningRequestCreatedAt("older", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp)
			newer := testProvisioningRequestCreatedAt("newer", hourAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, cond)
			injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, older, newer), clock.NewFakePassiveClock(now))
			injector.backoffDuration.Add(key(newer), 2*time.Minute)
			injector.releasedPicks.Add(key(newer), now)
			if got := pickedProvisioningRequest(t, injector); got != "older" {
				t.Fatalf("picked %q, want %q", got, "older")
			}
			if _, found := injector.backoffDuration.Get(key(newer)); found {
				t.Errorf("newer terminal PR (%s) still in backoffDuration", cond.Type)
			}
			if _, found := injector.releasedPicks.Get(key(newer)); found {
				t.Errorf("newer terminal PR (%s) still in releasedPicks", cond.Type)
			}
		}
	})
}

func TestGetPodsFromNextRequestRepeatUpdatesLastProcessTime(t *testing.T) {
	t0 := time.Now().Truncate(time.Second)
	fakeClock := clock.NewFakePassiveClock(t0)
	first := testProvisioningRequestCreatedAt("first", t0.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	second := testProvisioningRequestCreatedAt("second", t0.Add(-1*time.Minute), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first, second), fakeClock)
	injector.lastProvisioningRequestProcessTime = t0

	// Loop 1 (initial pick): updates LastProvisioningRequestProcessTime.
	t1 := t0.Add(1 * time.Second)
	fakeClock.SetTime(t1)
	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("loop 1 picked %q, want %q", got, "first")
	}
	if got := injector.LastProvisioningRequestProcessTime(); !got.Equal(t1) {
		t.Fatalf("loop 1 LastProvisioningRequestProcessTime = %v, want %v", got, t1)
	}

	// Loop 2 (first repeat): updates LastProvisioningRequestProcessTime.
	t2 := t0.Add(2 * time.Second)
	fakeClock.SetTime(t2)
	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("loop 2 picked %q, want %q", got, "first")
	}
	if got := injector.LastProvisioningRequestProcessTime(); !got.Equal(t2) {
		t.Fatalf("loop 2 LastProvisioningRequestProcessTime = %v, want %v", got, t2)
	}

	// Loops 3..maxUnevaluatedPicks (further repeats): do not update LastProvisioningRequestProcessTime.
	for loop := 3; loop <= maxUnevaluatedPicks; loop++ {
		fakeClock.SetTime(t0.Add(time.Duration(loop) * time.Second))
		if got := pickedProvisioningRequest(t, injector); got != "first" {
			t.Fatalf("loop %d picked %q, want %q", loop, got, "first")
		}
		if got := injector.LastProvisioningRequestProcessTime(); !got.Equal(t2) {
			t.Errorf("loop %d updated LastProvisioningRequestProcessTime to %v, want unchanged %v", loop, got, t2)
		}
	}

	// Loop maxUnevaluatedPicks+1 (new pick of second): updates LastProvisioningRequestProcessTime.
	tRelease := t0.Add(time.Duration(maxUnevaluatedPicks+1) * time.Second)
	fakeClock.SetTime(tRelease)
	if got := pickedProvisioningRequest(t, injector); got != "second" {
		t.Fatalf("loop %d picked %q, want %q", maxUnevaluatedPicks+1, got, "second")
	}
	if got := injector.LastProvisioningRequestProcessTime(); !got.Equal(tRelease) {
		t.Errorf("loop %d LastProvisioningRequestProcessTime = %v, want %v", maxUnevaluatedPicks+1, got, tRelease)
	}
}

func TestGetPodsFromNextRequestReleasesAndRepicksFirst(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	fakeClock := clock.NewFakePassiveClock(now)
	first := testProvisioningRequestCreatedAt("first", now.Add(-2*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	second := testProvisioningRequestCreatedAt("second", now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first, second), fakeClock)

	// Hold first for maxUnevaluatedPicks loops.
	for loop := 1; loop <= maxUnevaluatedPicks; loop++ {
		if got := pickedProvisioningRequest(t, injector); got != "first" {
			t.Fatalf("loop %d picked %q, want %q", loop, got, "first")
		}
	}

	// Next loop releases first and picks second.
	if got := pickedProvisioningRequest(t, injector); got != "second" {
		t.Fatalf("release loop picked %q, want %q", got, "second")
	}

	// Evaluate second, then advance clock and verify first is picked again as a fresh pick.
	later := now.Add(1 * time.Minute)
	fakeClock.SetTime(later)
	firstFresh := testProvisioningRequestCreatedAt("first", now.Add(-2*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	secondEvaluated := testProvisioningRequestCreatedAt("second", now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp, metav1.Condition{
		Type:               v1.Provisioned,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(later),
	})
	injector.client = provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, firstFresh, secondEvaluated)

	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("post-evaluation loop picked %q, want %q", got, "first")
	}
	updated, err := injector.client.ProvisioningRequestNoCache("ns", "first")
	if err != nil {
		t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
	}
	if !apimeta.IsStatusConditionTrue(updated.Status.Conditions, v1.Accepted) {
		t.Errorf("expected re-picked first to be marked Accepted, conditions: %v", updated.Status.Conditions)
	}
}

func TestGetPodsFromNextRequestSinglePRHitsMaxUnevaluatedPicks(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	fakeClock := clock.NewFakePassiveClock(now)
	first := testProvisioningRequestCreatedAt("first", now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first), fakeClock)

	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("loop 1 picked %q, want %q", got, "first")
	}

	// Replace with an Accepted-free copy so we can distinguish repeat picks from a fresh re-pick.
	injector.client = provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, testProvisioningRequestCreatedAt("first", now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp))
	for loop := 2; loop <= maxUnevaluatedPicks; loop++ {
		if got := pickedProvisioningRequest(t, injector); got != "first" {
			t.Fatalf("loop %d picked %q, want %q", loop, got, "first")
		}
	}
	beforeRelease, err := injector.client.ProvisioningRequestNoCache("ns", "first")
	if err != nil {
		t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
	}
	if apimeta.FindStatusCondition(beforeRelease.Status.Conditions, v1.Accepted) != nil {
		t.Fatalf("repeat picks unexpectedly rewrote Accepted condition: %v", beforeRelease.Status.Conditions)
	}

	// Loop maxUnevaluatedPicks+1 releases first, then re-picks it as the only eligible PR.
	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("loop %d picked %q, want %q", maxUnevaluatedPicks+1, got, "first")
	}
	afterRepick, err := injector.client.ProvisioningRequestNoCache("ns", "first")
	if err != nil {
		t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
	}
	if !apimeta.IsStatusConditionTrue(afterRepick.Status.Conditions, v1.Accepted) {
		t.Errorf("re-pick after maxUnevaluatedPicks did not mark first Accepted, conditions: %v", afterRepick.Status.Conditions)
	}
}

func TestGetPodsFromNextRequestRepeatChecksLiveObjectOnStaleCache(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	hourAgo := now.Add(-1 * time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	provisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}
	notProvisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(now)}
	unknownProvisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionUnknown, LastTransitionTime: metav1.NewTime(now)}
	failed := metav1.Condition{Type: v1.Failed, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}

	testCases := []struct {
		name                   string
		liveFirst              *provreqwrapper.ProvisioningRequest
		getErr                 error
		loopsBeforeStaleCheck  int
		includeSecond          bool
		wantPick               string
		wantBackoffRemoved     bool
		wantReleasedRemoved    bool
		wantReleasedNotPresent bool
		wantLiveFirstNotFailed bool
	}{
		{
			name:                "live object Provisioned=True while cache stale - second injected and caches cleaned",
			liveFirst:           testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, provisioned),
			includeSecond:       true,
			wantPick:            "second",
			wantBackoffRemoved:  true,
			wantReleasedRemoved: true,
		},
		{
			name:                "live object Provisioned=False while cache stale - second injected and backoff preserved",
			liveFirst:           testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, notProvisioned),
			includeSecond:       true,
			wantPick:            "second",
			wantBackoffRemoved:  false,
			wantReleasedRemoved: true,
		},
		{
			name:                "live object Failed=True while cache stale - second injected and caches cleaned",
			liveFirst:           testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, failed),
			includeSecond:       true,
			wantPick:            "second",
			wantBackoffRemoved:  true,
			wantReleasedRemoved: true,
		},
		{
			name:                "live object Provisioned=Unknown while cache stale - second injected",
			liveFirst:           testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, unknownProvisioned),
			includeSecond:       true,
			wantPick:            "second",
			wantBackoffRemoved:  false,
			wantReleasedRemoved: true,
		},
		{
			name:                "live object deleted while cache stale - second injected and caches cleaned",
			liveFirst:           nil,
			includeSecond:       true,
			wantPick:            "second",
			wantBackoffRemoved:  true,
			wantReleasedRemoved: true,
		},
		{
			name: "live object recreated with new UID while cache stale - old caches cleaned and second picked",
			liveFirst: func() *provreqwrapper.ProvisioningRequest {
				pr := testProvisioningRequestCreatedAt("first", now, v1.ProvisioningClassBestEffortAtomicScaleUp)
				pr.UID = types.UID("first-new-uid")
				return pr
			}(),
			includeSecond:          true,
			wantPick:               "second",
			wantBackoffRemoved:     true,
			wantReleasedRemoved:    true,
			wantLiveFirstNotFailed: true,
		},
		{
			name: "live object recreated with new UID and uncached PodTemplate while cache stale - deferred without marking Failed",
			liveFirst: func() *provreqwrapper.ProvisioningRequest {
				pr := testProvisioningRequestCreatedAt("first", now, v1.ProvisioningClassBestEffortAtomicScaleUp)
				pr.UID = types.UID("first-new-uid")
				pr.Spec.PodSets[0].PodTemplateRef.Name = "uncached-new-template"
				pr.PodTemplates = nil
				return pr
			}(),
			includeSecond:          false,
			wantPick:               "",
			wantBackoffRemoved:     true,
			wantReleasedRemoved:    true,
			wantLiveFirstNotFailed: true,
		},
		{
			name:          "live Get transient error while cache stale - skips first and picks second",
			liveFirst:     testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp),
			getErr:        errors.New("apiserver timeout"),
			includeSecond: true,
			wantPick:      "second",
		},
		{
			name:          "live object still unevaluated while cache stale - first repeated",
			liveFirst:     testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp),
			includeSecond: true,
			wantPick:      "first",
		},
		{
			name:                   "live object evaluated on maxUnevaluatedPicks loop while cache stale - not released or re-picked",
			liveFirst:              testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp, provisioned),
			loopsBeforeStaleCheck:  maxUnevaluatedPicks,
			includeSecond:          false,
			wantPick:               "",
			wantReleasedNotPresent: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			first := testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp)
			var initialPRs []*provreqwrapper.ProvisioningRequest
			initialPRs = append(initialPRs, first)
			if tc.includeSecond {
				initialPRs = append(initialPRs, testProvisioningRequestCreatedAt("second", hourAgo, v1.ProvisioningClassBestEffortAtomicScaleUp))
			}
			injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, initialPRs...), clock.NewFakePassiveClock(now))

			initialLoops := max(tc.loopsBeforeStaleCheck, 1)
			for loop := 1; loop <= initialLoops; loop++ {
				if got := pickedProvisioningRequest(t, injector); got != "first" {
					t.Fatalf("initial loop %d picked %q, want %q", loop, got, "first")
				}
			}

			if tc.wantBackoffRemoved || tc.wantReleasedRemoved {
				injector.backoffDuration.Add(key(first), 2*time.Minute)
				injector.releasedPicks.Add(key(first), hourAgo)
			}

			staleCached := []*provreqwrapper.ProvisioningRequest{
				testProvisioningRequestCreatedAt("first", twoHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp),
			}
			var livePRs []*provreqwrapper.ProvisioningRequest
			if tc.liveFirst != nil {
				livePRs = append(livePRs, tc.liveFirst)
			}
			if tc.includeSecond {
				secondStale := testProvisioningRequestCreatedAt("second", hourAgo, v1.ProvisioningClassBestEffortAtomicScaleUp)
				staleCached = append(staleCached, secondStale)
				livePRs = append(livePRs, testProvisioningRequestCreatedAt("second", hourAgo, v1.ProvisioningClassBestEffortAtomicScaleUp))
			}
			injector.client = newStaleCacheClient(t, staleCached, livePRs, tc.getErr)

			if got := pickedProvisioningRequest(t, injector); got != tc.wantPick {
				t.Errorf("picked %q, want %q", got, tc.wantPick)
			}
			if tc.wantBackoffRemoved {
				if _, found := injector.backoffDuration.Get(key(first)); found {
					t.Errorf("expected backoffDuration entry for first to be removed")
				}
			} else if tc.wantReleasedRemoved {
				if _, found := injector.backoffDuration.Get(key(first)); !found {
					t.Errorf("expected backoffDuration entry for first to be preserved")
				}
			}
			if tc.wantReleasedRemoved || tc.wantReleasedNotPresent {
				if _, found := injector.releasedPicks.Get(key(first)); found {
					t.Errorf("expected releasedPicks entry for first to be absent")
				}
			}
			if tc.wantLiveFirstNotFailed {
				updated, err := injector.client.ProvisioningRequestNoCache("ns", "first")
				if err != nil {
					t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
				}
				if apimeta.IsStatusConditionTrue(updated.Status.Conditions, v1.Failed) {
					t.Errorf("recreated live ProvisioningRequest was unexpectedly marked Failed: %v", updated.Status.Conditions)
				}
			}
		})
	}
}

func TestGetPodsFromNextRequestEmptyUIDKeysDoNotCollide(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	first := provreqwrapper.BuildTestProvisioningRequest("ns", "first", "10", "100", "", 1, false, now.Add(-2*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	second := provreqwrapper.BuildTestProvisioningRequest("ns", "second", "10", "100", "", 1, false, now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first, second), clock.NewFakePassiveClock(now))

	if got := pickedProvisioningRequest(t, injector); got != "first" {
		t.Fatalf("loop 1 picked %q, want %q", got, "first")
	}

	// Failing an unrelated empty-UID PR must not clear first's unevaluatedPick.
	injector.MarkAsFailed(t.Context(), second, "Reason", "Message")
	if injector.unevaluatedPick == nil || injector.unevaluatedPick.key != key(first) {
		t.Fatalf("MarkAsFailed on second cleared unrelated unevaluatedPick: %+v", injector.unevaluatedPick)
	}

	// Deleting first must not match second via empty UID on the next loop.
	secondFresh := provreqwrapper.BuildTestProvisioningRequest("ns", "second", "10", "100", "", 1, false, now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector.client = provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, secondFresh)
	if got := pickedProvisioningRequest(t, injector); got != "second" {
		t.Fatalf("loop 2 picked %q, want %q", got, "second")
	}
	updated, err := injector.client.ProvisioningRequestNoCache("ns", "second")
	if err != nil {
		t.Fatalf("ProvisioningRequestNoCache returned error: %v", err)
	}
	if !apimeta.IsStatusConditionTrue(updated.Status.Conditions, v1.Accepted) {
		t.Errorf("second was not marked Accepted as a fresh pick, conditions: %v", updated.Status.Conditions)
	}
}

func TestMarkAsFailedCleansUpCaches(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	first := testProvisioningRequestCreatedAt("first", now.Add(-1*time.Hour), v1.ProvisioningClassBestEffortAtomicScaleUp)
	injector := NewFakePodsInjector(provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, first), clock.NewFakePassiveClock(now))
	injector.backoffDuration.Add(key(first), 2*time.Minute)
	injector.releasedPicks.Add(key(first), now)
	injector.unevaluatedPick = newPick(first)

	injector.MarkAsFailed(t.Context(), first, "Reason", "Message")

	if _, found := injector.backoffDuration.Get(key(first)); found {
		t.Errorf("MarkAsFailed left entry in backoffDuration")
	}
	if _, found := injector.releasedPicks.Get(key(first)); found {
		t.Errorf("MarkAsFailed left entry in releasedPicks")
	}
	if injector.unevaluatedPick != nil {
		t.Errorf("MarkAsFailed did not clear matching unevaluatedPick")
	}
}

func TestGetCheckCapacityBatchPicksLongestWaiting(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	threeHoursAgo := now.Add(-3 * time.Hour)
	twoHoursAgo := now.Add(-2 * time.Hour)
	hourAgo := now.Add(-1 * time.Hour)
	notProvisionedHalfHourAgo := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionFalse, LastTransitionTime: metav1.NewTime(now.Add(-30 * time.Minute))}
	provisioned := metav1.Condition{Type: v1.Provisioned, Status: metav1.ConditionTrue, LastTransitionTime: metav1.NewTime(now)}

	oldest := testProvisioningRequestCreatedAt("oldest", twoHoursAgo, v1.ProvisioningClassCheckCapacity)
	middle := testProvisioningRequestCreatedAt("middle", hourAgo, v1.ProvisioningClassCheckCapacity)
	retriedNewestWait := testProvisioningRequestCreatedAt("retried", threeHoursAgo, v1.ProvisioningClassCheckCapacity, notProvisionedHalfHourAgo)
	terminalNewer := testProvisioningRequestCreatedAt("terminal", now, v1.ProvisioningClassCheckCapacity, provisioned)
	otherClass := testProvisioningRequestCreatedAt("other-class", threeHoursAgo, v1.ProvisioningClassBestEffortAtomicScaleUp)

	injector := NewFakePodsInjector(
		provreqclient.NewFakeProvisioningRequestClient(t.Context(), t, retriedNewestWait, middle, terminalNewer, otherClass, oldest),
		clock.NewFakePassiveClock(now),
	)
	injector.backoffDuration.Add(key(terminalNewer), 2*time.Minute)
	injector.releasedPicks.Add(key(terminalNewer), now)
	injector.backoffDuration.Add(key(retriedNewestWait), 2*time.Minute)

	batch, err := injector.GetCheckCapacityBatch(t.Context(), 2)
	if err != nil {
		t.Fatalf("GetCheckCapacityBatch returned error: %v", err)
	}
	if len(batch) != 2 {
		t.Fatalf("GetCheckCapacityBatch returned %d PRs, want 2", len(batch))
	}
	if batch[0].PrWrapper.Name != "oldest" || batch[1].PrWrapper.Name != "middle" {
		t.Errorf("GetCheckCapacityBatch returned [%q, %q], want [%q, %q]", batch[0].PrWrapper.Name, batch[1].PrWrapper.Name, "oldest", "middle")
	}
	if _, found := injector.backoffDuration.Get(key(terminalNewer)); found {
		t.Errorf("terminal PR still in backoffDuration after GetCheckCapacityBatch")
	}
	if _, found := injector.releasedPicks.Get(key(terminalNewer)); found {
		t.Errorf("terminal PR still in releasedPicks after GetCheckCapacityBatch")
	}
	if val, found := injector.backoffDuration.Get(key(retriedNewestWait)); !found || val != 2*time.Minute {
		t.Errorf("unpicked retried PR backoffDuration = %v (found=%v), want unchanged 2m", val, found)
	}
}

func newStaleCacheClient(t *testing.T, cachedPRs, livePRs []*provreqwrapper.ProvisioningRequest, getErr error) *provreqclient.ProvisioningRequestClient {
	t.Helper()
	provReqClient := provreqfake.NewSimpleClientset()
	if getErr != nil {
		provReqClient.PrependReactor("get", "provisioningrequests", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, getErr
		})
	}
	for _, pr := range livePRs {
		if _, err := provReqClient.AutoscalingV1().ProvisioningRequests(pr.Namespace).Create(t.Context(), pr.ProvisioningRequest, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to add live ProvisioningRequest %s/%s: %v", pr.Namespace, pr.Name, err)
		}
	}

	prIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	podTemplIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, pr := range cachedPRs {
		if err := prIndexer.Add(pr.ProvisioningRequest); err != nil {
			t.Fatalf("failed to add cached ProvisioningRequest %s/%s: %v", pr.Namespace, pr.Name, err)
		}
		for _, pt := range pr.PodTemplates {
			if err := podTemplIndexer.Add(pt); err != nil {
				t.Fatalf("failed to add PodTemplate %s/%s: %v", pt.Namespace, pt.Name, err)
			}
		}
	}
	for _, pr := range livePRs {
		for _, pt := range pr.PodTemplates {
			if err := podTemplIndexer.Add(pt); err != nil {
				t.Fatalf("failed to add live PodTemplate %s/%s: %v", pt.Namespace, pt.Name, err)
			}
		}
	}

	return provreqclient.NewProvisioningRequestClient(
		provReqClient,
		listers.NewProvisioningRequestLister(prIndexer),
		v1lister.NewPodTemplateLister(podTemplIndexer),
	)
}

func pickedProvisioningRequest(t *testing.T, injector *ProvisioningRequestPodsInjector) string {
	t.Helper()
	pods, err := injector.GetPodsFromNextRequest(t.Context())
	if err != nil {
		t.Fatalf("GetPodsFromNextRequest returned error: %v", err)
	}
	if len(pods) == 0 {
		return ""
	}
	return pods[0].Annotations[v1.ProvisioningRequestPodAnnotationKey]
}

func testProvisioningRequestCreatedAt(name string, created time.Time, class string, conditions ...metav1.Condition) *provreqwrapper.ProvisioningRequest {
	pr := provreqwrapper.BuildTestProvisioningRequest("ns", name, "10", "100", "", 1, false, created, class)
	pr.UID = types.UID(name)
	pr.Status.Conditions = conditions
	return pr
}
