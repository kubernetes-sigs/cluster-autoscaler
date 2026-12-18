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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/conditions"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/scheduling"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestRefresh(t *testing.T) {
	now := time.Now()
	dayAgo := now.Add(-1 * 24 * time.Hour)
	weekAgo := now.Add(-1 * defaultExpirationTime).Add(-1 * 5 * time.Minute)

	testCases := []struct {
		name           string
		creationTime   time.Time
		conditions     []metav1.Condition
		wantConditions []metav1.Condition
	}{
		{
			name:         "New ProvisioningRequest, empty conditions",
			creationTime: now,
		},
		{
			name:         "ProvisioningRequest with empty conditions, expired",
			creationTime: weekAgo,
			wantConditions: []metav1.Condition{
				{
					Type:               v1.Failed,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
			},
		},
		{
			name:         "ProvisioningRequest wasn't provisioned, expired",
			creationTime: weekAgo,
			conditions: []metav1.Condition{
				{
					Type:               v1.Provisioned,
					Status:             metav1.ConditionFalse,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
			},
			wantConditions: []metav1.Condition{
				{
					Type:               v1.Provisioned,
					Status:             metav1.ConditionFalse,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
				{
					Type:               v1.Failed,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
			},
		},
		{
			name:         "BookingCapacity time is expired ",
			creationTime: dayAgo,
			conditions: []metav1.Condition{
				{
					Type:               v1.Provisioned,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
			},
			wantConditions: []metav1.Condition{
				{
					Type:               v1.Provisioned,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
				{
					Type:               v1.BookingExpired,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now),
					Reason:             conditions.CapacityReservationTimeExpiredReason,
					Message:            conditions.CapacityReservationTimeExpiredMsg,
				},
			},
		},
		{
			name:         "Failed ProvisioningRequest",
			creationTime: dayAgo,
			conditions: []metav1.Condition{
				{
					Type:               v1.Failed,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             "Failed",
					Message:            "Failed",
				},
			},
			wantConditions: []metav1.Condition{
				{
					Type:               v1.Failed,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(dayAgo),
					Reason:             "Failed",
					Message:            "Failed",
				},
			},
		},
	}
	for _, test := range testCases {
		pr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "name-1")
		pr.Status.Conditions = test.conditions
		pr.CreationTimestamp = metav1.NewTime(test.creationTime)
		pr.Spec.ProvisioningClassName = v1.ProvisioningClassCheckCapacity

		additionalPr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "additional")
		additionalPr.CreationTimestamp = metav1.NewTime(weekAgo)
		additionalPr.Spec.ProvisioningClassName = v1.ProvisioningClassCheckCapacity

		processor := provReqProcessor{func() time.Time { return now }, 1, provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, pr, additionalPr), nil, ""}
		processor.refresh(context.Background(), []*provreqwrapper.ProvisioningRequest{pr, additionalPr})

		assert.ElementsMatch(t, test.wantConditions, pr.Status.Conditions)
		if len(test.conditions) == len(test.wantConditions) {
			assert.ElementsMatch(t, []metav1.Condition{
				{
					Type:               v1.Failed,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(now),
					Reason:             conditions.ExpiredReason,
					Message:            conditions.ExpiredMsg,
				},
			}, additionalPr.Status.Conditions)
		} else {
			assert.ElementsMatch(t, []metav1.Condition{}, additionalPr.Status.Conditions)
		}
	}
}

func TestDeleteOldProvReqs(t *testing.T) {
	now := time.Now()
	tenDaysAgo := now.Add(-1 * 10 * 24 * time.Hour)
	pr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "name-1")
	additionalPr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "additional")

	oldFailedPr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "failed")
	oldExpiredPr := provreqclient.ProvisioningRequestWrapperForTesting("namespace", "expired")
	oldFailedPr.CreationTimestamp = metav1.NewTime(tenDaysAgo)
	oldExpiredPr.CreationTimestamp = metav1.NewTime(tenDaysAgo)
	oldFailedPr.Status.Conditions = []metav1.Condition{
		{
			Type:               v1.Failed,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(tenDaysAgo),
			Reason:             "Failed",
			Message:            "Failed",
		},
	}
	oldFailedPr.Spec.ProvisioningClassName = v1.ProvisioningClassCheckCapacity
	oldExpiredPr.Status.Conditions = []metav1.Condition{
		{
			Type:               v1.Provisioned,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(tenDaysAgo),
			Reason:             "Provisioned",
			Message:            "",
		},
		{
			Type:               v1.BookingExpired,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(tenDaysAgo),
			Reason:             "Capacity is expired",
			Message:            "",
		},
	}
	oldExpiredPr.Spec.ProvisioningClassName = v1.ProvisioningClassCheckCapacity

	client := provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, pr, additionalPr, oldFailedPr, oldExpiredPr)

	processor := provReqProcessor{func() time.Time { return now }, 1, client, nil, ""}
	processor.refresh(context.Background(), []*provreqwrapper.ProvisioningRequest{pr, additionalPr, oldFailedPr, oldExpiredPr})

	_, err := client.ProvisioningRequestNoCache(oldFailedPr.Namespace, oldFailedPr.Name)
	assert.Error(t, err)
	_, err = client.ProvisioningRequestNoCache(oldExpiredPr.Namespace, oldExpiredPr.Name)
	assert.Error(t, err)
	_, err = client.ProvisioningRequestNoCache(pr.Namespace, pr.Name)
	assert.NoError(t, err)
	_, err = client.ProvisioningRequestNoCache(additionalPr.Namespace, additionalPr.Name)
	assert.NoError(t, err)
}

type fakeInjector struct {
	pods []*apiv1.Pod
}

func (f *fakeInjector) TrySchedulePods(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, breakOnFailure bool, opts clustersnapshot.SchedulingOptions) (scheduling.Result, error) {
	f.pods = pods
	return scheduling.Result{}, nil
}

func TestBookCapacity(t *testing.T) {
	testCases := []struct {
		name             string
		conditions       []string
		provReq          *provreqwrapper.ProvisioningRequest
		capacityIsBooked bool
	}{
		{
			name:             "ProvReq is new, check-capacity class",
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), v1.ProvisioningClassCheckCapacity),
			capacityIsBooked: false,
		},
		{
			name:             "ProvReq is Failed, best-effort-atomic class",
			conditions:       []string{v1.Failed},
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), v1.ProvisioningClassBestEffortAtomicScaleUp),
			capacityIsBooked: false,
		},
		{
			name:             "ProvReq is Provisioned, unknown class",
			conditions:       []string{v1.Provisioned},
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), "unknown"),
			capacityIsBooked: false,
		},
		{
			name:             "ProvReq is Provisioned, capacity should be booked, check-capacity class",
			conditions:       []string{v1.Provisioned},
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), v1.ProvisioningClassCheckCapacity),
			capacityIsBooked: true,
		},
		{
			name:             "ProvReq is Provisioned, capacity should be booked, best-effort-atomic class",
			conditions:       []string{v1.Provisioned},
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), v1.ProvisioningClassBestEffortAtomicScaleUp),
			capacityIsBooked: true,
		},
		{
			name:             "ProvReq has BookingExpired, capacity should not be booked, best-effort-atomic class",
			conditions:       []string{v1.Provisioned, v1.BookingExpired},
			provReq:          provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", 10, false, time.Now(), v1.ProvisioningClassBestEffortAtomicScaleUp),
			capacityIsBooked: false,
		},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			test := test
			injector := &fakeInjector{pods: []*apiv1.Pod{}}
			for _, condition := range test.conditions {
				conditions.AddOrUpdateCondition(context.Background(), test.provReq, condition, metav1.ConditionTrue, "", "", metav1.Now())
			}

			processor := &provReqProcessor{
				now:        func() time.Time { return time.Now() },
				client:     provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, test.provReq),
				maxUpdated: 20,
				injector:   injector,
			}
			autoscalingCtx, _ := NewScaleTestAutoscalingContext(config.DefaultAutoscalingOptions(), nil, nil, nil, nil, nil, nil)
			assert.NoError(t, processor.bookCapacity(context.Background(), &autoscalingCtx))
			if (test.capacityIsBooked && len(injector.pods) == 0) || (!test.capacityIsBooked && len(injector.pods) > 0) {
				t.Fail()
			}
		})
	}
}

func TestBookCapacityConsumed(t *testing.T) {
	const podCount = 2
	testCases := []struct {
		name          string
		scheduledPods int
		booked        bool
	}{
		{name: "none scheduled", scheduledPods: 0, booked: true},
		{name: "partially scheduled", scheduledPods: 1, booked: true},
		{name: "fully scheduled", scheduledPods: 2, booked: false},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			provReq := provreqwrapper.BuildTestProvisioningRequest("ns", "pr", "2", "100m", "", podCount, false, time.Now(), v1.ProvisioningClassBestEffortAtomicScaleUp)
			conditions.AddOrUpdateCondition(context.Background(), provReq, v1.Provisioned, metav1.ConditionTrue, "", "", metav1.Now())

			node := BuildTestNode("node", 10000, 10000)
			scheduledPods := make([]*apiv1.Pod, test.scheduledPods)
			for i := range scheduledPods {
				pod := BuildTestPod(fmt.Sprintf("pod-%d", i), 1000, 0, func(p *apiv1.Pod) { p.Namespace = "ns"; p.Spec.NodeName = "node" })
				pod.Annotations[v1.ProvisioningRequestPodAnnotationKey] = "pr"
				scheduledPods[i] = pod
			}

			injector := &fakeInjector{pods: []*apiv1.Pod{}}
			client := provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, provReq)
			processor := &provReqProcessor{now: time.Now, client: client, maxUpdated: 20, injector: injector}
			autoscalingCtx, _ := NewScaleTestAutoscalingContext(config.DefaultAutoscalingOptions(), nil, nil, nil, nil, nil, nil)
			if err := autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), []*apiv1.Node{node}, scheduledPods, nil, nil); err != nil {
				t.Fatalf("failed to set cluster state: %v", err)
			}

			assert.NoError(t, processor.bookCapacity(context.Background(), &autoscalingCtx))

			if booked := len(injector.pods) > 0; booked != test.booked {
				t.Errorf("booked: got %v, want %v", booked, test.booked)
			}
			updated, err := client.ProvisioningRequest(context.Background(), "ns", "pr")
			if err != nil {
				t.Fatalf("failed to get ProvisioningRequest: %v", err)
			}
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, v1.BookingExpired)
			consumed := cond != nil && cond.Reason == conditions.CapacityBookingConsumedReason
			if consumed != !test.booked {
				t.Errorf("consumed: got %v, want %v", consumed, !test.booked)
			}
		})
	}
}

func TestBookCapacityPartialPodSets(t *testing.T) {
	makeTemplate := func(name string) *apiv1.PodTemplate {
		return &apiv1.PodTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
			Template:   apiv1.PodTemplateSpec{Spec: apiv1.PodSpec{Containers: []apiv1.Container{{Name: "c", Image: "img"}}}},
		}
	}
	makeProvReq := func(name string) *provreqwrapper.ProvisioningRequest {
		return provreqwrapper.NewProvisioningRequest(
			&v1.ProvisioningRequest{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
				Spec: v1.ProvisioningRequestSpec{
					ProvisioningClassName: v1.ProvisioningClassCheckCapacity,
					PodSets: []v1.PodSet{
						{PodTemplateRef: v1.Reference{Name: "template-0"}, Count: 3},
						{PodTemplateRef: v1.Reference{Name: "template-1"}, Count: 2},
						{PodTemplateRef: v1.Reference{Name: "template-0"}, Count: 4}, // duplicate template name
					},
				},
				Status: v1.ProvisioningRequestStatus{Conditions: []metav1.Condition{}},
			},
			[]*apiv1.PodTemplate{makeTemplate("template-0"), makeTemplate("template-1")},
		)
	}

	testCases := []struct {
		name               string
		schedulablePodSets string // JSON, empty means no detail set
		scheduledPods      int
		omitTemplates      bool
		wantPodCount       int
		wantConsumed       bool
	}{
		{
			name:         "no schedulablePodSets detail books all pods",
			wantPodCount: 9,
		},
		{
			name:               "first podset only (duplicate template at index 2 excluded): books 3 pods",
			schedulablePodSets: `[0]`,
			wantPodCount:       3,
		},
		{
			name:               "second podset only: books 2 pods",
			schedulablePodSets: `[1]`,
			wantPodCount:       2,
		},
		{
			name:               "first and third podsets: books 7 pods",
			schedulablePodSets: `[0,2]`,
			wantPodCount:       7,
		},
		{
			name:               "empty schedulablePodSets books nothing and does not mark consumed",
			schedulablePodSets: `[]`,
			wantPodCount:       0,
			wantConsumed:       false,
		},
		{
			name:               "malformed schedulablePodSets falls back to all pods",
			schedulablePodSets: `not-json`,
			wantPodCount:       9,
		},
		{
			name:               "null schedulablePodSets falls back to all pods",
			schedulablePodSets: `null`,
			wantPodCount:       9,
		},
		{
			name:               "partial booking consumed when all booked pods (3) are scheduled",
			schedulablePodSets: `[0]`,
			scheduledPods:      3,
			wantPodCount:       0,
			wantConsumed:       true,
		},
		{
			name:               "partial booking consumed even if pod templates were deleted",
			schedulablePodSets: `[0]`,
			scheduledPods:      3,
			omitTemplates:      true,
			wantPodCount:       0,
			wantConsumed:       true,
		},
		{
			name:               "partial booking not yet consumed when fewer than booked pods are scheduled",
			schedulablePodSets: `[0]`,
			scheduledPods:      2,
			wantPodCount:       3,
			wantConsumed:       false,
		},
	}
	for _, test := range testCases {
		t.Run(test.name, func(t *testing.T) {
			pr := makeProvReq("pr")
			if test.omitTemplates {
				pr.PodTemplates = nil
			}
			conditions.AddOrUpdateCondition(context.Background(), pr, v1.Provisioned, metav1.ConditionTrue, "", "", metav1.Now())
			if test.schedulablePodSets != "" {
				pr.SetProvisioningClassDetail(conditions.SchedulablePodSetsDetailKey, v1.Detail(test.schedulablePodSets))
			}

			node := BuildTestNode("node", 10000, 10000)
			scheduled := make([]*apiv1.Pod, test.scheduledPods)
			for i := range scheduled {
				pod := BuildTestPod(fmt.Sprintf("pod-%d", i), 100, 0, func(p *apiv1.Pod) { p.Namespace = "ns"; p.Spec.NodeName = "node" })
				pod.Annotations[v1.ProvisioningRequestPodAnnotationKey] = "pr"
				scheduled[i] = pod
			}

			injector := &fakeInjector{pods: []*apiv1.Pod{}}
			client := provreqclient.NewFakeProvisioningRequestClient(context.Background(), t, pr)
			processor := &provReqProcessor{
				now:        time.Now,
				client:     client,
				maxUpdated: 20,
				injector:   injector,
			}
			autoscalingCtx, _ := NewScaleTestAutoscalingContext(config.AutoscalingOptions{}, nil, nil, nil, nil, nil, nil)
			if err := autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), []*apiv1.Node{node}, scheduled, nil, nil); err != nil {
				t.Fatalf("failed to set cluster state: %v", err)
			}

			assert.NoError(t, processor.bookCapacity(context.Background(), &autoscalingCtx))
			assert.Equal(t, test.wantPodCount, len(injector.pods))

			updated, err := client.ProvisioningRequest(context.Background(), "ns", "pr")
			assert.NoError(t, err)
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, v1.BookingExpired)
			consumed := cond != nil && cond.Reason == conditions.CapacityBookingConsumedReason
			assert.Equal(t, test.wantConsumed, consumed)
			assert.False(t, apimeta.IsStatusConditionTrue(updated.Status.Conditions, v1.Failed))
		})
	}
}
