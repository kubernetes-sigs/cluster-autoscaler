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

package checkcapacity

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiv1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/conditions"
	provreq_pods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/scheduling"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestCombinedStatusSet(t *testing.T) {
	// TestCombinedStatusSet tests the CombinedStatusSet function.
	testCases := []struct {
		name          string
		statuses      []*status.ScaleUpStatus
		exportedResut status.ScaleUpResult
		exportedError errors.AutoscalerError
		returnedError errors.AutoscalerError
	}{
		{
			name:          "empty",
			statuses:      []*status.ScaleUpStatus{},
			exportedResut: status.ScaleUpNotTried,
		},
		{
			name:          "all successful",
			statuses:      generateStatuses(2, status.ScaleUpSuccessful),
			exportedResut: status.ScaleUpSuccessful,
		},
		{
			name:          "all errors",
			statuses:      generateStatuses(2, status.ScaleUpError),
			exportedResut: status.ScaleUpError,
			exportedError: errors.NewAutoscalerError(errors.InternalError, "error 0 ...and other concurrent errors: [\"error 1\"]"),
			returnedError: errors.NewAutoscalerError(errors.InternalError, "error 0 ...and other concurrent errors: [\"error 1\"]"),
		},
		{
			name:          "all no options available",
			statuses:      generateStatuses(2, status.ScaleUpNoOptionsAvailable),
			exportedResut: status.ScaleUpNoOptionsAvailable,
		},
		{
			name:          "error and successful",
			statuses:      append(generateStatuses(1, status.ScaleUpError), generateStatuses(1, status.ScaleUpSuccessful)...),
			exportedResut: status.ScaleUpSuccessful,
			exportedError: errors.NewAutoscalerError(errors.InternalError, "error 0"),
		},
		{
			name:          "error and no options available",
			statuses:      append(generateStatuses(1, status.ScaleUpError), generateStatuses(1, status.ScaleUpNoOptionsAvailable)...),
			exportedResut: status.ScaleUpError,
			exportedError: errors.NewAutoscalerError(errors.InternalError, "error 0"),
			returnedError: errors.NewAutoscalerError(errors.InternalError, "error 0"),
		},
		{
			name:          "successful and no options available",
			statuses:      append(generateStatuses(1, status.ScaleUpSuccessful), generateStatuses(1, status.ScaleUpNoOptionsAvailable)...),
			exportedResut: status.ScaleUpSuccessful,
		},
		{
			name:          "error, successful and no options available",
			statuses:      append(generateStatuses(1, status.ScaleUpNoOptionsAvailable), append(generateStatuses(1, status.ScaleUpError), generateStatuses(1, status.ScaleUpSuccessful)...)...),
			exportedResut: status.ScaleUpSuccessful,
			exportedError: errors.NewAutoscalerError(errors.InternalError, "error 0"),
		},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			combinedStatus := NewCombinedStatusSet()

			for _, s := range tc.statuses {
				combinedStatus.Add(s)
			}

			export, retErr := combinedStatus.Export()

			assert.Equal(t, export.Result, tc.exportedResut)

			if tc.exportedError == nil {
				assert.Nil(t, export.ScaleUpError)
			} else {
				assert.Equal(t, tc.exportedError.Error(), (*export.ScaleUpError).Error())
			}

			if tc.returnedError == nil {
				assert.Nil(t, retErr)
			} else {
				assert.Equal(t, tc.returnedError.Error(), retErr.Error())
			}
		})
	}
}

func generateStatuses(n int, result status.ScaleUpResult) []*status.ScaleUpStatus {
	// generateStatuses generates n statuses with the given result.
	statuses := make([]*status.ScaleUpStatus, n)
	for i := 0; i < n; i++ {
		var scaleUpErr *errors.AutoscalerError

		if result == status.ScaleUpError {
			newErr := errors.NewAutoscalerError(errors.InternalError, fmt.Sprintf("error %d", i))
			scaleUpErr = &newErr
		}

		statuses[i] = &status.ScaleUpStatus{Result: result, ScaleUpError: scaleUpErr}
	}
	return statuses
}

type testPodSetSpec struct {
	templateName string
	cpu          string
	count        int32
}

func makeMultiPodSetProvReq(name string, params map[string]v1.Parameter, podSets []testPodSetSpec) *provreqwrapper.ProvisioningRequest {
	v1PodSets := make([]v1.PodSet, 0, len(podSets))
	templates := make([]*apiv1.PodTemplate, 0, len(podSets))
	for _, ps := range podSets {
		v1PodSets = append(v1PodSets, v1.PodSet{
			PodTemplateRef: v1.Reference{Name: ps.templateName},
			Count:          ps.count,
		})
		templates = append(templates, &apiv1.PodTemplate{
			ObjectMeta: metav1.ObjectMeta{Name: ps.templateName, Namespace: "default"},
			Template: apiv1.PodTemplateSpec{
				Spec: apiv1.PodSpec{
					Containers: []apiv1.Container{
						{
							Name:  "c",
							Image: "img",
							Resources: apiv1.ResourceRequirements{
								Requests: apiv1.ResourceList{
									apiv1.ResourceCPU: resource.MustParse(ps.cpu),
								},
							},
						},
					},
				},
			},
		})
	}
	return provreqwrapper.NewProvisioningRequest(
		&v1.ProvisioningRequest{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.ProvisioningRequestSpec{
				ProvisioningClassName: v1.ProvisioningClassCheckCapacity,
				Parameters:            params,
				PodSets:               v1PodSets,
			},
		},
		templates,
	)
}

func setupCheckCapacityTest(t *testing.T, nodeCPU int64) *checkCapacityProvClass {
	t.Helper()
	autoscalingCtx, err := NewScaleTestAutoscalingContext(config.AutoscalingOptions{}, nil, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	node := BuildTestNode("node-0", nodeCPU, 10000)
	SetNodeReadyState(node, true, time.Now().Add(-2*time.Minute))
	require.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), []*apiv1.Node{node}, nil, nil, nil))
	return &checkCapacityProvClass{
		autoscalingCtx:      &autoscalingCtx,
		schedulingSimulator: scheduling.NewHintingSimulator(),
	}
}

func TestCheckCapacityPartialCapacity(t *testing.T) {
	testCases := []struct {
		name               string
		nodeCPU            int64 // millicores
		params             map[string]v1.Parameter
		podSets            []testPodSetSpec
		wantScaleUpResult  status.ScaleUpResult
		wantCondType       string
		wantCondStatus     metav1.ConditionStatus
		wantCondReason     string
		wantPodSetsDetail  string // empty means key should NOT exist
		wantPodCounts      string // empty means key should NOT exist
		wantBookedPodCount int    // pods remaining in ClusterSnapshot after checkCapacity
	}{
		{
			name:    "non-partial: all fit does not set partial details",
			nodeCPU: 5000,
			params:  nil,
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsFoundReason,
			wantPodSetsDetail:  "",
			wantPodCounts:      "",
			wantBookedPodCount: 5,
		},
		{
			name:    "non-partial: partial fit treated as capacity not found",
			nodeCPU: 3000,
			params:  nil,
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionFalse,
			wantCondReason:     conditions.CapacityIsNotFoundReason,
			wantPodSetsDetail:  "",
			wantPodCounts:      "",
			wantBookedPodCount: 0,
		},
		{
			name:    "invalid partialCapacityCheck value falls back to non-partial",
			nodeCPU: 3000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: "invalid"},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionFalse,
			wantCondReason:     conditions.CapacityIsNotFoundReason,
			wantPodSetsDetail:  "",
			wantPodCounts:      "",
			wantBookedPodCount: 0,
		},
		{
			name:    "bookPartial: all podsets fit",
			nodeCPU: 5000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsFoundReason,
			wantPodSetsDetail:  `[0,1]`,
			wantPodCounts:      `[1,4]`,
			wantBookedPodCount: 5,
		},
		{
			name:    "bookPartial: first podset fits, second partially fits -> books only first",
			nodeCPU: 3000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[0]`,
			wantPodCounts:      `[1,2]`,
			wantBookedPodCount: 1,
		},
		{
			name:    "bookPartial: first does not fit, second fits -> books second",
			nodeCPU: 3000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "big", cpu: "1000m", count: 4},
				{templateName: "small", cpu: "1000m", count: 2},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[1]`,
			wantPodCounts:      `[3,2]`,
			wantBookedPodCount: 2,
		},
		{
			name:    "bookPartial: duplicate PodTemplateRef.Name handled by index without collision",
			nodeCPU: 3000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "shared", cpu: "1000m", count: 2},
				{templateName: "shared", cpu: "1000m", count: 2},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[0]`,
			wantPodCounts:      `[2,1]`,
			wantBookedPodCount: 2,
		},
		{
			name:    "bookPartial: no podset fits completely, preserves partial pod counts",
			nodeCPU: 2000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "a", cpu: "1000m", count: 3},
				{templateName: "b", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionFalse,
			wantCondReason:     conditions.CapacityIsNotFoundReason,
			wantPodSetsDetail:  `[]`,
			wantPodCounts:      `[2,2]`,
			wantBookedPodCount: 0,
		},
		{
			name:    "reportPartial: all podsets fit -> books full capacity",
			nodeCPU: 5000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckReportPartial},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsFoundReason,
			wantPodSetsDetail:  `[0,1]`,
			wantPodCounts:      `[1,4]`,
			wantBookedPodCount: 5,
		},
		{
			name:    "reportPartial: partial fit -> Provisioned=False, does NOT book capacity",
			nodeCPU: 3000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckReportPartial},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionFalse,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[0]`,
			wantPodCounts:      `[1,2]`,
			wantBookedPodCount: 0,
		},
		{
			name:    "reportPartial + noRetry=true: partial fit -> Failed=True, does NOT book capacity",
			nodeCPU: 3000,
			params: map[string]v1.Parameter{
				PartialCapacityCheckKey: PartialCapacityCheckReportPartial,
				NoRetryParameterKey:     "true",
			},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Failed,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[0]`,
			wantPodCounts:      `[1,2]`,
			wantBookedPodCount: 0,
		},
		{
			name:    "bookPartial + noRetry=true: partial fit still provisions and books partial capacity",
			nodeCPU: 3000,
			params: map[string]v1.Parameter{
				PartialCapacityCheckKey: PartialCapacityCheckBookPartial,
				NoRetryParameterKey:     "true",
			},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 4},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.PartialCapacityIsFoundReason,
			wantPodSetsDetail:  `[0]`,
			wantPodCounts:      `[1,2]`,
			wantBookedPodCount: 1,
		},
		{
			name:    "bookPartial + noRetry=true: no podset fits -> Failed=True with CapacityIsNotFound",
			nodeCPU: 2000,
			params: map[string]v1.Parameter{
				PartialCapacityCheckKey: PartialCapacityCheckBookPartial,
				NoRetryParameterKey:     "true",
			},
			podSets: []testPodSetSpec{
				{templateName: "worker", cpu: "1000m", count: 5},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Failed,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsNotFoundReason,
			wantPodSetsDetail:  `[]`,
			wantPodCounts:      `[2]`,
			wantBookedPodCount: 0,
		},
		{
			name:    "reportPartial + noRetry=true: no podset fits -> Failed=True with CapacityIsNotFound and partial counts",
			nodeCPU: 2000,
			params: map[string]v1.Parameter{
				PartialCapacityCheckKey: PartialCapacityCheckReportPartial,
				NoRetryParameterKey:     "true",
			},
			podSets: []testPodSetSpec{
				{templateName: "worker", cpu: "1000m", count: 5},
			},
			wantScaleUpResult:  status.ScaleUpNoOptionsAvailable,
			wantCondType:       v1.Failed,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsNotFoundReason,
			wantPodSetsDetail:  `[]`,
			wantPodCounts:      `[2]`,
			wantBookedPodCount: 0,
		},
		{
			name:    "bookPartial: zero-count podset treated as trivially schedulable",
			nodeCPU: 2000,
			params:  map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial},
			podSets: []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 2},
				{templateName: "empty", cpu: "1000m", count: 0},
			},
			wantScaleUpResult:  status.ScaleUpSuccessful,
			wantCondType:       v1.Provisioned,
			wantCondStatus:     metav1.ConditionTrue,
			wantCondReason:     conditions.CapacityIsFoundReason,
			wantPodSetsDetail:  `[0,1]`,
			wantPodCounts:      `[2,0]`,
			wantBookedPodCount: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cc := setupCheckCapacityTest(t, tc.nodeCPU)
			pr := makeMultiPodSetProvReq("test-pr", tc.params, tc.podSets)
			pods, err := provreq_pods.PodsForProvisioningRequest(pr)
			require.NoError(t, err)

			combinedStatus := NewCombinedStatusSet()
			err = cc.checkCapacity(context.Background(), pods, pr, &combinedStatus)
			require.NoError(t, err)

			assert.Equal(t, tc.wantScaleUpResult, combinedStatus.Result)

			cond := apimeta.FindStatusCondition(pr.Status.Conditions, tc.wantCondType)
			require.NotNil(t, cond, "expected condition %s to be set", tc.wantCondType)
			assert.Equal(t, tc.wantCondStatus, cond.Status)
			assert.Equal(t, tc.wantCondReason, cond.Reason)

			if tc.wantPodSetsDetail == "" {
				_, exists := pr.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey]
				assert.False(t, exists, "expected schedulablePodSets detail to be absent")
			} else {
				assert.Equal(t, v1.Detail(tc.wantPodSetsDetail), pr.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey])
			}

			if tc.wantPodCounts == "" {
				_, exists := pr.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey]
				assert.False(t, exists, "expected schedulablePodCounts detail to be absent")
			} else {
				assert.Equal(t, v1.Detail(tc.wantPodCounts), pr.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey])
			}

			nodeInfo, err := cc.autoscalingCtx.ClusterSnapshot.GetNodeInfo("node-0")
			require.NoError(t, err)
			assert.Equal(t, tc.wantBookedPodCount, len(nodeInfo.Pods()))
		})
	}
}

func TestCheckCapacityBatchPartialCapacity(t *testing.T) {
	// Node has 4 CPU total.
	// PR1 (reportPartial): PodSet 0 needs 2 CPU, PodSet 1 needs 3 CPU -> only PodSet 0 fits,
	//   so PR1 does NOT book capacity (snapshot reverted).
	// PR2 (bookPartial): PodSet 0 needs 3 CPU, PodSet 1 needs 2 CPU -> PodSet 0 fits and IS booked (3 CPU used).
	// PR3 (bookPartial): PodSet 0 needs 2 CPU -> cannot fit in remaining 1 CPU.
	cc := setupCheckCapacityTest(t, 4000)

	pr1 := makeMultiPodSetProvReq("pr-1", map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckReportPartial}, []testPodSetSpec{
		{templateName: "a", cpu: "1000m", count: 2},
		{templateName: "b", cpu: "1000m", count: 3},
	})
	pr2 := makeMultiPodSetProvReq("pr-2", map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial}, []testPodSetSpec{
		{templateName: "a", cpu: "1000m", count: 3},
		{templateName: "b", cpu: "1000m", count: 2},
	})
	pr3 := makeMultiPodSetProvReq("pr-3", map[string]v1.Parameter{PartialCapacityCheckKey: PartialCapacityCheckBookPartial}, []testPodSetSpec{
		{templateName: "a", cpu: "1000m", count: 2},
	})

	pods1, err := provreq_pods.PodsForProvisioningRequest(pr1)
	require.NoError(t, err)
	pods2, err := provreq_pods.PodsForProvisioningRequest(pr2)
	require.NoError(t, err)
	pods3, err := provreq_pods.PodsForProvisioningRequest(pr3)
	require.NoError(t, err)

	reqs := []provreq.ProvisioningRequestWithPods{
		{PrWrapper: pr1, Pods: pods1},
		{PrWrapper: pr2, Pods: pods2},
		{PrWrapper: pr3, Pods: pods3},
	}

	combinedStatus := NewCombinedStatusSet()
	updated := cc.checkCapacityBatch(context.Background(), reqs, &combinedStatus, time.Now())
	require.Len(t, updated, 3)

	// PR1: reportPartial, did not book capacity.
	c1 := apimeta.FindStatusCondition(pr1.Status.Conditions, v1.Provisioned)
	require.NotNil(t, c1)
	assert.Equal(t, metav1.ConditionFalse, c1.Status)
	assert.Equal(t, conditions.PartialCapacityIsFoundReason, c1.Reason)
	assert.Equal(t, v1.Detail(`[0]`), pr1.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey])
	assert.Equal(t, v1.Detail(`[2,2]`), pr1.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey])

	// PR2: bookPartial, saw full 4 CPU because PR1 did not book, booked 3 CPU (PodSet 0).
	c2 := apimeta.FindStatusCondition(pr2.Status.Conditions, v1.Provisioned)
	require.NotNil(t, c2)
	assert.Equal(t, metav1.ConditionTrue, c2.Status)
	assert.Equal(t, conditions.PartialCapacityIsFoundReason, c2.Reason)
	assert.Equal(t, v1.Detail(`[0]`), pr2.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey])
	assert.Equal(t, v1.Detail(`[3,1]`), pr2.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey])

	// PR3: only 1 CPU left after PR2 booked 3 CPU, so PodSet 0 (2 CPU) does not fit.
	c3 := apimeta.FindStatusCondition(pr3.Status.Conditions, v1.Provisioned)
	require.NotNil(t, c3)
	assert.Equal(t, metav1.ConditionFalse, c3.Status)
	assert.Equal(t, conditions.CapacityIsNotFoundReason, c3.Reason)
	assert.Equal(t, v1.Detail(`[]`), pr3.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey])
	assert.Equal(t, v1.Detail(`[1]`), pr3.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey])
}

func TestGroupPodsByPodSetIgnoresOtherNamespace(t *testing.T) {
	pr := makeMultiPodSetProvReq("shared-pr", nil, []testPodSetSpec{
		{templateName: "a", cpu: "1000m", count: 1},
	})
	ownPods, err := provreq_pods.PodsForProvisioningRequest(pr)
	require.NoError(t, err)
	require.Len(t, ownPods, 1)

	otherNsPod := ownPods[0].DeepCopy()
	otherNsPod.Namespace = "other-ns"

	groups := groupPodsByPodSet([]*apiv1.Pod{ownPods[0], otherNsPod}, pr)
	require.Len(t, groups[0], 1)
	assert.Equal(t, "default", groups[0][0].Namespace)
}

func TestCheckCapacityPartialCapacityMismatchedPodCount(t *testing.T) {
	cc := setupCheckCapacityTest(t, 5000)
	pr := makeMultiPodSetProvReq("test-pr", map[string]v1.Parameter{
		PartialCapacityCheckKey: PartialCapacityCheckBookPartial,
	}, []testPodSetSpec{
		{templateName: "a", cpu: "1000m", count: 3},
		{templateName: "b", cpu: "1000m", count: 2},
	})
	allPods, err := provreq_pods.PodsForProvisioningRequest(pr)
	require.NoError(t, err)
	require.Len(t, allPods, 5)

	// Drop one pod from PodSet 0 so only 2 of 3 pods are present.
	truncatedPods := append([]*apiv1.Pod{allPods[0], allPods[1]}, allPods[3:]...)

	combinedStatus := NewCombinedStatusSet()
	err = cc.checkCapacity(context.Background(), truncatedPods, pr, &combinedStatus)
	require.NoError(t, err)

	assert.Equal(t, status.ScaleUpSuccessful, combinedStatus.Result)
	cond := apimeta.FindStatusCondition(pr.Status.Conditions, v1.Provisioned)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, conditions.PartialCapacityIsFoundReason, cond.Reason)
	assert.Equal(t, v1.Detail(`[1]`), pr.Status.ProvisioningClassDetails[conditions.SchedulablePodSetsDetailKey])
	assert.Equal(t, v1.Detail(`[0,2]`), pr.Status.ProvisioningClassDetails[conditions.SchedulablePodCountsDetailKey])

	nodeInfo, err := cc.autoscalingCtx.ClusterSnapshot.GetNodeInfo("node-0")
	require.NoError(t, err)
	assert.Equal(t, 2, len(nodeInfo.Pods()))
}

type failingCommitSnapshot struct {
	clustersnapshot.ClusterSnapshot
	forkDepth    int
	commitCalls  int
	failOnCommit int // 1-based commit call that returns an error
	commitErr    error
}

func (s *failingCommitSnapshot) Fork() {
	s.forkDepth++
	s.ClusterSnapshot.Fork()
}

func (s *failingCommitSnapshot) Revert() {
	s.forkDepth--
	s.ClusterSnapshot.Revert()
}

func (s *failingCommitSnapshot) Commit() error {
	s.commitCalls++
	if s.commitCalls == s.failOnCommit {
		return s.commitErr
	}
	s.forkDepth--
	return s.ClusterSnapshot.Commit()
}

func TestCheckCapacityPartialCapacityCommitError(t *testing.T) {
	testCases := []struct {
		name         string
		failOnCommit int
	}{
		{
			name:         "inner fork commit error reverts both forks without mutating details",
			failOnCommit: 1,
		},
		{
			name:         "outer fork commit error reverts outer fork without mutating details",
			failOnCommit: 2,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cc := setupCheckCapacityTest(t, 5000)
			wrapped := &failingCommitSnapshot{
				ClusterSnapshot: cc.autoscalingCtx.ClusterSnapshot,
				failOnCommit:    tc.failOnCommit,
				commitErr:       fmt.Errorf("injected commit error"),
			}
			cc.autoscalingCtx.ClusterSnapshot = wrapped

			pr := makeMultiPodSetProvReq("test-pr", map[string]v1.Parameter{
				PartialCapacityCheckKey: PartialCapacityCheckBookPartial,
			}, []testPodSetSpec{
				{templateName: "coord", cpu: "1000m", count: 1},
				{templateName: "worker", cpu: "1000m", count: 6},
			})
			pods, err := provreq_pods.PodsForProvisioningRequest(pr)
			require.NoError(t, err)

			combinedStatus := NewCombinedStatusSet()
			err = cc.checkCapacity(context.Background(), pods, pr, &combinedStatus)
			require.ErrorContains(t, err, "injected commit error")

			assert.Equal(t, 0, wrapped.forkDepth, "all snapshot forks should be reverted")
			assert.Empty(t, pr.Status.ProvisioningClassDetails, "details should not be written on commit failure")
			assert.Empty(t, pr.Status.Conditions, "conditions should not be written on commit failure")

			nodeInfo, err := cc.autoscalingCtx.ClusterSnapshot.GetNodeInfo("node-0")
			require.NoError(t, err)
			assert.Empty(t, nodeInfo.Pods(), "no pods should remain in snapshot after rollback")
		})
	}
}
