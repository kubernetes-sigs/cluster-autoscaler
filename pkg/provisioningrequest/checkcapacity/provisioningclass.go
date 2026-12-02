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
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/conditions"
	provreq_pods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/scheduling"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"

	ca_processors "sigs.k8s.io/cluster-autoscaler/pkg/processors"
)

const (
	// NoRetryParameterKey is a a key for ProvReq's Parameters that describes
	// if ProvisioningRequest should be retried in case CA cannot provision it.
	// Supported values are "true" and "false" - by default ProvisioningRequests are always retried.
	// Currently supported only for checkcapacity class.
	NoRetryParameterKey = "noRetry"

	// PartialCapacityCheckKey is a key for ProvReq's Parameters that enables
	// per-PodSet capacity evaluation. Supported values are "bookPartial" and "reportPartial".
	// By default this is not set, and checkCapacity evaluates all pods atomically.
	PartialCapacityCheckKey = "partialCapacityCheck"
	// PartialCapacityCheckBookPartial is a value for the partialCapacityCheck Parameter
	// that causes CA to set Provisioned=True (Reason=PartialCapacityIsFound) and book
	// capacity for the schedulable PodSets when capacity is found for some, but not all, PodSets.
	PartialCapacityCheckBookPartial = "bookPartial"
	// PartialCapacityCheckReportPartial is a value for the partialCapacityCheck Parameter
	// that causes CA to report partial capacity (via Reason=PartialCapacityIsFound and
	// ProvisioningClassDetails) without booking capacity when only some PodSets fit.
	// When all PodSets fit, CA still sets Provisioned=True and books full capacity.
	// When combined with noRetry="true" and only partial capacity is found, CA sets
	// Failed=True with Reason=PartialCapacityIsFound instead of retrying.
	PartialCapacityCheckReportPartial = "reportPartial"
)

type checkCapacityProvClass struct {
	autoscalingCtx                               *ca_context.AutoscalingContext
	client                                       *provreqclient.ProvisioningRequestClient
	schedulingSimulator                          *scheduling.HintingSimulator
	checkCapacityProvisioningRequestMaxBatchSize int
	checkCapacityProvisioningRequestBatchTimebox time.Duration
	provreqInjector                              *provreq.ProvisioningRequestPodsInjector
}

// New create check-capacity scale-up mode.
func New(
	client *provreqclient.ProvisioningRequestClient,
	provreqInjector *provreq.ProvisioningRequestPodsInjector,
) *checkCapacityProvClass {
	return &checkCapacityProvClass{client: client, provreqInjector: provreqInjector}
}

func (o *checkCapacityProvClass) Initialize(
	autoscalingCtx *ca_context.AutoscalingContext,
	processors *ca_processors.AutoscalingProcessors,
	clusterStateRegistry *clusterstate.ClusterStateRegistry,
	estimatorBuilder estimator.EstimatorBuilder,
	taintConfig taints.TaintConfig,
	schedulingSimulator *scheduling.HintingSimulator,
	quotasTrackerFactory *resourcequotas.TrackerFactory,
) {
	o.autoscalingCtx = autoscalingCtx
	o.schedulingSimulator = schedulingSimulator
	if autoscalingCtx.CheckCapacityBatchProcessing {
		o.checkCapacityProvisioningRequestBatchTimebox = autoscalingCtx.CheckCapacityProvisioningRequestBatchTimebox
		o.checkCapacityProvisioningRequestMaxBatchSize = autoscalingCtx.CheckCapacityProvisioningRequestMaxBatchSize
	} else {
		o.checkCapacityProvisioningRequestMaxBatchSize = 1
	}
}

// Provision return if there is capacity in the cluster for pods from ProvisioningRequest.
func (o *checkCapacityProvClass) Provision(
	ctx context.Context,
	unschedulablePods []*apiv1.Pod,
	nodes []*apiv1.Node,
	daemonSets []*appsv1.DaemonSet,
	nodeInfos map[string]*framework.NodeInfo,
) (*status.ScaleUpStatus, errors.AutoscalerError) {
	combinedStatus := NewCombinedStatusSet()
	startTime := time.Now()

	o.autoscalingCtx.ClusterSnapshot.Fork()
	defer o.autoscalingCtx.ClusterSnapshot.Revert()

	// Gather ProvisioningRequests.
	prs, err := o.getProvisioningRequestsAndPods(ctx, unschedulablePods)
	if err != nil {
		return status.UpdateScaleUpError(&status.ScaleUpStatus{}, errors.NewAutoscalerErrorf(errors.InternalError, "Error fetching provisioning requests and associated pods: %s", err.Error()))
	} else if len(prs) == 0 {
		return &status.ScaleUpStatus{Result: status.ScaleUpNotTried}, nil
	}

	if o.provreqInjector != nil {
		// for more frequent iterations.
		// See https://github.com/kubernetes/autoscaler/pull/7271
		o.provreqInjector.UpdateLastProcessTime()
	}

	// Add accepted condition to ProvisioningRequests.
	for _, pr := range prs {
		conditions.AddOrUpdateCondition(ctx, pr.PrWrapper, v1.Accepted, metav1.ConditionTrue, conditions.AcceptedReason, conditions.AcceptedMsg, metav1.Now())
	}

	// Check Capacity. Add Provisioned or Failed conditions.
	processedPrs := o.checkCapacityBatch(ctx, prs, &combinedStatus, startTime)

	// Use client to update ProvisioningRequests conditions.
	updateRequests(ctx, o.client, processedPrs, &combinedStatus)

	return combinedStatus.Export()
}

func (o *checkCapacityProvClass) getProvisioningRequestsAndPods(ctx context.Context, unschedulablePods []*apiv1.Pod) ([]provreq.ProvisioningRequestWithPods, error) {
	logger := klog.FromContext(ctx)
	if !o.isBatchEnabled() {
		logger.Info("Processing single provisioning request (non-batch)")
		prs := provreqclient.ProvisioningRequestsForPods(ctx, o.client, unschedulablePods)
		prs = provreqclient.FilterOutProvisioningClass(ctx, prs, v1.ProvisioningClassCheckCapacity, o.autoscalingCtx.CheckCapacityProcessorInstance)
		if len(prs) == 0 {
			return nil, nil
		}
		return []provreq.ProvisioningRequestWithPods{{PrWrapper: prs[0], Pods: unschedulablePods}}, nil
	}

	batch, err := o.provreqInjector.GetCheckCapacityBatch(ctx, o.checkCapacityProvisioningRequestMaxBatchSize)
	if err != nil {
		return nil, err
	}
	logger.Info("Processing provisioning requests as batch", "batchSize", len(batch))
	return batch, nil
}

func (o *checkCapacityProvClass) isBatchEnabled() bool {
	return o.provreqInjector != nil && o.checkCapacityProvisioningRequestMaxBatchSize > 1
}

func (o *checkCapacityProvClass) checkCapacityBatch(ctx context.Context, reqs []provreq.ProvisioningRequestWithPods, combinedStatus *combinedStatusSet, startTime time.Time) []*provreqwrapper.ProvisioningRequest {
	logger := klog.FromContext(ctx)
	updates := make([]*provreqwrapper.ProvisioningRequest, 0, len(reqs))
	for _, req := range reqs {
		if err := o.checkCapacity(ctx, req.Pods, req.PrWrapper, combinedStatus); err != nil {
			logger.Error(err, "Error checking capacity")
			continue
		}

		updates = append(updates, req.PrWrapper)

		// timebox checkCapacity when batch processing.
		if o.isBatchEnabled() && time.Since(startTime) > o.checkCapacityProvisioningRequestBatchTimebox {
			logger.Info("Batch timebox exceeded, logging number of processed check capacity provisioning requests in this iteration", "provReqCount", len(updates))
			break
		}
	}
	return updates
}

// checkCapacity checks if there is capacity, updates combinedStatus and Conditions. If capacity is found, it commits to the clusterSnapshot.
func (o *checkCapacityProvClass) checkCapacity(ctx context.Context, unschedulablePods []*apiv1.Pod, provReq *provreqwrapper.ProvisioningRequest, combinedStatus *combinedStatusSet) error {
	o.autoscalingCtx.ClusterSnapshot.Fork() // outer fork

	if partialCapacityMode, ok := getPartialCapacityCheckMode(ctx, provReq); ok {
		indices, counts, err := o.evaluatePartialCapacity(ctx, unschedulablePods, provReq)
		if err != nil {
			o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
			return err
		}
		details, detailErr := marshalSchedulableDetails(provReq.Name, indices, counts)
		if detailErr != nil {
			o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
			return detailErr
		}
		// resolvePartialCapacityResult commits or reverts the outer fork and applies details.
		return o.resolvePartialCapacityResult(ctx, provReq, combinedStatus, partialCapacityMode, indices, details)
	}

	// Non-partial path: schedule all pods atomically and break on first failure.
	// Case 1: Capacity fits.
	schedulingResult, err := o.schedulingSimulator.TrySchedulePods(context.Background(), o.autoscalingCtx.ClusterSnapshot, unschedulablePods, true, clustersnapshot.SchedulingOptions{})
	if err == nil && len(schedulingResult.Statuses) == len(unschedulablePods) {
		commitError := o.autoscalingCtx.ClusterSnapshot.Commit()
		if commitError != nil {
			o.autoscalingCtx.ClusterSnapshot.Revert()
			return commitError
		}
		combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpSuccessful})
		conditions.AddOrUpdateCondition(ctx, provReq, v1.Provisioned, metav1.ConditionTrue, conditions.CapacityIsFoundReason, conditions.CapacityIsFoundMsg, metav1.Now())
		return nil
	}
	// Case 2: Capacity doesn't fit.
	o.autoscalingCtx.ClusterSnapshot.Revert()
	combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpNoOptionsAvailable})
	setCapacityNotFoundCondition(ctx, provReq)
	return err
}

// evaluatePartialCapacity schedules pods per PodSet using inner snapshot forks.
// The caller must have already created an outer fork. This method only manages
// inner forks (one per PodSet); the caller is responsible for the outer fork.
func (o *checkCapacityProvClass) evaluatePartialCapacity(ctx context.Context, unschedulablePods []*apiv1.Pod, provReq *provreqwrapper.ProvisioningRequest) ([]int, []int, error) {
	logger := klog.FromContext(ctx)
	podsByPodSet := groupPodsByPodSet(unschedulablePods, provReq)
	schedulablePodSetIndices := make([]int, 0, len(provReq.Spec.PodSets))
	schedulablePodCounts := make([]int, len(provReq.Spec.PodSets))

	// PodSets are evaluated in spec order. Earlier PodSets that fit consume
	// capacity within the simulation, which may prevent later PodSets from
	// scheduling. In reportPartial mode the outer fork is reverted if not all
	// PodSets fit.
	for i, podSetSpec := range provReq.Spec.PodSets {
		pods := podsByPodSet[i]
		if len(pods) != int(podSetSpec.Count) {
			logger.Info("Unexpected pod count matched podset for ProvReq, treating as not schedulable", "podSetIndex", i, "matchedPods", len(pods), "expectedCount", podSetSpec.Count, "podTemplate", podSetSpec.PodTemplateRef.Name, "provReq", klog.KObj(provReq))
			schedulablePodCounts[i] = 0
			continue
		}
		if len(pods) == 0 {
			schedulablePodSetIndices = append(schedulablePodSetIndices, i)
			schedulablePodCounts[i] = 0
			continue
		}
		o.autoscalingCtx.ClusterSnapshot.Fork() // inner fork: one per podset
		schedulingResult, err := o.schedulingSimulator.TrySchedulePods(context.Background(), o.autoscalingCtx.ClusterSnapshot, pods, true, clustersnapshot.SchedulingOptions{})
		if err != nil {
			o.autoscalingCtx.ClusterSnapshot.Revert() // revert inner fork
			return nil, nil, err
		}
		schedulablePodCounts[i] = len(schedulingResult.Statuses)
		if len(schedulingResult.Statuses) == len(pods) {
			schedulablePodSetIndices = append(schedulablePodSetIndices, i)
			if commitErr := o.autoscalingCtx.ClusterSnapshot.Commit(); commitErr != nil { // commit inner fork
				o.autoscalingCtx.ClusterSnapshot.Revert() // revert inner fork
				return nil, nil, commitErr
			}
		} else {
			o.autoscalingCtx.ClusterSnapshot.Revert() // revert inner fork
		}
	}

	return schedulablePodSetIndices, schedulablePodCounts, nil
}

type schedulableDetails struct {
	podSets   v1.Detail
	podCounts v1.Detail
}

func (d schedulableDetails) apply(provReq *provreqwrapper.ProvisioningRequest) {
	provReq.SetProvisioningClassDetail(conditions.SchedulablePodSetsDetailKey, d.podSets)
	provReq.SetProvisioningClassDetail(conditions.SchedulablePodCountsDetailKey, d.podCounts)
}

// marshalSchedulableDetails marshals the schedulablePodSets and schedulablePodCounts details
// without mutating provReq, so callers only write them after snapshot Commit/Revert succeeds.
func marshalSchedulableDetails(provReqName string, podSetIndices []int, podCounts []int) (schedulableDetails, error) {
	if podSetIndices == nil {
		podSetIndices = []int{}
	}
	if podCounts == nil {
		podCounts = []int{}
	}
	schedulablePodSetsJSON, err := json.Marshal(podSetIndices)
	if err != nil {
		return schedulableDetails{}, fmt.Errorf("failed to marshal schedulablePodSets for ProvReq %s: %w", provReqName, err)
	}
	schedulablePodCountsJSON, err := json.Marshal(podCounts)
	if err != nil {
		return schedulableDetails{}, fmt.Errorf("failed to marshal schedulablePodCounts for ProvReq %s: %w", provReqName, err)
	}
	return schedulableDetails{
		podSets:   v1.Detail(schedulablePodSetsJSON),
		podCounts: v1.Detail(schedulablePodCountsJSON),
	}, nil
}

// resolvePartialCapacityResult commits or reverts the outer snapshot fork based on how many
// PodSets were schedulable and the partialCapacityMode.
func (o *checkCapacityProvClass) resolvePartialCapacityResult(ctx context.Context, provReq *provreqwrapper.ProvisioningRequest, combinedStatus *combinedStatusSet, partialCapacityMode string, schedulablePodSetIndices []int, details schedulableDetails) error {
	// Case 1: All podsets fit (both bookPartial and reportPartial book full capacity).
	if len(schedulablePodSetIndices) == len(provReq.Spec.PodSets) {
		if commitErr := o.autoscalingCtx.ClusterSnapshot.Commit(); commitErr != nil { // commit outer fork
			o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
			return commitErr
		}
		details.apply(provReq)
		combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpSuccessful})
		conditions.AddOrUpdateCondition(ctx, provReq, v1.Provisioned, metav1.ConditionTrue, conditions.CapacityIsFoundReason, conditions.CapacityIsFoundMsg, metav1.Now())
		return nil
	}

	// Case 2: Some podsets fit.
	if len(schedulablePodSetIndices) > 0 {
		if partialCapacityMode == PartialCapacityCheckBookPartial {
			if commitErr := o.autoscalingCtx.ClusterSnapshot.Commit(); commitErr != nil { // commit outer fork
				o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
				return commitErr
			}
			details.apply(provReq)
			combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpSuccessful})
			conditions.AddOrUpdateCondition(ctx, provReq, v1.Provisioned, metav1.ConditionTrue, conditions.PartialCapacityIsFoundReason, conditions.PartialCapacityIsFoundMsg, metav1.Now())
			return nil
		}

		// reportPartial mode: do not book capacity.
		o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
		details.apply(provReq)
		combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpNoOptionsAvailable})
		if isNoRetryEnabled(ctx, provReq) {
			conditions.AddOrUpdateCondition(ctx, provReq, v1.Failed, metav1.ConditionTrue, conditions.PartialCapacityIsFoundReason, conditions.PartialCapacityIsFoundMsg, metav1.Now())
		} else {
			conditions.AddOrUpdateCondition(ctx, provReq, v1.Provisioned, metav1.ConditionFalse, conditions.PartialCapacityIsFoundReason, conditions.PartialCapacityIsFoundMsg, metav1.Now())
		}
		return nil
	}

	// Case 3: No podsets fit.
	// Preserve schedulablePodSets (as []) and schedulablePodCounts so consumers can see
	// per-PodSet partial counts even when no PodSet fully fit.
	o.autoscalingCtx.ClusterSnapshot.Revert() // revert outer fork
	details.apply(provReq)
	combinedStatus.Add(&status.ScaleUpStatus{Result: status.ScaleUpNoOptionsAvailable})
	setCapacityNotFoundCondition(ctx, provReq)
	return nil
}

// groupPodsByPodSet buckets pods by their 0-based PodSet index.
// Pods not belonging to provReq are filtered out.
func groupPodsByPodSet(pods []*apiv1.Pod, provReq *provreqwrapper.ProvisioningRequest) map[int][]*apiv1.Pod {
	groups := make(map[int][]*apiv1.Pod, len(provReq.Spec.PodSets))
	for _, pod := range pods {
		if pod.Namespace != provReq.Namespace || pod.Annotations[v1.ProvisioningRequestPodAnnotationKey] != provReq.Name {
			continue
		}
		if idx, ok := provreq_pods.PodSetIndexForPod(pod); ok {
			groups[idx] = append(groups[idx], pod)
		}
	}
	return groups
}

func isNoRetryEnabled(ctx context.Context, provReq *provreqwrapper.ProvisioningRequest) bool {
	noRetry, ok := provReq.Spec.Parameters[NoRetryParameterKey]
	if !ok {
		return false
	}
	if noRetry == "true" {
		return true
	}
	if noRetry != "false" {
		klog.FromContext(ctx).Error(nil, "Ignoring Parameter with invalid value in ProvisioningRequest. Supported values are: \"true\", \"false\"", "parameter", NoRetryParameterKey, "value", noRetry, "provReq", klog.KObj(provReq))
	}
	return false
}

func setCapacityNotFoundCondition(ctx context.Context, provReq *provreqwrapper.ProvisioningRequest) {
	if isNoRetryEnabled(ctx, provReq) {
		// Failed=true condition triggers retry in Kueue. Otherwise ProvisioningRequest with Provisioned=Failed
		// condition block capacity in Kueue even if it's in the middle of backoff waiting time.
		conditions.AddOrUpdateCondition(ctx, provReq, v1.Failed, metav1.ConditionTrue, conditions.CapacityIsNotFoundReason, "CA could not find requested capacity", metav1.Now())
	} else {
		conditions.AddOrUpdateCondition(ctx, provReq, v1.Provisioned, metav1.ConditionFalse, conditions.CapacityIsNotFoundReason, "Capacity is not found, CA will try to find it later.", metav1.Now())
	}
}

func getPartialCapacityCheckMode(ctx context.Context, provReq *provreqwrapper.ProvisioningRequest) (string, bool) {
	val, ok := provReq.Spec.Parameters[PartialCapacityCheckKey]
	if !ok {
		return "", false
	}
	switch val {
	case PartialCapacityCheckBookPartial:
		return PartialCapacityCheckBookPartial, true
	case PartialCapacityCheckReportPartial:
		return PartialCapacityCheckReportPartial, true
	default:
		klog.FromContext(ctx).Error(nil, "Ignoring Parameter with invalid value in ProvisioningRequest", "parameter", PartialCapacityCheckKey, "value", val, "supportedValues", []string{PartialCapacityCheckBookPartial, PartialCapacityCheckReportPartial}, "provReq", klog.KObj(provReq))
		return "", false
	}
}

// updateRequests calls the client to update ProvisioningRequests, in parallel.
func updateRequests(ctx context.Context, client *provreqclient.ProvisioningRequestClient, prWrappers []*provreqwrapper.ProvisioningRequest, combinedStatus *combinedStatusSet) {
	wg := sync.WaitGroup{}
	wg.Add(len(prWrappers))
	lock := sync.Mutex{}
	for _, wrapper := range prWrappers {
		go func() {
			provReq := wrapper.ProvisioningRequest
			_, updErr := client.UpdateProvisioningRequest(ctx, provReq)
			if updErr != nil {
				err := fmt.Errorf("failed to update ProvReq %s/%s, err: %v", provReq.Namespace, provReq.Name, updErr)
				scaleUpStatus, _ := status.UpdateScaleUpError(&status.ScaleUpStatus{}, errors.NewAutoscalerErrorf(errors.InternalError, "error during ScaleUp: %s", err.Error()))
				lock.Lock()
				combinedStatus.Add(scaleUpStatus)
				lock.Unlock()
			}
			wg.Done()
		}()
	}
	wg.Wait()
}

// combinedStatusSet is a helper struct to combine multiple ScaleUpStatuses into one. It keeps track of the best result and all errors that occurred during the ScaleUp process.
type combinedStatusSet struct {
	Result        status.ScaleUpResult
	ScaleupErrors map[*errors.AutoscalerError]bool
}

// Add adds a ScaleUpStatus to the combinedStatusSet.
func (c *combinedStatusSet) Add(newStatus *status.ScaleUpStatus) {
	// This represents the priority of the ScaleUpResult. The final result is the one with the highest priority in the set.
	resultPriority := map[status.ScaleUpResult]int{
		status.ScaleUpNotTried:           0,
		status.ScaleUpNoOptionsAvailable: 1,
		status.ScaleUpError:              2,
		status.ScaleUpSuccessful:         3,
	}

	// If even one scaleUpSuccessful is present, the final result is ScaleUpSuccessful.
	// If no ScaleUpSuccessful is present, and even one ScaleUpError is present, the final result is ScaleUpError.
	// If no ScaleUpSuccessful or ScaleUpError is present, and even one ScaleUpNoOptionsAvailable is present, the final result is ScaleUpNoOptionsAvailable.
	// If no ScaleUpSuccessful, ScaleUpError or ScaleUpNoOptionsAvailable is present, the final result is ScaleUpNotTried.
	if resultPriority[c.Result] < resultPriority[newStatus.Result] {
		c.Result = newStatus.Result
	}
	if newStatus.ScaleUpError != nil {
		if _, found := c.ScaleupErrors[newStatus.ScaleUpError]; !found {
			c.ScaleupErrors[newStatus.ScaleUpError] = true
		}
	}
}

// formatMessageFromBatchErrors formats a message from a list of errors.
func (c *combinedStatusSet) formatMessageFromBatchErrors(errs []errors.AutoscalerError) string {
	firstErr := errs[0]
	var builder strings.Builder
	builder.WriteString(firstErr.Error())
	builder.WriteString(" ...and other concurrent errors: [")
	formattedErrs := map[errors.AutoscalerError]bool{
		firstErr: true,
	}
	for _, err := range errs {
		if _, has := formattedErrs[err]; has {
			continue
		}
		formattedErrs[err] = true
		message := err.Error()
		if len(formattedErrs) > 2 {
			builder.WriteString(", ")
		}
		fmt.Fprintf(&builder, "%q", message)
	}
	builder.WriteString("]")
	return builder.String()
}

// combineBatchScaleUpErrors combines multiple errors into one. If there is only one error, it returns that error. If there are multiple errors, it combines them into one error with a message that contains all the errors.
func (c *combinedStatusSet) combineBatchScaleUpErrors() *errors.AutoscalerError {
	if len(c.ScaleupErrors) == 0 {
		return nil
	}
	if len(c.ScaleupErrors) == 1 {
		for err := range c.ScaleupErrors {
			return err
		}
	}
	uniqueMessages := make(map[string]bool)
	for err := range c.ScaleupErrors {
		uniqueMessages[(*err).Error()] = true
	}
	if len(uniqueMessages) == 1 {
		for err := range c.ScaleupErrors {
			return err
		}
	}
	// sort to stabilize the results and easier log aggregation
	errs := make([]errors.AutoscalerError, 0, len(c.ScaleupErrors))
	for err := range c.ScaleupErrors {
		errs = append(errs, *err)
	}
	sort.Slice(errs, func(i, j int) bool {
		return errs[i].Error() < errs[j].Error()
	})
	message := c.formatMessageFromBatchErrors(errs)
	combinedErr := errors.NewAutoscalerError(errors.InternalError, message)
	return &combinedErr
}

// Export converts the combinedStatusSet into a ScaleUpStatus.
func (c *combinedStatusSet) Export() (*status.ScaleUpStatus, errors.AutoscalerError) {
	result := &status.ScaleUpStatus{Result: c.Result}
	if len(c.ScaleupErrors) > 0 {
		result.ScaleUpError = c.combineBatchScaleUpErrors()
	}

	var resErr errors.AutoscalerError

	if result.Result == status.ScaleUpError {
		resErr = *result.ScaleUpError
	}

	return result, resErr
}

// NewCombinedStatusSet creates a new combinedStatusSet.
func NewCombinedStatusSet() combinedStatusSet {
	return combinedStatusSet{
		Result:        status.ScaleUpNotTried,
		ScaleupErrors: make(map[*errors.AutoscalerError]bool),
	}
}
