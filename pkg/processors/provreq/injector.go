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
	"slices"
	"strings"
	"time"

	apiv1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"k8s.io/utils/lru"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest"
	provreqconditions "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/conditions"
	provreqpods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
)

// maxUnevaluatedPicks is how many consecutive loops a picked ProvisioningRequest is injected while
// no provisioning class evaluates it, so that a request which is never evaluated doesn't block others.
const maxUnevaluatedPicks = 10

// ProvisioningRequestPodsInjector creates in-memory pods from ProvisioningRequest and inject them to unscheduled pods list.
type ProvisioningRequestPodsInjector struct {
	initialRetryTime                   time.Duration
	maxBackoffTime                     time.Duration
	backoffDuration                    *lru.Cache
	clock                              clock.PassiveClock
	client                             *provreqclient.ProvisioningRequestClient
	lastProvisioningRequestProcessTime time.Time
	checkCapacityBatchProcessing       bool
	checkCapacityProcessorInstance     string
	unevaluatedPick                    *pick
	releasedPicks                      *lru.Cache
}

// pick is a ProvisioningRequest that was injected and is not evaluated by a provisioning class yet.
type pick struct {
	key string
	// provisionedTransition is the LastTransitionTime of the Provisioned condition at pick time, nil if absent.
	provisionedTransition *metav1.Time
	loops                 int
}

// IsAvailableForProvisioning checks if the provisioning request is the correct state for processing and provisioning has not been attempted recently.
func (p *ProvisioningRequestPodsInjector) IsAvailableForProvisioning(pr *provreqwrapper.ProvisioningRequest) bool {
	if isTerminal(pr) {
		p.removeCachedState(key(pr))
		return false
	}
	provisioned := apimeta.FindStatusCondition(pr.Status.Conditions, v1.Provisioned)
	if provisioned != nil {
		if provisioned.Status != metav1.ConditionFalse {
			return false
		}
		val, found := p.backoffDuration.Get(key(pr))
		retryTime, ok := val.(time.Duration)
		if !found || !ok {
			retryTime = p.initialRetryTime
		}
		if provisioned.LastTransitionTime.Add(retryTime).Before(p.clock.Now()) {
			p.backoffDuration.Remove(key(pr))
			p.backoffDuration.Add(key(pr), min(2*retryTime, p.maxBackoffTime))
			return true
		}
		return false
	}
	return true
}

// MarkAsAccepted marks the ProvisioningRequest as accepted.
func (p *ProvisioningRequestPodsInjector) MarkAsAccepted(ctx context.Context, pr *provreqwrapper.ProvisioningRequest) error {
	logger := klog.FromContext(ctx)
	provreqconditions.AddOrUpdateCondition(ctx, pr, v1.Accepted, metav1.ConditionTrue, provreqconditions.AcceptedReason, provreqconditions.AcceptedMsg, metav1.NewTime(p.clock.Now()))
	if _, err := p.client.UpdateProvisioningRequest(ctx, pr.ProvisioningRequest); err != nil {
		logger.Error(err, "failed add Accepted condition to ProvReq", "provReq", klog.KObj(pr))
		return err
	}
	p.UpdateLastProcessTime()
	return nil
}

// MarkAsFailed marks the ProvisioningRequest as failed.
func (p *ProvisioningRequestPodsInjector) MarkAsFailed(ctx context.Context, pr *provreqwrapper.ProvisioningRequest, reason string, message string) {
	logger := klog.FromContext(ctx)
	provreqconditions.AddOrUpdateCondition(ctx, pr, v1.Failed, metav1.ConditionTrue, reason, message, metav1.NewTime(p.clock.Now()))
	if _, err := p.client.UpdateProvisioningRequest(ctx, pr.ProvisioningRequest); err != nil {
		logger.Error(err, "failed add Failed condition to ProvReq", "provReq", klog.KObj(pr))
	}
	p.removeCachedState(key(pr))
	if p.unevaluatedPick != nil && p.unevaluatedPick.key == key(pr) {
		p.unevaluatedPick = nil
	}
	p.UpdateLastProcessTime()
}

func (p *ProvisioningRequestPodsInjector) isSupportedClass(ctx context.Context, pr *provreqwrapper.ProvisioningRequest) bool {
	return provisioningrequest.SupportedProvisioningClass(ctx, pr.ProvisioningRequest, p.checkCapacityProcessorInstance)
}

func (p *ProvisioningRequestPodsInjector) isSupportedCheckCapacityClass(ctx context.Context, pr *provreqwrapper.ProvisioningRequest) bool {
	return provisioningrequest.SupportedCheckCapacityClass(ctx, pr.ProvisioningRequest, p.checkCapacityProcessorInstance)
}

func (p *ProvisioningRequestPodsInjector) shouldMarkAsAccepted(ctx context.Context, pr *provreqwrapper.ProvisioningRequest) bool {
	// Don't mark as accepted the check capacity ProvReq when batch processing is enabled.
	// It will be marked later, in parallel, during processing the requests.
	return !p.checkCapacityBatchProcessing || !p.isSupportedCheckCapacityClass(ctx, pr)
}

// GetPodsFromNextRequest picks one ProvisioningRequest meeting the condition passed using isSupportedClass function, marks it as accepted and returns pods from it.
// The same ProvisioningRequest is picked again until a provisioning class evaluates it, then the one waiting longest for an evaluation is picked.
func (p *ProvisioningRequestPodsInjector) GetPodsFromNextRequest(ctx context.Context) ([]*apiv1.Pod, error) {
	logger := klog.FromContext(ctx)
	provReqs, err := p.client.ProvisioningRequests(ctx)
	if err != nil {
		return nil, err
	}
	var repeatPR *provreqwrapper.ProvisioningRequest
	if repeatPR, provReqs = p.repeatUnevaluatedPick(ctx, provReqs); repeatPR != nil {
		podsFromProvReq, err := provreqpods.PodsForProvisioningRequest(repeatPR)
		if err == nil {
			// Start the next loop right away only on the first repeat (e.g. after an alternating
			// regular-pods loop), so further unevaluated repeats wait for ScanInterval instead of
			// burning through maxUnevaluatedPicks during time-based delays like NewPodScaleUpDelay.
			if p.unevaluatedPick.loops == 2 {
				p.UpdateLastProcessTime()
			}
			return podsFromProvReq, nil
		}
		logger.Error(err, "Failed to get pods for ProvisioningRequest", "provReq", klog.KObj(repeatPR))
		p.MarkAsFailed(ctx, repeatPR, provreqconditions.FailedToCreatePodsReason, err.Error())
	}
	candidates := p.filterAndSortByWaitingTime(provReqs, func(pr *provreqwrapper.ProvisioningRequest) bool {
		return p.isSupportedClass(ctx, pr)
	})
	for _, pr := range candidates {
		// Inject pods if ProvReq wasn't scaled up before or it has Provisioned == False condition more than defaultRetryTime
		if !p.IsAvailableForProvisioning(pr) {
			continue
		}

		podsFromProvReq, err := provreqpods.PodsForProvisioningRequest(pr)
		if err != nil {
			logger.Error(err, "Failed to get pods for ProvisioningRequest", "provReq", klog.KObj(pr))
			p.MarkAsFailed(ctx, pr, provreqconditions.FailedToCreatePodsReason, err.Error())
			continue
		}
		if p.shouldMarkAsAccepted(ctx, pr) {
			if err := p.MarkAsAccepted(ctx, pr); err != nil {
				continue
			}
			p.unevaluatedPick = newPick(pr)
			return podsFromProvReq, nil
		}
		p.UpdateLastProcessTime()
		return podsFromProvReq, nil
	}
	return nil, nil
}

// repeatUnevaluatedPick returns the previously picked ProvisioningRequest until a provisioning class
// evaluates it, so that it doesn't lose its turn in loops which don't scale up ProvisioningRequest pods.
// Repeating skips the backoff check, which would double the backoff of a retried request on every loop,
// and skips rewriting the Accepted condition. Before repeating, it fetches the live object from the API
// server when the informer cache still shows it unevaluated, so a lagging cache cannot re-inject an
// already-evaluated request. The returned slice replaces or removes the stale cached entry for that request.
func (p *ProvisioningRequestPodsInjector) repeatUnevaluatedPick(ctx context.Context, provReqs []*provreqwrapper.ProvisioningRequest) (*provreqwrapper.ProvisioningRequest, []*provreqwrapper.ProvisioningRequest) {
	last := p.unevaluatedPick
	p.unevaluatedPick = nil
	if last == nil {
		return nil, provReqs
	}
	idx, pr := findByKey(provReqs, last.key)
	if pr == nil {
		p.removeCachedState(last.key)
		return nil, provReqs
	}
	if last.isEvaluatedOrFailed(pr) {
		p.releasedPicks.Remove(last.key)
		return nil, provReqs
	}
	livePR, err := p.client.GetProvisioningRequestNoCache(ctx, pr.Namespace, pr.Name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			p.removeCachedState(last.key)
		} else {
			klog.FromContext(ctx).Error(err, "Failed to get ProvisioningRequest from API server, skipping repeat pick", "provReq", klog.KObj(pr))
		}
		return nil, slices.Delete(provReqs, idx, idx+1)
	}
	if key(livePR) != last.key {
		p.removeCachedState(last.key)
		return nil, slices.Delete(provReqs, idx, idx+1)
	}
	provReqs[idx] = livePR
	if last.isEvaluatedOrFailed(livePR) {
		p.releasedPicks.Remove(last.key)
		return nil, provReqs
	}
	if last.loops >= maxUnevaluatedPicks {
		klog.FromContext(ctx).V(2).Info("ProvisioningRequest not evaluated after max picks, picking another one", "provReq", klog.KObj(livePR), "picks", last.loops)
		p.releasedPicks.Add(last.key, p.clock.Now())
		return nil, provReqs
	}
	last.loops++
	p.unevaluatedPick = last
	return livePR, provReqs
}

// filterAndSortByWaitingTime drops terminal and unsupported ProvisioningRequests, cleans up cached state
// for terminal ones, and orders the remaining requests starting from the one waiting longest for an evaluation.
func (p *ProvisioningRequestPodsInjector) filterAndSortByWaitingTime(provReqs []*provreqwrapper.ProvisioningRequest, isSupported func(*provreqwrapper.ProvisioningRequest) bool) []*provreqwrapper.ProvisioningRequest {
	type waiting struct {
		pr    *provreqwrapper.ProvisioningRequest
		since time.Time
	}
	queue := make([]waiting, 0, len(provReqs))
	for _, pr := range provReqs {
		if isTerminal(pr) {
			p.removeCachedState(key(pr))
			continue
		}
		if !isSupported(pr) {
			continue
		}
		queue = append(queue, waiting{pr: pr, since: p.waitingSince(pr)})
	}
	slices.SortFunc(queue, func(a, b waiting) int {
		if c := a.since.Compare(b.since); c != 0 {
			return c
		}
		if c := strings.Compare(a.pr.Namespace, b.pr.Namespace); c != 0 {
			return c
		}
		return strings.Compare(a.pr.Name, b.pr.Name)
	})
	candidates := make([]*provreqwrapper.ProvisioningRequest, len(queue))
	for i, w := range queue {
		candidates[i] = w.pr
	}
	return candidates
}

// waitingSince returns when the ProvisioningRequest started waiting for its next evaluation: the latest of
// its creation, its last Provisioned transition and the release of its pick.
func (p *ProvisioningRequestPodsInjector) waitingSince(pr *provreqwrapper.ProvisioningRequest) time.Time {
	since := pr.CreationTimestamp.Time
	if provisioned := apimeta.FindStatusCondition(pr.Status.Conditions, v1.Provisioned); provisioned != nil && provisioned.LastTransitionTime.After(since) {
		since = provisioned.LastTransitionTime.Time
	}
	if val, found := p.releasedPicks.Get(key(pr)); found {
		if releasedAt, ok := val.(time.Time); ok && releasedAt.After(since) {
			since = releasedAt
		}
	}
	return since
}

func isTerminal(pr *provreqwrapper.ProvisioningRequest) bool {
	conditions := pr.Status.Conditions
	return apimeta.IsStatusConditionTrue(conditions, v1.Failed) || apimeta.IsStatusConditionTrue(conditions, v1.Provisioned)
}

func (p *ProvisioningRequestPodsInjector) removeCachedState(prKey string) {
	p.backoffDuration.Remove(prKey)
	p.releasedPicks.Remove(prKey)
}

func newPick(pr *provreqwrapper.ProvisioningRequest) *pick {
	picked := &pick{key: key(pr), loops: 1}
	if provisioned := apimeta.FindStatusCondition(pr.Status.Conditions, v1.Provisioned); provisioned != nil {
		picked.provisionedTransition = provisioned.LastTransitionTime.DeepCopy()
	}
	return picked
}

// isEvaluatedOrFailed checks if a provisioning class updated the Provisioned condition since the pick, or the request failed.
func (pk *pick) isEvaluatedOrFailed(pr *provreqwrapper.ProvisioningRequest) bool {
	conditions := pr.Status.Conditions
	if apimeta.IsStatusConditionTrue(conditions, v1.Failed) {
		return true
	}
	provisioned := apimeta.FindStatusCondition(conditions, v1.Provisioned)
	if provisioned == nil {
		return false
	}
	return provisioned.Status != metav1.ConditionFalse || !provisioned.LastTransitionTime.Equal(pk.provisionedTransition)
}

func findByKey(provReqs []*provreqwrapper.ProvisioningRequest, prKey string) (int, *provreqwrapper.ProvisioningRequest) {
	for i, pr := range provReqs {
		if key(pr) == prKey {
			return i, pr
		}
	}
	return -1, nil
}

// ProvisioningRequestWithPods contains a ProvisioningRequest Wrapper
// and its associated pods.
type ProvisioningRequestWithPods struct {
	PrWrapper *provreqwrapper.ProvisioningRequest
	Pods      []*apiv1.Pod
}

// GetCheckCapacityBatch returns up to the requested number of ProvisioningRequestWithPods,
// ordered starting from the one waiting longest for an evaluation.
// We do not mark the PRs as accepted here.
// If we fail to get the pods for a PR, we mark the PR as failed and issue an update.
func (p *ProvisioningRequestPodsInjector) GetCheckCapacityBatch(ctx context.Context, maxPrs int) ([]ProvisioningRequestWithPods, error) {
	logger := klog.FromContext(ctx)
	provReqs, err := p.client.ProvisioningRequests(ctx)
	if err != nil {
		return nil, err
	}
	candidates := p.filterAndSortByWaitingTime(provReqs, func(pr *provreqwrapper.ProvisioningRequest) bool {
		return p.isSupportedCheckCapacityClass(ctx, pr)
	})
	prsWithPods := make([]ProvisioningRequestWithPods, 0, min(maxPrs, len(candidates)))
	for _, pr := range candidates {
		if len(prsWithPods) >= maxPrs {
			break
		}
		if !p.IsAvailableForProvisioning(pr) {
			continue
		}

		pods, err := provreqpods.PodsForProvisioningRequest(pr)
		if err != nil {
			logger.Error(err, "Failed to get pods for ProvisioningRequest", "provReq", klog.KObj(pr))
			p.MarkAsFailed(ctx, pr, provreqconditions.FailedToCreatePodsReason, err.Error())
			continue
		}
		prsWithPods = append(prsWithPods, ProvisioningRequestWithPods{pr, pods})
	}
	return prsWithPods, nil
}

// Process pick one ProvisioningRequest, update Accepted condition and inject pods to unscheduled pods list.
func (p *ProvisioningRequestPodsInjector) Process(
	ctx context.Context,
	_ *ca_context.AutoscalingContext,
	unschedulablePods []*apiv1.Pod,
) ([]*apiv1.Pod, error) {
	podsFromProvReq, err := p.GetPodsFromNextRequest(ctx)
	if err != nil {
		return unschedulablePods, err
	}

	return append(unschedulablePods, podsFromProvReq...), nil
}

// CleanUp cleans up the processor's internal structures.
func (p *ProvisioningRequestPodsInjector) CleanUp() {}

// NewProvisioningRequestPodsInjector creates a ProvisioningRequest filter processor.
func NewProvisioningRequestPodsInjector(client *provreqclient.ProvisioningRequestClient, initialBackoffTime, maxBackoffTime time.Duration, maxCacheSize int, checkCapacityBatchProcessing bool, checkCapacityProcessorInstance string) *ProvisioningRequestPodsInjector {
	return &ProvisioningRequestPodsInjector{
		initialRetryTime:                   initialBackoffTime,
		maxBackoffTime:                     maxBackoffTime,
		backoffDuration:                    lru.New(maxCacheSize),
		client:                             client,
		clock:                              clock.RealClock{},
		lastProvisioningRequestProcessTime: time.Now(),
		checkCapacityBatchProcessing:       checkCapacityBatchProcessing,
		checkCapacityProcessorInstance:     checkCapacityProcessorInstance,
		releasedPicks:                      lru.New(maxCacheSize),
	}
}

func key(pr *provreqwrapper.ProvisioningRequest) string {
	if pr.UID != "" {
		return string(pr.UID)
	}
	return pr.Namespace + "/" + pr.Name
}

// LastProvisioningRequestProcessTime returns the time when the last provisioning request was processed.
func (p *ProvisioningRequestPodsInjector) LastProvisioningRequestProcessTime() time.Time {
	return p.lastProvisioningRequestProcessTime
}

// UpdateLastProcessTime updates the time we last processed a ProvisioningRequest
// to now. This time is used to skip waiting between loops if a request
// was processed in the last loop.
func (p *ProvisioningRequestPodsInjector) UpdateLastProcessTime() {
	p.lastProvisioningRequestProcessTime = p.clock.Now()
}
