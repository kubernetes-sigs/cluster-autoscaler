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

package orchestrator

import (
	"context"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup/equivalence"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

// scaleUpReporting decides, for a single scale-up, which pods Cluster Autoscaler can't help and
// which pods await evaluation.
//
// Schedulable pod groups are computed lazily during binpacking, so node groups after the point where
// the binpacking limiter stopped are never evaluated, and node groups which exceeded their maximum
// duration are evaluated only for some pod groups. Pod groups which weren't evaluated against all
// node groups are reported as awaiting evaluation instead of remaining unschedulable, so that no
// false "pod didn't trigger scale-up" is reported for them. They are evaluated again in a later loop.
type scaleUpReporting struct {
	orchestrator *ScaleUpOrchestrator
	// cache holds schedulable pod groups computed during binpacking.
	cache *schedulablePodGroupsCache
	// pending holds pod groups which are reported as awaiting evaluation, never as remaining
	// unschedulable.
	pending map[*equivalence.PodGroup]bool
}

func (o *ScaleUpOrchestrator) newScaleUpReporting(cache *schedulablePodGroupsCache) *scaleUpReporting {
	return &scaleUpReporting{
		orchestrator: o,
		cache:        cache,
		pending:      make(map[*equivalence.PodGroup]bool),
	}
}

// markPending marks pod groups which Cluster Autoscaler couldn't fully evaluate as pending, so that
// they are reported as awaiting evaluation. It must be called after the last use of the schedulable
// pod groups cache by binpacking.
//
// includeSchedulable tells which pod groups are about to be reported as unschedulable:
//   - true: all pod groups are about to be marked unschedulable (by markAllGroupsAsUnschedulable),
//     including the ones which are schedulable now, so this must be called before they are marked.
//     A pod group which is schedulable on a partially evaluated node group is pending too: binpacking
//     considered that node group only for the pod groups evaluated before it exceeded its maximum
//     duration, and its complete option might have changed the outcome, e.g. fit all pods with the
//     all-or-nothing strategy.
//   - false: pod groups which are schedulable now are not reported as unschedulable (they triggered
//     the scale-up or await evaluation), so only pod groups which are unschedulable now are checked.
func (r *scaleUpReporting) markPending(ctx context.Context, egs []*equivalence.PodGroup, includeSchedulable bool) {
	notReached := r.cache.notReached()
	evaluatedOnPartial, fitsPartial := r.cache.partialResults()
	newPending := 0
	for _, eg := range egs {
		if r.pending[eg] || (!includeSchedulable && eg.Schedulable) {
			continue
		}
		if notReached > 0 || evaluatedOnPartial[eg] < len(r.cache.partial) || (includeSchedulable && fitsPartial[eg]) {
			r.pending[eg] = true
			newPending++
		}
	}
	if newPending > 0 {
		klog.FromContext(ctx).V(1).Info("Some pods weren't evaluated against all node groups, they will be reported as awaiting evaluation",
			"notReachedNodeGroups", notReached, "partiallyEvaluatedNodeGroups", len(r.cache.partial), "pendingPodGroups", newPending)
	}
}

// remainingPods returns information about pods which Cluster Autoscaler is unable to help at this
// moment, and pods which Cluster Autoscaler couldn't fully evaluate, which await evaluation.
func (r *scaleUpReporting) remainingPods(
	ctx context.Context,
	egs []*equivalence.PodGroup,
	nodeGroups []cloudprovider.NodeGroup,
	skipped map[string]status.Reasons,
	nodeInfos map[string]*framework.NodeInfo,
) ([]status.NoScaleUpInfo, []*apiv1.Pod) {
	// Pod groups marked as unschedulable after binpacking, e.g. because scaling up their node groups
	// failed, are checked here too.
	r.markPending(ctx, egs, false)

	evaluated := egs
	var notEvaluated []*apiv1.Pod
	if len(r.pending) > 0 {
		evaluated = make([]*equivalence.PodGroup, 0, len(egs))
		for _, eg := range egs {
			if r.pending[eg] {
				notEvaluated = append(notEvaluated, eg.Pods...)
				continue
			}
			evaluated = append(evaluated, eg)
		}
	}
	return r.orchestrator.GetRemainingPods(ctx, evaluated, nodeGroups, skipped, nodeInfos), notEvaluated
}

// podsNotEvaluatedOnBestOption returns the pods of schedulable pod groups which binpacking didn't
// evaluate against the best option, if it evaluated it only partially. Binpacking didn't consider
// scaling up the best option for them, and they fit other node groups, so they await evaluation.
// Without this, they would be reported neither as triggering the scale-up nor as remaining
// unschedulable or awaiting evaluation.
func (r *scaleUpReporting) podsNotEvaluatedOnBestOption(egs []*equivalence.PodGroup, bestOptionId string) []*apiv1.Pod {
	evaluatedInBinpacking, partial := r.cache.partial[bestOptionId]
	if !partial {
		return nil
	}
	var pods []*apiv1.Pod
	for _, eg := range egs {
		if eg.Schedulable && !evaluatedInBinpacking[eg] {
			pods = append(pods, eg.Pods...)
		}
	}
	return pods
}

// appendMissingPods appends pods which are not in dst yet.
func appendMissingPods(dst, pods []*apiv1.Pod) []*apiv1.Pod {
	present := make(map[*apiv1.Pod]bool, len(dst))
	for _, pod := range dst {
		present[pod] = true
	}
	for _, pod := range pods {
		if !present[pod] {
			dst = append(dst, pod)
		}
	}
	return dst
}
