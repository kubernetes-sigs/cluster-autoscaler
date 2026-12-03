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

package skippednodegroups

import (
	"cmp"
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup/equivalence"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/klogx"
)

// ScaleUpStatusProcessor rewrites NoScaleUpInfo.SkippedNodeGroups/RejectedNodeGroups of the pods
// that remain unschedulable after a scale-up attempt, so that every pod equivalence group only
// lists the skipped node groups it could actually schedule on; skipped node groups that fail the
// group's predicates are moved to RejectedNodeGroups together with the failing predicate.
//
// Verdicts come from the Evaluator's latest finished evaluation. Pairs without a verdict yet (until
// the evaluation that includes them is done, or node groups without a template NodeInfo) are
// conservatively left in SkippedNodeGroups.
//
// It must run after processors that remove pods from the status without reporting reasons (e.g.
// proactive pod-injection filters) and before processors that report it (CapacityBuffer events,
// pod events, visibility).
//
// Concurrency: Process is cheap (grouping and map lookups) and everything it shares with
// the worker is guarded by the Evaluator's mutex, so it may be invoked from any goroutine (e.g. by
// asynchronous node group initializers). Predicate checks only ever run on the Evaluator's goroutine.
type ScaleUpStatusProcessor struct {
	evaluator *Evaluator
}

// NewScaleUpStatusProcessor creates a ScaleUpStatusProcessor backed by the given Evaluator.
func NewScaleUpStatusProcessor(evaluator *Evaluator) *ScaleUpStatusProcessor {
	return &ScaleUpStatusProcessor{evaluator: evaluator}
}

// Process applies the latest verdicts to the status and hands the current pairs to the Evaluator.
func (p *ScaleUpStatusProcessor) Process(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleUpStatus *status.ScaleUpStatus) {
	if autoscalingCtx == nil || scaleUpStatus == nil || !autoscalingCtx.ScaleUpSimulationForSkippedNodeGroupsEnabled || len(scaleUpStatus.PodsRemainUnschedulable) == 0 {
		return
	}
	start := time.Now()
	defer metrics.UpdateDurationFromStart(ctx, metrics.SkipNodeGroupSimulation, start)

	skippedIDs := skippedNodeGroupIDs(scaleUpStatus.PodsRemainUnschedulable)
	if len(skippedIDs) == 0 {
		return
	}
	skippedNGTemplates := resolveSkippedTemplates(ctx, autoscalingCtx, scaleUpStatus.ConsideredNodeGroups, skippedIDs)
	if len(skippedNGTemplates) == 0 {
		return
	}

	// We need to collect pods and also have a mapping from pod objects to their index in PodsRemainUnschedulable array.
	// Later when we have verdicts ready they will be based on equivalence group which have pointers to the pods themselves.
	// If we have this mapping we will know which exactly PodsRemainUnschedulable to overwrite.
	pods := make([]*apiv1.Pod, len(scaleUpStatus.PodsRemainUnschedulable))
	indicesByPod := make(map[*apiv1.Pod][]int, len(scaleUpStatus.PodsRemainUnschedulable))
	for idx, ns := range scaleUpStatus.PodsRemainUnschedulable {
		pods[idx] = ns.Pod
		indicesByPod[ns.Pod] = append(indicesByPod[ns.Pod], idx)
	}
	egs := equivalence.BuildPodGroups(pods)

	groupBudget := len(egs)
	if maxPairs := p.evaluator.opts.MaxPairsPerLoop; maxPairs > 0 {
		groupBudget = min(groupBudget, maxPairs/len(skippedNGTemplates))
	}
	samplePodsPerGroup, podUIDsPerEg, evaluableEgs := prepareEvaluationGroups(egs, groupBudget)

	rejections := p.evaluator.lookupAndSchedule(snapshotOptions{
		parallelism:     autoscalingCtx.PredicateParallelism,
		verbosityOffset: autoscalingCtx.SchedulerVerbosityOffset,
	}, skippedNGTemplates, samplePodsPerGroup, podUIDsPerEg, evaluableEgs)

	applyVerdicts(scaleUpStatus.PodsRemainUnschedulable, egs, indicesByPod, rejections)
}

// CleanUp cleans up the processor's internal structures.
func (p *ScaleUpStatusProcessor) CleanUp() {}

// skippedNodeGroupIDs returns the union of the skipped node groups of all remaining pods. The
// orchestrator assigns the same skipped map to every remaining pod, but other orchestrators or
// processors may filter entries, so take the union to be safe.
func skippedNodeGroupIDs(noScaleUpInfos []status.NoScaleUpInfo) map[string]struct{} {
	skippedIDs := make(map[string]struct{})
	for _, ns := range noScaleUpInfos {
		for id := range ns.SkippedNodeGroups {
			skippedIDs[id] = struct{}{}
		}
	}
	return skippedIDs
}

// resolveSkippedTemplates returns the template NodeInfos of the skipped node groups sorted by node
// group id for deterministic evaluation order. Node groups without one are left out, so they stay
// untouched in SkippedNodeGroups.
func resolveSkippedTemplates(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, consideredNodeGroups []cloudprovider.NodeGroup, skippedIDs map[string]struct{}) []skippedNGTemplate {
	nodeGroupsByID := make(map[string]cloudprovider.NodeGroup, len(consideredNodeGroups))
	for _, ng := range consideredNodeGroups {
		nodeGroupsByID[ng.Id()] = ng
	}
	loggingQuota := klogx.NodesLoggingQuota()
	templates := make([]skippedNGTemplate, 0, len(skippedIDs))
	for id := range skippedIDs {
		nodeInfo := templateNodeInfo(ctx, autoscalingCtx, nodeGroupsByID, id)
		if nodeInfo == nil || nodeInfo.Node() == nil {
			klogx.V(4).UpTo(loggingQuota).Infof("No template NodeInfo for skipped node group %s, leaving it as skipped", id)
			continue
		}
		templates = append(templates, skippedNGTemplate{nodeGroupId: id, nodeInfo: nodeInfo})
	}
	klogx.V(4).Over(loggingQuota).Infof("Skipped %d other node groups without template NodeInfo", -loggingQuota.Left())
	slices.SortFunc(templates, func(a, b skippedNGTemplate) int {
		return cmp.Compare(a.nodeGroupId, b.nodeGroupId)
	})
	return templates
}

// templateNodeInfo returns the template NodeInfo of a node group: the registry's (processed by the
// TemplateNodeInfoProvider chain, like the one scale-up simulated with) when a registry is wired;
// only falls back to the cloud provider directly if no registry is configured.
func templateNodeInfo(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, consideredNodeGroups map[string]cloudprovider.NodeGroup, id string) *framework.NodeInfo {
	ng, found := consideredNodeGroups[id]
	if !found || ng == nil {
		return nil
	}
	if autoscalingCtx.TemplateNodeInfoRegistry != nil {
		// Do not fall back to ng.TemplateNodeInfo(ctx) on a registry miss: that would re-run
		// cloud provider template calls synchronously on the main loop and return an unsanitized
		// template without DaemonSet pods or taint/label normalization.
		nodeInfo, found := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfo(id)
		if !found {
			return nil
		}
		return nodeInfo
	}
	nodeInfo, err := ng.TemplateNodeInfo(ctx)
	if err != nil {
		return nil
	}
	return nodeInfo
}

// prepareEvaluationGroups extracts the exemplar pod, member UIDs, and budget-bounded evaluability
// flag for each pod equivalence group.
func prepareEvaluationGroups(egs []*equivalence.PodGroup, remainingGroupBudget int) ([]*apiv1.Pod, [][]types.UID, []bool) {
	samplePodsPerGroup := make([]*apiv1.Pod, len(egs))
	podUIDsPerEg := make([][]types.UID, len(egs))
	evaluableEgs := make([]bool, len(egs))
	for egIdx, eg := range egs {
		samplePodsPerGroup[egIdx] = eg.Pods[0]
		podUIDsPerEg[egIdx] = make([]types.UID, len(eg.Pods))
		for i, pod := range eg.Pods {
			podUIDsPerEg[egIdx][i] = pod.UID
		}
		if remainingGroupBudget > 0 {
			evaluableEgs[egIdx] = true
			remainingGroupBudget--
		}
	}
	return samplePodsPerGroup, podUIDsPerEg, evaluableEgs
}

type filteredMaps struct {
	skipped  map[string]status.Reasons
	rejected map[string]status.Reasons
}

// applyVerdicts rewrites each pod's SkippedNodeGroups and RejectedNodeGroups using the computed
// verdicts, moving skipped node groups that failed predicates to RejectedNodeGroups.
func applyVerdicts(noScaleUpInfos []status.NoScaleUpInfo, egs []*equivalence.PodGroup, indicesByPod map[*apiv1.Pod][]int, rejections []map[string]clustersnapshot.SchedulingError) {
	for egIdx, eg := range egs {
		if len(rejections[egIdx]) == 0 {
			continue
		}
		applyGroupVerdicts(noScaleUpInfos, eg.Pods, indicesByPod, rejections[egIdx])
	}
}

// applyGroupVerdicts rewrites the NoScaleUpInfo entries for all pods of one equivalence group.
// Pods of one group share the same input maps (the orchestrator hands the same skipped/rejected
// maps to every pod of a group), so it builds the filtered maps once per distinct pair of input
// maps and shares them across the group's pods, exactly like the orchestrator does.
func applyGroupVerdicts(noScaleUpInfos []status.NoScaleUpInfo, pods []*apiv1.Pod, indicesByPod map[*apiv1.Pod][]int, rejected map[string]clustersnapshot.SchedulingError) {
	cache := make(map[[2]uintptr]filteredMaps, 1)
	for _, pod := range pods {
		for _, idx := range indicesByPod[pod] {
			ns := &noScaleUpInfos[idx]
			key := mapPairPointer(ns.SkippedNodeGroups, ns.RejectedNodeGroups)
			out, cached := cache[key]
			if !cached {
				out = moveRejectedNodeGroups(ns.SkippedNodeGroups, ns.RejectedNodeGroups, rejected)
				cache[key] = out
			}
			ns.SkippedNodeGroups = out.skipped
			ns.RejectedNodeGroups = out.rejected
		}
	}
}

// moveRejectedNodeGroups returns new SkippedNodeGroups and RejectedNodeGroups maps with every node
// group in rejected moved from skipped to rejected.
func moveRejectedNodeGroups(skipped, existingRejected map[string]status.Reasons, rejected map[string]clustersnapshot.SchedulingError) filteredMaps {
	out := filteredMaps{
		skipped:  make(map[string]status.Reasons, len(skipped)),
		rejected: maps.Clone(existingRejected),
	}
	if out.rejected == nil {
		out.rejected = make(map[string]status.Reasons)
	}
	for ng, reason := range skipped {
		if schedErr, isRejected := rejected[ng]; isRejected {
			out.rejected[ng] = schedErr
		} else {
			out.skipped[ng] = reason
		}
	}
	return out
}

func mapPairPointer(a, b map[string]status.Reasons) [2]uintptr {
	return [2]uintptr{reflect.ValueOf(a).Pointer(), reflect.ValueOf(b).Pointer()}
}
