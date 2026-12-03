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
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

// TestProcessIsNoOp covers inputs the processor must leave alone: the status is not modified and
// nothing is handed to the worker.
func TestProcessIsNoOp(t *testing.T) {
	tests := []struct {
		name     string
		disabled bool
		nilStat  bool
		pods     []*apiv1.Pod
	}{
		{
			name:     "feature disabled",
			disabled: true,
			pods:     []*apiv1.Pod{bigPod("big-1")},
		},
		{
			name:    "nil status",
			nilStat: true,
		},
		{
			name: "no remaining pods",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newTestEvaluator(t)
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())
			autoscalingCtx.ScaleUpSimulationForSkippedNodeGroupsEnabled = !tc.disabled

			var st *status.ScaleUpStatus
			if !tc.nilStat {
				st = buildScaleUpStatus(autoscalingCtx, skipped, tc.pods...)
			}
			assert.NotPanics(t, func() { proc.Process(context.Background(), autoscalingCtx, st) })
			assert.False(t, eval.isJobEnqueued())
			if st != nil {
				for _, ns := range st.PodsRemainUnschedulable {
					assert.Equal(t, skipped, ns.SkippedNodeGroups)
					assert.Empty(t, ns.RejectedNodeGroups)
				}
			}
		})
	}
}

// TestAttribution verifies that after the worker evaluates a pod against skipped node groups,
// node groups failing a predicate move to RejectedNodeGroups (with the failing predicate) and
// fitting node groups stay in SkippedNodeGroups with their original reasons.
func TestAttribution(t *testing.T) {
	tests := []struct {
		name         string
		nodeGroups   []testNodeGroup
		pod          *apiv1.Pod
		wantRejected map[string]string // node group -> failing predicate
	}{
		{
			name:       "small pod fits both node groups",
			nodeGroups: []testNodeGroup{ngSmall(), ngBig()},
			pod:        smallPod("small-1"),
		},
		{
			name:         "big pod does not fit the small template",
			nodeGroups:   []testNodeGroup{ngSmall(), ngBig()},
			pod:          bigPod("big-1"),
			wantRejected: map[string]string{smallNodeGroup: "NodeResourcesFit"},
		},
		{
			name:         "selector pod only matches the big template's labels",
			nodeGroups:   []testNodeGroup{ngSmall(), ngBig()},
			pod:          selectorPod("selector-1"),
			wantRejected: map[string]string{smallNodeGroup: "NodeAffinity"},
		},
		{
			name:         "tainted template rejects a pod without a toleration",
			nodeGroups:   []testNodeGroup{ngTainted()},
			pod:          smallPod("small-1"),
			wantRejected: map[string]string{taintedNodeGroup: "TaintToleration"},
		},
		{
			// Required pod affinity can never be satisfied on a lone, empty template node, so it must
			// not turn a fitting node group into a rejected one.
			name:       "inter-pod affinity is ignored",
			nodeGroups: []testNodeGroup{ngSmall(), ngBig()},
			pod:        affinityPod("affinity-1"),
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newTestEvaluator(t)
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, _ := newTestContext(tc.nodeGroups...)
			st := buildScaleUpStatus(autoscalingCtx, skipped, tc.pod)

			proc.Process(context.Background(), autoscalingCtx, st)
			eval.ProcessPendingNow(context.Background())

			proc.Process(context.Background(), autoscalingCtx, st)
			assertAttribution(t, st.PodsRemainUnschedulable[0], skipped, tc.wantRejected)
		})
	}
}

// TestFirstLoopLeavesStatusUntouched checks that before any verdicts exist, Process queues work
// for the evaluator without modifying the status.
func TestFirstLoopLeavesStatusUntouched(t *testing.T) {
	eval := newTestEvaluator(t)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())

	existingRejected := map[string]status.Reasons{"ng-other": skipReason("predicate failed in scale-up")}
	st := buildScaleUpStatus(autoscalingCtx, skipped, bigPod("big-1"))
	st.PodsRemainUnschedulable[0].RejectedNodeGroups = existingRejected

	proc.Process(context.Background(), autoscalingCtx, st)

	assert.True(t, eval.isJobEnqueued())
	assert.Equal(t, skipped, st.PodsRemainUnschedulable[0].SkippedNodeGroups)
	assert.Equal(t, existingRejected, st.PodsRemainUnschedulable[0].RejectedNodeGroups)
}

// TestPreservesExistingRejectionsAndUnevaluableNodeGroups checks that orchestrator-reported
// rejections are preserved and that node groups which cannot be evaluated (no template, not
// considered, or missing from the template registry) stay in SkippedNodeGroups.
func TestPreservesExistingRejectionsAndUnevaluableNodeGroups(t *testing.T) {
	eval := newTestEvaluator(t)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, registry := newTestContext(ngSmall(), ngBig(), testNodeGroup{id: noTemplateGroup, reason: backoffReason})

	// Keep bigNodeGroup's template on the cloud provider, but remove it from the template registry:
	// the processor must not call the cloud provider synchronously on the main loop.
	provider := autoscalingCtx.CloudProvider.(*testprovider.TestCloudProvider)
	provider.SetMachineTemplates(map[string]*framework.NodeInfo{bigNodeGroup: registry.nodeInfos[bigNodeGroup]})
	delete(registry.nodeInfos, bigNodeGroup)
	skipped["ng-not-considered"] = backoffReason

	existingReason := skipReason("predicate failed in scale-up")
	pod := bigPod("big-1")
	newStatus := func() *status.ScaleUpStatus {
		st := buildScaleUpStatus(autoscalingCtx, skipped, pod)
		st.PodsRemainUnschedulable[0].RejectedNodeGroups = map[string]status.Reasons{"ng-other": existingReason}
		return st
	}

	proc.Process(context.Background(), autoscalingCtx, newStatus())
	assert.Equal(t, 1, eval.ProcessPendingNow(context.Background()), "only ng-small should be evaluated")

	st := newStatus()
	proc.Process(context.Background(), autoscalingCtx, st)
	ns := st.PodsRemainUnschedulable[0]

	assert.Equal(t, map[string]status.Reasons{
		bigNodeGroup:        maxSizeReason,
		noTemplateGroup:     backoffReason,
		"ng-not-considered": backoffReason,
	}, ns.SkippedNodeGroups)
	assert.Len(t, ns.RejectedNodeGroups, 2)
	assert.Equal(t, existingReason, ns.RejectedNodeGroups["ng-other"])
	assert.Equal(t, "NodeResourcesFit", failingPredicate(t, ns.RejectedNodeGroups[smallNodeGroup]))
}

// TestEquivalenceGroupSharesMapsAndDoesNotMutateInputs checks that pods in the same equivalence
// group are evaluated once, share their rewritten maps, and that input maps and pods are untouched.
func TestEquivalenceGroupSharesMapsAndDoesNotMutateInputs(t *testing.T) {
	eval := newTestEvaluator(t)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())

	pods := []*apiv1.Pod{bigPod("big-1"), bigPod("big-2")}
	existingRejected := map[string]status.Reasons{"ng-other": skipReason("predicate failed in scale-up")}

	skippedBefore := maps.Clone(skipped)
	rejectedBefore := maps.Clone(existingRejected)
	podsBefore := []*apiv1.Pod{pods[0].DeepCopy(), pods[1].DeepCopy()}

	newStatus := func() *status.ScaleUpStatus {
		st := buildScaleUpStatus(autoscalingCtx, skipped, pods...)
		for i := range st.PodsRemainUnschedulable {
			st.PodsRemainUnschedulable[i].RejectedNodeGroups = existingRejected
		}
		return st
	}

	proc.Process(context.Background(), autoscalingCtx, newStatus())
	assert.Equal(t, 2, eval.ProcessPendingNow(context.Background()), "one equivalence group x two skipped node groups")

	st := newStatus()
	proc.Process(context.Background(), autoscalingCtx, st)

	for _, ns := range st.PodsRemainUnschedulable {
		assert.Equal(t, map[string]status.Reasons{bigNodeGroup: maxSizeReason}, ns.SkippedNodeGroups)
		assert.Len(t, ns.RejectedNodeGroups, 2)
		assert.Equal(t, existingRejected["ng-other"], ns.RejectedNodeGroups["ng-other"])
		assert.Equal(t, "NodeResourcesFit", failingPredicate(t, ns.RejectedNodeGroups[smallNodeGroup]))
	}
	assertGroupsShareMaps(t, st)
	assert.Equal(t, skippedBefore, skipped)
	assert.Equal(t, rejectedBefore, existingRejected)
	assert.Equal(t, podsBefore, pods)
}

// lifecycleStep describes one autoscaling loop in TestVerdictLifecycle:
//  1. Apply any updateTemplates to the template registry.
//  2. Run ScaleUpStatusProcessor.Process for unschedulablePods.
//  3. Assert each pod has its expectedRejections (and all other skipped node groups remain skipped).
//  4. If runEvaluatorAfterProcess is true, run Evaluator.ProcessPendingNow synchronously.
type lifecycleStep struct {
	updateTemplates          map[string]*apiv1.Node
	unschedulablePods        []*apiv1.Pod
	expectedRejections       map[string]map[string]string // pod name -> (node group -> failing predicate)
	runEvaluatorAfterProcess bool
}

// TestVerdictLifecycle follows verdicts across loops: which pods they are applied to, when a changed
// template is picked up, and when verdicts disappear.
func TestVerdictLifecycle(t *testing.T) {
	tests := []struct {
		name  string
		steps []lifecycleStep
	}{
		{
			// big-2 has never been evaluated, but big-1 of the same group has.
			name: "new pod of an evaluated group is served right away",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods: []*apiv1.Pod{bigPod("big-1"), bigPod("big-2")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
						"big-2": {smallNodeGroup: "NodeResourcesFit"},
					},
				},
			},
		},
		{
			// Verdicts are keyed by pod UID: big-3 alone has none, although big-1 of its group does.
			name: "status with only never-evaluated pods stays unknown",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:  []*apiv1.Pod{bigPod("big-3")},
					expectedRejections: nil,
				},
			},
		},
		{
			// ng-small gets a bigger machine type. The old verdict applies until the next evaluation finishes.
			name: "template change is picked up by the next evaluation",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					updateTemplates: map[string]*apiv1.Node{
						smallNodeGroup: templateNode("small-template", 8000, 8000, nil, nil),
					},
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:  []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: nil,
				},
			},
		},
		{
			// Every finished job replaces all published verdicts, so once a job without big-1 finishes,
			// big-1's verdicts are gone.
			name: "verdicts of pods that are gone are dropped",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:        []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:  []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: nil,
				},
			},
		},
		{
			// The second status replaces the pending job before the worker picks it up, so big-1's
			// pairs are never evaluated.
			name: "newest pending job replaces an older one",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: false,
				},
				{
					unschedulablePods:        []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections:       nil,
					runEvaluatorAfterProcess: true,
				},
				{
					// here runEvaluatorAfterProcess is false to avoid the results map update
					unschedulablePods:  []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: nil,
				},
				{
					unschedulablePods: []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections: map[string]map[string]string{
						"selector-1": {smallNodeGroup: "NodeAffinity"},
					},
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newTestEvaluator(t)
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, registry := newTestContext(ngSmall(), ngBig())

			for i, step := range tc.steps {
				for ng, node := range step.updateTemplates {
					registry.setTemplate(ng, node)
				}
				st := buildScaleUpStatus(autoscalingCtx, skipped, step.unschedulablePods...)
				proc.Process(context.Background(), autoscalingCtx, st)
				for _, ns := range st.PodsRemainUnschedulable {
					assertAttribution(t, ns, skipped, step.expectedRejections[ns.Pod.Name], "step %d, pod %s", i, ns.Pod.Name)
				}
				if step.runEvaluatorAfterProcess {
					eval.ProcessPendingNow(context.Background())
				}
			}
		})
	}
}

// TestPairBudget checks that MaxPairsPerLoop bounds the number of (pod group, skipped node group)
// pairs evaluated per loop, and that 0 means unlimited.
func TestPairBudget(t *testing.T) {
	tests := []struct {
		name         string
		maxPairs     int
		wantPairs    int
		wantRejected map[string]map[string]string // optional: checked when all groups are within budget
	}{
		{
			// 4 pairs / 2 skipped node groups = 2 of the 3 pod groups evaluated.
			name:      "budget caps evaluated pairs",
			maxPairs:  4,
			wantPairs: 4,
		},
		{
			name:      "no budget serves all groups",
			maxPairs:  0,
			wantPairs: 6,
			wantRejected: map[string]map[string]string{
				"big-1":      {smallNodeGroup: "NodeResourcesFit"},
				"big-2":      {smallNodeGroup: "NodeResourcesFit"},
				"big-3":      {smallNodeGroup: "NodeResourcesFit"},
				"selector-1": {smallNodeGroup: "NodeAffinity"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newTestEvaluator(t)
			eval.opts.MaxPairsPerLoop = tc.maxPairs
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())
			// 3 pod groups in total here: selectorPods, bigPods, smallPods.
			pods := []*apiv1.Pod{selectorPod("selector-1"), bigPod("big-1"), bigPod("big-2"), bigPod("big-3"), smallPod("small-1"), smallPod("small-2")}

			proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, pods...))
			assert.Equal(t, tc.wantPairs, eval.ProcessPendingNow(context.Background()), "predicate checks")

			st := buildScaleUpStatus(autoscalingCtx, skipped, pods...)
			proc.Process(context.Background(), autoscalingCtx, st)
			assert.Equal(t, tc.wantPairs, eval.ProcessPendingNow(context.Background()), "predicate checks on subsequent loop")
			if tc.wantRejected != nil {
				for _, ns := range st.PodsRemainUnschedulable {
					assertAttribution(t, ns, skipped, tc.wantRejected[ns.Pod.Name], "pod %s", ns.Pod.Name)
				}
			}
		})
	}
}
