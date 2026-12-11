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
	"time"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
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
// node groups failing a predicate move to RejectedNodeGroups (with a pod-free failing predicate),
// fitting node groups stay in SkippedNodeGroups with their original reasons, and cached verdicts
// are served without queueing another job.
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
			assert.False(t, eval.isJobEnqueued(), "cached verdicts should not queue another job")
			assertAttribution(t, st.PodsRemainUnschedulable[0], skipped, tc.wantRejected)
		})
	}
}

// TestFirstLoopLeavesStatusUntouched checks that before any verdicts exist, Process queues work
// for the evaluator without modifying the status or populating the cache on the main loop.
func TestFirstLoopLeavesStatusUntouched(t *testing.T) {
	eval := newTestEvaluator(t)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())

	existingRejected := map[string]status.Reasons{"ng-other": skipReason("predicate failed in scale-up")}
	st := buildScaleUpStatus(autoscalingCtx, skipped, bigPod("big-1"))
	st.PodsRemainUnschedulable[0].RejectedNodeGroups = existingRejected

	proc.Process(context.Background(), autoscalingCtx, st)

	assert.True(t, eval.isJobEnqueued())
	assert.Zero(t, eval.verdicts.size(), "nothing is evaluated on the main loop")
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
		assertPodFree(t, ns.RejectedNodeGroups[smallNodeGroup], pods)
	}
	assertGroupsShareMaps(t, st)
	assert.Equal(t, skippedBefore, skipped)
	assert.Equal(t, rejectedBefore, existingRejected)
	assert.Equal(t, podsBefore, pods)
}

// lifecycleStep describes one autoscaling loop in TestVerdictLifecycle:
//  1. Advance the fake clock by advanceClock.
//  2. Apply any updateTemplates to the template registry.
//  3. Run ScaleUpStatusProcessor.Process for unschedulablePods.
//  4. Assert each pod has its expectedRejections (and all other skipped node groups remain skipped)
//     and that eval.isJobEnqueued() matches expectPendingJob.
//  5. If runEvaluatorAfterProcess is true, run Evaluator.ProcessPendingNow synchronously and, if
//     expectedEvaluatedPairs > 0, assert the exact number of pairs evaluated.
type lifecycleStep struct {
	advanceClock             time.Duration
	updateTemplates          map[string]*apiv1.Node
	unschedulablePods        []*apiv1.Pod
	expectedRejections       map[string]map[string]string // pod name -> (node group -> failing predicate)
	expectPendingJob         bool
	runEvaluatorAfterProcess bool
	expectedEvaluatedPairs   int
}

// TestVerdictLifecycle follows cached verdicts across loops: which pods they are applied to, how
// long they are used (e.g. after a template change or TTL expiry), and how pending jobs are merged.
func TestVerdictLifecycle(t *testing.T) {
	tests := []struct {
		name      string
		setupOpts func(*EvaluatorOptions)
		steps     []lifecycleStep
	}{
		{
			// big-2 has never been evaluated, but big-1 of the same group has.
			name: "new pod of an evaluated group is served right away",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods: []*apiv1.Pod{bigPod("big-1"), bigPod("big-2")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
						"big-2": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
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
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:  []*apiv1.Pod{bigPod("big-3")},
					expectedRejections: nil,
					expectPendingJob:   true,
				},
			},
		},
		{
			// Template NodeInfos are rebuilt every loop under a new random name that is also written
			// into the hostname label. Verdicts are keyed by node group id, so they are kept.
			name: "regenerated template keeps the verdicts",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					updateTemplates: map[string]*apiv1.Node{
						smallNodeGroup: templateNode("small-template-other-name", 1000, 1000, map[string]string{apiv1.LabelHostname: "small-template-other-name"}, nil),
					},
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
			},
		},
		{
			// Verdicts are still applied a second before the TTL, and a second after it they are
			// unknown again until the worker has evaluated them again.
			name: "verdict is applied until it expires and is then evaluated again",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					advanceClock:      DefaultVerdictTTL - time.Second,
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
				{
					advanceClock:             2 * time.Second,
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
			},
		},
		{
			// ng-small gets a bigger machine type. The cache key does not capture the template, so the
			// old verdict is applied until it expires; the next evaluation uses the new template.
			name: "template change is picked up once the verdict expires",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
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
					expectPendingJob: false,
				},
				{
					advanceClock:             DefaultVerdictTTL + time.Second,
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods:  []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: nil,
					expectPendingJob:   false,
				},
			},
		},
		{
			// Neither the lookups nor the sweep after small-1's job drop big-1's day-old verdicts.
			name:      "verdicts never expire with a zero TTL",
			setupOpts: func(o *EvaluatorOptions) { o.VerdictTTL = 0 },
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					advanceClock:             24 * time.Hour,
					unschedulablePods:        []*apiv1.Pod{smallPod("small-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
				},
				{
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
			},
		},
		{
			// Two statuses in one loop with different pods (e.g. two scale-up salvo iterations): the
			// second one is merged into the pending job instead of replacing it.
			name: "pending jobs are merged",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: false,
				},
				{
					unschedulablePods:        []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
					expectedEvaluatedPairs:   4,
				},
				{
					unschedulablePods: []*apiv1.Pod{selectorPod("selector-1"), bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"selector-1": {smallNodeGroup: "NodeAffinity"},
						"big-1":      {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
			},
		},
		{
			// Salvo iterations see shrinking, overlapping sets of pods: selector-1's pairs are in both
			// jobs, but are evaluated once.
			name: "overlapping statuses evaluate each pair once",
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1"), selectorPod("selector-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: false,
				},
				{
					unschedulablePods:        []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
					expectedEvaluatedPairs:   4,
				},
			},
		},
		{
			// Existing pending pairs go first (FIFO): selector-1's pairs are cut off, so the next
			// status with selector-1 requests them again.
			name:      "merged job is bounded by MaxPairsPerLoop",
			setupOpts: func(o *EvaluatorOptions) { o.MaxPairsPerLoop = 2 },
			steps: []lifecycleStep{
				{
					unschedulablePods:        []*apiv1.Pod{bigPod("big-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: false,
				},
				{
					unschedulablePods:        []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections:       nil,
					expectPendingJob:         true,
					runEvaluatorAfterProcess: true,
					expectedEvaluatedPairs:   2,
				},
				{
					unschedulablePods: []*apiv1.Pod{bigPod("big-1")},
					expectedRejections: map[string]map[string]string{
						"big-1": {smallNodeGroup: "NodeResourcesFit"},
					},
					expectPendingJob: false,
				},
				{
					unschedulablePods:  []*apiv1.Pod{selectorPod("selector-1")},
					expectedRejections: nil,
					expectPendingJob:   true,
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval, fakeClock := newTestEvaluatorWithClock(t, tc.setupOpts)
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, registry := newTestContext(ngSmall(), ngBig())

			for i, step := range tc.steps {
				if step.advanceClock > 0 {
					advanceClock(fakeClock, step.advanceClock)
				}
				for ng, node := range step.updateTemplates {
					registry.setTemplate(ng, node)
				}
				st := buildScaleUpStatus(autoscalingCtx, skipped, step.unschedulablePods...)
				proc.Process(context.Background(), autoscalingCtx, st)
				for _, ns := range st.PodsRemainUnschedulable {
					assertAttribution(t, ns, skipped, step.expectedRejections[ns.Pod.Name], "step %d, pod %s", i, ns.Pod.Name)
				}
				assert.Equal(t, step.expectPendingJob, eval.isJobEnqueued(), "pending job after step %d", i)
				if step.runEvaluatorAfterProcess {
					evaluated := eval.ProcessPendingNow(context.Background())
					if step.expectedEvaluatedPairs > 0 {
						assert.Equal(t, step.expectedEvaluatedPairs, evaluated, "evaluated pairs after step %d", i)
					}
				}
			}
		})
	}
}

// TestPairBudget checks that MaxPairsPerLoop bounds the number of (pod group, skipped node group)
// pairs evaluated per loop, and that lifting the budget only evaluates the remaining uncached pairs.
func TestPairBudget(t *testing.T) {
	allAttributed := map[string]map[string]string{
		"big-1":      {smallNodeGroup: "NodeResourcesFit"},
		"big-2":      {smallNodeGroup: "NodeResourcesFit"},
		"big-3":      {smallNodeGroup: "NodeResourcesFit"},
		"selector-1": {smallNodeGroup: "NodeAffinity"},
	}
	tests := []struct {
		name               string
		maxPairs           int
		wantPairs          int
		wantPairsAfterLift int
	}{
		{
			// 4 pairs / 2 skipped node groups = 2 of the 3 pod groups evaluated; lifting the budget
			// evaluates only the 1 remaining group (2 pairs).
			name:               "budget caps evaluated pairs",
			maxPairs:           4,
			wantPairs:          4,
			wantPairsAfterLift: 2,
		},
		{
			name:               "no budget serves all groups",
			maxPairs:           0,
			wantPairs:          6,
			wantPairsAfterLift: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eval := newTestEvaluator(t)
			eval.opts.MaxPairsPerLoop = tc.maxPairs
			proc := NewScaleUpStatusProcessor(eval)
			autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())
			pods := []*apiv1.Pod{selectorPod("selector-1"), bigPod("big-1"), bigPod("big-2"), bigPod("big-3"), smallPod("small-1"), smallPod("small-2")}

			proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, pods...))
			assert.Equal(t, tc.wantPairs, eval.ProcessPendingNow(context.Background()), "predicate checks")

			eval.opts.MaxPairsPerLoop = 0
			proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, pods...))
			assert.Equal(t, tc.wantPairsAfterLift, eval.ProcessPendingNow(context.Background()), "predicate checks after lifting the budget")

			st := buildScaleUpStatus(autoscalingCtx, skipped, pods...)
			proc.Process(context.Background(), autoscalingCtx, st)
			assert.False(t, eval.isJobEnqueued(), "all groups should now be served from the cache")
			for _, ns := range st.PodsRemainUnschedulable {
				assertAttribution(t, ns, skipped, allAttributed[ns.Pod.Name], "pod %s after lifting the budget", ns.Pod.Name)
			}
		})
	}
}

// TestExpiredVerdictsAreSwept checks that the worker drops expired verdicts that are no longer looked
// up (e.g. because their pods are gone) and keeps the unexpired ones.
func TestExpiredVerdictsAreSwept(t *testing.T) {
	eval, fakeClock := newTestEvaluatorWithClock(t, nil)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, _ := newTestContext(ngSmall(), ngBig())

	big := bigPod("big-1")
	sel := selectorPod("selector-1")
	small := smallPod("small-1")

	proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, big))
	eval.ProcessPendingNow(context.Background())

	advanceClock(fakeClock, DefaultVerdictTTL/2)
	proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, sel))
	eval.ProcessPendingNow(context.Background())
	// 2 pods are in the cache - big-1 (not yet expired) and selector-1 - and 2 skipped node groups = 4 pairs in total.
	assert.Equal(t, 4, eval.verdicts.size())

	// Neither pod is looked up again (e.g. both are gone), so only the sweep can drop their verdicts:
	// the sweep after the next job drops the expired ones and keeps the unexpired ones.
	advanceClock(fakeClock, DefaultVerdictTTL/2+time.Second)
	proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, small))
	// small-1 pod's results are unknown, so we schedule a job for it which will produce 2 results (1 per node group)
	assert.Equal(t, 2, eval.ProcessPendingNow(context.Background()))

	// Only selector-1 (unexpired) and small-1 (new) remain; big-1's expired verdicts are gone.
	assert.ElementsMatch(t, []verdictKey{
		{podUID: sel.UID, nodeGroupId: smallNodeGroup},
		{podUID: sel.UID, nodeGroupId: bigNodeGroup},
		{podUID: small.UID, nodeGroupId: smallNodeGroup},
		{podUID: small.UID, nodeGroupId: bigNodeGroup},
	}, cachedVerdictKeys(eval))
}

// TestProcessJobSkipsAlreadyFreshPair checks that the worker does not evaluate a pair again that
// already has a fresh verdict, e.g. because it was in flight when another status requested it.
func TestProcessJobSkipsAlreadyFreshPair(t *testing.T) {
	eval := newTestEvaluator(t)
	proc := NewScaleUpStatusProcessor(eval)
	autoscalingCtx, skipped, registry := newTestContext(ngSmall(), ngBig())

	pod := bigPod("big-1")
	proc.Process(context.Background(), autoscalingCtx, buildScaleUpStatus(autoscalingCtx, skipped, pod))
	assert.Equal(t, 2, eval.ProcessPendingNow(context.Background()))

	// Manually enqueue a duplicate job for the already-fresh pair (simulating a pair that was
	// mid-flight when another salvo enqueued a job).
	tmplNI, ok := registry.GetNodeInfo(smallNodeGroup)
	assert.True(t, ok)
	eval.enqueue(&job{
		snapshotOpts: snapshotOptions{parallelism: 1},
		skippedNGTemplates: []jobNGTemplate{{
			nodeGroupId:  smallNodeGroup,
			nodeInfo:     tmplNI.DeepCopy(),
			podGroupIdxs: []int{0},
		}},
		podGroups: []jobPodGroup{{exemplarPod: pod.DeepCopy(), podUIDs: []types.UID{pod.UID}}},
		pairs:     1,
	})
	assert.Equal(t, 0, eval.ProcessPendingNow(context.Background()))
}
