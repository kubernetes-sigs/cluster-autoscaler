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

// Package skippednodegroups attributes node groups that were skipped during scale-up (e.g. in
// backoff or at max size) to the unschedulable pod equivalence groups that could actually use
// them, without doing any of that work on the main autoscaling loop.
//
// The main loop (ScaleUpStatusProcessor) only looks verdicts up in the latest published results
// and hands all current (pod group, skipped node group) pairs to the Evaluator, a single
// background goroutine with its own scheduler framework handle. Verdicts become visible one loop
// after a pair is first seen; until then the node group is left in NoScaleUpInfo.SkippedNodeGroups,
// which is exactly the behaviour without the feature.
package skippednodegroups

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/util/flowcontrol"
	"k8s.io/klog/v2"
	schedulerconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerconfiglatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/predicate"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/store"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

const (
	// DefaultMaxPairsPerLoop bounds the (pod group, skipped node group) pairs considered per loop,
	// and with it main-loop lookup work and the size of a single job. Pod groups beyond the budget
	// keep the plain skipped list, i.e. the output without this feature.
	DefaultMaxPairsPerLoop = 200_000
	// DefaultPairsPerSecond throttles the worker so that it never monopolises a core; at roughly
	// 15us per predicate check this is ~30% of one core while a job is being processed.
	DefaultPairsPerSecond = 20_000

	// evaluatorProfileSuffix is appended to the scheduler profile name of the evaluator's handle.
	evaluatorProfileSuffix = "-skipped-node-groups-evaluator"
)

// EvaluatorOptions configures the Evaluator.
type EvaluatorOptions struct {
	// MaxPairsPerLoop is the maximum number of (pod group, skipped node group) pairs the processor
	// considers in one loop. Zero or negative means unlimited.
	MaxPairsPerLoop int
	// PairsPerSecond rate-limits the background worker. Zero or negative means unlimited.
	PairsPerSecond float64
}

// DefaultEvaluatorOptions returns the production defaults.
func DefaultEvaluatorOptions() EvaluatorOptions {
	return EvaluatorOptions{
		MaxPairsPerLoop: DefaultMaxPairsPerLoop,
		PairsPerSecond:  DefaultPairsPerSecond,
	}
}

// NewEvaluatorFrameworkHandle builds the scheduler framework handle dedicated to the Evaluator.
// Predicate checks swap framework.Handle.DelegatingLister for the duration of a run, so a handle
// must never be shared between goroutines; the Evaluator therefore gets its own, configured like
// the main one (same informers and scheduler config) but under a distinct profile name: plugins
// may register informer indexers keyed by profile name, so a second framework on the shared
// informer factory must not reuse the main profile's name. Plugins do not use the profile name
// for predicate decisions.
//
// DRA and CSINode-aware scheduling are not enabled yet, neither on this handle nor on the
// Evaluator's snapshot: pods using DRA can be attributed incorrectly and CSI volume limits are
// not checked.
func NewEvaluatorFrameworkHandle(ctx context.Context, informerFactory informers.SharedInformerFactory, schedConfig *schedulerconfig.KubeSchedulerConfiguration) (*framework.Handle, error) {
	cfg := schedConfig
	if cfg == nil {
		var err error
		if cfg, err = schedulerconfiglatest.Default(); err != nil {
			return nil, fmt.Errorf("couldn't create default scheduler config: %w", err)
		}
	} else {
		cfg = cfg.DeepCopy()
	}
	for i := range cfg.Profiles {
		cfg.Profiles[i].SchedulerName += evaluatorProfileSuffix
	}
	return framework.NewHandle(ctx, informerFactory, cfg, false, false)
}

// snapshotOptions carries the AutoscalingContext knobs needed to build a PredicateSnapshot.
type snapshotOptions struct {
	parallelism     int
	verbosityOffset int
}

// skippedNGTemplate pairs a skipped node group id with its template NodeInfo.
type skippedNGTemplate struct {
	nodeGroupId string
	nodeInfo    *framework.NodeInfo
}

// jobPodGroup is one pod equivalence group to evaluate: a private copy of the exemplar pod (with
// inter-pod affinity already stripped) and the UIDs of all pods in the group.
type jobPodGroup struct {
	exemplarPod *apiv1.Pod
	podUIDs     []types.UID
}

// jobNGTemplate is one skipped node group to evaluate: its id and a private copy of its template
// NodeInfo.
type jobNGTemplate struct {
	nodeGroupId string
	nodeInfo    *framework.NodeInfo
}

// job is the unit of work handed from the main loop to the worker. Everything it references is
// owned by the job (deep copies), so the worker never shares mutable state with the main loop.
type job struct {
	snapshotOpts       snapshotOptions
	podGroups          []jobPodGroup
	skippedNGTemplates []jobNGTemplate
}

// Evaluator answers "could this pod equivalence group schedule on that skipped node group?" off
// the main autoscaling loop. See the package documentation.
//
// Hand-off: each loop hands over one job with all of its pairs. A newer job replaces a pending
// (not yet started) one, so the worker always evaluates the most recent loop and can never fall
// behind; a job that is already running is finished first.
//
// Results: the verdicts of the last finished job replace the previous ones as a whole, so verdicts
// of pods that are gone or of node groups that are no longer skipped disappear with the next job,
// and a changed template is picked up by the next job.
type Evaluator struct {
	fwHandle *framework.Handle
	opts     EvaluatorOptions
	limiter  flowcontrol.RateLimiter

	mu      sync.Mutex
	results map[verdictKey]clustersnapshot.SchedulingError
	pending *job
	wake    chan struct{}
}

// NewEvaluator creates an Evaluator using the given scheduler framework handle, which must be
// dedicated to it (see NewEvaluatorFrameworkHandle).
func NewEvaluator(fwHandle *framework.Handle, opts EvaluatorOptions) *Evaluator {
	var limiter flowcontrol.RateLimiter
	if opts.PairsPerSecond > 0 {
		// Cap the burst to ~100ms of pairs so idle-to-busy transitions do not burn a full core
		// for an entire second.
		burst := max(1, int(opts.PairsPerSecond/10))
		limiter = flowcontrol.NewTokenBucketRateLimiter(float32(opts.PairsPerSecond), burst)
	}
	return &Evaluator{
		fwHandle: fwHandle,
		opts:     opts,
		limiter:  limiter,
		results:  make(map[verdictKey]clustersnapshot.SchedulingError),
		wake:     make(chan struct{}, 1),
	}
}

// Run processes jobs until ctx is cancelled. It must run in its own goroutine.
func (e *Evaluator) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.wake:
			e.ProcessPendingNow(ctx)
		}
	}
}

// ProcessPendingNow synchronously evaluates all pending jobs on the calling goroutine and returns
// the number of pairs evaluated. Run uses it; tests and benchmarks can call it directly.
func (e *Evaluator) ProcessPendingNow(ctx context.Context) int {
	evaluated := 0
	for j := e.takePending(); j != nil; j = e.takePending() {
		evaluated += e.processJob(ctx, j)
	}
	return evaluated
}

func (e *Evaluator) enqueue(j *job) {
	e.mu.Lock()
	e.pending = j // Newest status wins.
	e.mu.Unlock()
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Evaluator) takePending() *job {
	e.mu.Lock()
	defer e.mu.Unlock()
	j := e.pending
	e.pending = nil
	return j
}

func (e *Evaluator) isJobEnqueued() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pending != nil
}

func (e *Evaluator) newSnapshot(opts snapshotOptions) *predicate.PredicateSnapshot {
	return predicate.NewPredicateSnapshot(store.NewBasicSnapshotStore(), e.fwHandle, false, opts.parallelism, false, opts.verbosityOffset)
}

// processJob evaluates the job's pairs one template at a time: add the template node to the
// private snapshot, check every group against it, remove it again. Each predicate check therefore
// sees a one-node snapshot, so its cost depends neither on the cluster nor on the number of
// skipped node groups, and every node group is judged in isolation. The verdicts are published
// together once the whole job is done; a cancelled job publishes nothing.
func (e *Evaluator) processJob(ctx context.Context, j *job) int {
	logger := klog.FromContext(ctx)
	start := time.Now()
	snapshot := e.newSnapshot(j.snapshotOpts)
	results := make(map[verdictKey]clustersnapshot.SchedulingError)
	evaluated := 0
	for _, ngTemplate := range j.skippedNGTemplates {
		if ctx.Err() != nil {
			return evaluated
		}
		nodeName := ngTemplate.nodeInfo.Node().Name
		if err := snapshot.AddNodeInfo(ngTemplate.nodeInfo); err != nil {
			logger.Error(err, "Skipped node groups evaluator: failed to add template NodeInfo to snapshot", "nodeGroupId", ngTemplate.nodeGroupId)
			continue
		}
		for _, group := range j.podGroups {
			if e.limiter != nil {
				if err := e.limiter.Wait(ctx); err != nil {
					return evaluated
				}
			} else if ctx.Err() != nil {
				return evaluated
			}
			schedErr := snapshot.CheckPredicates(group.exemplarPod, nodeName)
			// We store the verdict per each pod since the equivalence group building process is not reliable across the loops
			// and we want to ensure that we are able to regenerate the podgroup results across multiple loops even if exemplarPod is not longer here.
			// Will be addressed later by storing verdicts per podGroupSignature instead of individual podUIDs.
			for _, uid := range group.podUIDs {
				results[verdictKey{podUID: uid, nodeGroupId: ngTemplate.nodeGroupId}] = schedErr
			}
			evaluated++
		}
		if err := snapshot.RemoveNodeInfo(ctx, nodeName); err != nil {
			logger.Error(err, "Skipped node groups evaluator: failed to remove template NodeInfo from snapshot, recreating it", "nodeGroupId", ngTemplate.nodeGroupId)
			snapshot = e.newSnapshot(j.snapshotOpts)
		}
	}
	e.mu.Lock()
	e.results = results
	e.mu.Unlock()
	logger.V(4).Info("Skipped node groups evaluator: job done", "pairs", evaluated, "templates", len(j.skippedNGTemplates), "groups", len(j.podGroups), "duration", time.Since(start))
	return evaluated
}

// lookupAndSchedule resolves the rejected node groups per pod equivalence group from the latest
// published verdicts and hands all current pairs to the worker as one job. It runs on the main loop
// and does no predicate evaluation itself. A group's verdict is taken from the first of its pods that
// has one: all pods of an equivalence group get the same verdict, so new replicas of a known group
// are served right away. Groups flagged as not evaluable are neither looked up nor enqueued.
func (e *Evaluator) lookupAndSchedule(opts snapshotOptions, skippedNGTemplates []skippedNGTemplate, samplePodsPerGroup []*apiv1.Pod, podUIDsPerEg [][]types.UID, evaluableEgs []bool) []map[string]clustersnapshot.SchedulingError {
	knownPodNodeGroupRejections := e.lookupGroups(skippedNGTemplates, podUIDsPerEg, evaluableEgs)

	// Build the job from private copies: the worker must not share the registry's NodeInfos (they
	// can be reused and mutated by node info providers in the next loop) or the pods. Inter-pod
	// affinity is stripped on this single DeepCopy instead of eagerly on the main loop.
	j := &job{snapshotOpts: opts}
	for egIdx, pod := range samplePodsPerGroup {
		if !evaluableEgs[egIdx] {
			continue
		}
		podCopy := pod.DeepCopy()
		podCopy.Spec.Affinity = stripPodAffinity(podCopy.Spec.Affinity)
		j.podGroups = append(j.podGroups, jobPodGroup{exemplarPod: podCopy, podUIDs: slices.Clone(podUIDsPerEg[egIdx])})
	}
	if len(j.podGroups) == 0 {
		return knownPodNodeGroupRejections
	}
	for _, tmpl := range skippedNGTemplates {
		j.skippedNGTemplates = append(j.skippedNGTemplates, jobNGTemplate{nodeGroupId: tmpl.nodeGroupId, nodeInfo: tmpl.nodeInfo.DeepCopy()})
	}
	e.enqueue(j)
	return knownPodNodeGroupRejections
}

// lookupGroups returns the known rejected node groups per pod equivalence group from the latest
// published verdicts.
func (e *Evaluator) lookupGroups(skippedNGTemplates []skippedNGTemplate, podUIDsPerEg [][]types.UID, evaluableEgs []bool) []map[string]clustersnapshot.SchedulingError {
	knownPodNodeGroupRejections := make([]map[string]clustersnapshot.SchedulingError, len(podUIDsPerEg))

	e.mu.Lock()
	defer e.mu.Unlock()
	for egIdx, uids := range podUIDsPerEg {
		if !evaluableEgs[egIdx] {
			continue
		}
		for _, skippedNGTemplate := range skippedNGTemplates {
			for _, uid := range uids {
				if schedErr, found := e.results[verdictKey{podUID: uid, nodeGroupId: skippedNGTemplate.nodeGroupId}]; found && schedErr != nil {
					if knownPodNodeGroupRejections[egIdx] == nil {
						knownPodNodeGroupRejections[egIdx] = make(map[string]clustersnapshot.SchedulingError)
					}
					knownPodNodeGroupRejections[egIdx][skippedNGTemplate.nodeGroupId] = schedErr
					break
				}
			}
		}
	}
	return knownPodNodeGroupRejections
}
