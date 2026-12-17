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
// The main loop (ScaleUpStatusProcessor) only looks verdicts up in a cache and hands unknown
// (pod group, node group) pairs to the Evaluator, a single background goroutine with its own
// scheduler framework handle. Verdicts become visible one loop after a pair is first seen; until
// then the node group is left in NoScaleUpInfo.SkippedNodeGroups, which is exactly the behaviour
// without the feature.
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
	"k8s.io/utils/clock"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/predicate"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/store"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
)

const (
	// DefaultVerdictTTL is how long a verdict is used before it is dropped and evaluated again. The
	// cache key only captures the pod and the node group, so changes to the node group's template or
	// to informer-backed predicate inputs (e.g. PVC/PV binding state) are picked up once the verdict
	// expires.
	DefaultVerdictTTL = 30 * time.Minute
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
	// VerdictTTL is how long a verdict is used before it is dropped; the next loop that asks for the
	// pair has it evaluated again. Zero or negative means verdicts never expire.
	VerdictTTL time.Duration
	// MaxPairsPerLoop is the maximum number of (pod group, skipped node group) pairs the processor
	// considers in one loop. Zero or negative means unlimited.
	MaxPairsPerLoop int
	// PairsPerSecond rate-limits the background worker. Zero or negative means unlimited.
	PairsPerSecond float64
	// Clock is used for verdict expiry; nil means the real clock.
	Clock clock.PassiveClock
}

// DefaultEvaluatorOptions returns the production defaults.
func DefaultEvaluatorOptions() EvaluatorOptions {
	return EvaluatorOptions{
		VerdictTTL:      DefaultVerdictTTL,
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

// jobPodGroup is one pod equivalence group to evaluate: a private copy of the exemplar pod with
// inter-pod affinity already stripped, and the UIDs of the group's pods (they all get the
// exemplar's verdict).
type jobPodGroup struct {
	exemplarPod *apiv1.Pod
	podUIDs     []types.UID
}

// jobNGTemplate is one skipped node group to evaluate: its id, a private copy of the template
// NodeInfo and the indices (into job.podGroups) of the pod groups to check against it.
type jobNGTemplate struct {
	nodeGroupId  string
	nodeInfo     *framework.NodeInfo
	podGroupIdxs []int
}

// job is the unit of work handed from the main loop to the worker. Everything it references is
// owned by the job (deep copies), so the worker never shares mutable state with the main loop.
type job struct {
	snapshotOpts       snapshotOptions
	podGroups          []jobPodGroup
	skippedNGTemplates []jobNGTemplate
	pairs              int
}

type jobMerger struct {
	merged          *job
	maxPairs        int
	podGroupIndex   map[types.UID]int
	ngTemplateIndex map[string]int
	seen            map[verdictKey]bool
}

func (m *jobMerger) existingNodeGroupIndexOrNew(ngTemplate jobNGTemplate) int {
	if idx, found := m.ngTemplateIndex[ngTemplate.nodeGroupId]; found {
		return idx
	}
	idx := len(m.merged.skippedNGTemplates)
	m.ngTemplateIndex[ngTemplate.nodeGroupId] = idx
	m.merged.skippedNGTemplates = append(m.merged.skippedNGTemplates, jobNGTemplate{
		nodeGroupId: ngTemplate.nodeGroupId,
		nodeInfo:    ngTemplate.nodeInfo,
	})
	return idx
}

func (m *jobMerger) existingPodGroupIndexOrNew(podUID types.UID, podGroup jobPodGroup) int {
	if idx, found := m.podGroupIndex[podUID]; found {
		return idx
	}
	idx := len(m.merged.podGroups)
	m.podGroupIndex[podUID] = idx
	m.merged.podGroups = append(m.merged.podGroups, podGroup)
	return idx
}

func (m *jobMerger) add(src *job) {
	for _, ngTemplate := range src.skippedNGTemplates {
		for _, podGroupIdx := range ngTemplate.podGroupIdxs {
			if m.maxPairs > 0 && m.merged.pairs >= m.maxPairs {
				return
			}
			group := src.podGroups[podGroupIdx]
			podUID := group.exemplarPod.UID
			pair := verdictKey{podUID: podUID, nodeGroupId: ngTemplate.nodeGroupId}
			if m.seen[pair] {
				continue
			}
			m.seen[pair] = true
			ngIdx := m.existingNodeGroupIndexOrNew(ngTemplate)
			mergedPodGroupIdx := m.existingPodGroupIndexOrNew(podUID, group)
			m.merged.skippedNGTemplates[ngIdx].podGroupIdxs = append(m.merged.skippedNGTemplates[ngIdx].podGroupIdxs, mergedPodGroupIdx)
			m.merged.pairs++
		}
	}
}

// mergeJobs returns a job with the pairs of first, followed by the pairs of second that first does not
// contain yet, so that first's pairs are evaluated first. Templates are merged by node group, keeping
// first's template NodeInfo. The result holds at most maxPairs pairs (zero or negative means unlimited)
// and shares the inputs' groups and NodeInfos, which jobs never modify. Either input may be nil.
func mergeJobs(first, second *job, maxPairs int) *job {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	estPairs := first.pairs + second.pairs
	if maxPairs > 0 && estPairs > maxPairs {
		estPairs = maxPairs
	}
	m := &jobMerger{
		merged:          &job{snapshotOpts: first.snapshotOpts},
		maxPairs:        maxPairs,
		podGroupIndex:   make(map[types.UID]int, len(first.podGroups)+len(second.podGroups)),
		ngTemplateIndex: make(map[string]int, len(first.skippedNGTemplates)+len(second.skippedNGTemplates)),
		seen:            make(map[verdictKey]bool, estPairs),
	}
	m.add(first)
	m.add(second)
	return m.merged
}

// Evaluator answers "could this pod equivalence group schedule on that skipped node group?" off
// the main autoscaling loop. See the package documentation.
//
// Hand-off: every processed status hands over one job holding each of its pairs that is still unknown
// (never evaluated, or expired) once, grouped by template. Several statuses can be processed per loop
// (e.g. one per scale-up salvo iteration) with different pods, so a new job is merged behind any
// existing pending one (FIFO, deduplicated, bounded by MaxPairsPerLoop) instead of replacing it. A
// running job runs to completion before the worker picks up the next pending job. Pairs cut off by
// MaxPairsPerLoop stay unknown, so the next loop requests them again. Whatever the worker finished
// is in the cache.
//
// Verdict lifecycle: evaluated once, applied on every loop that asks for it and dropped once it is
// older than VerdictTTL, after which the next loop that asks for the pair has it evaluated again.
type Evaluator struct {
	fwHandle *framework.Handle
	opts     EvaluatorOptions
	limiter  flowcontrol.RateLimiter
	clock    clock.PassiveClock
	verdicts *verdictCache

	// mu guards the pending job. It is never nested with verdicts.mu, so job hand-off cannot block
	// main-loop cache lookups or worker stores.
	mu      sync.Mutex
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
	c := opts.Clock
	if c == nil {
		c = clock.RealClock{}
	}
	return &Evaluator{
		fwHandle: fwHandle,
		opts:     opts,
		limiter:  limiter,
		clock:    c,
		verdicts: newVerdictCache(opts.VerdictTTL),
		wake:     make(chan struct{}, 1),
	}
}

// Run processes jobs until ctx is cancelled. It must run in its own goroutine.
func (e *Evaluator) Run(ctx context.Context) {
	var sweepCh <-chan time.Time
	if e.opts.VerdictTTL > 0 {
		ticker := time.NewTicker(sweepInterval)
		defer ticker.Stop()
		sweepCh = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.wake:
			e.ProcessPendingNow(ctx)
		case <-sweepCh:
			e.evictExpired(e.clock.Now())
		}
	}
}

// ProcessPendingNow synchronously evaluates all pending jobs on the calling goroutine, drops expired
// verdicts and returns the number of pairs evaluated. Run uses it; tests and benchmarks can call it
// directly.
func (e *Evaluator) ProcessPendingNow(ctx context.Context) int {
	evaluated := 0
	for j := e.takePending(); j != nil; j = e.takePending() {
		evaluated += e.processJob(ctx, j)
		// Sweep inside the drain loop as well so expired verdicts are dropped even under continuous
		// load, when a new job arrives before the current one finishes.
		e.evictExpired(e.clock.Now())
	}
	e.evictExpired(e.clock.Now())
	return evaluated
}

func (e *Evaluator) evictExpired(now time.Time) int {
	return e.verdicts.evictExpired(now)
}

func (e *Evaluator) enqueue(j *job) {
	e.mu.Lock()
	if e.pending == nil {
		e.pending = j
		klog.V(4).InfoS("Skipped node groups evaluator: no pending job, enqueuing a new one", "pairs", j.pairs, "templates", len(j.skippedNGTemplates), "groups", len(j.podGroups))
	} else {
		e.pending = mergeJobs(e.pending, j, e.opts.MaxPairsPerLoop) // Existing pending pairs first (FIFO).
		klog.V(4).InfoS("Skipped node groups evaluator: merged job into pending job", "pairs", e.pending.pairs, "templates", len(e.pending.skippedNGTemplates), "groups", len(e.pending.podGroups))
	}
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
// private snapshot, check every requested group against it, remove it again. Each predicate check
// therefore sees a one-node snapshot, so its cost depends neither on the cluster nor on the number
// of skipped node groups, and every node group is judged in isolation.
func (e *Evaluator) processJob(ctx context.Context, j *job) int {
	logger := klog.FromContext(ctx)
	start := e.clock.Now()
	snapshot := e.newSnapshot(j.snapshotOpts)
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
		for _, podGroupIdx := range ngTemplate.podGroupIdxs {
			group := j.podGroups[podGroupIdx]
			if e.verdicts.areAllFresh(group.podUIDs, ngTemplate.nodeGroupId, e.clock.Now()) {
				continue
			}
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
			e.verdicts.store(group.podUIDs, ngTemplate.nodeGroupId, schedErr, e.clock.Now())
			evaluated++
		}
		if err := snapshot.RemoveNodeInfo(ctx, nodeName); err != nil {
			logger.Error(err, "Skipped node groups evaluator: failed to remove template NodeInfo from snapshot, recreating it", "nodeGroupId", ngTemplate.nodeGroupId)
			snapshot = e.newSnapshot(j.snapshotOpts)
		}
	}
	logger.V(4).Info("Skipped node groups evaluator: job done", "pairs", evaluated, "templates", len(j.skippedNGTemplates), "groups", len(j.podGroups), "cacheEntries", e.verdicts.size(), "duration", e.clock.Since(start))
	return evaluated
}

// lookupAndSchedule resolves the rejected node groups per pod equivalence group from the cache and
// hands the unknown pairs (never evaluated, or expired) to the worker as one job. It runs on the
// main loop and does no predicate evaluation itself. Groups flagged as not evaluable are neither
// looked up nor enqueued. A group's verdict is the cached verdict of any of its pods: all pods of
// an equivalence group get the same verdict, so new replicas of a known group are served right away.
func (e *Evaluator) lookupAndSchedule(opts snapshotOptions, skippedNGTemplates []skippedNGTemplate, samplePodsPerGroup []*apiv1.Pod, podUIDsPerEg [][]types.UID, evaluableEgs []bool) []map[string]clustersnapshot.SchedulingError {
	knownPodNodeGroupRejections, unknownByNGTemplate, unknown := e.verdicts.lookupGroups(skippedNGTemplates, podUIDsPerEg, evaluableEgs, e.clock.Now())
	if unknown == 0 {
		return knownPodNodeGroupRejections
	}

	// Build the job from private copies: the worker must not share the registry's NodeInfos (they
	// can be reused and mutated by node info providers in the next loop) or the pods.
	j := &job{
		snapshotOpts: opts,
		podGroups:    make([]jobPodGroup, len(samplePodsPerGroup)),
		pairs:        unknown,
	}
	for ngIdx, egIdxs := range unknownByNGTemplate {
		if len(egIdxs) == 0 {
			continue
		}
		for _, egIdx := range egIdxs {
			if j.podGroups[egIdx].exemplarPod == nil {
				podCopy := samplePodsPerGroup[egIdx].DeepCopy()
				podCopy.Spec.Affinity = stripPodAffinity(podCopy.Spec.Affinity)
				j.podGroups[egIdx] = jobPodGroup{exemplarPod: podCopy, podUIDs: slices.Clone(podUIDsPerEg[egIdx])}
			}
		}
		j.skippedNGTemplates = append(j.skippedNGTemplates, jobNGTemplate{
			nodeGroupId:  skippedNGTemplates[ngIdx].nodeGroupId,
			nodeInfo:     skippedNGTemplates[ngIdx].nodeInfo.DeepCopy(),
			podGroupIdxs: egIdxs,
		})
	}
	e.enqueue(j)
	return knownPodNodeGroupRejections
}
