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
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	schedulerconfiglatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/predicate"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/store"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

// TestNewEvaluatorFrameworkHandleCoexistsWithMainHandle checks that the evaluator's handle can be
// created next to the main handle on the same informer factory without modifying the caller's
// scheduler config, and that a nil config falls back to the defaults.
func TestNewEvaluatorFrameworkHandleCoexistsWithMainHandle(t *testing.T) {
	// Both handles share one informer factory, like in the real builder; plugins may register indexers
	// keyed by profile name, so the evaluator's handle must use a different one.
	informerFactory := informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0)
	cfg, err := schedulerconfiglatest.Default()
	assert.NoError(t, err)
	_, err = framework.NewHandle(context.Background(), informerFactory, cfg, false, false)
	assert.NoError(t, err)
	_, err = NewEvaluatorFrameworkHandle(context.Background(), informerFactory, cfg)
	assert.NoError(t, err)
	assert.Equal(t, "default-scheduler", cfg.Profiles[0].SchedulerName, "the caller's config must not be modified")

	// nil config falls back to the defaults.
	_, err = NewEvaluatorFrameworkHandle(context.Background(), informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0), nil)
	assert.NoError(t, err)
}

// TestEvaluatorLookupAndSchedule verifies that lookupAndSchedule returns empty verdicts before
// evaluation, evaluates each (pod group, template) pair on a lone-node snapshot (ignoring
// inter-pod affinity), and returns the failing predicates on the next lookup.
func TestEvaluatorLookupAndSchedule(t *testing.T) {
	opts := DefaultEvaluatorOptions()
	opts.PairsPerSecond = 0
	eval := NewEvaluator(framework.NewTestFrameworkHandleOrDie(t), opts)

	smallNode := BuildTestNode("small-template", 1000, 1000*1024*1024)
	SetNodeReadyState(smallNode, true, time.Time{})
	bigNode := BuildTestNode("big-template", 8000, 8000*1024*1024)
	SetNodeReadyState(bigNode, true, time.Time{})
	templates := []skippedNGTemplate{
		{nodeGroupId: "ng-small", nodeInfo: framework.NewTestNodeInfo(smallNode)},
		{nodeGroupId: "ng-big", nodeInfo: framework.NewTestNodeInfo(bigNode)},
	}

	bigPod := BuildTestPod("big-1", 4000, 100*1024*1024, MarkUnschedulable())
	affinityPod := BuildTestPod("affinity-1", 500, 100*1024*1024, MarkUnschedulable(), WithPodAffinity(map[string]string{"app": "db"}, apiv1.LabelHostname))
	samplePods := []*apiv1.Pod{bigPod, affinityPod}
	uids := [][]types.UID{{bigPod.UID}, {affinityPod.UID}}
	evaluable := []bool{true, true}

	// First call: no verdicts, so no known rejections yet and job is enqueued.
	rejections := eval.lookupAndSchedule(snapshotOptions{parallelism: 1}, templates, samplePods, uids, evaluable)
	assert.Equal(t, []map[string]clustersnapshot.SchedulingError{nil, nil}, rejections)
	assert.True(t, eval.isJobEnqueued())

	// Process the enqueued job -> 2 skipped NG x 2 pods = 4 evaluations.
	assert.Equal(t, 4, eval.ProcessPendingNow(context.Background()))
	assert.False(t, eval.isJobEnqueued())

	// Second call: bigPod is rejected on ng-small; affinityPod fits both because inter-pod affinity is stripped.
	rejections = eval.lookupAndSchedule(snapshotOptions{parallelism: 1}, templates, samplePods, uids, evaluable)
	assert.Len(t, rejections[0], 1)
	assert.Equal(t, "NodeResourcesFit", rejections[0]["ng-small"].FailingPredicateName())
	assert.Empty(t, rejections[1])
	// All pairs are now cached, so no new job is enqueued.
	assert.False(t, eval.isJobEnqueued())
}

// TestEvaluatorRunsConcurrentlyWithMainLoopPredicateChecks exercises the real deployment shape under
// the race detector: the evaluator goroutine runs predicate checks on its own handle while the
// "main loop" keeps running predicate checks on the main handle and scheduling jobs.
func TestEvaluatorRunsConcurrentlyWithMainLoopPredicateChecks(t *testing.T) {
	opts := DefaultEvaluatorOptions()
	opts.PairsPerSecond = 0
	eval := NewEvaluator(framework.NewTestFrameworkHandleOrDie(t), opts)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go eval.Run(ctx)

	smallNode := BuildTestNode("small-template", 1000, 1000*1024*1024)
	SetNodeReadyState(smallNode, true, time.Time{})
	bigNode := BuildTestNode("big-template", 8000, 8000*1024*1024)
	SetNodeReadyState(bigNode, true, time.Time{})
	bigNode.Labels["tier"] = "big"
	templates := []skippedNGTemplate{
		{nodeGroupId: "ng-small", nodeInfo: framework.NewTestNodeInfo(smallNode)},
		{nodeGroupId: "ng-big", nodeInfo: framework.NewTestNodeInfo(bigNode)},
	}

	mainHandle := framework.NewTestFrameworkHandleOrDie(t)
	mainSnapshot := predicate.NewPredicateSnapshot(store.NewBasicSnapshotStore(), mainHandle, false, 1, false, 0)
	mainNode := BuildTestNode("main-node", 8000, 8000*1024*1024)
	SetNodeReadyState(mainNode, true, time.Time{})
	mainNode.Labels["tier"] = "big"
	assert.NoError(t, mainSnapshot.AddNodeInfo(framework.NewTestNodeInfo(mainNode)))

	smallPod := BuildTestPod("small-1", 500, 100*1024*1024, MarkUnschedulable())
	bigPod := BuildTestPod("big-1", 4000, 100*1024*1024, MarkUnschedulable())
	selectorPod := BuildTestPod("selector-1", 500, 100*1024*1024, MarkUnschedulable())
	selectorPod.Spec.NodeSelector = map[string]string{"tier": "big"}
	stablePods := []*apiv1.Pod{smallPod, bigPod, selectorPod}
	stableUIDs := [][]types.UID{{smallPod.UID}, {bigPod.UID}, {selectorPod.UID}}
	stableEvaluable := []bool{true, true, true}

	for i := 0; i < 200; i++ {
		// Main loop work on the main handle...
		assert.Nil(t, mainSnapshot.CheckPredicates(stablePods[i%len(stablePods)], mainNode.Name))
		// ...interleaved with jobs handed to the evaluator.
		extraPod := BuildTestPod(fmt.Sprintf("pod-%d", i), int64(100+i*50), 100*1024*1024, MarkUnschedulable())
		eval.lookupAndSchedule(
			snapshotOptions{parallelism: 1},
			templates,
			append([]*apiv1.Pod{extraPod}, stablePods...),
			append([][]types.UID{{extraPod.UID}}, stableUIDs...),
			append([]bool{true}, stableEvaluable...),
		)
	}

	// Eventually every verdict for the stable pods is known and consistent.
	assert.Eventually(t, func() bool {
		rejections := eval.lookupAndSchedule(snapshotOptions{parallelism: 1}, templates, stablePods, stableUIDs, stableEvaluable)
		return len(rejections[0]) == 0 && len(rejections[1]) == 1 && len(rejections[2]) == 1
	}, 10*time.Second, 10*time.Millisecond)
}
