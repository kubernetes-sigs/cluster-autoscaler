/*
Copyright 2022 The Kubernetes Authors.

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

package scheduling

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestTrySchedulePods(t *testing.T) {
	testCases := []struct {
		desc            string
		nodes           []*apiv1.Node
		pods            []*apiv1.Pod
		newPods         []*apiv1.Pod
		hints           map[*apiv1.Pod]string
		acceptableNodes func(*framework.NodeInfo) bool
		wantStatuses    []Status
		wantErr         bool
		contextDeadline time.Duration
	}{
		{
			desc: "two new pods, two nodes",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p2", 800, 500000),
				BuildTestPod("p3", 500, 500000),
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 800, 500000), NodeName: "n2"},
				{Pod: BuildTestPod("p3", 500, 500000), NodeName: "n1"},
			},
		},

		{
			desc: "hinted Node no longer in the cluster doesn't cause an error",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p2", 800, 500000),
				BuildTestPod("p3", 500, 500000),
			},
			hints:           map[*apiv1.Pod]string{BuildTestPod("p2", 800, 500000): "non-existing-node"},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 800, 500000), NodeName: "n2"},
				{Pod: BuildTestPod("p3", 500, 500000), NodeName: "n1"},
			},
		},
		{
			desc: "three new pods, two nodes, no fit",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p2", 800, 500000),
				BuildTestPod("p3", 500, 500000),
				BuildTestPod("p4", 700, 500000),
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 800, 500000), NodeName: "n2"},
				{Pod: BuildTestPod("p3", 500, 500000), NodeName: "n1"},
			},
		},
		{
			desc: "no new pods, two nodes",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods:         []*apiv1.Pod{},
			acceptableNodes: ScheduleAnywhere,
		},
		{
			desc: "two nodes, but only one acceptable",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p2", 500, 500000),
				BuildTestPod("p3", 500, 500000),
			},
			acceptableNodes: singleNodeOk("n2"),
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 500, 500000), NodeName: "n2"},
				{Pod: BuildTestPod("p3", 500, 500000), NodeName: "n2"},
			},
		},
		{
			desc: "two nodes, but only one acceptable, no fit",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
			},
			pods: []*apiv1.Pod{
				buildScheduledPod("p1", 300, 500000, "n1"),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p2", 500, 500000),
				BuildTestPod("p3", 500, 500000),
			},
			acceptableNodes: singleNodeOk("n1"),
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 500, 500000), NodeName: "n1"},
			},
		},
		{
			desc: "hinted pods are prioritized",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p1-high", 1100, 1000000, WithPodPriority(100)),
				BuildTestPod("p2-low-not-hinted", 800, 1000000, WithPodPriority(10)),
				BuildTestPod("p2-low-hinted", 800, 1000000, WithPodPriority(10)),
			},
			hints: map[*apiv1.Pod]string{
				BuildTestPod("p2-low-hinted", 800, 1000000, WithPodPriority(10)): "n1",
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2-low-hinted", 800, 1000000, WithPodPriority(10)), NodeName: "n1"},
			},
		},
		{
			desc: "higher priority pods are prioritized",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
				buildReadyNode("n2", 1000, 2000000),
				buildReadyNode("n3", 1500, 2000000),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p1-low", 800, 1000000),
				BuildTestPod("p2-high", 800, 1000000, WithPodPriority(100)),
				BuildTestPod("p3-highest", 1100, 1000000, WithPodPriority(1000)),
			},
			hints: map[*apiv1.Pod]string{
				BuildTestPod("p1-low", 800, 1000000):                             "n1",
				BuildTestPod("p2-high", 800, 1000000, WithPodPriority(100)):      "n1",
				BuildTestPod("p3-highest", 1100, 1000000, WithPodPriority(1000)): "n1",
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p3-highest", 1100, 1000000, WithPodPriority(1000)), NodeName: "n3"},
				{Pod: BuildTestPod("p2-high", 800, 1000000, WithPodPriority(100)), NodeName: "n1"},
				{Pod: BuildTestPod("p1-low", 800, 1000000), NodeName: "n2"},
			},
		},
		{
			desc: "first schedule pods with working hints and next schedule pods without hints for the remaining capacity while preserving the input pod order",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 2100, 4000000),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p1", 500, 1000000),
				BuildTestPod("p2", 500, 1000000),
				BuildTestPod("p3", 500, 1000000),
				BuildTestPod("p4", 500, 1000000),
				BuildTestPod("p5", 500, 1000000),
				BuildTestPod("p6", 500, 1000000),
			},
			hints: map[*apiv1.Pod]string{
				BuildTestPod("p2", 500, 1000000): "n1",
				BuildTestPod("p5", 500, 1000000): "n1",
				BuildTestPod("p6", 500, 1000000): "n2",
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses: []Status{
				{Pod: BuildTestPod("p2", 500, 1000000), NodeName: "n1"},
				{Pod: BuildTestPod("p5", 500, 1000000), NodeName: "n1"},
				{Pod: BuildTestPod("p1", 500, 1000000), NodeName: "n1"},
				{Pod: BuildTestPod("p3", 500, 1000000), NodeName: "n1"},
			},
		},
		{
			desc: "no simulations when context exceeded",
			nodes: []*apiv1.Node{
				buildReadyNode("n1", 1000, 2000000),
			},
			newPods: []*apiv1.Pod{
				BuildTestPod("p1", 800, 500000),
			},
			acceptableNodes: ScheduleAnywhere,
			wantStatuses:    nil,
			contextDeadline: -2 * time.Minute,
		},
	}

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.desc, func(t *testing.T) {
			t.Parallel()
			clusterSnapshot := testsnapshot.NewTestSnapshotOrDie(t)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, clusterSnapshot, tc.nodes, tc.pods)
			s := NewHintingSimulator()

			for pod, nodeName := range tc.hints {
				s.hints.Set(HintKeyFromPod(pod), nodeName)
			}

			ctx := context.Background()
			var cancel context.CancelFunc
			if tc.contextDeadline.Abs() > 0 {
				ctx, cancel = context.WithTimeout(ctx, tc.contextDeadline)
				defer cancel()
			}

			schedulingResult, err := s.TrySchedulePods(ctx, clusterSnapshot, tc.newPods, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: tc.acceptableNodes})
			if tc.wantErr {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)
			assert.Equal(t, tc.wantStatuses, schedulingResult.Statuses)

			numScheduled := countPods(t, clusterSnapshot)
			assert.Equal(t, len(tc.pods)+len(tc.wantStatuses), numScheduled)
			s.DropOldHints()
			// Check if new hints match actually scheduled node names.
			for _, status := range tc.wantStatuses {
				hintedNode, found := s.hints.Get(HintKeyFromPod(status.Pod))
				assert.True(t, found)
				actualNode := nodeNameForPod(t, clusterSnapshot, status.Pod.Name)
				assert.Equal(t, hintedNode, actualNode)
			}
		})
	}
}

func TestPodSchedulesOnHintedNode(t *testing.T) {
	testCases := []struct {
		desc      string
		nodeNames []string
		podNodes  map[string]string
	}{
		{
			desc:      "single hint",
			nodeNames: []string{"n1", "n2", "n3"},
			podNodes:  map[string]string{"p1": "n2"},
		},
		{
			desc:      "all on one node",
			nodeNames: []string{"n1", "n2", "n3"},
			podNodes: map[string]string{
				"p1": "n2",
				"p2": "n2",
				"p3": "n2",
			},
		},
		{
			desc:      "spread across nodes",
			nodeNames: []string{"n1", "n2", "n3"},
			podNodes: map[string]string{
				"p1": "n1",
				"p2": "n2",
				"p3": "n3",
			},
		},
		{
			desc:      "lots of pods",
			nodeNames: []string{"n1", "n2", "n3"},
			podNodes: map[string]string{
				"p1": "n1",
				"p2": "n1",
				"p3": "n1",
				"p4": "n2",
				"p5": "n2",
				"p6": "n2",
				"p7": "n3",
				"p8": "n3",
				"p9": "n3",
			},
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.desc, func(t *testing.T) {
			t.Parallel()
			clusterSnapshot := testsnapshot.NewTestSnapshotOrDie(t)
			nodes := make([]*apiv1.Node, 0, len(tc.nodeNames))
			for _, n := range tc.nodeNames {
				nodes = append(nodes, buildReadyNode(n, 9999, 9999))
			}
			clustersnapshot.InitializeClusterSnapshotOrDie(t, clusterSnapshot, nodes, []*apiv1.Pod{})
			pods := make([]*apiv1.Pod, 0, len(tc.podNodes))
			s := NewHintingSimulator()
			var expectedStatuses []Status
			for p, n := range tc.podNodes {
				pod := BuildTestPod(p, 1, 1)
				pods = append(pods, pod)
				s.hints.Set(HintKeyFromPod(pod), n)
				expectedStatuses = append(expectedStatuses, Status{Pod: pod, NodeName: n})
			}
			schedulingResult, err := s.TrySchedulePods(context.Background(), clusterSnapshot, pods, false, clustersnapshot.SchedulingOptions{})
			assert.NoError(t, err)
			assert.Equal(t, expectedStatuses, schedulingResult.Statuses)

			for p, hinted := range tc.podNodes {
				actual := nodeNameForPod(t, clusterSnapshot, p)
				assert.Equal(t, hinted, actual)
			}
		})
	}
}

func buildReadyNode(name string, cpu, mem int64) *apiv1.Node {
	n := BuildTestNode(name, cpu, mem)
	SetNodeReadyState(n, true, time.Time{})
	return n
}

func buildScheduledPod(name string, cpu, mem int64, nodeName string) *apiv1.Pod {
	p := BuildTestPod(name, cpu, mem)
	p.Spec.NodeName = nodeName
	return p
}

func countPods(t *testing.T, clusterSnapshot clustersnapshot.ClusterSnapshot) int {
	t.Helper()
	count := 0
	nis, err := clusterSnapshot.ListNodeInfos()
	assert.NoError(t, err)
	for _, ni := range nis {
		count += len(ni.Pods())
	}
	return count
}

func nodeNameForPod(t *testing.T, clusterSnapshot clustersnapshot.ClusterSnapshot, pod string) string {
	t.Helper()
	nis, err := clusterSnapshot.ListNodeInfos()
	assert.NoError(t, err)
	for _, ni := range nis {
		for _, pi := range ni.Pods() {
			if pi.Pod.Name == pod {
				return ni.Node().Name
			}
		}
	}
	return ""
}

func singleNodeOk(nodeName string) func(*framework.NodeInfo) bool {
	return func(nodeInfo *framework.NodeInfo) bool {
		return nodeName == nodeInfo.Node().Name
	}
}

func TestNewResult(t *testing.T) {
	p1 := BuildTestPod("p1", 100, 1000)
	p2 := BuildTestPod("p2", 100, 1000)
	p3 := BuildTestPod("p3", 100, 1000)
	p4 := BuildTestPod("p4", 100, 1000)

	testCases := []struct {
		desc                 string
		allPods              []*apiv1.Pod
		unschedulablePodMap  map[types.UID]bool
		statuses             []Status
		similarPodScheduling *SimilarPodsScheduling
		want                 Result
	}{
		{
			desc:                 "empty inputs",
			allPods:              []*apiv1.Pod{},
			unschedulablePodMap:  map[types.UID]bool{},
			statuses:             []Status{},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{}, nil, 0},
		},
		{
			desc:                 "no overlap",
			allPods:              []*apiv1.Pod{p1, p2},
			unschedulablePodMap:  map[types.UID]bool{p3.UID: true},
			statuses:             []Status{{Pod: p4}},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{{Pod: p4}}, []*apiv1.Pod{p1, p2}, 0},
		},
		{
			desc:                 "overlap with unschedulablePodMap",
			allPods:              []*apiv1.Pod{p1, p2, p3},
			unschedulablePodMap:  map[types.UID]bool{p2.UID: true, p3.UID: true},
			statuses:             []Status{},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{}, []*apiv1.Pod{p1}, 0},
		},
		{
			desc:                 "overlap with statuses",
			allPods:              []*apiv1.Pod{p1, p2, p3},
			unschedulablePodMap:  map[types.UID]bool{},
			statuses:             []Status{{Pod: p1}, {Pod: p3}},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{{Pod: p1}, {Pod: p3}}, []*apiv1.Pod{p2}, 0},
		},
		{
			desc:                 "overlap with both",
			allPods:              []*apiv1.Pod{p1, p2, p3, p4},
			unschedulablePodMap:  map[types.UID]bool{p2.UID: true},
			statuses:             []Status{{Pod: p4}},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{{Pod: p4}}, []*apiv1.Pod{p1, p3}, 0},
		},
		{
			desc:                 "pods in maps but not in allPods",
			allPods:              []*apiv1.Pod{p1},
			unschedulablePodMap:  map[types.UID]bool{p2.UID: true},
			statuses:             []Status{{Pod: p3}},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{{Pod: p3}}, []*apiv1.Pod{p1}, 0},
		},
		{
			desc:                 "all pods are either schedulable or unschedulable",
			allPods:              []*apiv1.Pod{p1, p2, p3, p4},
			unschedulablePodMap:  map[types.UID]bool{p1.UID: true, p2.UID: true, p3.UID: true},
			statuses:             []Status{{Pod: p4}},
			similarPodScheduling: &SimilarPodsScheduling{},
			want:                 Result{[]Status{{Pod: p4}}, nil, 0},
		},
		{
			desc:                 "some pods are unprocessed",
			allPods:              []*apiv1.Pod{p1, p2, p3, p4},
			unschedulablePodMap:  map[types.UID]bool{p1.UID: true, p2.UID: true},
			statuses:             []Status{{Pod: p4}},
			similarPodScheduling: &SimilarPodsScheduling{overflowingControllers: map[string]bool{"c1": true, "c2": true}},
			want:                 Result{[]Status{{Pod: p4}}, []*apiv1.Pod{p3}, 2},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			got := newResult(tc.allPods, tc.unschedulablePodMap, tc.statuses, tc.similarPodScheduling)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestTrySchedulePodsWithHintProviderCachedHintReuse(t *testing.T) {
	t.Parallel()
	pod := BuildTestPod("p1", 500, 1000)
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed: map[HintKey]string{HintKeyFromPod(pod): "n2"},
			}, nil
		},
	}
	sim := NewHintingSimulator(WithHintProvider(provider))

	snap1 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap1, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
		buildReadyNode("n2", 1000, 2000),
	}, nil)
	res1, err := sim.TrySchedulePods(t.Context(), snap1, []*apiv1.Pod{pod}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("initial TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: pod, NodeName: "n2"}}, res1.Statuses); diff != "" {
		t.Errorf("initial TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if got := len(provider.calls); got != 1 {
		t.Errorf("initial TrySchedulePods() provider calls = %d, want 1", got)
	}
	sim.DropOldHints()

	snap2 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap2, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
		buildReadyNode("n2", 1000, 2000),
	}, nil)
	res2, err := sim.TrySchedulePods(t.Context(), snap2, []*apiv1.Pod{pod}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("cached TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: pod, NodeName: "n2"}}, res2.Statuses); diff != "" {
		t.Errorf("cached TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if got := len(provider.calls); got != 1 {
		t.Errorf("cached TrySchedulePods() provider calls = %d, want 1", got)
	}
}

func TestTrySchedulePodsWithHintProviderPriorityOrder(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
	}, nil)

	lowLarge := BuildTestPod("low-large", 900, 1000, WithPodPriority(10))
	highSmall := BuildTestPod("high-small", 200, 1000, WithPodPriority(100))

	provider := &fakeHintProvider{
		proposeFn: func(_ context.Context, _ clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, _ clustersnapshot.SchedulingOptions) (HintProposals, error) {
			placed := make(map[HintKey]string, len(pods))
			for _, p := range pods {
				placed[HintKeyFromPod(p)] = "n1"
			}
			return HintProposals{Placed: placed}, nil
		},
	}
	sim := NewHintingSimulator(WithHintProvider(provider))

	res, err := sim.TrySchedulePods(t.Context(), snap, []*apiv1.Pod{lowLarge, highSmall}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([][]*apiv1.Pod{{highSmall}, {lowLarge}}, provider.calls); diff != "" {
		t.Errorf("TrySchedulePods() provider call order diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]Status{{Pod: highSmall, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderTrustsUnschedulable(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 4000, 4000),
	}, nil)

	pod := BuildTestPod("p1", 500, 1000)
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(pod): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pod}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() scheduled %d pods, want 0", len(res.Statuses))
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderCoDependentReverseOrderAndNoRedundantRetry(t *testing.T) {
	t.Parallel()
	node := buildReadyNode("n1", 4000, 4000)
	node.Labels = map[string]string{apiv1.LabelHostname: "n1"}
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{node}, nil)

	// podA requires affinity to podB on the same hostname and appears before podB.
	// podTooBig has no positive inter-pod constraints and fails on n1; it must not be
	// re-tested on pass 2 (so it is evaluated once during placement and once in fallback).
	podA := BuildTestPod("pod-a", 500, 1000, WithPodAffinity(map[string]string{"role": "partner"}, apiv1.LabelHostname))
	podB := BuildTestPod("pod-b", 500, 1000, WithLabels(map[string]string{"role": "partner"}))
	podTooBig := BuildTestPod("pod-too-big", 8000, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed: map[HintKey]string{
					HintKeyFromPod(podA):      "n1",
					HintKeyFromPod(podB):      "n1",
					HintKeyFromPod(podTooBig): "n1",
				},
			}, nil
		},
	}

	acceptCalls := 0
	countingAccept := func(*framework.NodeInfo) bool {
		acceptCalls++
		return true
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{podA, podTooBig, podB}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: countingAccept})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	want := []string{"pod-a@n1", "pod-b@n1"}
	if diff := cmp.Diff(want, sortedStatusKeys(res.Statuses)); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	// Pass 1: podA (1), podTooBig (2), podB (3). Pass 2: only podA (4). Fallback: podTooBig (5).
	if acceptCalls != 5 {
		t.Errorf("TrySchedulePods() IsNodeAcceptable calls = %d, want 5 (no redundant pass-2 retry of podTooBig)", acceptCalls)
	}
}

func TestTrySchedulePodsWithHintProviderFailedPlacementFallsBackBeforeUnschedulableSibling(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
	}, nil)

	p1 := BuildTestPod("rep-1", 600, 1000, WithControllerOwnerRef("rs-1", "ReplicaSet", "uid-rs-1"))
	p2 := BuildTestPod("rep-2", 600, 1000, WithControllerOwnerRef("rs-1", "ReplicaSet", "uid-rs-1"))

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed:        map[HintKey]string{HintKeyFromPod(p1): "non-existent-node"},
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(p2): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{p1, p2}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: p1, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderFailedPlacementMergesSkippedInInputOrder(t *testing.T) {
	t.Parallel()
	node := buildReadyNode("n1", 4000, 4000)
	node.Labels = map[string]string{apiv1.LabelHostname: "n1"}
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{node}, nil)

	// Input order is [pLeader, pWorker1, pWorker2]. pWorker1 fails Placed verification because
	// pLeader was Skipped. Merging failed Placed + Skipped in input order places pLeader first,
	// so both pWorker1 and re-verified pWorker2 schedule without similarPods poisoning.
	pLeader := BuildTestPod("leader", 500, 1000, WithLabels(map[string]string{"role": "leader"}))
	pWorker1 := BuildTestPod("worker-1", 500, 1000,
		WithControllerOwnerRef("rs-worker", "ReplicaSet", "uid-rs-worker"),
		WithPodAffinity(map[string]string{"role": "leader"}, apiv1.LabelHostname),
	)
	pWorker2 := BuildTestPod("worker-2", 500, 1000,
		WithControllerOwnerRef("rs-worker", "ReplicaSet", "uid-rs-worker"),
		WithPodAffinity(map[string]string{"role": "leader"}, apiv1.LabelHostname),
	)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Skipped:       map[HintKey]struct{}{HintKeyFromPod(pLeader): {}},
				Placed:        map[HintKey]string{HintKeyFromPod(pWorker1): "n1"},
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(pWorker2): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pLeader, pWorker1, pWorker2}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	want := []Status{
		{Pod: pLeader, NodeName: "n1"},
		{Pod: pWorker1, NodeName: "n1"},
		{Pod: pWorker2, NodeName: "n1"},
	}
	if diff := cmp.Diff(want, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderFailedPlacementReverifiesUnschedulable(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
	}, nil)

	// Provider proposes pTooBig on n1 (fails placement) and marks pSmall Unschedulable
	// assuming pTooBig consumed n1. HintingSimulator must re-verify pSmall.
	pTooBig := BuildTestPod("too-big", 1500, 1000)
	pSmall := BuildTestPod("small-fits", 500, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed:        map[HintKey]string{HintKeyFromPod(pTooBig): "n1"},
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(pSmall): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pTooBig, pSmall}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: pSmall, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderRejectsUnacceptableAndCordonedProposedNodes(t *testing.T) {
	t.Parallel()
	n1 := buildReadyNode("n1", 1000, 2000)
	nCordoned := buildReadyNode("n-cordoned", 1000, 2000)
	nCordoned.Spec.Unschedulable = true
	n2 := buildReadyNode("n2", 1000, 2000)

	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{n1, nCordoned, n2}, nil)

	pFilterRejected := BuildTestPod("filter-rejected", 400, 500)
	pToleratesCordoned := BuildTestPod("tolerates-cordoned", 400, 500)
	pToleratesCordoned.Spec.Tolerations = []apiv1.Toleration{{Operator: apiv1.TolerationOpExists}}

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed: map[HintKey]string{
					HintKeyFromPod(pFilterRejected):    "n1",
					HintKeyFromPod(pToleratesCordoned): "n-cordoned",
				},
			}, nil
		},
	}

	// Allow n-cordoned and n2 in IsNodeAcceptable to prove tryScheduleOnNode itself enforces
	// node.Spec.Unschedulable == false (matching SchedulePodOnAnyNodeMatching).
	notN1 := func(ni *framework.NodeInfo) bool { return ni.Node().Name != "n1" }
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pFilterRejected, pToleratesCordoned}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: notN1})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	want := []Status{
		{Pod: pFilterRejected, NodeName: "n2"},
		{Pod: pToleratesCordoned, NodeName: "n2"},
	}
	if diff := cmp.Diff(want, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderPlacedBeforeSkippedCapacity(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
	}, nil)

	skippedPod := BuildTestPod("skipped", 700, 1000)
	placedPod := BuildTestPod("placed", 700, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed:  map[HintKey]string{HintKeyFromPod(placedPod): "n1"},
				Skipped: map[HintKey]struct{}{HintKeyFromPod(skippedPod): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{skippedPod, placedPod}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: placedPod, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderUnschedulableDoesNotPoisonSkippedSimilarPod(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 4000, 4000),
	}, nil)

	// Two identical replicas from the same controller: provider marks p1 Unschedulable
	// and p2 Skipped. p1 must not populate similarPods before p2 runs regular search.
	p1 := BuildTestPod("rep-1", 500, 1000, WithControllerOwnerRef("rs-1", "ReplicaSet", "uid-rs-1"))
	p2 := BuildTestPod("rep-2", 500, 1000, WithControllerOwnerRef("rs-1", "ReplicaSet", "uid-rs-1"))

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(p1): {}},
				Skipped:       map[HintKey]struct{}{HintKeyFromPod(p2): {}},
			}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{p1, p2}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: p2, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderSimilarPodOverflowDeduplication(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 100, 100),
	}, nil)

	var pods []*apiv1.Pod
	unsched := make(map[HintKey]struct{})
	// 15 identical replicas from rs-same -> 0 overflowing controllers.
	for i := range 15 {
		p := BuildTestPod(fmt.Sprintf("same-%d", i), 2000, 1000, WithControllerOwnerRef("rs-same", "ReplicaSet", "uid-rs-same"))
		pods = append(pods, p)
		unsched[HintKeyFromPod(p)] = struct{}{}
	}
	// 11 distinct specs from rs-diff -> 1 overflowing controller.
	for i := range 11 {
		p := BuildTestPod(fmt.Sprintf("diff-%d", i), int64(2000+i*100), 1000, WithControllerOwnerRef("rs-diff", "ReplicaSet", "uid-rs-diff"))
		pods = append(pods, p)
		unsched[HintKeyFromPod(p)] = struct{}{}
	}

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{Unschedulable: unsched}, nil
		},
	}

	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, pods, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() scheduled %d pods, want 0", len(res.Statuses))
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
	if res.OverflowingControllerCount != 1 {
		t.Errorf("TrySchedulePods() OverflowingControllerCount = %d, want 1", res.OverflowingControllerCount)
	}
}

func TestTrySchedulePodsWithHintProviderErrorAndOmittedFallback(t *testing.T) {
	t.Parallel()
	p1 := BuildTestPod("p1", 500, 1000)

	snap1 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap1, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)
	errProv := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{}, errors.New("provider error")
		},
	}
	res1, err := NewHintingSimulator(WithHintProvider(errProv)).TrySchedulePods(t.Context(), snap1, []*apiv1.Pod{p1}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods(provider error) returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: p1, NodeName: "n1"}}, res1.Statuses); diff != "" {
		t.Errorf("TrySchedulePods(provider error) statuses diff (-want +got):\n%s", diff)
	}

	snap2 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap2, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)
	omitProv := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{}, nil
		},
	}
	res2, err := NewHintingSimulator(WithHintProvider(omitProv)).TrySchedulePods(t.Context(), snap2, []*apiv1.Pod{p1}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods(omitted pod) returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: p1, NodeName: "n1"}}, res2.Statuses); diff != "" {
		t.Errorf("TrySchedulePods(omitted pod) statuses diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderPreExpiredContextSkipsProvider(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	p1 := BuildTestPod("p1", 500, 1000)
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(ctx, snap, []*apiv1.Pod{p1}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(provider.calls) != 0 {
		t.Errorf("TrySchedulePods() provider calls = %d, want 0", len(provider.calls))
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{p1}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderCanceledDuringProviderAborts(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 4000, 4000)}, nil)

	p1 := BuildTestPod("p1", 500, 1000)
	p2 := BuildTestPod("p2", 500, 1000)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			cancel()
			return HintProposals{
				Placed:  map[HintKey]string{HintKeyFromPod(p1): "n1"},
				Skipped: map[HintKey]struct{}{HintKeyFromPod(p2): {}},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(ctx, snap, []*apiv1.Pod{p1, p2}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0 after cancel during ProposeHints", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{p1, p2}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderErrorAfterCancelAbortsWithoutFallback(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	p1 := BuildTestPod("p1", 500, 1000)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			cancel()
			return HintProposals{}, context.Canceled
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(ctx, snap, []*apiv1.Pod{p1}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{p1}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderContextExpiringMidPlacementSalvagesPlaced(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 4000, 4000)}, nil)

	p1 := BuildTestPod("p1", 500, 1000)
	p2 := BuildTestPod("p2", 500, 1000)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed: map[HintKey]string{
					HintKeyFromPod(p1): "n1",
					HintKeyFromPod(p2): "n1",
				},
			}, nil
		},
	}
	cancelAfterFirst := func(*framework.NodeInfo) bool {
		cancel()
		return true
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(ctx, snap, []*apiv1.Pod{p1, p2}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: cancelAfterFirst})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: p1, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]*apiv1.Pod{p2}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderBreakOnFailureStopsOnProviderUnschedulable(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	pUnsched1 := BuildTestPod("unsched-1", 2000, 1000)
	pUnsched2 := BuildTestPod("unsched-2", 2000, 1000)
	pSkipped := BuildTestPod("skipped-fits", 500, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Unschedulable: map[HintKey]struct{}{
					HintKeyFromPod(pUnsched1): {},
					HintKeyFromPod(pUnsched2): {},
				},
				Skipped: map[HintKey]struct{}{
					HintKeyFromPod(pSkipped): {},
				},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pUnsched1, pUnsched2, pSkipped}, true, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{pUnsched2, pSkipped}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderBreakOnFailureStopsOnFailedPlacementFallback(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	pBig := BuildTestPod("big-bad-hint", 2000, 1000)
	pSkipped := BuildTestPod("skipped-fits", 500, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed:  map[HintKey]string{HintKeyFromPod(pBig): "n1"},
				Skipped: map[HintKey]struct{}{HintKeyFromPod(pSkipped): {}},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pBig, pSkipped}, true, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{pSkipped}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderBreakOnFailureStopsWhenSkippedFails(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	pPlaced := BuildTestPod("placed-ok", 400, 500)
	pSkippedFail := BuildTestPod("skipped-fail", 2000, 500)
	pSkippedTail := BuildTestPod("skipped-tail", 100, 100)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Placed: map[HintKey]string{HintKeyFromPod(pPlaced): "n1"},
				Skipped: map[HintKey]struct{}{
					HintKeyFromPod(pSkippedFail): {},
					HintKeyFromPod(pSkippedTail): {},
				},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pPlaced, pSkippedFail, pSkippedTail}, true, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: pPlaced, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]*apiv1.Pod{pSkippedTail}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderBreakOnFailureStopsAcrossPriorityGroups(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
	}, nil)

	highUnsched := BuildTestPod("high-unsched", 2000, 1000, WithPodPriority(100))
	lowFits := BuildTestPod("low-fits", 500, 1000, WithPodPriority(10))

	provider := &fakeHintProvider{
		proposeFn: func(_ context.Context, _ clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, _ clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(pods[0]): {}},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{highUnsched, lowFits}, true, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if got := len(provider.calls); got != 1 {
		t.Errorf("TrySchedulePods() provider calls = %d, want 1", got)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0", len(res.Statuses))
	}
	if diff := cmp.Diff([]*apiv1.Pod{lowFits}, res.UnprocessedPods); diff != "" {
		t.Errorf("TrySchedulePods() unprocessed pods diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderDeferredPodAffinityNotPoisonedBySkippedReplica(t *testing.T) {
	t.Parallel()
	node := buildReadyNode("n1", 4000, 4000)
	node.Labels = map[string]string{apiv1.LabelHostname: "n1"}
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{node}, nil)

	// pSkippedWorker runs before pLeader in skippedPods, fails, and records rs-worker in
	// similarPods. Once pLeader schedules, deferred pDeferredWorker must still be re-verified
	// with a fresh similarPods cache and schedule on n1, while pPlainUnsched remains trusted.
	pSkippedWorker := BuildTestPod("skipped-worker", 500, 1000,
		WithControllerOwnerRef("rs-worker", "ReplicaSet", "uid-rs-worker"),
		WithPodAffinity(map[string]string{"app": "leader"}, apiv1.LabelHostname),
	)
	pLeader := BuildTestPod("leader", 500, 1000, WithLabels(map[string]string{"app": "leader"}))
	pDeferredWorker := BuildTestPod("deferred-worker", 500, 1000,
		WithControllerOwnerRef("rs-worker", "ReplicaSet", "uid-rs-worker"),
		WithPodAffinity(map[string]string{"app": "leader"}, apiv1.LabelHostname),
	)
	pPlainUnsched := BuildTestPod("plain-unsched", 500, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Skipped: map[HintKey]struct{}{
					HintKeyFromPod(pSkippedWorker): {},
					HintKeyFromPod(pLeader):        {},
				},
				Unschedulable: map[HintKey]struct{}{
					HintKeyFromPod(pDeferredWorker): {},
					HintKeyFromPod(pPlainUnsched):   {},
				},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pSkippedWorker, pLeader, pDeferredWorker, pPlainUnsched}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	want := []Status{
		{Pod: pLeader, NodeName: "n1"},
		{Pod: pDeferredWorker, NodeName: "n1"},
	}
	if diff := cmp.Diff(want, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderDeferredDoNotScheduleTSCOnly(t *testing.T) {
	t.Parallel()
	nA := buildReadyNode("n-a", 4000, 4000)
	nA.Labels = map[string]string{apiv1.LabelTopologyZone: "zone-a"}
	nB := buildReadyNode("n-b", 4000, 4000)
	nB.Labels = map[string]string{apiv1.LabelTopologyZone: "zone-b"}
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{nA, nB}, nil)

	pSkipped := BuildTestPod("skipped-ok", 500, 1000)
	pHardTSC := BuildTestPod("hard-tsc", 500, 1000)
	pHardTSC.Spec.TopologySpreadConstraints = []apiv1.TopologySpreadConstraint{{
		MaxSkew:           1,
		TopologyKey:       apiv1.LabelTopologyZone,
		WhenUnsatisfiable: apiv1.DoNotSchedule,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}}
	pSoftTSC := BuildTestPod("soft-tsc", 500, 1000)
	pSoftTSC.Spec.TopologySpreadConstraints = []apiv1.TopologySpreadConstraint{{
		MaxSkew:           1,
		TopologyKey:       apiv1.LabelTopologyZone,
		WhenUnsatisfiable: apiv1.ScheduleAnyway,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}}

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Skipped: map[HintKey]struct{}{HintKeyFromPod(pSkipped): {}},
				Unschedulable: map[HintKey]struct{}{
					HintKeyFromPod(pHardTSC): {},
					HintKeyFromPod(pSoftTSC): {},
				},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pSkipped, pHardTSC, pSoftTSC}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	var scheduledNames []string
	for _, st := range res.Statuses {
		scheduledNames = append(scheduledNames, st.Pod.Name)
	}
	if diff := cmp.Diff([]string{"skipped-ok", "hard-tsc"}, scheduledNames); diff != "" {
		t.Errorf("TrySchedulePods() scheduled pod names diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderDeferredPodTrustedWhenNoSkippedSchedules(t *testing.T) {
	t.Parallel()
	node := buildReadyNode("n1", 4000, 4000)
	node.Labels = map[string]string{apiv1.LabelHostname: "n1"}
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{node}, nil)

	pSkippedFail := BuildTestPod("skipped-too-big", 8000, 1000)
	// pDeferredHardTSC would actually fit on n1 if regular search ran, proving that when
	// len(skippedStatuses) == 0, HintingSimulator trusts the provider's Unschedulable verdict.
	pDeferredHardTSC := BuildTestPod("deferred-trusted", 500, 1000)
	pDeferredHardTSC.Spec.TopologySpreadConstraints = []apiv1.TopologySpreadConstraint{{
		MaxSkew:           1,
		TopologyKey:       apiv1.LabelHostname,
		WhenUnsatisfiable: apiv1.DoNotSchedule,
		LabelSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
	}}

	provider := &fakeHintProvider{
		proposeFn: func(context.Context, clustersnapshot.ClusterSnapshot, []*apiv1.Pod, clustersnapshot.SchedulingOptions) (HintProposals, error) {
			return HintProposals{
				Skipped:       map[HintKey]struct{}{HintKeyFromPod(pSkippedFail): {}},
				Unschedulable: map[HintKey]struct{}{HintKeyFromPod(pDeferredHardTSC): {}},
			}, nil
		},
	}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pSkippedFail, pDeferredHardTSC}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if len(res.Statuses) != 0 {
		t.Errorf("TrySchedulePods() statuses = %d, want 0 (deferred pod should be trusted when no skipped pod scheduled)", len(res.Statuses))
	}
	if len(res.UnprocessedPods) != 0 {
		t.Errorf("TrySchedulePods() unprocessed pods = %d, want 0", len(res.UnprocessedPods))
	}
}

func TestTrySchedulePodsWithHintProviderNilOption(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 1000, 2000)}, nil)

	pod := BuildTestPod("p1", 500, 1000)
	res, err := NewHintingSimulator(nil, WithHintProvider(nil)).TrySchedulePods(t.Context(), snap, []*apiv1.Pod{pod}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]Status{{Pod: pod, NodeName: "n1"}}, res.Statuses); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
}

func TestTrySchedulePodsWithHintProviderProposalOverlapsAndSliceIsolation(t *testing.T) {
	t.Parallel()
	snap := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap, []*apiv1.Node{buildReadyNode("n1", 4000, 4000)}, nil)

	pSkipUnsched := BuildTestPod("skip-unsched", 500, 1000)
	pSkipPlaced := BuildTestPod("skip-placed", 500, 1000)
	pPlacedUnsched := BuildTestPod("placed-unsched", 500, 1000)
	pEmptyPlacedUnsched := BuildTestPod("empty-placed-unsched", 500, 1000)

	provider := &fakeHintProvider{
		proposeFn: func(_ context.Context, _ clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, _ clustersnapshot.SchedulingOptions) (HintProposals, error) {
			// Mutate the passed slice to verify HintingSimulator passes a defensive clone.
			for i := range pods {
				pods[i] = nil
			}
			return HintProposals{
				Placed: map[HintKey]string{
					HintKeyFromPod(pSkipPlaced):         "non-existent-node",
					HintKeyFromPod(pPlacedUnsched):      "non-existent-node",
					HintKeyFromPod(pEmptyPlacedUnsched): "",
				},
				Unschedulable: map[HintKey]struct{}{
					HintKeyFromPod(pSkipUnsched):        {},
					HintKeyFromPod(pPlacedUnsched):      {},
					HintKeyFromPod(pEmptyPlacedUnsched): {},
				},
				Skipped: map[HintKey]struct{}{
					HintKeyFromPod(pSkipUnsched): {},
					HintKeyFromPod(pSkipPlaced):  {},
				},
			}, nil
		},
	}

	input := []*apiv1.Pod{pSkipUnsched, pSkipPlaced, pPlacedUnsched, pEmptyPlacedUnsched}
	res, err := NewHintingSimulator(WithHintProvider(provider)).TrySchedulePods(t.Context(), snap, input, false, clustersnapshot.SchedulingOptions{})
	if err != nil {
		t.Fatalf("TrySchedulePods() returned unexpected error: %v", err)
	}
	want := []string{
		"empty-placed-unsched@n1",
		"placed-unsched@n1",
		"skip-placed@n1",
		"skip-unsched@n1",
	}
	if diff := cmp.Diff(want, sortedStatusKeys(res.Statuses)); diff != "" {
		t.Errorf("TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	for i, p := range input {
		if p == nil {
			t.Errorf("TrySchedulePods() mutated caller input[%d] to nil", i)
		}
	}
}

func TestTrySchedulePodsWithHintProviderStaleCachedHintRefresh(t *testing.T) {
	t.Parallel()
	pCached := BuildTestPod("cached-ok", 500, 1000)
	pStale := BuildTestPod("cached-stale", 500, 1000)

	callCount := 0
	var sawCachedOnN1 bool
	provider := &fakeHintProvider{
		proposeFn: func(_ context.Context, snap clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, _ clustersnapshot.SchedulingOptions) (HintProposals, error) {
			callCount++
			if callCount == 2 {
				// On second call, pCached must already be scheduled on n1 in the snapshot.
				if n1Info, err := snap.GetNodeInfo("n1"); err == nil { // if NO error
					for _, pi := range n1Info.Pods() {
						if pi.Pod.Name == pCached.Name {
							sawCachedOnN1 = true
							break
						}
					}
				}
			}
			placed := make(map[HintKey]string, len(pods))
			for _, p := range pods {
				if p.Name == pCached.Name {
					placed[HintKeyFromPod(p)] = "n1"
				} else if _, err := snap.GetNodeInfo("n2"); err == nil { // if NO error
					placed[HintKeyFromPod(p)] = "n2"
				} else {
					placed[HintKeyFromPod(p)] = "n3"
				}
			}
			return HintProposals{Placed: placed}, nil
		},
	}
	sim := NewHintingSimulator(WithHintProvider(provider))

	snap1 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap1, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
		buildReadyNode("n2", 1000, 2000),
	}, nil)
	res1, err := sim.TrySchedulePods(t.Context(), snap1, []*apiv1.Pod{pCached, pStale}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("loop 1 TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]string{"cached-ok@n1", "cached-stale@n2"}, sortedStatusKeys(res1.Statuses)); diff != "" {
		t.Errorf("loop 1 TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	sim.DropOldHints()

	// Loop 2: n2 is gone, n3 is added. pCached reuses n1; only pStale is sent to provider.
	snap2 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap2, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
		buildReadyNode("n3", 1000, 2000),
	}, nil)
	res2, err := sim.TrySchedulePods(t.Context(), snap2, []*apiv1.Pod{pCached, pStale}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("loop 2 TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]string{"cached-ok@n1", "cached-stale@n3"}, sortedStatusKeys(res2.Statuses)); diff != "" {
		t.Errorf("loop 2 TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if !sawCachedOnN1 {
		t.Errorf("loop 2 ProposeHints() did not observe cached pod %q scheduled on n1 in snapshot", pCached.Name)
	}
	if got := len(provider.calls); got != 2 {
		t.Fatalf("loop 2 TrySchedulePods() provider calls = %d, want 2", got)
	}
	if diff := cmp.Diff([]*apiv1.Pod{pStale}, provider.calls[1]); diff != "" {
		t.Errorf("loop 2 ProposeHints() input pods diff (-want +got):\n%s", diff)
	}
	sim.DropOldHints()

	// Loop 3: both hints (n1 and refreshed n3) are reused without calling provider.
	snap3 := testsnapshot.NewTestSnapshotOrDie(t)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, snap3, []*apiv1.Node{
		buildReadyNode("n1", 1000, 2000),
		buildReadyNode("n3", 1000, 2000),
	}, nil)
	res3, err := sim.TrySchedulePods(t.Context(), snap3, []*apiv1.Pod{pCached, pStale}, false, clustersnapshot.SchedulingOptions{IsNodeAcceptable: ScheduleAnywhere})
	if err != nil {
		t.Fatalf("loop 3 TrySchedulePods() returned unexpected error: %v", err)
	}
	if diff := cmp.Diff([]string{"cached-ok@n1", "cached-stale@n3"}, sortedStatusKeys(res3.Statuses)); diff != "" {
		t.Errorf("loop 3 TrySchedulePods() statuses diff (-want +got):\n%s", diff)
	}
	if got := len(provider.calls); got != 2 {
		t.Errorf("loop 3 TrySchedulePods() provider calls = %d, want 2", got)
	}
}

type fakeHintProvider struct {
	calls     [][]*apiv1.Pod
	proposeFn func(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, opts clustersnapshot.SchedulingOptions) (HintProposals, error)
}

func (f *fakeHintProvider) ProposeHints(ctx context.Context, clusterSnapshot clustersnapshot.ClusterSnapshot, pods []*apiv1.Pod, opts clustersnapshot.SchedulingOptions) (HintProposals, error) {
	f.calls = append(f.calls, slices.Clone(pods))
	return f.proposeFn(ctx, clusterSnapshot, pods, opts)
}

func sortedStatusKeys(statuses []Status) []string {
	keys := make([]string, len(statuses))
	for i, st := range statuses {
		keys[i] = fmt.Sprintf("%s@%s", st.Pod.Name, st.NodeName)
	}
	slices.Sort(keys)
	return keys
}
