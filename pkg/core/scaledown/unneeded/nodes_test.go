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

package unneeded

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	nodeprocessors "sigs.k8s.io/cluster-autoscaler/pkg/processors/nodes"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const (
	testScaleDownTimeout    = 5 * time.Minute
	defaultNodeCpu          = 10
	defaultNodeMem          = 100
	defaultNodeGroupMaxSize = 100
	defaultUnneededTime     = 10 * time.Minute
	defaultUnreadyTime      = 5 * time.Minute
)

func TestUpdate(t *testing.T) {
	initialTimestamp := time.Now()
	finalTimestamp := initialTimestamp.Add(1 * time.Minute)
	testCases := []struct {
		desc                 string
		initialNodes         []simulator.NodeToBeRemoved
		finalNodes           []simulator.NodeToBeRemoved
		wantTimestamps       map[string]time.Time
		wantVersions         map[string]string
		wantThresholds       map[string]time.Duration
		wantScaleDownReasons map[string]metrics.NodeScaleDownReason
	}{
		{
			desc: "added then deleted",
			initialNodes: []simulator.NodeToBeRemoved{
				makeNode("n1", "v1"),
				makeNode("n2", "v1"),
				makeNode("n3", "v1"),
			},
			finalNodes: []simulator.NodeToBeRemoved{},
		},
		{
			desc:         "added in last call",
			initialNodes: []simulator.NodeToBeRemoved{},
			finalNodes: []simulator.NodeToBeRemoved{
				makeNode("n1", "v1"),
				makeNodeWithPods("n2", "v1"),
				makeNode("n3", "v1"),
			},
			wantTimestamps:       map[string]time.Time{"n1": finalTimestamp, "n2": finalTimestamp, "n3": finalTimestamp},
			wantVersions:         map[string]string{"n1": "v1", "n2": "v1", "n3": "v1"},
			wantThresholds:       map[string]time.Duration{"n1": defaultUnreadyTime, "n2": defaultUnreadyTime, "n3": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n1": metrics.Empty, "n2": metrics.Underutilized, "n3": metrics.Empty},
		},
		{
			desc: "single one remaining",
			initialNodes: []simulator.NodeToBeRemoved{
				makeNode("n1", "v1"),
				makeNode("n2", "v1"),
				makeNode("n3", "v1"),
			},
			finalNodes: []simulator.NodeToBeRemoved{
				makeNodeWithPods("n2", "v2"),
			},
			wantTimestamps:       map[string]time.Time{"n2": initialTimestamp},
			wantVersions:         map[string]string{"n2": "v2"},
			wantThresholds:       map[string]time.Duration{"n2": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n2": metrics.Underutilized},
		},
		{
			desc: "single one older",
			initialNodes: []simulator.NodeToBeRemoved{
				makeNode("n2", "v1"),
			},
			finalNodes: []simulator.NodeToBeRemoved{
				makeNode("n1", "v2"),
				makeNode("n2", "v2"),
				makeNode("n3", "v2"),
			},
			wantTimestamps:       map[string]time.Time{"n1": finalTimestamp, "n2": initialTimestamp, "n3": finalTimestamp},
			wantVersions:         map[string]string{"n1": "v2", "n2": "v2", "n3": "v2"},
			wantThresholds:       map[string]time.Duration{"n1": defaultUnreadyTime, "n2": defaultUnreadyTime, "n3": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n1": metrics.Empty, "n2": metrics.Empty, "n3": metrics.Empty},
		},
		{
			desc: "threshold updated on existing node (Ready -> Unready)",
			initialNodes: []simulator.NodeToBeRemoved{
				makeNodeWithReadyStatus("n2", "v1", true),
			},
			finalNodes: []simulator.NodeToBeRemoved{
				makeNodeWithReadyStatus("n2", "v2", false),
			},
			wantTimestamps:       map[string]time.Time{"n2": initialTimestamp},
			wantVersions:         map[string]string{"n2": "v2"},
			wantThresholds:       map[string]time.Duration{"n2": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n2": metrics.Empty},
		},
		{
			desc: "mixed update and preservation",
			initialNodes: []simulator.NodeToBeRemoved{
				makeNodeWithReadyStatus("n1", "v1", true),
			},
			finalNodes: []simulator.NodeToBeRemoved{
				makeNodeWithReadyStatus("n1", "v2", true),
				makeNodeWithReadyStatus("n2", "v2", false),
			},
			wantTimestamps:       map[string]time.Time{"n1": initialTimestamp, "n2": finalTimestamp},
			wantVersions:         map[string]string{"n1": "v2", "n2": "v2"},
			wantThresholds:       map[string]time.Duration{"n1": defaultUnneededTime, "n2": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n1": metrics.Empty, "n2": metrics.Empty},
		},
		{
			desc: "duplicate_in_same_update",
			finalNodes: []simulator.NodeToBeRemoved{
				makeNode("n1", "v1"),
				makeNode("n2", "v1"),
				makeNodeWithPods("n1", "v2"),
			},
			wantTimestamps:       map[string]time.Time{"n1": finalTimestamp, "n2": finalTimestamp},
			wantVersions:         map[string]string{"n1": "v1", "n2": "v1"},
			wantThresholds:       map[string]time.Duration{"n1": defaultUnreadyTime, "n2": defaultUnreadyTime},
			wantScaleDownReasons: map[string]metrics.NodeScaleDownReason{"n1": metrics.Empty, "n2": metrics.Empty},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			t.Parallel()

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			ng := testprovider.NewTestNodeGroup("ng1", 100, 0, 10, true, false, "", nil, nil)
			provider.InsertNodeGroup(ng)
			for _, nn := range append(tc.initialNodes, tc.finalNodes...) {
				provider.AddNode("ng1", nn.Node)
			}
			fakeTimeGetter := &fakeScaleDownTimeGetter{
				unneededTime: defaultUnneededTime,
				unreadyTime:  defaultUnreadyTime,
			}

			nodes := NewNodes(fakeTimeGetter)
			ctx := &ca_context.AutoscalingContext{CloudProvider: provider}

			nodes.Update(context.Background(), ctx, tc.initialNodes, initialTimestamp)
			nodes.Update(context.Background(), ctx, tc.finalNodes, finalTimestamp)

			wantNodes := len(tc.wantTimestamps)
			assert.Equal(t, wantNodes, len(nodes.AsList()))
			assert.Equal(t, wantNodes, len(nodes.byName))
			for _, n := range nodes.AsList() {
				nn, found := nodes.byName[n.Node.Name]
				assert.True(t, found)
				assert.Equal(t, tc.wantTimestamps[n.Node.Name], nn.since)
				assert.Equal(t, tc.wantVersions[n.Node.Name], version(nn.ntbr))
				assert.Equal(t, tc.wantThresholds[n.Node.Name], n.RemovalThreshold)
				assert.Equal(t, tc.wantScaleDownReasons[n.Node.Name], n.ScaleDownReason)
			}
		})
	}
}

const testVersion = "testVersion"

func makeNode(name, version string) simulator.NodeToBeRemoved {
	n := BuildTestNode(name, 1000, 10)
	n.Annotations = map[string]string{testVersion: version}
	return simulator.NodeToBeRemoved{Node: n}
}

func makeNodeWithPods(name, version string) simulator.NodeToBeRemoved {
	nn := makeNode(name, version)
	nn.PodsToReschedule = []*apiv1.Pod{BuildTestPod("p1", 100, 1)}
	return nn
}

func makeNodeWithReadyStatus(name, version string, ready bool) simulator.NodeToBeRemoved {
	nn := makeNode(name, version)
	SetNodeReadyState(nn.Node, ready, time.Now())
	return nn
}

func version(n simulator.NodeToBeRemoved) string {
	return n.Node.Annotations[testVersion]
}

func TestRemovableAt(t *testing.T) {
	testCases := []struct {
		name                string
		numEmpty            int
		numDrain            int
		minSize             int
		targetSize          int
		numOngoingDeletions int
		numEmptyToRemove    int
		numDrainToRemove    int
	}{
		{
			name:                "Node group min size is not reached",
			numEmpty:            3,
			numDrain:            2,
			minSize:             1,
			targetSize:          10,
			numOngoingDeletions: 2,
			numEmptyToRemove:    3,
			numDrainToRemove:    2,
		},
		{
			name:                "Node group min size is reached for drain nodes",
			numEmpty:            3,
			numDrain:            5,
			minSize:             1,
			targetSize:          10,
			numOngoingDeletions: 2,
			numEmptyToRemove:    3,
			numDrainToRemove:    4,
		},
		{
			name:                "Node group min size is reached for empty and drain nodes",
			numEmpty:            3,
			numDrain:            5,
			minSize:             1,
			targetSize:          5,
			numOngoingDeletions: 2,
			numEmptyToRemove:    2,
			numDrainToRemove:    0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ng := testprovider.NewTestNodeGroup("ng", 100, tc.minSize, tc.targetSize, true, false, "", nil, nil)
			empty := []simulator.NodeToBeRemoved{}
			for i := 0; i < tc.numEmpty; i++ {
				empty = append(empty, simulator.NodeToBeRemoved{
					Node: BuildTestNode(fmt.Sprintf("empty-%d", i), 10, 100),
				})
			}
			drain := []simulator.NodeToBeRemoved{}
			for i := 0; i < tc.numDrain; i++ {
				drain = append(drain, simulator.NodeToBeRemoved{
					Node:             BuildTestNode(fmt.Sprintf("drain-%d", i), 10, 100),
					PodsToReschedule: []*apiv1.Pod{BuildTestPod(fmt.Sprintf("pod-%d", i), 1, 1)},
				})
			}

			removableNodes := append(empty, drain...)
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.InsertNodeGroup(ng)
			for _, node := range removableNodes {
				provider.AddNode("ng", node.Node)
			}

			as := &fakeActuationStatus{deletionCount: map[string]int{"ng": tc.numOngoingDeletions}}

			options := config.DefaultAutoscalingOptions()
			options.ScaleDownSimulationTimeout = testScaleDownTimeout

			rsLister, err := kube_util.NewTestReplicaSetLister(nil)
			assert.NoError(t, err)
			registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, rsLister, nil)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, registry, provider, nil, nil, nil)
			assert.NoError(t, err)
			expectedThreshold := 5 * time.Minute
			fakeTimeGetter := &fakeScaleDownTimeGetter{
				unneededTime: 0,
				unreadyTime:  expectedThreshold,
			}
			n := NewNodes(fakeTimeGetter)

			n.Update(context.Background(), &autoscalingCtx, removableNodes, time.Now().Add(-10*time.Minute)) //add -10 min to work correctly with unneeded time threshold

			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            resourcequotas.NewFakeProvider([]resourcequotas.Quota{}),
				CustomResourcesProcessor: customresources.NewDefaultCustomResourcesProcessor(false, false),
			})
			var nodes []*apiv1.Node
			for _, n := range removableNodes {
				nodes = append(nodes, n.Node)
			}
			tracker, _ := factory.NewMinQuotasTracker(context.Background(), &autoscalingCtx, nodes)

			gotEmptyToRemove, gotDrainToRemove, _ := n.RemovableAt(context.Background(), &autoscalingCtx, nodeprocessors.ScaleDownContext{
				ActuationStatus: as,
				Tracker:         tracker,
			}, time.Now())
			if len(gotDrainToRemove) != tc.numDrainToRemove || len(gotEmptyToRemove) != tc.numEmptyToRemove {
				t.Errorf("%s: getNodesToRemove() return %d, %d, want %d, %d", tc.name, len(gotEmptyToRemove), len(gotDrainToRemove), tc.numEmptyToRemove, tc.numDrainToRemove)
			}

			candidates := n.AsList()
			candidateMap := make(map[string]time.Duration)
			for _, c := range candidates {
				candidateMap[c.Node.Name] = c.RemovalThreshold
			}

			for _, node := range gotEmptyToRemove {
				nodeName := node.Node.Name
				got, ok := candidateMap[nodeName]
				if !ok {
					t.Errorf("Node %s not found in AsList", nodeName)
				} else if got != expectedThreshold {
					t.Errorf("Node %s has threshold %v, want %v", nodeName, got, expectedThreshold)
				}
			}
		})
	}
}

type nodeStateConfig struct {
	isReady                        bool
	sinceOffset                    time.Duration
	hasScaleDownDisabledAnnotation bool
}

type thresholdConfig struct {
	unneeded time.Duration
	unready  time.Duration
}

type nodeGroupConfigTest struct {
	minSize      int
	targetSize   int
	isConfigured bool
}

type unremovableTestCase struct {
	name                  string
	nodeConfig            nodeStateConfig
	thresholds            thresholdConfig
	groupConfig           nodeGroupConfigTest
	shouldTimeGetterError bool
	quotas                []resourcequotas.Quota
	expectedReason        simulator.UnremovableReason
}

func TestRemovableAt_UnremovableReasons(t *testing.T) {
	now := time.Now()

	baseCase := unremovableTestCase{
		nodeConfig: nodeStateConfig{
			isReady:                        true,
			sinceOffset:                    -10 * time.Minute,
			hasScaleDownDisabledAnnotation: false,
		},
		thresholds: thresholdConfig{
			unneeded: 5 * time.Minute,
			unready:  5 * time.Minute,
		},
		groupConfig: nodeGroupConfigTest{
			minSize:      0,
			targetSize:   1,
			isConfigured: true,
		},
	}

	testCases := []unremovableTestCase{
		{
			name:                  "ThresholdRetrievalFails",
			nodeConfig:            baseCase.nodeConfig,
			thresholds:            baseCase.thresholds,
			groupConfig:           baseCase.groupConfig,
			shouldTimeGetterError: true,
			expectedReason:        simulator.UnexpectedError,
		},
		{
			name: "ScaleDownDisabledAnnotation",
			nodeConfig: nodeStateConfig{
				isReady:                        baseCase.nodeConfig.isReady,
				sinceOffset:                    baseCase.nodeConfig.sinceOffset,
				hasScaleDownDisabledAnnotation: true,
			},
			thresholds:     baseCase.thresholds,
			groupConfig:    baseCase.groupConfig,
			expectedReason: simulator.ScaleDownDisabledAnnotation,
		},
		{
			name:       "NotUnneededLongEnough",
			nodeConfig: baseCase.nodeConfig,
			thresholds: thresholdConfig{
				unneeded: 15 * time.Minute,
				unready:  baseCase.thresholds.unready,
			},
			groupConfig:    baseCase.groupConfig,
			expectedReason: simulator.NotUnneededLongEnough,
		},
		{
			name: "NotUnreadyLongEnough",
			nodeConfig: nodeStateConfig{
				isReady:                        false,
				sinceOffset:                    baseCase.nodeConfig.sinceOffset,
				hasScaleDownDisabledAnnotation: baseCase.nodeConfig.hasScaleDownDisabledAnnotation,
			},
			thresholds: thresholdConfig{
				unready:  15 * time.Minute,
				unneeded: baseCase.thresholds.unneeded,
			},
			groupConfig:    baseCase.groupConfig,
			expectedReason: simulator.NotUnreadyLongEnough,
		},
		{
			name:       "NotAutoscaled",
			nodeConfig: baseCase.nodeConfig,
			thresholds: baseCase.thresholds,
			groupConfig: nodeGroupConfigTest{
				minSize:      baseCase.groupConfig.minSize,
				isConfigured: false,
			},
			expectedReason: simulator.NotAutoscaled,
		},
		{
			name:       "NodeGroupMinSizeReached",
			nodeConfig: baseCase.nodeConfig,
			thresholds: baseCase.thresholds,
			groupConfig: nodeGroupConfigTest{
				minSize:      1,
				targetSize:   1,
				isConfigured: baseCase.groupConfig.isConfigured,
			},
			expectedReason: simulator.NodeGroupMinSizeReached,
		},
		{
			name:        "MinimalResourceLimitExceeded",
			nodeConfig:  baseCase.nodeConfig,
			thresholds:  baseCase.thresholds,
			groupConfig: baseCase.groupConfig,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "quota1",
					AppliesToFn: func(*apiv1.Node) bool { return true },
					LimitsVal: map[string]int64{
						resourcequotas.ResourceNodes: 1,
					},
				},
			},
			expectedReason: simulator.MinimalResourceLimitExceeded,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ng := testprovider.NewTestNodeGroup("ng", defaultNodeGroupMaxSize, tc.groupConfig.minSize, tc.groupConfig.targetSize, true, false, "", nil, nil)
			nodeName := fmt.Sprintf("test-node-%s", tc.name)
			node := buildTestNodeWithConfig(nodeName, tc.nodeConfig, now)
			nodesToProcess := []simulator.NodeToBeRemoved{{Node: node}}

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			if tc.groupConfig.isConfigured {
				provider.InsertNodeGroup(ng)
				provider.AddNode("ng", node)
			}

			options := config.DefaultAutoscalingOptions()
			options.ScaleDownSimulationTimeout = testScaleDownTimeout
			autoscalingCtx := ca_context.AutoscalingContext{
				CloudProvider:      provider,
				AutoscalingOptions: options,
			}

			var timeGetter scaleDownTimeGetter
			if tc.shouldTimeGetterError {
				timeGetter = &fakeScaleDownTimeGetter{returnError: true}
			} else {
				timeGetter = &fakeScaleDownTimeGetter{
					unneededTime: tc.thresholds.unneeded,
					unreadyTime:  tc.thresholds.unready,
				}
			}
			n := NewNodes(timeGetter)

			n.Update(context.Background(), &autoscalingCtx, nodesToProcess, now.Add(tc.nodeConfig.sinceOffset))

			sdCtx := nodeprocessors.ScaleDownContext{
				ActuationStatus: &fakeActuationStatus{deletionCount: map[string]int{}},
			}

			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            resourcequotas.NewFakeProvider(tc.quotas),
				CustomResourcesProcessor: customresources.NewDefaultCustomResourcesProcessor(false, false),
			})
			tracker, _ := factory.NewMinQuotasTracker(context.Background(), &autoscalingCtx, []*apiv1.Node{node})

			sdCtx.Tracker = tracker
			gotEmptyToRemove, gotDrainToRemove, gotUnremovable := n.RemovableAt(context.Background(), &autoscalingCtx, sdCtx, now)

			assert.Empty(t, gotEmptyToRemove, "Expected no empty nodes to be removable")
			assert.Empty(t, gotDrainToRemove, "Expected no drain nodes to be removable")

			assert.Len(t, gotUnremovable, 1, "Expected number of unremovable nodes mismatch")
			if len(gotUnremovable) > 0 {
				assert.Equal(t, nodeName, gotUnremovable[0].Node.Name, "Unremovable node name mismatch")
				assert.Equal(t, tc.expectedReason, gotUnremovable[0].Reason, "UnremovableReason mismatch for test case")
			}
		})
	}
}

func buildTestNodeWithConfig(name string, config nodeStateConfig, now time.Time) *apiv1.Node {
	node := BuildTestNode(name, defaultNodeCpu, defaultNodeMem)
	SetNodeReadyState(node, config.isReady, now.Add(config.sinceOffset))

	if config.hasScaleDownDisabledAnnotation {
		if node.Annotations == nil {
			node.Annotations = make(map[string]string)
		}
		node.Annotations["cluster-autoscaler.kubernetes.io/scale-down-disabled"] = "true"
	}
	return node
}

func TestNodeLoadFromExistingTaints(t *testing.T) {
	deletionCandidateTaint := taints.DeletionCandidateTaint()
	currentTime := time.Now()

	n1 := BuildTestNode("n1", 1000, 1000)
	SetNodeReadyState(n1, true, currentTime)
	nt1 := deletionCandidateTaint
	ntt1 := currentTime.Add(-time.Minute * 2)
	nt1.Value = fmt.Sprint(ntt1.Unix())
	n1.Spec.Taints = append(n1.Spec.Taints, nt1)

	n2 := BuildTestNode("n2", 1000, 1000)
	SetNodeReadyState(n2, true, currentTime)

	n3 := BuildTestNode("n3", 1000, 1000)
	SetNodeReadyState(n3, true, currentTime)
	nt3 := deletionCandidateTaint
	ntt3 := currentTime.Add(-time.Minute * 20)
	nt3.Value = fmt.Sprint(ntt3.Unix())
	n3.Spec.Taints = append(n3.Spec.Taints, nt3)

	n4 := BuildTestNode("n4", 1000, 1000)
	SetNodeReadyState(n4, true, currentTime)
	nt4 := deletionCandidateTaint
	nt4.Value = "INVALID_VALUE"
	n4.Spec.Taints = append(n4.Spec.Taints, nt4)

	testCases := []struct {
		name                     string
		allNodes                 []*apiv1.Node
		expectedUnneededNodes    []*apiv1.Node
		nodeDeletionCandidateTTL time.Duration
	}{
		{
			name:                     "All deletion candidate nodes with standard TTL",
			allNodes:                 []*apiv1.Node{n1, n2},
			expectedUnneededNodes:    []*apiv1.Node{n1},
			nodeDeletionCandidateTTL: time.Minute * 5,
		},
		{
			name:                     "Nodes with expired deletion candidate taint",
			allNodes:                 []*apiv1.Node{n1, n2, n3},
			expectedUnneededNodes:    []*apiv1.Node{n1},
			nodeDeletionCandidateTTL: time.Minute * 5,
		},
		{
			name:                     "Nodes with invalid deletion candidate taint",
			allNodes:                 []*apiv1.Node{n1, n2, n3, n4},
			expectedUnneededNodes:    []*apiv1.Node{n1},
			nodeDeletionCandidateTTL: time.Minute * 5,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			nodes := NewNodes(nil)

			allNodeLister := kube_util.NewTestNodeLister(nil)
			allNodeLister.SetNodes(tc.allNodes)

			readyNodeLister := kube_util.NewTestNodeLister(nil)
			readyNodeLister.SetNodes(tc.allNodes)

			provider := testprovider.NewTestCloudProviderBuilder().Build()

			options := config.DefaultAutoscalingOptions()
			options.NodeDeletionCandidateTTL = tc.nodeDeletionCandidateTTL
			ctx := &ca_context.AutoscalingContext{
				CloudProvider:      provider,
				AutoscalingOptions: options,
			}

			ctx.ListerRegistry = kube_util.NewListerRegistry(allNodeLister, readyNodeLister,
				nil, nil, nil, nil, nil, nil, nil)
			assert.NoError(t, nodes.LoadFromExistingTaints(ctx, currentTime))

			unneededNodes := nodes.AsList()

			assert.Equal(t, len(tc.expectedUnneededNodes), len(unneededNodes),
				"Expected %d unneeded nodes but got %d", len(tc.expectedUnneededNodes), len(unneededNodes))

			expectedNodeNames := make(map[string]bool)
			for _, node := range tc.expectedUnneededNodes {
				expectedNodeNames[node.Name] = true
			}
			for _, candidate := range unneededNodes {
				_, found := expectedNodeNames[candidate.Node.Name]
				assert.True(t, found, "Node %s was not expected to be unneeded", candidate.Node.Name)
			}
			for _, expectedNode := range tc.expectedUnneededNodes {
				assert.True(t, nodes.Contains(expectedNode.Name),
					"Expected node %s to be in unneeded nodes but wasn't found", expectedNode.Name)
			}
		})
	}

}

func TestAsListPreservesOrder(t *testing.T) {
	const nodeCount = 20
	forward := make([]string, nodeCount)
	reversed := make([]string, nodeCount)
	for i := range nodeCount {
		name := fmt.Sprintf("n-%02d", i)
		forward[i] = name
		reversed[nodeCount-1-i] = name
	}

	testCases := []struct {
		name    string
		updates [][]string
		want    []string
	}{
		{
			name:    "single_update",
			updates: [][]string{forward},
			want:    forward,
		},
		{
			name:    "subsequent_update_replaces_order",
			updates: [][]string{forward, reversed},
			want:    reversed,
		},
		{
			name:    "duplicate_node_keeps_first_position",
			updates: [][]string{{"n-00", "n-01", "n-00", "n-02"}},
			want:    []string{"n-00", "n-01", "n-02"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.InsertNodeGroup(testprovider.NewTestNodeGroup("ng1", defaultNodeGroupMaxSize, 0, nodeCount, true, false, "", nil, nil))
			for _, name := range forward {
				provider.AddNode("ng1", BuildTestNode(name, defaultNodeCpu, defaultNodeMem))
			}

			n := NewNodes(&fakeScaleDownTimeGetter{unneededTime: defaultUnneededTime, unreadyTime: defaultUnreadyTime})
			autoscalingCtx := &ca_context.AutoscalingContext{CloudProvider: provider}
			ts := time.Now()
			for i, names := range tc.updates {
				batch := make([]simulator.NodeToBeRemoved, len(names))
				for j, name := range names {
					batch[j] = makeNode(name, fmt.Sprintf("v%d", i))
				}
				n.Update(t.Context(), autoscalingCtx, batch, ts.Add(time.Duration(i)*time.Minute))
			}

			if diff := cmp.Diff(tc.want, unneededNames(n.AsList())); diff != "" {
				t.Errorf("Nodes.AsList() after updates %v diff (-want +got):\n%s", tc.updates, diff)
			}
		})
	}
}

func TestDropPreservesOrder(t *testing.T) {
	const (
		nodeCount   = 20
		droppedNode = "n-07"
	)
	now := time.Now()
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.InsertNodeGroup(testprovider.NewTestNodeGroup("ng1", defaultNodeGroupMaxSize, 0, nodeCount, true, false, "", nil, nil))
	batch := make([]simulator.NodeToBeRemoved, nodeCount)
	allNodes := make([]*apiv1.Node, nodeCount)
	want := make([]string, 0, nodeCount-1)
	for i := range nodeCount {
		name := fmt.Sprintf("n-%02d", i)
		nn := makeNode(name, "v1")
		SetNodeReadyState(nn.Node, true, now.Add(-10*time.Minute))
		provider.AddNode("ng1", nn.Node)
		batch[i] = nn
		allNodes[i] = nn.Node
		if name != droppedNode {
			want = append(want, name)
		}
	}

	n := NewNodes(&fakeScaleDownTimeGetter{unneededTime: 5 * time.Minute, unreadyTime: 5 * time.Minute})
	autoscalingCtx := &ca_context.AutoscalingContext{CloudProvider: provider}
	n.Update(t.Context(), autoscalingCtx, batch, now.Add(-10*time.Minute))
	_ = n.AsList()

	n.Drop(droppedNode)
	n.Drop("missing-node")

	if n.Contains(droppedNode) {
		t.Errorf("Nodes.Contains(%q) after Drop(%q) = true, want false", droppedNode, droppedNode)
	}
	if diff := cmp.Diff(want, unneededNames(n.AsList())); diff != "" {
		t.Errorf("Nodes.AsList() after Drop(%q) diff (-want +got):\n%s", droppedNode, diff)
	}

	factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewFakeProvider(nil),
		CustomResourcesProcessor: customresources.NewDefaultCustomResourcesProcessor(false, false),
	})
	tracker, err := factory.NewMinQuotasTracker(t.Context(), autoscalingCtx, allNodes)
	if err != nil {
		t.Fatalf("NewMinQuotasTracker() failed: %v", err)
	}
	gotEmpty, gotNeedDrain, gotUnremovable := n.RemovableAt(t.Context(), autoscalingCtx, nodeprocessors.ScaleDownContext{
		ActuationStatus: &fakeActuationStatus{},
		Tracker:         tracker,
	}, now)
	if diff := cmp.Diff(want, removableNames(gotEmpty)); diff != "" {
		t.Errorf("Nodes.RemovableAt() after Drop(%q) empty diff (-want +got):\n%s", droppedNode, diff)
	}
	if got := removableNames(gotNeedDrain); len(got) != 0 {
		t.Errorf("Nodes.RemovableAt() after Drop(%q) needDrain = %v, want empty", droppedNode, got)
	}
	if got := unremovableNames(gotUnremovable); len(got) != 0 {
		t.Errorf("Nodes.RemovableAt() after Drop(%q) unremovable = %v, want empty", droppedNode, got)
	}
}

func TestClearEmptiesList(t *testing.T) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.InsertNodeGroup(testprovider.NewTestNodeGroup("ng1", defaultNodeGroupMaxSize, 0, 2, true, false, "", nil, nil))
	nn := makeNode("n-00", "v1")
	provider.AddNode("ng1", nn.Node)

	n := NewNodes(&fakeScaleDownTimeGetter{unneededTime: defaultUnneededTime, unreadyTime: defaultUnreadyTime})
	n.Update(t.Context(), &ca_context.AutoscalingContext{CloudProvider: provider}, []simulator.NodeToBeRemoved{nn}, time.Now())
	_ = n.AsList()

	n.Clear(t.Context())

	if got := len(n.AsList()); got != 0 {
		t.Errorf("len(Nodes.AsList()) after Clear() = %d, want 0", got)
	}
	if n.Contains("n-00") {
		t.Errorf("Nodes.Contains(%q) after Clear() = true, want false", "n-00")
	}
}

func TestRemovableAtPreservesOrder(t *testing.T) {
	const nodesPerBucket = 15
	emptyNames := make([]string, nodesPerBucket)
	drainNames := make([]string, nodesPerBucket)
	for i := range nodesPerBucket {
		emptyNames[i] = fmt.Sprintf("empty-%02d", i)
		drainNames[i] = fmt.Sprintf("drain-%02d", i)
	}

	testCases := []struct {
		name            string
		allowedRemovals int
		wantEmpty       []string
		wantNeedDrain   []string
		wantUnremovable []string
	}{
		{
			name:            "all_removable",
			allowedRemovals: 2 * nodesPerBucket,
			wantEmpty:       emptyNames,
			wantNeedDrain:   drainNames,
			wantUnremovable: nil,
		},
		{
			name:            "min_size_keeps_earlier_drain_nodes",
			allowedRemovals: nodesPerBucket + 5,
			wantEmpty:       emptyNames,
			wantNeedDrain:   drainNames[:5],
			wantUnremovable: drainNames[5:],
		},
		{
			name:            "min_size_keeps_earlier_empty_nodes",
			allowedRemovals: 10,
			wantEmpty:       emptyNames[:10],
			wantNeedDrain:   nil,
			wantUnremovable: slices.Concat(emptyNames[10:], drainNames),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			minSize := 2*nodesPerBucket - tc.allowedRemovals
			provider.InsertNodeGroup(testprovider.NewTestNodeGroup("ng", defaultNodeGroupMaxSize, minSize, 2*nodesPerBucket, true, false, "", nil, nil))

			// Interleave empty and drain candidates to verify each bucket keeps
			// its Update order.
			candidates := make([]simulator.NodeToBeRemoved, 0, 2*nodesPerBucket)
			allNodes := make([]*apiv1.Node, 0, 2*nodesPerBucket)
			addNode := func(name string, pods []*apiv1.Pod) {
				node := BuildTestNode(name, defaultNodeCpu, defaultNodeMem)
				SetNodeReadyState(node, true, now.Add(-10*time.Minute))
				provider.AddNode("ng", node)
				allNodes = append(allNodes, node)
				candidates = append(candidates, simulator.NodeToBeRemoved{
					Node:             node,
					PodsToReschedule: pods,
				})
			}
			for i := range nodesPerBucket {
				addNode(emptyNames[i], nil)
				addNode(drainNames[i], []*apiv1.Pod{BuildTestPod(fmt.Sprintf("pod-%02d", i), 1, 1)})
			}

			options := config.DefaultAutoscalingOptions()
			options.ScaleDownSimulationTimeout = testScaleDownTimeout
			autoscalingCtx := ca_context.AutoscalingContext{
				CloudProvider:      provider,
				AutoscalingOptions: options,
			}

			n := NewNodes(&fakeScaleDownTimeGetter{unneededTime: 5 * time.Minute, unreadyTime: 5 * time.Minute})
			n.Update(t.Context(), &autoscalingCtx, candidates, now.Add(-10*time.Minute))

			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            resourcequotas.NewFakeProvider(nil),
				CustomResourcesProcessor: customresources.NewDefaultCustomResourcesProcessor(false, false),
			})
			tracker, err := factory.NewMinQuotasTracker(t.Context(), &autoscalingCtx, allNodes)
			if err != nil {
				t.Fatalf("NewMinQuotasTracker() failed: %v", err)
			}

			gotEmpty, gotNeedDrain, gotUnremovable := n.RemovableAt(t.Context(), &autoscalingCtx, nodeprocessors.ScaleDownContext{
				ActuationStatus: &fakeActuationStatus{},
				Tracker:         tracker,
			}, now)

			if diff := cmp.Diff(tc.wantEmpty, removableNames(gotEmpty)); diff != "" {
				t.Errorf("Nodes.RemovableAt() (allowedRemovals=%d) empty diff (-want +got):\n%s", tc.allowedRemovals, diff)
			}
			if diff := cmp.Diff(tc.wantNeedDrain, removableNames(gotNeedDrain)); diff != "" {
				t.Errorf("Nodes.RemovableAt() (allowedRemovals=%d) needDrain diff (-want +got):\n%s", tc.allowedRemovals, diff)
			}
			if diff := cmp.Diff(tc.wantUnremovable, unremovableNames(gotUnremovable)); diff != "" {
				t.Errorf("Nodes.RemovableAt() (allowedRemovals=%d) unremovable diff (-want +got):\n%s", tc.allowedRemovals, diff)
			}
		})
	}
}

func unneededNames(nodes []*scaledown.UnneededNode) []string {
	if len(nodes) == 0 {
		return nil
	}
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.Node.Name
	}
	return names
}

func removableNames(nodes []simulator.NodeToBeRemoved) []string {
	if len(nodes) == 0 {
		return nil
	}
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.Node.Name
	}
	return names
}

func unremovableNames(nodes []simulator.UnremovableNode) []string {
	if len(nodes) == 0 {
		return nil
	}
	names := make([]string, len(nodes))
	for i, n := range nodes {
		names[i] = n.Node.Name
	}
	return names
}

type fakeActuationStatus struct {
	recentEvictions []*apiv1.Pod
	deletionCount   map[string]int
}

func (f *fakeActuationStatus) RecentEvictions() []*apiv1.Pod {
	return f.recentEvictions
}

func (f *fakeActuationStatus) DeletionsInProgress() ([]string, []string) {
	return nil, nil
}

func (f *fakeActuationStatus) DeletionResults() (map[string]status.NodeDeleteResult, time.Time) {
	return nil, time.Time{}
}

func (f *fakeActuationStatus) DeletionsCount(nodeGroup string) int {
	return f.deletionCount[nodeGroup]
}

type fakeScaleDownTimeGetter struct {
	unneededTime time.Duration
	unreadyTime  time.Duration
	returnError  bool
}

func (f *fakeScaleDownTimeGetter) GetScaleDownUnneededTime(ctx context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	if f.returnError {
		return 0, fmt.Errorf("simulated error getting unneeded time")
	}
	return f.unneededTime, nil
}

func (f *fakeScaleDownTimeGetter) GetScaleDownUnreadyTime(ctx context.Context, _ cloudprovider.NodeGroup) (time.Duration, error) {
	if f.returnError {
		return 0, fmt.Errorf("simulated error getting unready time")
	}
	return f.unreadyTime, nil
}
