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

package predicate

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	scheduler_config_latest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	schedulerplugins "k8s.io/kubernetes/pkg/scheduler/framework/plugins"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodevolumelimits"
	schedulerframeworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"

	featuretesting "k8s.io/component-base/featuregate/testing"
	testconfig "sigs.k8s.io/cluster-autoscaler/pkg/config/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/store"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/scheduler"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestRunFiltersOnNode(t *testing.T) {
	p450 := BuildTestPod("p450", 450, 500000)
	p600 := BuildTestPod("p600", 600, 500000)
	p8000 := BuildTestPod("p8000", 8000, 0)
	p500 := BuildTestPod("p500", 500, 500000)
	podWithAffinity := BuildTestPod("pod_with_affinity", 500, 500, WithNodeNamesAffinity("n1000"))
	podWithInvalidAffinity := BuildTestPod("pod_with_affinity", 500, 500, WithNodeNamesAffinity("non-existing-node"))

	n1000 := BuildTestNode("n1000", 1000, 2000000)
	SetNodeReadyState(n1000, true, time.Time{})
	n1000Unschedulable := BuildTestNode("n1000", 1000, 2000000)
	SetNodeReadyState(n1000Unschedulable, true, time.Time{})

	// temp dir
	tmpDir := t.TempDir()

	customConfigFile := filepath.Join(tmpDir, "custom_config.yaml")
	if err := os.WriteFile(customConfigFile,
		[]byte(testconfig.SchedulerConfigNodeResourcesFitDisabled),
		os.FileMode(0600)); err != nil {
		t.Fatal(err)
	}
	customConfig, err := scheduler.ConfigFromPath(customConfigFile)
	assert.NoError(t, err)

	tests := []struct {
		name                        string
		customConfig                *config.KubeSchedulerConfiguration
		node                        *apiv1.Node
		scheduledPods               []*apiv1.Pod
		testPod                     *apiv1.Pod
		expectError                 bool
		wantFailingPredicateName    string
		wantFailingPredicateReasons []string
		wantErrorSubstrings         []string
	}{
		// default predicate checker test cases
		{
			name:                        "default - other pod - insuficient cpu",
			node:                        n1000,
			scheduledPods:               []*apiv1.Pod{p450},
			testPod:                     p600,
			expectError:                 true,
			wantFailingPredicateName:    "NodeResourcesFit",
			wantFailingPredicateReasons: []string{"Insufficient cpu"},
			wantErrorSubstrings:         []string{"NodeResourcesFit", "Insufficient cpu"},
		},
		{
			name:          "default - other pod - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{p450},
			testPod:       p500,
			expectError:   false,
		},
		{
			name:                        "default - empty - insuficient cpu",
			node:                        n1000,
			scheduledPods:               []*apiv1.Pod{},
			testPod:                     p8000,
			expectError:                 true,
			wantFailingPredicateName:    "NodeResourcesFit",
			wantFailingPredicateReasons: []string{"Insufficient cpu"},
			wantErrorSubstrings:         []string{"NodeResourcesFit", "Insufficient cpu"},
		},
		{
			name:                        "default - empty - ok",
			node:                        n1000,
			scheduledPods:               []*apiv1.Pod{},
			testPod:                     p600,
			expectError:                 false,
			wantFailingPredicateName:    "NodeResourcesFit",
			wantFailingPredicateReasons: []string{"Insufficient cpu"},
		},
		{
			name:          "default - affinity on existing node - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{},
			testPod:       podWithAffinity,
			expectError:   false,
		},
		{
			name:                     "default - affinity on non-existing node - error",
			node:                     n1000,
			scheduledPods:            []*apiv1.Pod{},
			testPod:                  podWithInvalidAffinity,
			expectError:              true,
			customConfig:             customConfig,
			wantFailingPredicateName: "NodeAffinity",
			wantErrorSubstrings:      []string{"PreFilter filtered the Node out"},
		},
		// custom predicate checker test cases
		{
			name:          "custom - other pod - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{p450},
			testPod:       p600,
			expectError:   false,
			customConfig:  customConfig,
		},
		{
			name:          "custom -other pod - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{p450},
			testPod:       p500,
			expectError:   false,
			customConfig:  customConfig,
		},
		{
			name:          "custom -empty - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{},
			testPod:       p8000,
			expectError:   false,
			customConfig:  customConfig,
		},
		{
			name:          "custom -empty - ok",
			node:          n1000,
			scheduledPods: []*apiv1.Pod{},
			testPod:       p600,
			expectError:   false,
			customConfig:  customConfig,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(tt.customConfig)
			assert.NoError(t, err)
			err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(tt.node, tt.scheduledPods...))
			assert.NoError(t, err)

			node, state, predicateError := pluginRunner.RunFiltersOnNode(tt.testPod, tt.node.Name)
			if tt.expectError {
				assert.Nil(t, node)
				assert.Nil(t, state)
				assert.NotNil(t, predicateError)
				assert.Equal(t, clustersnapshot.FailingPredicateError, predicateError.Type())
				assert.Equal(t, tt.wantFailingPredicateName, predicateError.FailingPredicateName())
				assert.Equal(t, tt.wantFailingPredicateReasons, predicateError.FailingPredicateReasons())
				for _, wantErrorSubstring := range tt.wantErrorSubstrings {
					assert.Contains(t, predicateError.Error(), wantErrorSubstring)
				}
			} else {
				assert.Nil(t, predicateError)
				assert.NotNil(t, state)
				assert.Equal(t, tt.node, node)
			}
		})
	}
}

func TestRunFilterUntilPassingNode(t *testing.T) {
	p900 := BuildTestPod("p900", 900, 1000)
	p1900 := BuildTestPod("p1900", 1900, 1000)
	p2100 := BuildTestPod("p2100", 2100, 1000)

	n1000 := BuildTestNode("n1000", 1000, 2000000)
	n2000 := BuildTestNode("n2000", 2000, 2000000)

	// temp dir
	tmpDir := t.TempDir()

	customConfigFile := filepath.Join(tmpDir, "custom_config.yaml")
	if err := os.WriteFile(customConfigFile,
		[]byte(testconfig.SchedulerConfigNodeResourcesFitDisabled),
		os.FileMode(0600)); err != nil {
		t.Fatal(err)
	}
	customConfig, err := scheduler.ConfigFromPath(customConfigFile)
	assert.NoError(t, err)

	testCases := []struct {
		name          string
		customConfig  *config.KubeSchedulerConfiguration
		pod           *apiv1.Pod
		expectedNodes []string
		expectError   bool
	}{
		// default predicate checker test cases
		{
			name:          "default - small pod - no error",
			pod:           p900,
			expectedNodes: []string{"n1000", "n2000"},
			expectError:   false,
		},
		{
			name:          "default - medium pod - no error",
			pod:           p1900,
			expectedNodes: []string{"n2000"},
			expectError:   false,
		},
		{
			name:        "default - large pod - insufficient cpu",
			pod:         p2100,
			expectError: true,
		},

		// custom predicate checker test cases
		{
			name:          "custom - small pod - no error",
			customConfig:  customConfig,
			pod:           p900,
			expectedNodes: []string{"n1000", "n2000"},
			expectError:   false,
		},
		{
			name:          "custom - medium pod - no error",
			customConfig:  customConfig,
			pod:           p1900,
			expectedNodes: []string{"n1000", "n2000"},
			expectError:   false,
		},
		{
			name:          "custom - large pod - insufficient cpu",
			customConfig:  customConfig,
			pod:           p2100,
			expectedNodes: []string{"n1000", "n2000"},
			expectError:   false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(tc.customConfig)
			assert.NoError(t, err)

			err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1000))
			assert.NoError(t, err)
			err = snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2000))
			assert.NoError(t, err)

			node, state, err := pluginRunner.RunFiltersUntilPassingNode(tc.pod, clustersnapshot.SchedulingOptions{IsNodeAcceptable: func(info *framework.NodeInfo) bool { return true }})
			if tc.expectError {
				assert.Nil(t, node)
				assert.Nil(t, state)
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, state)
				assert.Contains(t, tc.expectedNodes, node.Name)
			}
		})
	}
}

func TestRunFilterUntilPassingNode_NodeOrdering(t *testing.T) {
	p100 := BuildTestPod("p100", 100, 1000)

	n1 := BuildTestNode("n1", 1000, 2000000)
	n2 := BuildTestNode("n2", 1000, 2000000)
	n3 := BuildTestNode("n3", 1000, 2000000)
	n4 := BuildTestNode("n4", 1000, 2000000)

	reverseOrderedIterator := clustersnapshot.NewPriorityNodeOrderMapping(func(a, b *framework.NodeInfo) bool {
		return a.Node().Name > b.Node().Name
	})

	pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(nil)
	pluginRunner.parallelism = 1 // Parallelism being 1 is essential in this test to make sure we go through nodes in order.
	assert.NoError(t, err)
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n4)))

	var visitOrder []string

	_, _, err = pluginRunner.RunFiltersUntilPassingNode(p100, clustersnapshot.SchedulingOptions{
		NodeOrdering: reverseOrderedIterator,
		IsNodeAcceptable: func(info *framework.NodeInfo) bool {
			visitOrder = append(visitOrder, info.Node().Name)
			return info.Node().Name == "n1" // This is the last node, we want to go through all the nodes.
		},
	})

	assert.NoError(t, err)
	assert.Equal(t, []string{"n4", "n3", "n2", "n1"}, visitOrder)
}

// earlyExitNodeOrderMapping is a NodeOrderMapping that iterates in the ascending order of node names
// but stops iterating after a certain number of nodes by returning nil.
type earlyExitNodeOrderMapping struct {
	sortedNodesOrdering clustersnapshot.NodeOrderMapping
	limit               int
}

func newEarlyExitNodeOrderMapping(limit int) *earlyExitNodeOrderMapping {
	return &earlyExitNodeOrderMapping{
		sortedNodesOrdering: clustersnapshot.NewPriorityNodeOrderMapping(func(a, b *framework.NodeInfo) bool {
			return a.Node().Name < b.Node().Name
		}),
		limit: limit,
	}
}
func (m *earlyExitNodeOrderMapping) Reset(nodeInfos []*framework.NodeInfo) {
	m.sortedNodesOrdering.Reset(nodeInfos)
}
func (m *earlyExitNodeOrderMapping) At(i int) int {
	if i >= m.limit {
		return -1
	}
	return m.sortedNodesOrdering.At(i)
}
func (m *earlyExitNodeOrderMapping) MarkMatch(index int) {
	m.sortedNodesOrdering.MarkMatch(index)
}
func (m *earlyExitNodeOrderMapping) PreferProcessingInOrder() bool {
	return m.sortedNodesOrdering.PreferProcessingInOrder()
}

func TestRunFilterUntilPassingNode_ExitEarlyWhenOrderingReturnNegativeOne(t *testing.T) {
	p100 := BuildTestPod("p100", 100, 1000)
	n1 := BuildTestNode("n1", 1000, 2000000)
	n2 := BuildTestNode("n2", 1000, 2000000)
	n3 := BuildTestNode("n3", 1000, 2000000)

	pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(nil)
	pluginRunner.parallelism = 1
	assert.NoError(t, err)
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n1)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n2)))
	assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(n3)))

	iter := newEarlyExitNodeOrderMapping(1) // Only allow visiting index 0 (node n1).
	var nodesVisited []string

	_, _, err = pluginRunner.RunFiltersUntilPassingNode(p100, clustersnapshot.SchedulingOptions{
		NodeOrdering: iter,
		IsNodeAcceptable: func(info *framework.NodeInfo) bool {
			nodesVisited = append(nodesVisited, info.Node().Name)
			return false
		},
	})

	assert.Error(t, err) // Should not find node.
	assert.Equal(t, []string{"n1"}, nodesVisited)
}

func TestRunFilterUntilPassingNode_PreferSmallestSteps(t *testing.T) {
	p100 := BuildTestPod("p100", 100, 1000)

	orderedIterator := clustersnapshot.NewPriorityNodeOrderMapping(func(a, b *framework.NodeInfo) bool {
		return a.Node().Name < b.Node().Name
	})

	pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(nil)
	pluginRunner.parallelism = 16
	assert.NoError(t, err)
	// Many more nodes than workers, so that n001 and n002 are in the same chunk.
	for i := 1; i <= 100; i++ {
		assert.NoError(t, snapshot.AddNodeInfo(framework.NewTestNodeInfo(BuildTestNode(fmt.Sprintf("n%03d", i), 1000, 2000000))))
	}

	// We want to ensure that even if n002 is checked faster, n001 is preferred if it also passes.
	// We use channels to block n001's evaluation until n002 has been visited, ensuring n002
	// would finish first if not for the logic that prefers smallest steps.
	delayFirstNode := make(chan struct{})
	firstNodeReached := make(chan struct{})
	secondNodeVisited := make(chan struct{})
	schedulingFinished := make(chan struct{})

	chosenNodeName := ""

	go func() {
		node, _, err := pluginRunner.RunFiltersUntilPassingNode(p100, clustersnapshot.SchedulingOptions{
			NodeOrdering: orderedIterator, // Needed to make the test deterministic.
			IsNodeAcceptable: func(info *framework.NodeInfo) bool {
				switch info.Node().Name {
				case "n001":
					close(firstNodeReached)
					<-delayFirstNode
					return true
				case "n002":
					// Make sure that n002 passes while n001 is being checked.
					<-firstNodeReached
					close(secondNodeVisited)
					return true
				default:
					return false
				}
			},
		})
		assert.NoError(t, err)
		chosenNodeName = node.Name
		close(schedulingFinished)
	}()

	select {
	case <-secondNodeVisited:
	case <-time.After(5 * time.Second):
		// E.g. n002 is queued behind n001 on the same worker.
		t.Errorf("Timeout while waiting for n002 to be visited while n001 is being checked.")
	}
	assert.Empty(t, chosenNodeName)

	close(delayFirstNode)
	<-schedulingFinished
	assert.Equal(t, "n001", chosenNodeName)
}

func TestDebugInfo(t *testing.T) {
	p1 := BuildTestPod("p1", 0, 0)
	node1 := BuildTestNode("n1", 1000, 2000000)
	node1.Spec.Taints = []apiv1.Taint{
		{
			Key:    "SomeTaint",
			Value:  "WhyNot?",
			Effect: apiv1.TaintEffectNoSchedule,
		},
		{
			Key:    "RandomTaint",
			Value:  "JustBecause",
			Effect: apiv1.TaintEffectNoExecute,
		},
	}
	SetNodeReadyState(node1, true, time.Time{})

	// with default predicate checker
	defaultPluginRunner, clusterSnapshot, err := newTestPluginRunnerAndSnapshot(nil)
	assert.NoError(t, err)

	err = clusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node1))
	assert.NoError(t, err)

	_, _, predicateErr := defaultPluginRunner.RunFiltersOnNode(p1, "n1")
	assert.NotNil(t, predicateErr)
	assert.Contains(t, predicateErr.FailingPredicateReasons(), "node(s) had untolerated taint(s)")
	assert.Contains(t, predicateErr.Error(), "node(s) had untolerated taint(s)")
	assert.Contains(t, predicateErr.Error(), "RandomTaint")
	assert.Contains(t, predicateErr.Error(), "SomeTaint")

	// with custom predicate checker

	// temp dir
	tmpDir := t.TempDir()

	customConfigFile := filepath.Join(tmpDir, "custom_config.yaml")
	if err := os.WriteFile(customConfigFile,
		[]byte(testconfig.SchedulerConfigTaintTolerationDisabled),
		os.FileMode(0600)); err != nil {
		t.Fatal(err)
	}

	customConfig, err := scheduler.ConfigFromPath(customConfigFile)
	assert.NoError(t, err)
	customPluginRunner, clusterSnapshot, err := newTestPluginRunnerAndSnapshot(customConfig)
	assert.NoError(t, err)

	err = clusterSnapshot.AddNodeInfo(framework.NewTestNodeInfo(node1))
	assert.NoError(t, err)

	_, _, predicateErr = customPluginRunner.RunFiltersOnNode(p1, "n1")
	assert.Nil(t, predicateErr)
}

func newTestPluginRunnerAndSnapshot(schedConfig *config.KubeSchedulerConfiguration) (*SchedulerPluginRunner, clustersnapshot.ClusterSnapshot, error) {
	if schedConfig == nil {
		defaultConfig, err := scheduler_config_latest.Default()
		if err != nil {
			return nil, nil, err
		}
		schedConfig = defaultConfig
	}

	fwHandle, err := framework.NewHandle(context.Background(), informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0), schedConfig, true, false)
	if err != nil {
		return nil, nil, err
	}
	snapshot := NewPredicateSnapshot(store.NewBasicSnapshotStore(), fwHandle, true, 1, false, 0)
	return NewSchedulerPluginRunner(fwHandle, snapshot, 1, 0), snapshot, nil
}

func BenchmarkRunFiltersUntilPassingNode(b *testing.B) {
	featuretesting.SetFeatureGateDuringTest(b, utilfeature.DefaultFeatureGate, features.InterPodAffinityHostnameFastPath, true)
	pod := BuildTestPod("p", 100, 1000, WithPodHostnameAntiAffinity(map[string]string{"app": "p"}), WithLabels(map[string]string{"app": "p"}))
	nodes := make([]*apiv1.Node, 0, 5001)
	podsOnNodes := make(map[string][]*apiv1.Pod)

	for i := 0; i < 5000; i++ {
		nodeName := fmt.Sprintf("n-%d", i)
		node := BuildTestNode(nodeName, 10, 1000)
		nodes = append(nodes, node)
		// Add 10 small pods to each node
		pods := make([]*apiv1.Pod, 0, 10)
		for j := 0; j < 10; j++ {
			pods = append(pods, BuildTestPod(fmt.Sprintf("p-%d-%d", i, j), 1, 1, WithLabels(map[string]string{"app": "p"})))
		}
		podsOnNodes[nodeName] = pods
	}
	// Last node is the only one that can fit the pod.
	lastNodeName := fmt.Sprintf("n-%d", len(nodes))
	lastNode := BuildTestNode(lastNodeName, 1000, 1000)
	nodes = append(nodes, lastNode)

	pluginRunner, snapshot, err := newTestPluginRunnerAndSnapshot(nil)
	assert.NoError(b, err)

	for _, node := range nodes {
		err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, podsOnNodes[node.Name]...))
		assert.NoError(b, err)
	}

	testCases := []struct {
		parallelism int
	}{
		{parallelism: 1},
		{parallelism: 2},
		{parallelism: 4},
		{parallelism: 8},
		{parallelism: 16},
	}

	for _, tc := range testCases {
		b.Run(fmt.Sprintf("parallelism-%d", tc.parallelism), func(b *testing.B) {
			pluginRunner.parallelism = tc.parallelism
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, _, err := pluginRunner.RunFiltersUntilPassingNode(pod, clustersnapshot.SchedulingOptions{
					NodeOrdering: clustersnapshot.NewLastIndexOrderMapping(1),
				})
				assert.NoError(b, err)
			}
		})
	}
}

func newVanillaTestPluginRunnerAndSnapshot(t *testing.T, draEnabled bool) (*SchedulerPluginRunner, clustersnapshot.ClusterSnapshot) {
	t.Helper()
	defaultConfig, err := scheduler_config_latest.Default()
	assert.NoError(t, err)

	ctx := context.Background()
	informerFactory := informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0)
	sharedLister := framework.NewDelegatingSchedulerSharedLister()
	sharedCSIManager := nodevolumelimits.NewCSIManager(informerFactory.Storage().V1().CSINodes().Lister())
	opts := []schedulerframeworkruntime.Option{
		schedulerframeworkruntime.WithInformerFactory(informerFactory),
		schedulerframeworkruntime.WithSnapshotSharedLister(sharedLister),
		schedulerframeworkruntime.WithSharedCSIManager(sharedCSIManager),
	}
	if draEnabled {
		opts = append(opts, schedulerframeworkruntime.WithSharedDRAManager(sharedLister))
	} else {
		opts = append(opts, schedulerframeworkruntime.WithSharedDRAManager(dynamicresources.NewNoOpDRAManager()))
	}
	fw, err := schedulerframeworkruntime.NewFramework(ctx, schedulerplugins.NewInTreeRegistry(), &defaultConfig.Profiles[0], opts...)
	assert.NoError(t, err)

	handle := &framework.Handle{
		Framework:              fw,
		NoDRAFramework:         fw,
		DelegatingLister:       sharedLister,
		NamespaceLister:        informerFactory.Core().V1().Namespaces().Lister(),
		DefaultProfileFastPath: false,
	}
	snapshot := NewPredicateSnapshot(store.NewBasicSnapshotStore(), handle, draEnabled, 1, false, 0)
	return NewSchedulerPluginRunner(handle, snapshot, 1, 0), snapshot
}

func TestFastFilterParityWithVanillaFramework(t *testing.T) {
	for _, hostnameFastPath := range []bool{true, false} {
		t.Run(fmt.Sprintf("hostnameFastPath=%v", hostnameFastPath), func(t *testing.T) {
			featuretesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.InterPodAffinityHostnameFastPath, hostnameFastPath)

			fastRunner, fastSnap, err := newTestPluginRunnerAndSnapshot(nil)
			assert.NoError(t, err)
			assert.True(t, fastRunner.fwHandle.DefaultProfileFastPath, "expected default profile fast path to be enabled")

			vanillaRunner, vanillaSnap := newVanillaTestPluginRunnerAndSnapshot(t, true)

			nNormal := BuildTestNode("n-normal", 2000, 4096)
			nNormal.Labels = map[string]string{
				apiv1.LabelHostname:     "n-normal",
				apiv1.LabelTopologyZone: "zone-a",
				"pool":                  "general",
				"tier":                  "1",
			}
			nNormal.Status.Allocatable[apiv1.ResourceEphemeralStorage] = *resource.NewQuantity(10000, resource.DecimalSI)
			nNormal.Status.Allocatable["nvidia.com/gpu"] = *resource.NewQuantity(1, resource.DecimalSI)
			SetNodeReadyState(nNormal, true, time.Time{})

			nUnsched := BuildTestNode("n-unsched", 2000, 4096)
			nUnsched.Spec.Unschedulable = true
			nUnsched.Labels = map[string]string{apiv1.LabelHostname: "n-unsched", apiv1.LabelTopologyZone: "zone-b", "pool": "general"}
			SetNodeReadyState(nUnsched, true, time.Time{})

			nTainted := BuildTestNode("n-tainted", 2000, 4096)
			nTainted.Labels = map[string]string{apiv1.LabelHostname: "n-tainted", apiv1.LabelTopologyZone: "zone-c", "pool": "gpu"}
			nTainted.Spec.Taints = []apiv1.Taint{
				{Key: "dedicated", Value: "gpu", Effect: apiv1.TaintEffectNoSchedule},
				{Key: "soft", Value: "x", Effect: apiv1.TaintEffectPreferNoSchedule},
			}
			SetNodeReadyState(nTainted, true, time.Time{})

			nFullPods := BuildTestNode("n-full-pods", 4000, 8192)
			nFullPods.Labels = map[string]string{apiv1.LabelHostname: "n-full-pods", apiv1.LabelTopologyZone: "zone-a", "pool": "general"}
			nFullPods.Status.Allocatable[apiv1.ResourcePods] = *resource.NewQuantity(1, resource.DecimalSI)
			SetNodeReadyState(nFullPods, true, time.Time{})

			// Existing pod with required hostname + zone anti-affinity on n-full-pods and n-anti.
			existingHostAntiPod := BuildTestPod("existing-host-anti", 100, 100)
			existingHostAntiPod.Labels = map[string]string{"app": "web"}
			existingHostAntiPod.Spec.Affinity = &apiv1.Affinity{
				PodAntiAffinity: &apiv1.PodAntiAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: []apiv1.PodAffinityTerm{
						{
							LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "conflict-host"}},
							TopologyKey:   apiv1.LabelHostname,
						},
						{
							LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "conflict-zone"}},
							TopologyKey:   apiv1.LabelTopologyZone,
						},
					},
				},
			}

			nAnti := BuildTestNode("n-anti", 4000, 8192)
			nAnti.Labels = map[string]string{apiv1.LabelHostname: "n-anti", apiv1.LabelTopologyZone: "zone-z", "pool": "general"}
			SetNodeReadyState(nAnti, true, time.Time{})

			nodes := []*apiv1.Node{nNormal, nUnsched, nTainted, nFullPods, nAnti}
			for _, node := range nodes {
				var pods []*apiv1.Pod
				if node.Name == "n-full-pods" {
					pods = []*apiv1.Pod{BuildTestPod("filler", 100, 100)}
				}
				if node.Name == "n-anti" {
					pods = []*apiv1.Pod{existingHostAntiPod}
				}
				assert.NoError(t, fastSnap.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
				assert.NoError(t, vanillaSnap.AddNodeInfo(framework.NewTestNodeInfo(node, pods...)))
			}

			restartAlways := apiv1.ContainerRestartPolicyAlways
			testPods := []*apiv1.Pod{
				BuildTestPod("basic-fit", 500, 1024),
				func() *apiv1.Pod {
					p := BuildTestPod("node-name-match", 100, 100)
					p.Spec.NodeName = "n-normal"
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-name-miss", 100, 100)
					p.Spec.NodeName = "does-not-exist"
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("tolerates-unsched", 100, 100)
					p.Spec.NodeName = "n-unsched"
					p.Spec.Tolerations = []apiv1.Toleration{{Key: apiv1.TaintNodeUnschedulable, Operator: apiv1.TolerationOpExists, Effect: apiv1.TaintEffectNoSchedule}}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("tolerates-gpu-taint", 100, 100)
					p.Spec.NodeSelector = map[string]string{"pool": "gpu"}
					p.Spec.Tolerations = []apiv1.Toleration{{Key: "dedicated", Operator: apiv1.TolerationOpEqual, Value: "gpu", Effect: apiv1.TaintEffectNoSchedule}}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-ops", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: []apiv1.NodeSelectorTerm{
									{
										MatchExpressions: []apiv1.NodeSelectorRequirement{
											{Key: "pool", Operator: apiv1.NodeSelectorOpIn, Values: []string{"general", "other"}},
											{Key: "tier", Operator: apiv1.NodeSelectorOpExists},
											{Key: "absent", Operator: apiv1.NodeSelectorOpDoesNotExist},
											{Key: apiv1.LabelTopologyZone, Operator: apiv1.NodeSelectorOpNotIn, Values: []string{"zone-b"}},
										},
									},
								},
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-empty-terms", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: nil,
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-matchfields", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: []apiv1.NodeSelectorTerm{
									{
										MatchFields: []apiv1.NodeSelectorRequirement{
											{Key: metav1.ObjectNameField, Operator: apiv1.NodeSelectorOpIn, Values: []string{"n-normal"}},
										},
									},
								},
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-matchfields-conflict", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: []apiv1.NodeSelectorTerm{
									{
										MatchFields: []apiv1.NodeSelectorRequirement{
											{Key: metav1.ObjectNameField, Operator: apiv1.NodeSelectorOpIn, Values: []string{"n-normal"}},
											{Key: metav1.ObjectNameField, Operator: apiv1.NodeSelectorOpIn, Values: []string{"n-anti"}},
										},
									},
								},
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-gt", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: []apiv1.NodeSelectorTerm{
									{
										MatchExpressions: []apiv1.NodeSelectorRequirement{
											{Key: "tier", Operator: apiv1.NodeSelectorOpGt, Values: []string{"0"}},
										},
									},
								},
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("node-aff-invalid-syntax", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						NodeAffinity: &apiv1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
								NodeSelectorTerms: []apiv1.NodeSelectorTerm{
									{
										MatchExpressions: []apiv1.NodeSelectorRequirement{
											{Key: "invalid key!!!", Operator: apiv1.NodeSelectorOpIn, Values: []string{"x"}},
										},
									},
								},
							},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("multi-reason-resources", 9000, 999999)
					p.Spec.Containers[0].Resources.Requests[apiv1.ResourceEphemeralStorage] = *resource.NewQuantity(50000, resource.DecimalSI)
					p.Spec.Containers[0].Resources.Requests["nvidia.com/gpu"] = *resource.NewQuantity(2, resource.DecimalSI)
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("with-overhead", 500, 500)
					p.Spec.Overhead = apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewMilliQuantity(1600, resource.DecimalSI)}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("with-init-and-sidecar", 500, 500)
					p.Spec.InitContainers = []apiv1.Container{
						{
							Name:          "sidecar",
							RestartPolicy: &restartAlways,
							Resources:     apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewMilliQuantity(600, resource.DecimalSI)}},
						},
						{
							Name:      "init-big",
							Resources: apiv1.ResourceRequirements{Requests: apiv1.ResourceList{apiv1.ResourceCPU: *resource.NewMilliQuantity(1500, resource.DecimalSI)}},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("conflict-host-pod", 100, 100)
					p.Labels = map[string]string{"app": "conflict-host"}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("conflict-zone-pod", 100, 100)
					p.Labels = map[string]string{"app": "conflict-zone"}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("with-projected-vol", 100, 100)
					p.Spec.Volumes = []apiv1.Volume{{
						Name:         "token",
						VolumeSource: apiv1.VolumeSource{Projected: BuildServiceTokenProjectedVolumeSource("token")},
					}}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("with-ephemeral-container", 100, 100)
					p.Spec.EphemeralContainers = []apiv1.EphemeralContainer{{EphemeralContainerCommon: apiv1.EphemeralContainerCommon{Name: "dbg"}}}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("pref-aff-invalid-label-key", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						PodAffinity: &apiv1.PodAffinity{
							PreferredDuringSchedulingIgnoredDuringExecution: []apiv1.WeightedPodAffinityTerm{{
								Weight: 50,
								PodAffinityTerm: apiv1.PodAffinityTerm{
									TopologyKey:   apiv1.LabelHostname,
									LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"INVALID_PREFIX/key": "v"}},
								},
							}},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("pref-antiaff-invalid-ns-selector", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						PodAntiAffinity: &apiv1.PodAntiAffinity{
							PreferredDuringSchedulingIgnoredDuringExecution: []apiv1.WeightedPodAffinityTerm{{
								Weight: 50,
								PodAffinityTerm: apiv1.PodAffinityTerm{
									TopologyKey: apiv1.LabelHostname,
									NamespaceSelector: &metav1.LabelSelector{
										MatchExpressions: []metav1.LabelSelectorRequirement{{
											Key:      "env",
											Operator: metav1.LabelSelectorOperator("BadOp"),
											Values:   []string{"prod"},
										}},
									},
								},
							}},
						},
					}
					return p
				}(),
				func() *apiv1.Pod {
					p := BuildTestPod("pref-aff-valid-selector", 100, 100)
					p.Spec.Affinity = &apiv1.Affinity{
						PodAffinity: &apiv1.PodAffinity{
							PreferredDuringSchedulingIgnoredDuringExecution: []apiv1.WeightedPodAffinityTerm{{
								Weight: 50,
								PodAffinityTerm: apiv1.PodAffinityTerm{
									TopologyKey: apiv1.LabelHostname,
									LabelSelector: &metav1.LabelSelector{
										MatchLabels: map[string]string{"app": "web"},
									},
								},
							}},
						},
					}
					return p
				}(),
			}

			for _, pod := range testPods {
				for _, node := range nodes {
					_, _, fastErr := fastRunner.RunFiltersOnNode(pod, node.Name)
					_, _, vanillaErr := vanillaRunner.RunFiltersOnNode(pod, node.Name)
					if vanillaErr == nil {
						assert.Nil(t, fastErr, "pod=%s node=%s expected nil err, got %v", pod.Name, node.Name, fastErr)
					} else {
						if assert.NotNil(t, fastErr, "pod=%s node=%s expected err %v, got nil", pod.Name, node.Name, vanillaErr) {
							assert.Equal(t, vanillaErr.FailingPredicateName(), fastErr.FailingPredicateName(), "pod=%s node=%s failing predicate mismatch", pod.Name, node.Name)
							assert.Equal(t, vanillaErr.FailingPredicateReasons(), fastErr.FailingPredicateReasons(), "pod=%s node=%s reasons mismatch", pod.Name, node.Name)
						}
					}
				}

				// Also verify RunFiltersUntilPassingNode parity across fixed node order.
				fastNode, _, fastAnyErr := fastRunner.RunFiltersUntilPassingNode(pod, clustersnapshot.SchedulingOptions{
					NodeOrdering: clustersnapshot.NewLastIndexOrderMapping(1),
				})
				vanillaNode, _, vanillaAnyErr := vanillaRunner.RunFiltersUntilPassingNode(pod, clustersnapshot.SchedulingOptions{
					NodeOrdering: clustersnapshot.NewLastIndexOrderMapping(1),
				})
				if vanillaAnyErr == nil {
					assert.Nil(t, fastAnyErr, "pod=%s UntilPassingNode expected pass, got %v", pod.Name, fastAnyErr)
					assert.NotEmpty(t, fastNode, "pod=%s UntilPassingNode expected node", pod.Name)
					assert.NotEmpty(t, vanillaNode)
				} else {
					if assert.NotNil(t, fastAnyErr, "pod=%s UntilPassingNode expected failure %v, got node %s", pod.Name, vanillaAnyErr, fastNode) {
						assert.Equal(t, vanillaAnyErr.Type(), fastAnyErr.Type(), "pod=%s UntilPassingNode error type mismatch", pod.Name)
					}
				}
			}
		})
	}
}

func TestLazyFailingFilterDebugInfoParityAndTaintIsolation(t *testing.T) {
	runner, snap, err := newTestPluginRunnerAndSnapshot(nil)
	assert.NoError(t, err)

	// 1. Empty node name must still render debugInfo=nodeName: "" (not omitted).
	emptyNameNode := BuildTestNode("", 100, 100)
	assert.NoError(t, snap.AddNodeInfo(framework.NewTestNodeInfo(emptyNameNode)))
	bigPod := BuildTestPod("too-big", 500, 500)
	_, _, schedErr := runner.RunFiltersOnNode(bigPod, "")
	if assert.Error(t, schedErr) {
		assert.Contains(t, schedErr.Error(), `debugInfo=nodeName: ""`)
	}

	// 2. TaintToleration failure must clone taints so later mutations do not alter Error().
	taintedNode := BuildTestNode("tainted-node", 1000, 1000)
	taintedNode.Spec.Taints = []apiv1.Taint{{Key: "gpu", Value: "true", Effect: apiv1.TaintEffectNoSchedule}}
	assert.NoError(t, snap.AddNodeInfo(framework.NewTestNodeInfo(taintedNode)))
	smallPod := BuildTestPod("small", 100, 100)
	_, _, taintErr := runner.RunFiltersOnNode(smallPod, "tainted-node")
	if assert.Error(t, taintErr) {
		assert.Equal(t, "TaintToleration", taintErr.FailingPredicateName())

		// Mutate the node's taint slice after the error was constructed.
		taintedNode.Spec.Taints[0].Key = "mutated"
		errStr := taintErr.Error()
		assert.Contains(t, errStr, `debugInfo=nodeName: "tainted-node", nodeTaints: `)
		assert.Contains(t, errStr, `Key:"gpu"`)
		assert.NotContains(t, errStr, `Key:"mutated"`)
	}
}

func TestPrepareFastFilterRejectsInvalidPreferredInterPodAffinity(t *testing.T) {
	_, snap, err := newTestPluginRunnerAndSnapshot(nil)
	assert.NoError(t, err)
	ps := snap.(*PredicateSnapshot)

	var fs framework.FastPodFilterState
	defer fs.Reset()

	validPrefPod := BuildTestPod("valid-pref", 100, 100)
	validPrefPod.Spec.Affinity = &apiv1.Affinity{
		PodAntiAffinity: &apiv1.PodAntiAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []apiv1.WeightedPodAffinityTerm{{
				Weight: 100,
				PodAffinityTerm: apiv1.PodAffinityTerm{
					TopologyKey:   apiv1.LabelHostname,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "ok"}},
				},
			}},
		},
	}
	assert.True(t, ps.PrepareFastFilterForPod(validPrefPod, &fs))

	invalidPrefPod := BuildTestPod("invalid-pref", 100, 100)
	invalidPrefPod.Spec.Affinity = &apiv1.Affinity{
		PodAffinity: &apiv1.PodAffinity{
			PreferredDuringSchedulingIgnoredDuringExecution: []apiv1.WeightedPodAffinityTerm{{
				Weight: 100,
				PodAffinityTerm: apiv1.PodAffinityTerm{
					TopologyKey:   apiv1.LabelHostname,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"bad key!!!": "v"}},
				},
			}},
		},
	}
	assert.False(t, ps.PrepareFastFilterForPod(invalidPrefPod, &fs))
}
