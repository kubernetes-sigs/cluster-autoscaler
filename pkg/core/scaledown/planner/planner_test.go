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

package planner

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/strategy"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/strategy/dimensions"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	"github.com/stretchr/testify/assert"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/deletiontracker"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/pdb"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/unremovable"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	processorstest "sigs.k8s.io/cluster-autoscaler/pkg/processors/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/utilization"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestUpdateClusterState(t *testing.T) {
	testCases := []struct {
		name                string
		nodes               []*apiv1.Node
		pods                []*apiv1.Pod
		actuationStatus     *fakeActuationStatus
		eligible            []string
		wantUnneeded        []string
		wantUnremovable     []string
		replicasSets        []*appsv1.ReplicaSet
		isSimulationTimeout bool
	}{
		{
			name: "empty nodes, all eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2", "n3"},
			wantUnneeded:    []string{"n1", "n2", "n3"},
		},
		{
			name: "empty nodes, some eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1", "n2"},
			wantUnremovable: []string{"n3"},
		},
		{
			name: "empty nodes, none eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2", "n3"},
		},
		{
			name: "single utilised node, not eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1"},
		},
		{
			name: "pods cannot schedule on node undergoing deletion, not eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				nodeUndergoingDeletion("n2", 1000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2"},
		},
		{
			name: "pods can schedule on non-eligible node, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2"},
		},
		{
			name: "pods can schedule on eligible node, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2"},
		},
		{
			name: "pods cannot schedule anywhere, not eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 2000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 500, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p3", 1000, 1, "n2"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2", "n3"},
		},
		{
			name: "all pods from multiple nodes can schedule elsewhere, all eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 2000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p3", 500, 1, "n2"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p4", 500, 1, "n2"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1", "n2"},
			wantUnremovable: []string{"n3"},
		},
		{
			name: "some pods from multiple nodes can schedule elsewhere, some eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 2000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p3", 500, 1, "n2"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p4", 500, 1, "n2"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n2"},
			wantUnremovable: []string{"n1", "n3"},
		},
		{
			name: "no pods from multiple nodes can schedule elsewhere, no eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 500, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n1"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p3", 500, 1, "n2"), "rs"),
				SetRSPodSpec(BuildScheduledTestPod("p4", 500, 1, "n2"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2", "n3"},
		},
		{
			name: "recently evicted RS pod, not eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				nodeUndergoingDeletion("n2", 2000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n2"), "rs"),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2"},
		},
		{
			name: "recently evicted pod without owner, not eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					BuildTestPod("p1", 1000, 1),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1"},
		},
		{
			name: "recently evicted static pod, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				nodeUndergoingDeletion("n2", 2000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetStaticPodSpec(BuildScheduledTestPod("p1", 500, 1, "n2")),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2"},
		},
		{
			name: "recently evicted mirror pod, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				nodeUndergoingDeletion("n2", 2000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetMirrorPodSpec(BuildScheduledTestPod("p1", 500, 1, "n2")),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2"},
		},
		{
			name: "recently evicted DS pod, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				nodeUndergoingDeletion("n2", 2000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetDSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n2")),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2"},
		},
		{
			name: "recently evicted pod can schedule on non-eligible node, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n3"), "rs"),
				},
			},
			eligible:        []string{"n1"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2", "n3"},
		},
		{
			name: "recently evicted pod can schedule on eligible node, eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 1000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n3"), "rs"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2", "n3"},
		},
		{
			name: "recently evicted pod too large to schedule anywhere, all eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 2000, 10),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 2000, 1, "n3"), "rs"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1", "n2"},
			wantUnremovable: []string{"n3"},
		},
		{
			name: "all recently evicted pod got rescheduled, all eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 2000, 10),
			},
			replicasSets: append(generateReplicaSetWithReplicas("rs1", 2, 2, nil), generateReplicaSets("rs", 5)...),
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n3"), "rs1"),
					SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n3"), "rs1"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1", "n2"},
			wantUnremovable: []string{"n3"},
		},
		{
			name: "some recently evicted pod got rescheduled, some eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 2000, 10),
			},
			replicasSets: append(generateReplicaSetWithReplicas("rs1", 2, 1, nil), generateReplicaSets("rs", 5)...),
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n3"), "rs1"),
					SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n3"), "rs1"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2", "n3"},
		},
		{
			name: "no recently evicted pod got rescheduled, no eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				nodeUndergoingDeletion("n3", 2000, 10),
			},
			replicasSets: append(generateReplicaSetWithReplicas("rs1", 2, 0, nil), generateReplicaSets("rs", 5)...),
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n3"), "rs1"),
					SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n3"), "rs1"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2", "n3"},
		},
		{
			name: "all scheduled and recently evicted pods can schedule elsewhere, all eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
				nodeUndergoingDeletion("n4", 2000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 250, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p2", 250, 1, "n4"), "rs"),
					SetRSPodSpec(BuildScheduledTestPod("p3", 250, 1, "n4"), "rs"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1", "n2"},
			wantUnremovable: []string{"n3", "n4"},
		},
		{
			name: "some scheduled and recently evicted pods can schedule elsewhere, some eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
				nodeUndergoingDeletion("n4", 2000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 500, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p2", 500, 1, "n4"), "rs"),
					SetRSPodSpec(BuildScheduledTestPod("p3", 500, 1, "n4"), "rs"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{"n1"},
			wantUnremovable: []string{"n2", "n3", "n4"},
		},
		{
			name: "scheduled and recently evicted pods take all capacity, no eligible",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
				nodeUndergoingDeletion("n4", 2000, 10),
			},
			pods: []*apiv1.Pod{
				SetRSPodSpec(BuildScheduledTestPod("p1", 1000, 1, "n1"), "rs"),
			},
			actuationStatus: &fakeActuationStatus{
				recentEvictions: []*apiv1.Pod{
					SetRSPodSpec(BuildScheduledTestPod("p2", 1000, 1, "n4"), "rs"),
					SetRSPodSpec(BuildScheduledTestPod("p3", 1000, 1, "n4"), "rs"),
				},
			},
			eligible:        []string{"n1", "n2"},
			wantUnneeded:    []string{},
			wantUnremovable: []string{"n1", "n2", "n3", "n4"},
		},
		{
			name: "Simulation timeout is hit",
			nodes: []*apiv1.Node{
				BuildTestNode("n1", 1000, 10),
				BuildTestNode("n2", 1000, 10),
				BuildTestNode("n3", 1000, 10),
			},
			actuationStatus:     &fakeActuationStatus{},
			eligible:            []string{"n1", "n2", "n3"},
			wantUnneeded:        []string{"n1"},
			isSimulationTimeout: true,
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.replicasSets == nil {
				tc.replicasSets = generateReplicaSets("rs", 5)
			}
			rsLister, err := kube_util.NewTestReplicaSetLister(tc.replicasSets)
			assert.NoError(t, err)
			registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, rsLister, nil)
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 0, 0, 0)
			for _, node := range tc.nodes {
				provider.AddNode("ng1", node)
			}

			opts := config.DefaultAutoscalingOptions()
			opts.ScaleDownSimulationTimeout = 1 * time.Second

			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(opts)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(opts, &fake.Clientset{}, registry, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, tc.nodes, tc.pods)
			deleteOptions := options.NodeDeleteOptions{}
			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
			p := New(&autoscalingCtx, processors, deleteOptions, nil, factory)
			p.eligibilityChecker = &fakeEligibilityChecker{eligible: asMap(tc.eligible)}
			if tc.isSimulationTimeout {
				autoscalingCtx.ScaleDownSimulationTimeout = 1 * time.Second
				rs := &fakeRemovalSimulator{
					nodes: tc.nodes,
					sleep: 2 * time.Second,
				}
				p.rs = rs
			}
			// TODO(x13n): test subsets of nodes passed as podDestinations/scaleDownCandidates.
			assert.NoError(t, p.UpdateClusterState(context.Background(), tc.nodes, tc.nodes, tc.actuationStatus, time.Now()))
			wantUnneeded := asMap(tc.wantUnneeded)
			wantUnremovable := asMap(tc.wantUnremovable)
			for _, n := range tc.nodes {
				assert.Equal(t, wantUnneeded[n.Name], p.unneededNodes.Contains(n.Name), []string{n.Name, "unneeded"})
				assert.Equal(t, wantUnremovable[n.Name], p.unremovableNodes.Contains(n.Name), []string{n.Name, "unremovable"})
			}
		})
	}
}

func TestUpdateClusterStatUnneededNodesLimit(t *testing.T) {
	testCases := []struct {
		name                 string
		previouslyUnneeded   int
		nodes                int
		zeroOrMaxNodeScaling bool
		maxParallelism       int
		maxUnneededTime      time.Duration
		updateInterval       time.Duration
		wantUnneeded         int
	}{
		{
			name:               "no unneeded, default settings",
			previouslyUnneeded: 0,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     10 * time.Second,
			wantUnneeded:       20,
		},
		{
			name:               "some unneeded, default settings",
			previouslyUnneeded: 3,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     10 * time.Second,
			wantUnneeded:       23,
		},
		{
			name:               "max unneeded, default settings",
			previouslyUnneeded: 70,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     10 * time.Second,
			wantUnneeded:       70,
		},
		{
			name:               "too many unneeded, default settings",
			previouslyUnneeded: 77,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     10 * time.Second,
			wantUnneeded:       70,
		},
		{
			name:               "instant kill nodes",
			previouslyUnneeded: 0,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    0 * time.Minute,
			updateInterval:     10 * time.Second,
			wantUnneeded:       20,
		},
		{
			name:               "quick loops",
			previouslyUnneeded: 13,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     1 * time.Second,
			wantUnneeded:       33,
		},
		{
			name:               "slow loops",
			previouslyUnneeded: 13,
			nodes:              100,
			maxParallelism:     10,
			maxUnneededTime:    1 * time.Minute,
			updateInterval:     30 * time.Second,
			wantUnneeded:       30,
		},
		{
			name:                 "atomic scale down - default settings",
			previouslyUnneeded:   5,
			nodes:                100,
			maxParallelism:       10,
			maxUnneededTime:      1 * time.Minute,
			updateInterval:       10 * time.Second,
			wantUnneeded:         100,
			zeroOrMaxNodeScaling: true,
		},
		{
			name:                 "atomic scale down - quick loops",
			previouslyUnneeded:   5,
			nodes:                100,
			maxParallelism:       10,
			maxUnneededTime:      1 * time.Minute,
			updateInterval:       1 * time.Second,
			wantUnneeded:         100,
			zeroOrMaxNodeScaling: true,
		},
		{
			name:                 "atomic scale down - slow loops",
			previouslyUnneeded:   5,
			nodes:                100,
			maxParallelism:       10,
			maxUnneededTime:      1 * time.Minute,
			updateInterval:       30 * time.Second,
			wantUnneeded:         100,
			zeroOrMaxNodeScaling: true,
		},
		{
			name:                 "atomic scale down - too many unneeded",
			previouslyUnneeded:   77,
			nodes:                100,
			maxParallelism:       10,
			maxUnneededTime:      1 * time.Minute,
			updateInterval:       30 * time.Second,
			wantUnneeded:         100,
			zeroOrMaxNodeScaling: true,
		},
		{
			name:                 "atomic scale down - no unneeded",
			previouslyUnneeded:   0,
			nodes:                100,
			maxParallelism:       10,
			maxUnneededTime:      1 * time.Minute,
			updateInterval:       30 * time.Second,
			wantUnneeded:         100,
			zeroOrMaxNodeScaling: true,
		},
		{
			name:                 "atomic scale down - short unneeded time and short update interval",
			previouslyUnneeded:   0,
			nodes:                500,
			maxParallelism:       1,
			maxUnneededTime:      1 * time.Second,
			updateInterval:       1 * time.Second,
			wantUnneeded:         500,
			zeroOrMaxNodeScaling: true,
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			nodes := make([]*apiv1.Node, tc.nodes)
			for i := 0; i < tc.nodes; i++ {
				nodes[i] = BuildTestNode(fmt.Sprintf("n%d", i), 1000, 10)
			}
			previouslyUnneeded := make([]simulator.NodeToBeRemoved, tc.previouslyUnneeded)
			for i := 0; i < tc.previouslyUnneeded; i++ {
				previouslyUnneeded[i] = simulator.NodeToBeRemoved{Node: nodes[i]}
			}
			provider := testprovider.NewTestCloudProviderBuilder().Build()

			if tc.zeroOrMaxNodeScaling {
				ngOpts := config.DefaultNodeGroupAutoscalingOptions()
				ngOpts.ZeroOrMaxNodeScaling = true
				provider.AddNodeGroupWithCustomOptions("ng1", 0, 0, 0, &ngOpts)
			} else {
				provider.AddNodeGroup("ng1", 0, 0, 0)
			}
			for _, node := range nodes {
				provider.AddNode("ng1", node)
			}

			autoscalingOpts := config.DefaultAutoscalingOptions()
			autoscalingOpts.NodeGroupDefaults.ScaleDownUnneededTime = tc.maxUnneededTime
			autoscalingOpts.ScaleDownSimulationTimeout = 1 * time.Hour
			autoscalingOpts.MaxScaleDownParallelism = tc.maxParallelism

			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(autoscalingOpts)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(autoscalingOpts, &fake.Clientset{}, nil, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, nodes, nil)
			deleteOptions := options.NodeDeleteOptions{}
			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
			p := New(&autoscalingCtx, processors, deleteOptions, nil, factory)
			p.eligibilityChecker = &fakeEligibilityChecker{eligible: asMap(nodeNames(nodes))}
			p.minUpdateInterval = tc.updateInterval
			p.unneededNodes.Update(context.Background(), &autoscalingCtx, previouslyUnneeded, time.Now())
			assert.NoError(t, p.UpdateClusterState(context.Background(), nodes, nodes, &fakeActuationStatus{}, time.Now()))
			assert.Equal(t, tc.wantUnneeded, len(p.unneededNodes.AsList()))
		})
	}
}

// TestNewPlannerWithExistingDeletionCandidateNodes tests that the newPlanner correctly handles existing deletion candidate taints on nodes.
func TestNewPlannerWithExistingDeletionCandidateNodes(t *testing.T) {
	// Use a table-driven approach where each test case includes its own set of nodes and expected behavior
	type testCase struct {
		name                           string
		allNodes                       []*apiv1.Node
		expectedDeletionCandidateNodes []*apiv1.Node
		nodeDeletionCandidateTTL       time.Duration
	}

	// Common test setup
	deletionCandidateTaint := taints.DeletionCandidateTaint()
	currentTime := time.Now()

	// Node that should be deleted
	n1 := BuildTestNode("n1", 1000, 1000)
	SetNodeReadyState(n1, true, currentTime)
	nt1 := deletionCandidateTaint
	ntt1 := currentTime.Add(-time.Minute * 2)
	nt1.Value = fmt.Sprint(ntt1.Unix())
	n1.Spec.Taints = append(n1.Spec.Taints, nt1)

	// Node whose DeletionCandidateTaint has lapsed, shouldn't be deleted
	n2 := BuildTestNode("n2", 1000, 1000)
	SetNodeReadyState(n2, true, currentTime)
	nt2 := deletionCandidateTaint
	ntt2 := currentTime.Add(-time.Minute * 10)
	nt2.Value = fmt.Sprint(ntt2.Unix())
	n2.Spec.Taints = append(n2.Spec.Taints, nt2)

	// Node that is marked for deletion, but should have that mark removed
	n3 := BuildTestNode("n3", 1000, 1000)
	SetNodeReadyState(n3, true, currentTime)
	nt3 := deletionCandidateTaint
	ntt3 := currentTime.Add(-time.Minute * 2)
	nt3.Value = fmt.Sprint(ntt3.Unix())
	n3.Spec.Taints = append(n3.Spec.Taints, nt3)

	// Node with invalid DeletionCandidateTaint, taint should be deleted
	n4 := BuildTestNode("n4", 1000, 1000)
	SetNodeReadyState(n4, true, currentTime)
	nt4 := deletionCandidateTaint
	nt4.Value = "invalid-value"
	n4.Spec.Taints = append(n4.Spec.Taints, nt4)

	// Node with no DeletionCandidateTaint, should not be deleted
	n5 := BuildTestNode("n5", 1000, 1000)
	SetNodeReadyState(n5, true, currentTime)

	// Pod that blocks eviction on node n3
	p1 := BuildTestPod("p1", 600, 100)
	p1.Spec.NodeName = n3.Name
	p1.SetAnnotations(
		map[string]string{
			drain.PodSafeToEvictKey: "false",
		},
	)

	testCases := []testCase{
		{
			name:                           "All deletion candidate nodes with standard TTL",
			allNodes:                       []*apiv1.Node{n1, n2, n3},
			expectedDeletionCandidateNodes: []*apiv1.Node{n1},
			nodeDeletionCandidateTTL:       time.Minute * 5,
		},
		{
			name:                           "Node without deletion candidate taint should not be deleted",
			allNodes:                       []*apiv1.Node{n5},
			expectedDeletionCandidateNodes: []*apiv1.Node{},
			nodeDeletionCandidateTTL:       time.Minute * 5,
		},
		{
			name:                           "Node with invalid deletion candidate taint should be deleted",
			allNodes:                       []*apiv1.Node{n4},
			expectedDeletionCandidateNodes: []*apiv1.Node{},
			nodeDeletionCandidateTTL:       time.Minute * 5,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			readyNodeLister := kube_util.NewTestNodeLister(nil)
			allNodeLister := kube_util.NewTestNodeLister(nil)

			readyNodeLister.SetNodes(tc.allNodes)
			allNodeLister.SetNodes(tc.allNodes)

			autoscalingOptions := config.DefaultAutoscalingOptions()
			autoscalingOptions.NodeGroupDefaults.ScaleDownUnneededTime = time.Minute
			autoscalingOptions.NodeGroupDefaults.ScaleDownUnreadyTime = time.Minute
			autoscalingOptions.NodeGroupDefaults.MaxNodeProvisionTime = 10 * time.Second
			autoscalingOptions.EnforceNodeGroupMinSize = true
			autoscalingOptions.MaxNodesTotal = 100
			autoscalingOptions.MaxCoresTotal = 100
			autoscalingOptions.MaxMemoryTotal = 100000
			autoscalingOptions.NodeDeletionCandidateTTL = tc.nodeDeletionCandidateTTL

			provider := testprovider.NewTestCloudProviderBuilder().Build()
			for _, node := range tc.allNodes {
				provider.AddNode("ng1", node)
			}

			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(autoscalingOptions)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(
				autoscalingOptions,
				&fake.Clientset{},
				kube_util.NewListerRegistry(
					allNodeLister,
					readyNodeLister,
					nil, nil, nil, nil, nil, nil, nil,
				),

				provider,
				nil,
				nil,
				templateNodeInfoRegistry,
			)
			assert.NoError(t, err)

			deleteOptions := options.NodeDeleteOptions{}
			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
			p := New(&autoscalingCtx, processors, deleteOptions, nil, factory)

			p.unneededNodes.AsList()
		})
	}
}

func TestNodesToDelete(t *testing.T) {
	testCases := []struct {
		name            string
		nodes           map[string][]*apiv1.Node
		removableNodes  map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved
		wantEmpty       []*apiv1.Node
		wantDrain       []*apiv1.Node
		minLimits       map[string]int64
		wantUnremovable map[string]simulator.UnremovableReason
	}{
		{
			name:           "empty",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{},
			wantEmpty:      []*apiv1.Node{},
			wantDrain:      []*apiv1.Node{},
		},
		{
			name: "single empty with on-completion pods delayed",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("test-ng", 3, false): {
					buildRemovableNodeWithOnCompletionPods("test-node", 0, 1),
				},
			},
			wantEmpty: []*apiv1.Node{},
			wantDrain: []*apiv1.Node{},
		},
		{
			name: "single drain with on-completion pods delayed",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("test-ng", 3, false): {
					buildRemovableNodeWithOnCompletionPods("test-node", 1, 1),
				},
			},
			wantEmpty: []*apiv1.Node{},
			wantDrain: []*apiv1.Node{},
		},
		{
			name: "single empty",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("test-ng", 3, false): {
					buildRemovableNode("test-node", 0),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("test-node", 0).Node,
			},
			wantDrain: []*apiv1.Node{},
		},
		{
			name: "single drain",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("test-ng", 3, false): {
					buildRemovableNode("test-node", 1),
				},
			},
			wantEmpty: []*apiv1.Node{},
			wantDrain: []*apiv1.Node{
				buildRemovableNode("test-node", 1).Node,
			},
		},
		{
			name: "single empty atomic",
			nodes: map[string][]*apiv1.Node{
				"atomic-ng": {
					BuildTestNode("node-0", 1000, 10),
					BuildTestNode("node-2", 1000, 10),
				},
			},
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("atomic-ng", 3, true): {
					buildRemovableNode("node-1", 0),
				},
			},
			wantEmpty: []*apiv1.Node{},
			wantDrain: []*apiv1.Node{},
		},
		{
			name: "all empty atomic",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("atomic-ng", 3, true): {
					buildRemovableNode("node-1", 0),
					buildRemovableNode("node-2", 0),
					buildRemovableNode("node-3", 0),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("node-1", 0).Node,
				buildRemovableNode("node-2", 0).Node,
				buildRemovableNode("node-3", 0).Node,
			},
			wantDrain: []*apiv1.Node{},
		},
		{
			name: "some drain atomic",
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("atomic-ng", 3, true): {
					buildRemovableNode("node-1", 0),
					buildRemovableNode("node-2", 0),
					buildRemovableNode("node-3", 1),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("node-1", 0).Node,
				buildRemovableNode("node-2", 0).Node,
			},
			wantDrain: []*apiv1.Node{
				buildRemovableNode("node-3", 1).Node,
			},
		},
		{
			name: "different groups",
			nodes: map[string][]*apiv1.Node{
				"atomic-partial-ng-all-registered": {
					BuildTestNode("atomic-partial-ng-all-registered-0", 1000, 10),
				},
			},
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("standard-empty-ng", 3, false): {
					buildRemovableNode("standard-empty-ng-0", 0),
					buildRemovableNode("standard-empty-ng-1", 0),
					buildRemovableNode("standard-empty-ng-2", 0),
				},
				sizedNodeGroup("standard-drain-ng", 3, false): {
					buildRemovableNode("standard-drain-ng-0", 1),
					buildRemovableNode("standard-drain-ng-1", 2),
					buildRemovableNode("standard-drain-ng-2", 3),
				},
				sizedNodeGroup("standard-mixed-ng", 3, false): {
					buildRemovableNode("standard-mixed-ng-0", 0),
					buildRemovableNode("standard-mixed-ng-1", 1),
					buildRemovableNode("standard-mixed-ng-2", 2),
				},
				sizedNodeGroup("atomic-empty-ng", 3, true): {
					buildRemovableNode("atomic-empty-ng-0", 0),
					buildRemovableNode("atomic-empty-ng-1", 0),
					buildRemovableNode("atomic-empty-ng-2", 0),
				},
				sizedNodeGroup("atomic-mixed-ng", 3, true): {
					buildRemovableNode("atomic-mixed-ng-0", 0),
					buildRemovableNode("atomic-mixed-ng-1", 1),
					buildRemovableNode("atomic-mixed-ng-2", 2),
				},
				sizedNodeGroup("atomic-partial-ng-all-registered", 3, true): {
					buildRemovableNode("atomic-partial-ng-all-registered-1", 0),
					buildRemovableNode("atomic-partial-ng-all-registered-2", 1),
				},
				sizedNodeGroup("atomic-partial-ng-partially-registered", 3, true): {
					buildRemovableNode("atomic-partial-ng-partially-registered-0", 0),
					buildRemovableNode("atomic-partial-ng-partially-registered-1", 1),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("standard-empty-ng-0", 0).Node,
				buildRemovableNode("standard-empty-ng-1", 0).Node,
				buildRemovableNode("standard-empty-ng-2", 0).Node,
				buildRemovableNode("standard-mixed-ng-0", 0).Node,
				buildRemovableNode("atomic-empty-ng-0", 0).Node,
				buildRemovableNode("atomic-empty-ng-1", 0).Node,
				buildRemovableNode("atomic-empty-ng-2", 0).Node,
				buildRemovableNode("atomic-mixed-ng-0", 0).Node,
				buildRemovableNode("atomic-partial-ng-partially-registered-0", 0).Node,
			},
			wantDrain: []*apiv1.Node{
				buildRemovableNode("standard-drain-ng-0", 0).Node,
				buildRemovableNode("standard-drain-ng-1", 0).Node,
				buildRemovableNode("standard-drain-ng-2", 0).Node,
				buildRemovableNode("standard-mixed-ng-1", 0).Node,
				buildRemovableNode("standard-mixed-ng-2", 0).Node,
				buildRemovableNode("atomic-mixed-ng-1", 0).Node,
				buildRemovableNode("atomic-mixed-ng-2", 0).Node,
				buildRemovableNode("atomic-partial-ng-partially-registered-1", 0).Node,
			},
		},
		{
			name: "min limits race condition protection",
			nodes: map[string][]*apiv1.Node{
				"ng1": {
					BuildTestNode("node-3", 1000, 10),
				},
			},
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("ng1", 3, false): {
					buildRemovableNode("node-1", 0),
					buildRemovableNode("node-2", 1),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("node-1", 0).Node,
			},
			wantDrain: []*apiv1.Node{},
			minLimits: map[string]int64{
				cloudprovider.ResourceNameCores:  2,
				cloudprovider.ResourceNameMemory: 20,
				"nodes":                          2,
			},
			wantUnremovable: map[string]simulator.UnremovableReason{
				"node-2": simulator.MinimalResourceLimitExceeded,
			},
		},
		{
			name: "two nodes removable, quota allows both",
			nodes: map[string][]*apiv1.Node{
				"ng1": {
					BuildTestNode("node-3", 1000, 10),
				},
			},
			removableNodes: map[cloudprovider.NodeGroup][]simulator.NodeToBeRemoved{
				sizedNodeGroup("ng1", 3, false): {
					buildRemovableNode("node-1", 0),
					buildRemovableNode("node-2", 0),
				},
			},
			wantEmpty: []*apiv1.Node{
				buildRemovableNode("node-1", 0).Node,
				buildRemovableNode("node-2", 0).Node,
			},
			wantDrain: []*apiv1.Node{},
			minLimits: map[string]int64{
				cloudprovider.ResourceNameCores:  1,
				cloudprovider.ResourceNameMemory: 10,
				"nodes":                          1,
			},
		},
	}
	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			allNodes := []*apiv1.Node{}
			allRemovables := []simulator.NodeToBeRemoved{}
			for ng, nodes := range tc.removableNodes {
				ng.(*testprovider.TestNodeGroup).SetCloudProvider(provider)
				provider.InsertNodeGroup(ng)
				for _, removable := range nodes {
					allNodes = append(allNodes, removable.Node)
					allRemovables = append(allRemovables, removable)
					provider.AddNode(ng.Id(), removable.Node)
				}
			}
			for ng, nodes := range tc.nodes {
				for _, node := range nodes {
					allNodes = append(allNodes, node)
					provider.AddNode(ng, node)
				}
			}

			autoscalingOpts := config.DefaultAutoscalingOptions()
			autoscalingOpts.NodeGroupDefaults.ScaleDownUnreadyTime = 0 * time.Minute
			autoscalingOpts.ScaleDownSimulationTimeout = 5 * time.Minute

			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(autoscalingOpts)
			listers := kube_util.NewListerRegistry(kube_util.NewTestNodeLister(allNodes), nil, nil, nil, nil, nil, nil, nil, nil)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(autoscalingOpts, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, allNodes, nil)
			deleteOptions := options.NodeDeleteOptions{}
			factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
			p := New(&autoscalingCtx, processors, deleteOptions, nil, factory)
			p.latestUpdate = time.Now()

			if tc.minLimits != nil {
				resourceLimiter := cloudprovider.NewResourceLimiter(tc.minLimits, nil)
				provider.SetResourceLimiter(resourceLimiter)
			}

			p.scaleDownContext.ActuationStatus = deletiontracker.NewNodeDeletionTracker(0 * time.Second)
			p.unneededNodes.Update(context.Background(), &autoscalingCtx, allRemovables, time.Now().Add(-1*time.Hour))
			p.eligibilityChecker = &fakeEligibilityChecker{eligible: asMap(nodeNames(allNodes))}
			empty, drain := p.NodesToDelete(context.Background(), time.Now())
			assert.ElementsMatch(t, tc.wantEmpty, empty)
			assert.ElementsMatch(t, tc.wantDrain, drain)

			if tc.wantUnremovable != nil {
				unremovable := p.unremovableNodes.AsList()
				unremovableMap := make(map[string]simulator.UnremovableReason)
				for _, u := range unremovable {
					unremovableMap[u.Node.Name] = u.Reason
				}
				for nodeName, expectedReason := range tc.wantUnremovable {
					reason, found := unremovableMap[nodeName]
					assert.True(t, found, "Node %s not found in unremovable list", nodeName)
					assert.Equal(t, expectedReason, reason, "Reason mismatch for node %s", nodeName)
				}
			}
		})
	}
}

func sizedNodeGroup(id string, size int, atomic bool) cloudprovider.NodeGroup {
	ngOpts := config.DefaultNodeGroupAutoscalingOptions()
	ngOpts.ZeroOrMaxNodeScaling = atomic
	ng := testprovider.NewTestNodeGroup(id, 10000, 0, size, true, false, "n1-standard-2", nil, nil)
	ng.SetOptions(&ngOpts)
	return ng
}

func buildRemovableNode(name string, podCount int) simulator.NodeToBeRemoved {
	podsToReschedule := []*apiv1.Pod{}
	for i := 0; i < podCount; i++ {
		podsToReschedule = append(podsToReschedule, &apiv1.Pod{})
	}
	return simulator.NodeToBeRemoved{
		Node:             BuildTestNode(name, 1000, 10),
		PodsToReschedule: podsToReschedule,
	}
}

func buildRemovableNodeWithOnCompletionPods(name string, regularPodCount, onCompletionPodCount int) simulator.NodeToBeRemoved {
	node := buildRemovableNode(name, regularPodCount)
	for i := 0; i < onCompletionPodCount; i++ {
		pod := &apiv1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s-on-completion-pod-%d", name, i),
				Namespace: "default",
				Annotations: map[string]string{
					drain.PodSafeToEvictKey: drain.PodSafeToEvictOnCompletionValue,
				},
			},
		}
		node.OnCompletionPods = append(node.OnCompletionPods, pod)
	}
	return node
}

func generateReplicaSets(name string, replicas int32) []*appsv1.ReplicaSet {
	return []*appsv1.ReplicaSet{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       types.UID(name),
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &replicas,
			},
		},
	}
}

func generateReplicaSetWithReplicas(name string, specReplicas, statusReplicas int32, labels map[string]string) []*appsv1.ReplicaSet {
	if labels == nil {
		labels = make(map[string]string)
	}
	labels["app"] = "rs"
	return []*appsv1.ReplicaSet{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       types.UID(name),
			},
			Spec: appsv1.ReplicaSetSpec{
				Replicas: &specReplicas,
				Selector: metav1.SetAsLabelSelector(labels),
			},
			Status: appsv1.ReplicaSetStatus{
				Replicas: statusReplicas,
			},
		},
	}
}

func nodeUndergoingDeletion(name string, cpu, memory int64) *apiv1.Node {
	n := BuildTestNode(name, cpu, memory)
	toBeDeletedTaint := apiv1.Taint{Key: taints.ToBeDeletedTaint, Effect: apiv1.TaintEffectNoSchedule}
	n.Spec.Taints = append(n.Spec.Taints, toBeDeletedTaint)
	return n
}

type fakeActuationStatus struct {
	recentEvictions []*apiv1.Pod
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
	return 0
}

type fakeEligibilityChecker struct {
	eligible map[string]bool
}

func (f *fakeEligibilityChecker) FilterOutUnremovable(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, scaleDownCandidates []*apiv1.Node, timestamp time.Time, unremovableNodes *unremovable.Nodes) ([]string, map[string]utilization.Info, []*simulator.UnremovableNode) {
	eligible := []string{}
	utilMap := make(map[string]utilization.Info)
	for _, n := range scaleDownCandidates {
		if f.eligible[n.Name] {
			eligible = append(eligible, n.Name)
			utilMap[n.Name] = utilization.Info{}
		} else {
			unremovableNodes.AddReason(n, simulator.UnexpectedError)
		}
	}
	return eligible, utilMap, nil
}

type fakeRemovalSimulator struct {
	nodes []*apiv1.Node
	sleep time.Duration
}

func (r *fakeRemovalSimulator) DropOldHints() {}

func (r *fakeRemovalSimulator) SimulateNodeRemoval(ctx context.Context, name string, _ map[string]bool, _ time.Time, _ pdb.RemainingPdbTracker) (*simulator.NodeToBeRemoved, *simulator.UnremovableNode) {
	time.Sleep(r.sleep)
	node := &apiv1.Node{}
	for _, n := range r.nodes {
		if n.Name == name {
			node = n
		}
	}
	return &simulator.NodeToBeRemoved{Node: node}, nil
}

func (r *fakeRemovalSimulator) SimulateNodeGroupRemoval(ctx context.Context, names []string, destinations map[string]bool, timestamp time.Time, tracker pdb.RemainingPdbTracker) (simulator.NodeGroupRemovalResult, error) {
	var removable []simulator.NodeToBeRemoved
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return simulator.NodeGroupRemovalResult{}, err
		}
		rem, unrem := r.SimulateNodeRemoval(ctx, name, destinations, timestamp, tracker)
		if unrem != nil {
			return simulator.NodeGroupRemovalResult{Unremovable: unrem}, nil
		}
		removable = append(removable, *rem)
	}
	return simulator.NodeGroupRemovalResult{Removable: removable}, nil
}

func TestUpdateClusterStateContextCancelled(t *testing.T) {
	n1 := BuildTestNode("n1", 1000, 10)
	n2 := BuildTestNode("n2", 1000, 10)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 0, 0, 0)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng1", n2)

	autoscalingOptions := config.DefaultAutoscalingOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(autoscalingOptions)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(autoscalingOptions, &fake.Clientset{}, kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, nil, nil), provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1, n2}, nil)
	deleteOptions := options.NodeDeleteOptions{}
	factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
	p := New(&autoscalingCtx, processors, deleteOptions, nil, factory)
	p.eligibilityChecker = &fakeEligibilityChecker{eligible: map[string]bool{"n1": true, "n2": true}}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel immediately to simulate shutdown

	assert.NoError(t, p.UpdateClusterState(ctx, []*apiv1.Node{n1, n2}, []*apiv1.Node{n1, n2}, &fakeActuationStatus{}, time.Now()))
	// Since context was cancelled before simulation started, nodes should not be marked unneeded
	assert.False(t, p.unneededNodes.Contains("n1"))
	assert.False(t, p.unneededNodes.Contains("n2"))
}

// fakeScoringDimension is a strategy.ScoringDimension returning preconfigured raw scores keyed by node name.
type fakeScoringDimension struct {
	name   string
	scores map[string]float64
	err    error
}

func (d *fakeScoringDimension) Name() string { return d.name }

func (d *fakeScoringDimension) Score(nodeInfo *framework.NodeInfo) (float64, error) {
	if d.err != nil {
		return 0, d.err
	}
	return d.scores[nodeInfo.Node().Name], nil
}

// newStrategyTestPlanner builds a Planner whose cluster snapshot contains the given nodes and pods
func newStrategyTestPlanner(t *testing.T, nodes []*apiv1.Node, pods []*apiv1.Pod, sdStrategy *strategy.Strategy) *Planner {
	t.Helper()
	registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, nil, nil)
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	autoscalingOpts := config.AutoscalingOptions{
		ScaleDownStrategy: sdStrategy,
	}
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(autoscalingOpts)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(autoscalingOpts, &fake.Clientset{}, registry, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, nodes, pods)
	factory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{CustomResourcesProcessor: processors.CustomResourcesProcessor, QuotaProvider: resourcequotas.NewCloudMinProvider(provider)})
	p := New(&autoscalingCtx, processors, options.NodeDeleteOptions{}, nil, factory)
	return p
}

func TestRankNodes(t *testing.T) {
	dimensions.RegisterDefaults()
	utilizationStrategy, err := strategy.NewStrategy("Utilization=1")
	assert.NoError(t, err)
	emptyStrategy, err := strategy.NewStrategy("")
	assert.NoError(t, err)

	nodes := []*apiv1.Node{
		BuildTestNode("n1", 1000, 10),
		BuildTestNode("n2", 1000, 10),
		BuildTestNode("n3", 1000, 10),
		BuildTestNode("empty-b", 1000, 10),
		BuildTestNode("empty-a", 1000, 10),
	}
	pods := []*apiv1.Pod{
		SetRSPodSpec(BuildScheduledTestPod("p1", 800, 1, "n1"), "rs"),
		SetRSPodSpec(BuildScheduledTestPod("p2", 100, 1, "n2"), "rs"),
		SetRSPodSpec(BuildScheduledTestPod("p3", 500, 1, "n3"), "rs"),
	}

	testCases := []struct {
		name       string
		sdStrategy *strategy.Strategy
		input      []string
		want       []string
	}{
		{
			name:       "empty strategy keeps candidate order",
			sdStrategy: emptyStrategy,
			input:      []string{"n2", "n3", "n1"},
			want:       []string{"n2", "n3", "n1"},
		},
		{
			name:       "lowest utilization ranked first",
			sdStrategy: utilizationStrategy,
			input:      []string{"n1", "n2", "n3"},
			want:       []string{"n2", "n3", "n1"},
		},
		{
			name:       "equal utilization sorted by name",
			sdStrategy: utilizationStrategy,
			input:      []string{"n1", "empty-b", "empty-a"},
			want:       []string{"empty-a", "empty-b", "n1"},
		},
		{
			name:       "empty input",
			sdStrategy: utilizationStrategy,
			input:      []string{},
			want:       []string{},
		},
		{
			name: "scoring error returns original order",
			sdStrategy: &strategy.Strategy{
				Dimensions: []strategy.ScoringDimension{&fakeScoringDimension{name: "Failing", err: fmt.Errorf("a scoring error occurred")}},
				Weights:    map[string]float64{"Failing": 1},
			},
			input: []string{"n2", "n1", "n3"},
			want:  []string{"n2", "n1", "n3"},
		},
		{
			name: "out of range score returns original order",
			sdStrategy: &strategy.Strategy{
				Dimensions: []strategy.ScoringDimension{&fakeScoringDimension{name: "OutOfRange", scores: map[string]float64{"n1": 1, "n2": 150, "n3": 2}}},
				Weights:    map[string]float64{"OutOfRange": 1},
			},
			input: []string{"n1", "n2", "n3"},
			want:  []string{"n1", "n2", "n3"},
		},
		{
			name: "multiple weighted dimensions",
			sdStrategy: &strategy.Strategy{
				Dimensions: []strategy.ScoringDimension{
					&fakeScoringDimension{name: "A", scores: map[string]float64{"n1": 100, "n2": 0, "n3": 50}},
					&fakeScoringDimension{name: "B", scores: map[string]float64{"n1": 0, "n2": 100, "n3": 50}},
				},
				// n1: 10, n2: 100, n3: 55.
				Weights: map[string]float64{"A": 0.1, "B": 1},
			},
			input: []string{"n1", "n2", "n3"},
			want:  []string{"n2", "n3", "n1"},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := newStrategyTestPlanner(t, nodes, pods, tc.sdStrategy)
			if diff := cmp.Diff(tc.want, p.rankNodes(GetTestContext(t), tc.input)); diff != "" {
				t.Errorf("rankNodes(%v) mismatch (-want +got):\n%s", tc.input, diff)
			}
		})
	}
}
