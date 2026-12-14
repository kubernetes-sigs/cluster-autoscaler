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

package actuation

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/assert"

	apiv1 "k8s.io/api/core/v1"
	policyv1beta1 "k8s.io/api/policy/v1beta1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	core "k8s.io/client-go/testing"
	"k8s.io/kubernetes/pkg/kubelet/types"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/utils"
	capacitybufferpodlister "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	simulator_fake "sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/daemonset"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestDaemonSetEvictionForEmptyNodes(t *testing.T) {
	testScenarios := []struct {
		name                  string
		dsPods                []string
		evictionTimeoutExceed bool
		dsEvictionTimeout     time.Duration
		evictionSuccess       bool
		err                   error
		evictByDefault        bool
		extraAnnotationValue  map[string]string
		expectNotEvicted      map[string]struct{}
		podPriorities         []int32
	}{
		{
			name:              "Successful attempt to evict DaemonSet pods",
			dsPods:            []string{"d1", "d2"},
			dsEvictionTimeout: 5000 * time.Millisecond,
			evictionSuccess:   true,
			evictByDefault:    true,
		},
		{
			name:                 "Evict single pod due to annotation",
			dsPods:               []string{"d1", "d2"},
			dsEvictionTimeout:    5000 * time.Millisecond,
			evictionSuccess:      true,
			extraAnnotationValue: map[string]string{"d1": "true"},
			expectNotEvicted:     map[string]struct{}{"d2": {}},
		},
		{
			name:                 "Don't evict single pod due to annotation",
			dsPods:               []string{"d1", "d2"},
			dsEvictionTimeout:    5000 * time.Millisecond,
			evictionSuccess:      true,
			evictByDefault:       true,
			extraAnnotationValue: map[string]string{"d1": "false"},
			expectNotEvicted:     map[string]struct{}{"d1": {}},
		},
	}

	for _, scenario := range testScenarios {
		scenario := scenario
		t.Run(scenario.name, func(t *testing.T) {
			t.Parallel()

			options := config.DefaultAutoscalingOptions()
			options.NodeGroupDefaults.ScaleDownUnneededTime = time.Minute
			options.MaxGracefulTerminationSec = 1
			options.DaemonSetEvictionForEmptyNodes = scenario.evictByDefault
			options.MaxPodEvictionTime = scenario.dsEvictionTimeout

			deletedPods := make(chan string, len(scenario.dsPods)+2)
			waitBetweenRetries := 10 * time.Millisecond

			fakeClient := &fake.Clientset{}
			n1 := BuildTestNode("n1", 1000, 1000)
			SetNodeReadyState(n1, true, time.Time{})
			dsPods := make([]*apiv1.Pod, len(scenario.dsPods))
			for i, dsName := range scenario.dsPods {
				ds := BuildTestPod(dsName, 100, 0, WithDSController())
				ds.Spec.NodeName = "n1"
				if v, ok := scenario.extraAnnotationValue[dsName]; ok {
					ds.Annotations[daemonset.EnableDsEvictionKey] = v
				}
				dsPods[i] = ds
			}

			fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
				createAction := action.(core.CreateAction)
				if createAction == nil {
					return false, nil, nil
				}
				eviction := createAction.GetObject().(*policyv1beta1.Eviction)
				if eviction == nil {
					return false, nil, nil
				}
				if scenario.evictionTimeoutExceed {
					time.Sleep(10 * scenario.dsEvictionTimeout)
				}
				if !scenario.evictionSuccess {
					return true, nil, fmt.Errorf("fail to evict the pod")
				}
				deletedPods <- eviction.Name
				return true, nil, nil
			})
			provider := testprovider.NewTestCloudProviderBuilder().Build()
			provider.AddNodeGroup("ng1", 1, 10, 1)
			provider.AddNode("ng1", n1)
			registry := kube_util.NewListerRegistry(nil, nil, nil, nil, nil, nil, nil, nil, nil)

			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, registry, provider, nil, nil, nil)
			assert.NoError(t, err)

			clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, dsPods)

			drainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
			evictor := Evictor{
				EvictionRetryTime:                waitBetweenRetries,
				shutdownGracePeriodByPodPriority: drainConfig,
			}
			nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
			assert.NoError(t, err)
			_, err = evictor.EvictDaemonSetPods(context.Background(), &autoscalingCtx, nodeInfo)
			if scenario.err != nil {
				assert.NotNil(t, err)
				assert.Contains(t, err.Error(), scenario.err.Error())
				return
			}
			assert.Nil(t, err)
			var expectEvicted []string
			for _, p := range scenario.dsPods {
				if _, found := scenario.expectNotEvicted[p]; found {
					continue
				}
				expectEvicted = append(expectEvicted, p)
			}
			deleted := make([]string, len(expectEvicted))
			for i := 0; i < len(expectEvicted); i++ {
				deleted[i] = utils.GetStringFromChan(deletedPods)
			}
			assert.ElementsMatch(t, deleted, expectEvicted)
		})
	}
}

func TestDrainNodeWithPods(t *testing.T) {
	deletedPods := make(chan string, 10)
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 300, 0, WithNodeName(n1.Name))
	d1 := BuildTestPod("d1", 150, 0, WithNodeName(n1.Name), WithDSController())

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("get", "pods", func(action core.Action) (bool, runtime.Object, error) {
		return true, nil, errors.NewNotFound(apiv1.Resource("pod"), "whatever")
	})
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}
		deletedPods <- eviction.Name
		return true, nil, nil
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 5 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, d1})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	_, err = evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.NoError(t, err)
	deleted := make([]string, 0)
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))

	sort.Strings(deleted)
	assert.Equal(t, d1.Name, deleted[0])
	assert.Equal(t, p1.Name, deleted[1])
	assert.Equal(t, p2.Name, deleted[2])
}

func TestDrainNodeWithPodsWithRescheduled(t *testing.T) {
	deletedPods := make(chan string, 10)
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 300, 0, WithNodeName(n1.Name))
	p2Rescheduled := BuildTestPod("p2", 300, 0)
	p2Rescheduled.Spec.NodeName = "n2"

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("get", "pods", func(action core.Action) (bool, runtime.Object, error) {
		getAction := action.(core.GetAction)
		if getAction == nil {
			return false, nil, nil
		}
		if getAction.GetName() == "p2" {
			return true, p2Rescheduled, nil
		}
		return true, nil, errors.NewNotFound(apiv1.Resource("pod"), "whatever")
	})
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}
		deletedPods <- eviction.Name
		return true, nil, nil
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 5 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	_, err = evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.NoError(t, err)
	deleted := make([]string, 0)
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	sort.Strings(deleted)
	assert.Equal(t, p1.Name, deleted[0])
	assert.Equal(t, p2.Name, deleted[1])
}

func TestDrainNodeWithPodsWithRetries(t *testing.T) {
	deletedPods := make(chan string, 10)
	// Simulate pdb of size 1 by making the 'eviction' goroutine:
	// - read from (at first empty) channel
	// - if it's empty, fail and write to it, then retry
	// - succeed on successful read.
	ticket := make(chan bool, 1)
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 300, 0, WithNodeName(n1.Name))
	p3 := BuildTestPod("p3", 300, 0, WithNodeName(n1.Name))
	d1 := BuildTestPod("d1", 150, 0, WithDSController(), WithNodeName(n1.Name))

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("get", "pods", func(action core.Action) (bool, runtime.Object, error) {
		return true, nil, errors.NewNotFound(apiv1.Resource("pod"), "whatever")
	})
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}
		select {
		case <-ticket:
			deletedPods <- eviction.Name
			return true, nil, nil
		default:
			select {
			case ticket <- true:
			default:
			}
			return true, nil, fmt.Errorf("too many concurrent evictions")
		}
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 5 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, p3, d1})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	_, err = evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.NoError(t, err)
	deleted := make([]string, 0)
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	deleted = append(deleted, utils.GetStringFromChan(deletedPods))
	sort.Strings(deleted)
	assert.Equal(t, d1.Name, deleted[0])
	assert.Equal(t, p1.Name, deleted[1])
	assert.Equal(t, p2.Name, deleted[2])
	assert.Equal(t, p3.Name, deleted[3])
}

type wantPodEvictionResult struct {
	Pod      *apiv1.Pod
	Error    error
	TimedOut bool
	Evicted  bool
}

func TestDrainNodeWithPodsDaemonSetEvictionFailure(t *testing.T) {
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 300, 0, WithNodeName(n1.Name))
	d1 := BuildTestPod("d1", 150, 0, WithDSController(), WithNodeName(n1.Name))
	d2 := BuildTestPod("d2", 250, 0, WithDSController(), WithNodeName(n1.Name))

	e1 := fmt.Errorf("eviction_error: d1")
	e2 := fmt.Errorf("eviction_error: d2")

	wantEvictionResults := map[string]wantPodEvictionResult{
		"p1": {Pod: p1, Error: nil, TimedOut: false, Evicted: true},
		"p2": {Pod: p2, Error: nil, TimedOut: false, Evicted: true},
	}

	fakeClient.AddReactor("get", "pods", func(action core.Action) (bool, runtime.Object, error) {
		return true, nil, errors.NewNotFound(apiv1.Resource("pod"), "whatever")
	})
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}
		if eviction.Name == "d1" {
			return true, nil, e1
		}
		if eviction.Name == "d2" {
			return true, nil, e2
		}
		return true, nil, nil
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 0 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, d1, d2})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	evictionResults, err := evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.NoError(t, err)

	assertPodEvictionResults(t, wantEvictionResults, evictionResults)
}

func TestDrainNodeWithPodsEvictionFailure(t *testing.T) {
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 100, 0, WithNodeName(n1.Name))
	p3 := BuildTestPod("p3", 100, 0, WithNodeName(n1.Name))
	p4 := BuildTestPod("p4", 100, 0, WithNodeName(n1.Name))

	e2 := fmt.Errorf("eviction_error: p2")
	e4 := fmt.Errorf("eviction_error: p4")

	wantEvictionResults := map[string]wantPodEvictionResult{
		"p1": {Pod: p1, Error: nil, TimedOut: false, Evicted: true},
		"p2": {Pod: p2, Error: e2, TimedOut: true, Evicted: false},
		"p3": {Pod: p3, Error: nil, TimedOut: false, Evicted: true},
		"p4": {Pod: p4, Error: e4, TimedOut: true, Evicted: false},
	}

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}

		if eviction.Name == "p2" {
			return true, nil, e2
		}
		if eviction.Name == "p4" {
			return true, nil, e4
		}
		return true, nil, nil
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 0 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)
	r := evRegister{}
	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		evictionRegister:                 &r,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, p3, p4})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	evictionResults, err := evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.Error(t, err)

	assertPodEvictionResults(t, wantEvictionResults, evictionResults)
	assertEvictedPods(t, r.pods, evictionResults)
}

func TestDrainForceNodeWithPodsEvictionFailure(t *testing.T) {
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 100, 0, WithNodeName(n1.Name))
	p3 := BuildTestPod("p3", 100, 0, WithNodeName(n1.Name))
	p4 := BuildTestPod("p4", 100, 0, WithNodeName(n1.Name))

	e2 := fmt.Errorf("eviction_error: p2")
	e4 := fmt.Errorf("eviction_error: p4")
	d4 := fmt.Errorf("deletion_error: p4")

	wantEvictionResults := map[string]wantPodEvictionResult{
		"p1": {Pod: p1, Error: nil, TimedOut: false, Evicted: true},
		"p2": {Pod: p2, Error: nil, TimedOut: false, Evicted: true},
		"p3": {Pod: p3, Error: nil, TimedOut: false, Evicted: true},
		"p4": {Pod: p4, Error: d4, TimedOut: false, Evicted: false},
	}

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction := action.(core.CreateAction)
		if createAction == nil {
			return false, nil, nil
		}
		eviction := createAction.GetObject().(*policyv1beta1.Eviction)
		if eviction == nil {
			return false, nil, nil
		}

		if eviction.Name == "p2" {
			return true, nil, e2
		}
		if eviction.Name == "p4" {
			return true, nil, e4
		}
		return true, nil, nil
	})

	fakeClient.AddReactor("delete", "pods", func(action core.Action) (bool, runtime.Object, error) {
		deleteAction := action.(core.DeleteAction)
		if deleteAction == nil {
			return false, nil, nil
		}
		if deleteAction.GetName() == "p2" {
			// Simulate successful forceful deletion
			return true, nil, nil
		}
		if deleteAction.GetName() == "p4" {
			// Simulate forceful deletion error
			return true, nil, d4
		}
		return false, nil, fmt.Errorf("unexpected pod deletion: %s", deleteAction.GetName())
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 20
	options.MaxPodEvictionTime = 0 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)
	r := evRegister{}
	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		evictionRegister:                 &r,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
		fullDsEviction:                   true,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, p3, p4})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	evictionResults, err := evictor.drainNodeForce(context.Background(), &autoscalingCtx, nodeInfo)
	assert.Error(t, err)

	assertPodEvictionResults(t, wantEvictionResults, evictionResults)
	assertEvictedPods(t, r.pods, evictionResults)
}

func TestDrainWithPodsNodeDisappearanceFailure(t *testing.T) {
	fakeClient := &fake.Clientset{}

	n1 := BuildTestNode("n1", 1000, 1000)
	p1 := BuildTestPod("p1", 100, 0, WithNodeName(n1.Name))
	p2 := BuildTestPod("p2", 100, 0, WithNodeName(n1.Name))
	p3 := BuildTestPod("p3", 100, 0, WithNodeName(n1.Name))
	p4 := BuildTestPod("p4", 100, 0, WithNodeName(n1.Name))

	e2 := fmt.Errorf("disappearance_error: p2")

	wantEvictionResults := map[string]wantPodEvictionResult{
		"p1": {Pod: p1, Error: nil, TimedOut: false, Evicted: true},
		"p2": {Pod: p2, Error: e2, TimedOut: true, Evicted: false},
		"p3": {Pod: p3, Error: nil, TimedOut: false, Evicted: true},
		"p4": {Pod: p4, Error: nil, TimedOut: true, Evicted: false},
	}

	SetNodeReadyState(n1, true, time.Time{})

	fakeClient.AddReactor("get", "pods", func(action core.Action) (bool, runtime.Object, error) {
		getAction := action.(core.GetAction)
		if getAction == nil {
			return false, nil, nil
		}
		if getAction.GetName() == "p2" {
			return true, nil, e2
		}
		if getAction.GetName() == "p4" {
			return true, nil, nil
		}
		return true, nil, errors.NewNotFound(apiv1.Resource("pod"), "whatever")
	})
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})

	options := config.DefaultAutoscalingOptions()
	options.MaxGracefulTerminationSec = 0
	options.MaxPodEvictionTime = 0 * time.Second

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	legacyFlagDrainConfig := SingleRuleDrainConfig(autoscalingCtx.MaxGracefulTerminationSec)
	evictor := Evictor{
		EvictionRetryTime:                0,
		PodEvictionHeadroom:              0,
		shutdownGracePeriodByPodPriority: legacyFlagDrainConfig,
	}
	clustersnapshot.InitializeClusterSnapshotOrDie(t, autoscalingCtx.ClusterSnapshot, []*apiv1.Node{n1}, []*apiv1.Pod{p1, p2, p3, p4})
	nodeInfo, err := autoscalingCtx.ClusterSnapshot.GetNodeInfo(n1.Name)
	assert.NoError(t, err)
	evictionResults, err := evictor.DrainNode(context.Background(), &autoscalingCtx, nodeInfo)
	assert.Error(t, err)

	assertPodEvictionResults(t, wantEvictionResults, evictionResults)
}

func assertPodEvictionResults(t *testing.T, wantEvictionResults map[string]wantPodEvictionResult, evictionResults map[string]status.PodEvictionResult) {
	assert.Equal(t, len(wantEvictionResults), len(evictionResults))

	for podName, want := range wantEvictionResults {
		result := evictionResults[podName]
		assert.Equal(t, *want.Pod, *result.Pod)
		if want.Error == nil {
			assert.NoError(t, result.Err)
		} else {
			assert.ErrorContains(t, result.Err, want.Error.Error())

		}
		assert.Equal(t, want.TimedOut, result.TimedOut)
		assert.Equal(t, want.Evicted, result.WasEvictionSuccessful())
	}
}

func assertEvictedPods(t *testing.T, wantEvictedPods []*apiv1.Pod, evictionResults map[string]status.PodEvictionResult) {
	evicted := make([]*apiv1.Pod, 0)
	for _, r := range evictionResults {
		if r.WasEvictionSuccessful() {
			evicted = append(evicted, r.Pod)
		}
	}
	assert.ElementsMatch(t, wantEvictedPods, evicted)
}

func TestPodsToEvict(t *testing.T) {
	for tn, tc := range map[string]struct {
		pods               []*apiv1.Pod
		nodeNameOverwrite  string
		dsEvictionDisabled bool
		wantDsPods         []*apiv1.Pod
		wantNonDsPods      []*apiv1.Pod
	}{
		"no pods": {
			pods:          []*apiv1.Pod{},
			wantDsPods:    []*apiv1.Pod{},
			wantNonDsPods: []*apiv1.Pod{},
		},
		"mirror pods are never returned": {
			pods:          []*apiv1.Pod{mirrorPod("pod-1"), mirrorPod("pod-2")},
			wantDsPods:    []*apiv1.Pod{},
			wantNonDsPods: []*apiv1.Pod{},
		},
		"fake pods are never returned": {
			pods:          []*apiv1.Pod{fakePod("pod-1"), fakePod("pod-2")},
			wantDsPods:    []*apiv1.Pod{},
			wantNonDsPods: []*apiv1.Pod{},
		},
		"capacity buffers fake pods are never returned": {
			pods:          []*apiv1.Pod{capacitybufferFakePod("pod-1"), capacitybufferFakePod("pod-2")},
			wantDsPods:    []*apiv1.Pod{},
			wantNonDsPods: []*apiv1.Pod{},
		},
		"non-DS pods are correctly returned": {
			pods:          []*apiv1.Pod{regularPod("pod-1"), regularPod("pod-2")},
			wantDsPods:    []*apiv1.Pod{},
			wantNonDsPods: []*apiv1.Pod{regularPod("pod-1"), regularPod("pod-2")},
		},
		"DS pods are correctly returned when DS eviction is enabled": {
			pods:          []*apiv1.Pod{dsPod("pod-1", false), dsPod("pod-2", false)},
			wantDsPods:    []*apiv1.Pod{dsPod("pod-1", false), dsPod("pod-2", false)},
			wantNonDsPods: []*apiv1.Pod{},
		},
		"DS pods are not returned when DS eviction is disabled and the pods are not marked as evictable": {
			dsEvictionDisabled: true,
			pods:               []*apiv1.Pod{dsPod("pod-1", false), dsPod("pod-2", false)},
			wantDsPods:         []*apiv1.Pod{},
			wantNonDsPods:      []*apiv1.Pod{},
		},
		"DS pods are correctly returned when DS eviction is disabled, but the pods are marked as evictable": {
			dsEvictionDisabled: true,
			pods:               []*apiv1.Pod{dsPod("pod-1", true), dsPod("pod-2", false), dsPod("pod-3", true)},
			wantDsPods:         []*apiv1.Pod{dsPod("pod-1", true), dsPod("pod-3", true)},
			wantNonDsPods:      []*apiv1.Pod{},
		},
		"all pod kinds are correctly handled together": {
			pods: []*apiv1.Pod{
				dsPod("ds-pod-1", false), dsPod("ds-pod-2", false),
				regularPod("regular-pod-1"), regularPod("regular-pod-2"),
				mirrorPod("mirror-pod-1"), mirrorPod("mirror-pod-2"),
			},
			wantDsPods:    []*apiv1.Pod{dsPod("ds-pod-1", false), dsPod("ds-pod-2", false)},
			wantNonDsPods: []*apiv1.Pod{regularPod("regular-pod-1"), regularPod("regular-pod-2")},
		},
	} {
		t.Run(tn, func(t *testing.T) {
			snapshot := testsnapshot.NewTestSnapshotOrDie(t)
			node := BuildTestNode("test-node", 1000, 1000)
			err := snapshot.AddNodeInfo(framework.NewTestNodeInfo(node, tc.pods...))
			if err != nil {
				t.Errorf("AddNodeWithPods unexpected error: %v", err)
			}

			options := config.DefaultAutoscalingOptions()
			options.DaemonSetEvictionForOccupiedNodes = !tc.dsEvictionDisabled
			autoscalingCtx := &ca_context.AutoscalingContext{
				ClusterSnapshot:    snapshot,
				AutoscalingOptions: options,
			}

			nodeName := "test-node"
			if tc.nodeNameOverwrite != "" {
				nodeName = tc.nodeNameOverwrite
			}
			nodeInfo, err := snapshot.GetNodeInfo(nodeName)
			if err != nil {
				t.Fatalf("GetNodeInfo() unexpected error: %v", err)
			}
			gotDsPods, gotNonDsPods := podsToEvict(nodeInfo, autoscalingCtx.DaemonSetEvictionForOccupiedNodes)
			if diff := cmp.Diff(tc.wantDsPods, gotDsPods, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("podsToEvict dsPods diff (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantNonDsPods, gotNonDsPods, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("podsToEvict nonDsPods diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPodsToDrain(t *testing.T) {
	workloadPod := regularPod("workload-pod")
	daemonSetPod := dsPod("ds-pod", false)

	for tn, tc := range map[string]struct {
		fullDsEviction     bool
		dsEvictionDisabled bool
		wantFullEviction   []*apiv1.Pod
		wantBestEffort     []*apiv1.Pod
	}{
		"DaemonSet pods are evicted best-effort by default": {
			wantFullEviction: []*apiv1.Pod{workloadPod},
			wantBestEffort:   []*apiv1.Pod{daemonSetPod},
		},
		"DaemonSet pods are fully evicted if the evictor is set up for it": {
			fullDsEviction:   true,
			wantFullEviction: []*apiv1.Pod{workloadPod, daemonSetPod},
		},
		"DaemonSet pods are not returned if their eviction is disabled": {
			dsEvictionDisabled: true,
			wantFullEviction:   []*apiv1.Pod{workloadPod},
		},
		"DaemonSet pods are not returned if their eviction is disabled, with full DaemonSet eviction": {
			fullDsEviction:     true,
			dsEvictionDisabled: true,
			wantFullEviction:   []*apiv1.Pod{workloadPod},
		},
	} {
		t.Run(tn, func(t *testing.T) {
			options := config.DefaultAutoscalingOptions()
			options.DaemonSetEvictionForOccupiedNodes = !tc.dsEvictionDisabled
			autoscalingCtx := &ca_context.AutoscalingContext{AutoscalingOptions: options}
			nodeInfo := framework.NewTestNodeInfo(BuildTestNode("test-node", 1000, 1000), workloadPod, daemonSetPod)
			evictor := Evictor{fullDsEviction: tc.fullDsEviction}

			gotFullEviction, gotBestEffort := evictor.podsToDrain(autoscalingCtx, nodeInfo)

			if diff := cmp.Diff(tc.wantFullEviction, gotFullEviction, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("podsToDrain fullEvictionPods diff (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantBestEffort, gotBestEffort, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("podsToDrain bestEffortEvictionPods diff (-want +got):\n%s", diff)
			}
		})
	}
}

func regularPod(name string) *apiv1.Pod {
	return &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
		},
	}
}

func mirrorPod(name string) *apiv1.Pod {
	return &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Annotations: map[string]string{
				types.ConfigMirrorAnnotationKey: "some-key",
			},
		},
	}
}

func fakePod(name string) *apiv1.Pod {
	return simulator_fake.WithFakePodAnnotation(regularPod(name))
}

func capacitybufferFakePod(name string) *apiv1.Pod {
	return &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			Annotations: map[string]string{
				capacitybufferpodlister.CapacityBufferFakePodAnnotationKey: capacitybufferpodlister.CapacityBufferFakePodAnnotationValue,
			},
		},
	}
}

func dsPod(name string, evictable bool) *apiv1.Pod {
	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			OwnerReferences: GenerateOwnerReferences(name+"-ds", "DaemonSet", "apps/v1", "some-uid"),
		},
	}
	if evictable {
		pod.Annotations = map[string]string{daemonset.EnableDsEvictionKey: "true"}
	}
	return pod
}

func TestEvictPodUIDPrecondition(t *testing.T) {
	const podUID = "original-uid"
	conflict := errors.NewConflict(apiv1.Resource("pods"), "p1", fmt.Errorf("the UID in the precondition does not match the UID in record"))
	podWithUID := func(uid string) *apiv1.Pod {
		pod := BuildTestPod("p1", 100, 0, WithNodeName("n1"))
		pod.UID = apitypes.UID(uid)
		return pod
	}

	testCases := []struct {
		name        string
		evictionErr error
		// currentPod is the pod found under the name of the evicted pod. If nil, no pod is found.
		currentPod  *apiv1.Pod
		getErr      error
		wantEvicted bool
	}{
		{
			name:        "eviction succeeds",
			wantEvicted: true,
		},
		{
			name:        "conflict, name is used by a different pod",
			evictionErr: conflict,
			currentPod:  podWithUID("replacement-uid"),
			wantEvicted: true,
		},
		{
			name:        "conflict, pod is not found",
			evictionErr: conflict,
			wantEvicted: true,
		},
		{
			name:        "conflict, the same pod still exists",
			evictionErr: conflict,
			currentPod:  podWithUID(podUID),
			wantEvicted: false,
		},
		{
			name:        "conflict, pod lookup fails",
			evictionErr: conflict,
			getErr:      fmt.Errorf("lookup failed"),
			wantEvicted: false,
		},
		{
			name:        "eviction blocked by a PDB",
			evictionErr: errors.NewTooManyRequests("Cannot evict pod as it would violate the pod's disruption budget.", 0),
			currentPod:  podWithUID("replacement-uid"),
			wantEvicted: false,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pod := podWithUID(podUID)
			fakeClient := &fake.Clientset{}
			var gotPreconditions []*metav1.Preconditions
			fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
				eviction := action.(core.CreateAction).GetObject().(*policyv1beta1.Eviction)
				gotPreconditions = append(gotPreconditions, eviction.DeleteOptions.Preconditions)
				return true, nil, tc.evictionErr
			})
			fakeClient.AddReactor("get", "pods", func(core.Action) (bool, runtime.Object, error) {
				if tc.getErr != nil {
					return true, nil, tc.getErr
				}
				if tc.currentPod == nil {
					return true, nil, errors.NewNotFound(apiv1.Resource("pods"), pod.Name)
				}
				return true, tc.currentPod, nil
			})
			autoscalingCtx, err := NewScaleTestAutoscalingContext(config.AutoscalingOptions{}, fakeClient, nil, nil, nil, nil, nil)
			assert.NoError(t, err)
			r := evRegister{}
			evictor := Evictor{evictionRegister: &r}

			// retryUntil is in the past, so the eviction is attempted once.
			result := evictor.evictPod(context.Background(), &autoscalingCtx, pod, time.Now(), 0, true, false)

			assert.Equal(t, tc.wantEvicted, result.WasEvictionSuccessful())
			wantPreconditions := []*metav1.Preconditions{{UID: &pod.UID}}
			if diff := cmp.Diff(wantPreconditions, gotPreconditions); diff != "" {
				t.Errorf("evictPod() eviction preconditions diff (-want +got):\n%s", diff)
			}
			if tc.wantEvicted {
				assert.Equal(t, []*apiv1.Pod{pod}, r.pods)
			} else {
				assert.Empty(t, r.pods)
			}
		})
	}
}

// TestEvictPodWithoutUID verifies that an eviction of a pod without a UID is sent without
// a precondition, and that a conflict is not taken as a sign that the pod is gone.
func TestEvictPodWithoutUID(t *testing.T) {
	pod := BuildTestPod("p1", 100, 0, WithNodeName("n1"))
	pod.UID = ""
	current := pod.DeepCopy()
	current.UID = "some-uid"

	fakeClient := &fake.Clientset{}
	var gotPreconditions []*metav1.Preconditions
	fakeClient.AddReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		eviction := action.(core.CreateAction).GetObject().(*policyv1beta1.Eviction)
		gotPreconditions = append(gotPreconditions, eviction.DeleteOptions.Preconditions)
		return true, nil, errors.NewConflict(apiv1.Resource("pods"), pod.Name, fmt.Errorf("the object has been modified"))
	})
	fakeClient.AddReactor("get", "pods", func(core.Action) (bool, runtime.Object, error) {
		return true, current, nil
	})
	autoscalingCtx, err := NewScaleTestAutoscalingContext(config.AutoscalingOptions{}, fakeClient, nil, nil, nil, nil, nil)
	assert.NoError(t, err)
	r := evRegister{}
	evictor := Evictor{evictionRegister: &r}

	// retryUntil is in the past, so the eviction is attempted once.
	result := evictor.evictPod(context.Background(), &autoscalingCtx, pod, time.Now(), 0, true, false)

	assert.False(t, result.WasEvictionSuccessful())
	assert.Equal(t, []*metav1.Preconditions{nil}, gotPreconditions)
	assert.Empty(t, r.pods)
}

func TestForceDeletePodUIDPrecondition(t *testing.T) {
	const podUID = "original-uid"
	conflict := errors.NewConflict(apiv1.Resource("pods"), "p1", fmt.Errorf("the UID in the precondition does not match the UID in record"))

	testCases := []struct {
		name       string
		deleteErr  error
		currentUID string
		wantErr    bool
	}{
		{
			name: "deletion succeeds",
		},
		{
			name:       "conflict, name is used by a different pod",
			deleteErr:  conflict,
			currentUID: "replacement-uid",
		},
		{
			name:       "conflict, the same pod still exists",
			deleteErr:  conflict,
			currentUID: podUID,
			wantErr:    true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			pod := BuildTestPod("p1", 100, 0, WithNodeName("n1"))
			pod.UID = podUID
			fakeClient := &fake.Clientset{}
			var gotPreconditions []*metav1.Preconditions
			fakeClient.AddReactor("delete", "pods", func(action core.Action) (bool, runtime.Object, error) {
				gotPreconditions = append(gotPreconditions, action.(core.DeleteAction).GetDeleteOptions().Preconditions)
				return true, nil, tc.deleteErr
			})
			fakeClient.AddReactor("get", "pods", func(core.Action) (bool, runtime.Object, error) {
				current := pod.DeepCopy()
				current.UID = apitypes.UID(tc.currentUID)
				return true, current, nil
			})
			autoscalingCtx, err := NewScaleTestAutoscalingContext(config.AutoscalingOptions{}, fakeClient, nil, nil, nil, nil, nil)
			assert.NoError(t, err)

			err = forceDeletePod(context.Background(), &autoscalingCtx, pod)

			assert.Equal(t, tc.wantErr, err != nil, "forceDeletePod() error: %v", err)
			wantPreconditions := []*metav1.Preconditions{{UID: &pod.UID}}
			if diff := cmp.Diff(wantPreconditions, gotPreconditions); diff != "" {
				t.Errorf("forceDeletePod() deletion preconditions diff (-want +got):\n%s", diff)
			}
		})
	}
}

type evRegister struct {
	sync.Mutex
	pods []*apiv1.Pod
}

func (eR *evRegister) RegisterEviction(pod *apiv1.Pod) {
	eR.Lock()
	defer eR.Unlock()
	eR.pods = append(eR.pods, pod)
}
