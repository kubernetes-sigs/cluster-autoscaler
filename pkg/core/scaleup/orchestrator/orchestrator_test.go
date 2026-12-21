/*
Copyright 2016 The Kubernetes Authors.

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

package orchestrator

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/kubernetes/fake"
	kube_record "k8s.io/client-go/tools/record"
	"k8s.io/component-base/metrics/legacyregistry"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate"
	clusterstate_utils "sigs.k8s.io/cluster-autoscaler/pkg/clusterstate/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup/equivalence"
	. "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/nodegroupchange"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/customresources"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroups/asyncnodegroups"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupset"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodeinfosprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	processorstest "sigs.k8s.io/cluster-autoscaler/pkg/processors/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	csisnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/csi/snapshot"
	drasnapshot "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/snapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/gpu"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

const nodeGroupLabel = "ng"

func defaultOptions() config.AutoscalingOptions {
	opts := config.DefaultAutoscalingOptions()
	opts.MaxNodeGroupBinpackingDuration = 1 * time.Second
	return opts
}

// Scale up scenarios.
func TestScaleUpOK(t *testing.T) {
	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 100, Memory: 100, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 1000, Memory: 1000, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 80, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 800, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new", Cpu: 500, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 1},
	}
	expectedResults := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng2", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new"},
		},
	}

	simpleScaleUpTest(t, config, expectedResults)
}

// There are triggering, remaining & awaiting pods.
func TestMixedScaleUp(t *testing.T) {
	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 100, Memory: 1000, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 1000, Memory: 100, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 80, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 800, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			// can only be scheduled on ng2
			{Name: "triggering", Cpu: 900, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
			// can't be scheduled
			{Name: "remaining", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
			// can only be scheduled on ng1
			{Name: "awaiting", Cpu: 0, Memory: 200, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 1},
	}
	expectedResults := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng2", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp:    []string{"triggering"},
			PodsRemainUnschedulable: []string{"remaining"},
			PodsAwaitEvaluation:     []string{"awaiting"},
		},
	}

	simpleScaleUpTest(t, config, expectedResults)
}

func TestZeroOrMaxNodeScaling(t *testing.T) {
	options := defaultOptions()
	options.NodeGroupDefaults.ZeroOrMaxNodeScaling = true

	optionsWithLimitedMaxCores := options
	optionsWithLimitedMaxCores.MaxCoresTotal = 3

	optionsWithLimitedMaxMemory := options
	optionsWithLimitedMaxMemory.MaxMemoryTotal = 3000

	optionsWithLimitedMaxNodes := options
	optionsWithLimitedMaxNodes.MaxNodesTotal = 5

	n := BuildTestNode("n", 1000, 1000)
	SetNodeReadyState(n, true, time.Time{})
	nodeInfo := framework.NewTestNodeInfo(n)

	cases := map[string]struct {
		testConfig      *ScaleUpTestConfig
		expectedResults *ScaleTestResults
		isScaleUpOk     bool
	}{
		"Atomic ScaleUp OK": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 5},
					{Name: "ng2", MaxSize: 5},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-new", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				// ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
				Options: &options,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng2": {
						NodeGroupName: "ng2",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
			},
			expectedResults: &ScaleTestResults{
				FinalOption: GroupSizeChange{GroupName: "ng2", SizeChange: 5},
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsTriggeredScaleUp: []string{"p-new"},
				},
			},
			isScaleUpOk: true,
		},
		"Atomic ScaleUp with similar node groups": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 5},
					{Name: "ng2", MaxSize: 5},
					{Name: "ng3", MaxSize: 4},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-new-1", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-2", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-3", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-4", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				// ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
				Options: &options,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng2": {
						NodeGroupName: "ng2",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
					"ng3": {
						NodeGroupName: "ng3",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
				ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng3", SizeChange: 4},
			},
			expectedResults: &ScaleTestResults{
				FinalOption: GroupSizeChange{GroupName: "ng3", SizeChange: 4},
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2", "p-new-3", "p-new-4"},
				},
			},

			isScaleUpOk: true,
		},
		"Atomic ScaleUp Mixed": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 5},
					{Name: "ng2", MaxSize: 5},
					{Name: "ng3", MaxSize: 5},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 500, Memory: 2000, Gpu: 0, Ready: true, Group: "ng1"},
					{Name: "n2", Cpu: 2000, Memory: 500, Gpu: 0, Ready: true, Group: "ng2"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 400, Memory: 1900, Gpu: 0, Node: "n1", ToleratesGpu: false},
					{Name: "p2", Cpu: 1900, Memory: 400, Gpu: 0, Node: "n2", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-triggering", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-remaining", Cpu: 2000, Memory: 2000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-awaiting", Cpu: 100, Memory: 1800, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng3", SizeChange: 5},
				Options:                 &options,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng3": {
						NodeGroupName: "ng3",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
			},
			expectedResults: &ScaleTestResults{
				FinalOption: GroupSizeChange{GroupName: "ng3", SizeChange: 5},
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsTriggeredScaleUp:    []string{"p-triggering"},
					PodsRemainUnschedulable: []string{"p-remaining"},
					PodsAwaitEvaluation:     []string{"p-awaiting"},
				},
			},
			isScaleUpOk: true,
		},
		"Atomic ScaleUp max cores limit hit": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 5},
					{Name: "ng2", MaxSize: 3},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-new-1", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-2", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				// ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
				Options: &optionsWithLimitedMaxCores,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng2": {
						NodeGroupName: "ng2",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
			},
			expectedResults: &ScaleTestResults{
				NoScaleUpReason: "exceeded quota: \"cluster-wide\", resources: cpu",
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsRemainUnschedulable: []string{"p-new-1", "p-new-2"},
				},
			},
			isScaleUpOk: false,
		},
		"Atomic ScaleUp max memory limit hit": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 5},
					{Name: "ng2", MaxSize: 3},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-new-1", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-2", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				// ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
				Options: &optionsWithLimitedMaxMemory,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng2": {
						NodeGroupName: "ng2",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
			},
			expectedResults: &ScaleTestResults{
				NoScaleUpReason: "exceeded quota: \"cluster-wide\", resources: memory",
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsRemainUnschedulable: []string{"p-new-1", "p-new-2"},
				},
			},
			isScaleUpOk: false,
		},
		"Atomic ScaleUp max nodes count limit hit": {
			testConfig: &ScaleUpTestConfig{
				Groups: []NodeGroupConfig{
					{Name: "ng1", MaxSize: 2},
					{Name: "ng2", MaxSize: 5},
				},
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
					{Name: "n2", Cpu: 900, Memory: 900, Gpu: 0, Ready: true, Group: "ng1"},
				},
				Pods: []PodConfig{
					{Name: "p1", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
					{Name: "p2", Cpu: 900, Memory: 900, Gpu: 0, Node: "n1", ToleratesGpu: false},
				},
				ExtraPods: []PodConfig{
					{Name: "p-new-1", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
					{Name: "p-new-2", Cpu: 1000, Memory: 1000, Gpu: 0, Node: "", ToleratesGpu: false},
				},
				// ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
				Options: &optionsWithLimitedMaxNodes,
				NodeTemplateConfigs: map[string]*NodeTemplateConfig{
					"ng2": {
						NodeGroupName: "ng2",
						MachineType:   "ct4p",
						NodeInfo:      nodeInfo,
					},
				},
			},
			expectedResults: &ScaleTestResults{
				NoScaleUpReason: "atomic scale-up exceeds cluster node count limit",
				ScaleUpStatus: ScaleUpStatusInfo{
					PodsRemainUnschedulable: []string{"p-new-1", "p-new-2"},
				},
			},
			isScaleUpOk: false,
		},
	}
	for tn, tc := range cases {
		t.Run(tn, func(t *testing.T) {
			if tc.isScaleUpOk {
				simpleScaleUpTest(t, tc.testConfig, tc.expectedResults)
			} else {
				simpleNoScaleUpTest(t, tc.testConfig, tc.expectedResults)
			}
		})
	}
}

func TestScaleUpMaxCoresLimitHit(t *testing.T) {
	options := defaultOptions()
	options.MaxCoresTotal = 9

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 2},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestScaleUpMaxCoresLimitHitWithNotAutoscaledGroup(t *testing.T) {
	options := defaultOptions()
	options.MaxCoresTotal = 9

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000, Gpu: 0, Ready: true, Group: ""},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 2},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestScaleUpMaxMemoryLimitHit(t *testing.T) {
	options := defaultOptions()
	options.MaxMemoryTotal = 1300 * utils.MiB

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-3", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 3},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 2},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2", "p-new-3"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestScaleUpMaxMemoryLimitHitWithNotAutoscaledGroup(t *testing.T) {
	options := defaultOptions()
	options.MaxMemoryTotal = 1300 * utils.MiB

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: ""},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-3", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 3},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 2},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2", "p-new-3"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestScaleUpWithMultipleQuotas(t *testing.T) {
	testCases := []struct {
		name            string
		testConfig      *ScaleUpTestConfig
		expectedResults *ScaleTestResults
		isScaleUpOk     bool
	}{
		{
			name: "all quotas passed",
			testConfig: &ScaleUpTestConfig{
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 2000, Ready: true, Group: "ng1"},
					{Name: "n2", Cpu: 2000, Ready: true, Group: "ng2"},
				},
				ExtraPods: []PodConfig{
					{Name: "p1", Cpu: 1000},
				},
				ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 1},
				ResourceQuotas: []resourcequotas.Quota{
					&resourcequotas.FakeQuota{
						Name:        "global",
						AppliesToFn: resourcequotas.MatchEveryNode,
						LimitsVal:   map[string]int64{"cpu": 8},
					},
					&resourcequotas.FakeQuota{
						Name:        "quota-ng2",
						AppliesToFn: matchNodeGroups([]string{"ng2"}),
						LimitsVal:   map[string]int64{"cpu": 4},
					},
				},
			},
			expectedResults: &ScaleTestResults{
				ExpansionOptions: []GroupSizeChange{
					{GroupName: "ng1", SizeChange: 1},
					{GroupName: "ng2", SizeChange: 1},
				},
				FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 1},
				ScaleUpStatus: ScaleUpStatusInfo{
					Result:               status.ScaleUpSuccessful,
					PodsTriggeredScaleUp: []string{"p1"},
				},
			},
			isScaleUpOk: true,
		},
		{
			name: "ng filtered out by quota",
			testConfig: &ScaleUpTestConfig{
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 2000, Ready: true, Group: "ng1"},
					{Name: "n2", Cpu: 2000, Ready: true, Group: "ng2"},
				},
				ExtraPods: []PodConfig{
					{Name: "p1", Cpu: 1000},
				},
				ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 1},
				ResourceQuotas: []resourcequotas.Quota{
					&resourcequotas.FakeQuota{
						Name:        "global",
						AppliesToFn: resourcequotas.MatchEveryNode,
						LimitsVal:   map[string]int64{"cpu": 8},
					},
					&resourcequotas.FakeQuota{
						Name:        "quota-ng2",
						AppliesToFn: matchNodeGroups([]string{"ng2"}),
						LimitsVal:   map[string]int64{"cpu": 2},
					},
				},
			},
			expectedResults: &ScaleTestResults{
				ExpansionOptions: []GroupSizeChange{
					{GroupName: "ng1", SizeChange: 1},
					// ng2 filtered out due to quota
				},
				FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 1},
				ScaleUpStatus: ScaleUpStatusInfo{
					Result:               status.ScaleUpSuccessful,
					PodsTriggeredScaleUp: []string{"p1"},
				},
			},
			isScaleUpOk: true,
		},
		{
			name: "both node groups exceed quota",
			testConfig: &ScaleUpTestConfig{
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 2000, Ready: true, Group: "ng1"},
					{Name: "n2", Cpu: 2000, Ready: true, Group: "ng2"},
				},
				ExtraPods: []PodConfig{
					{Name: "p1", Cpu: 1000},
				},
				ResourceQuotas: []resourcequotas.Quota{
					&resourcequotas.FakeQuota{
						Name:        "quota-ng1",
						AppliesToFn: matchNodeGroups([]string{"ng1"}),
						LimitsVal:   map[string]int64{"cpu": 2},
					},
					&resourcequotas.FakeQuota{
						Name:        "quota-ng2",
						AppliesToFn: matchNodeGroups([]string{"ng2"}),
						LimitsVal:   map[string]int64{"cpu": 2},
					},
				},
			},
			expectedResults: &ScaleTestResults{
				ScaleUpStatus: ScaleUpStatusInfo{
					Result:                  status.ScaleUpNoOptionsAvailable,
					PodsRemainUnschedulable: []string{"p1"},
				},
			},
			isScaleUpOk: false,
		},
		{
			name: "capped by quota",
			testConfig: &ScaleUpTestConfig{
				Nodes: []NodeConfig{
					{Name: "n1", Cpu: 2000, Ready: true, Group: "ng1"},
				},
				ExtraPods: []PodConfig{
					{Name: "p1", Cpu: 2000},
					{Name: "p2", Cpu: 2000},
					{Name: "p3", Cpu: 2000},
				},
				ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng1", SizeChange: 3},
				ResourceQuotas: []resourcequotas.Quota{
					&resourcequotas.FakeQuota{
						Name:        "quota-ng1",
						AppliesToFn: matchNodeGroups([]string{"ng1"}),
						LimitsVal:   map[string]int64{"cpu": 6},
					},
				},
			},
			expectedResults: &ScaleTestResults{
				ExpansionOptions: []GroupSizeChange{
					{GroupName: "ng1", SizeChange: 3},
				},
				FinalOption: GroupSizeChange{GroupName: "ng1", SizeChange: 2},
				ScaleUpStatus: ScaleUpStatusInfo{
					Result:               status.ScaleUpSuccessful,
					PodsTriggeredScaleUp: []string{"p1", "p2", "p3"},
				},
			},
			isScaleUpOk: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.isScaleUpOk {
				simpleScaleUpTest(t, tc.testConfig, tc.expectedResults)
			} else {
				simpleNoScaleUpTest(t, tc.testConfig, tc.expectedResults)
			}
		})
	}
}

func TestScaleUpTwoGroups(t *testing.T) {
	options := defaultOptions()
	options.BalanceSimilarNodeGroups = true
	options.ParallelScaleUp = true

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "ng1-n1", Cpu: 1500, Memory: 1000 * utils.MiB, Ready: true, Group: "ng1"},
			{Name: "ng2-n1", Cpu: 1500, Memory: 1000 * utils.MiB, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1400, Node: "ng1-n1"},
			{Name: "p2", Cpu: 1400, Node: "ng2-n1"},
		},
		ExtraPods: []PodConfig{
			{Name: "p3", Cpu: 1400},
			{Name: "p4", Cpu: 1400},
		},
		Options: &options,
	}
	testCases := []struct {
		desc     string
		parallel bool
	}{
		{
			desc:     "synchronous scale up",
			parallel: false,
		},
		{
			desc:     "parallel scale up",
			parallel: true,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			config.Options.ParallelScaleUp = tc.parallel
			result := runSimpleScaleUpTest(t, config)
			assert.True(t, result.ScaleUpStatus.WasSuccessful())
			assert.Nil(t, result.ScaleUpError)
			assert.Equal(t, result.GroupTargetSizes, map[string]int{
				"ng1": 2,
				"ng2": 2,
			})
			assert.ElementsMatch(t, result.ScaleUpStatus.PodsTriggeredScaleUp, []string{"p3", "p4"})
		})
	}
}

func TestCloudProviderFailingToScaleUpGroups(t *testing.T) {
	options := defaultOptions()
	options.BalanceSimilarNodeGroups = true

	config := &ScaleUpTestConfig{
		Groups: []NodeGroupConfig{
			{Name: "ng1", MaxSize: 2},
			{Name: "ng2", MaxSize: 2},
		},
		Nodes: []NodeConfig{
			{Name: "ng1-n1", Cpu: 1500, Memory: 1000 * utils.MiB, Ready: true, Group: "ng1"},
			{Name: "ng2-n1", Cpu: 1500, Memory: 1000 * utils.MiB, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1400, Node: "ng1-n1"},
			{Name: "p2", Cpu: 1400, Node: "ng2-n1"},
		},
		ExtraPods: []PodConfig{
			{Name: "p3", Cpu: 1400},
			{Name: "p4", Cpu: 1400},
		},
		Options: &options,
	}
	failAlwaysScaleUp := func(group string, i int) error {
		return fmt.Errorf("provider error for: %s", group)
	}
	failOnceScaleUp := func() testprovider.OnScaleUpFunc {
		var executed atomic.Bool
		return func(group string, _ int) error {
			if !executed.Swap(true) {
				return fmt.Errorf("provider error for: %s", group)
			}
			return nil
		}
	}
	testCases := []struct {
		desc                            string
		parallel                        bool
		onScaleUp                       testprovider.OnScaleUpFunc
		expectConcurrentErrors          bool
		expectedTotalTargetSizes        int
		expectedPodsRemainUnschedulable int
	}{
		{
			desc:                            "synchronous scale up - two failures",
			parallel:                        false,
			onScaleUp:                       failAlwaysScaleUp,
			expectConcurrentErrors:          false,
			expectedTotalTargetSizes:        3, // first error stops scale up process
			expectedPodsRemainUnschedulable: 2,
		},
		{
			desc:                            "parallel scale up - two failures",
			parallel:                        true,
			onScaleUp:                       failAlwaysScaleUp,
			expectConcurrentErrors:          true,
			expectedTotalTargetSizes:        4,
			expectedPodsRemainUnschedulable: 2,
		},
		{
			desc:                            "synchronous scale up - one failure",
			parallel:                        false,
			onScaleUp:                       failOnceScaleUp(),
			expectConcurrentErrors:          false,
			expectedTotalTargetSizes:        3,
			expectedPodsRemainUnschedulable: 2,
		},
		{
			desc:                            "parallel scale up - one failure",
			parallel:                        true,
			onScaleUp:                       failOnceScaleUp(),
			expectConcurrentErrors:          false,
			expectedTotalTargetSizes:        4,
			expectedPodsRemainUnschedulable: 0,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			config.Options.ParallelScaleUp = tc.parallel
			config.OnScaleUp = tc.onScaleUp
			result := runSimpleScaleUpTest(t, config)
			assert.False(t, result.ScaleUpStatus.WasSuccessful())
			assert.Equal(t, errors.CloudProviderError, result.ScaleUpError.Type())
			assert.Equal(t, tc.expectedTotalTargetSizes, result.GroupTargetSizes["ng1"]+result.GroupTargetSizes["ng2"])
			assert.Equal(t, tc.expectConcurrentErrors, strings.Contains(result.ScaleUpError.Error(), "...and other errors"))
			assert.Len(t, result.ScaleUpStatus.PodsRemainUnschedulable, tc.expectedPodsRemainUnschedulable)
			assert.ElementsMatch(t, []string{"ng1", "ng2"}, result.ScaleUpStatus.ConsideredNodeGroups)
		})
	}
}

func TestScaleUpCapToMaxTotalNodesLimit(t *testing.T) {
	options := defaultOptions()
	options.MaxNodesTotal = 3

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-3", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 3},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng2", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2", "p-new-3"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestScaleUpCapToMaxTotalNodesLimitWithNotAutoscaledGroup(t *testing.T) {
	options := defaultOptions()
	options.MaxNodesTotal = 3

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100 * utils.MiB, Gpu: 0, Ready: true, Group: ""},
			{Name: "n2", Cpu: 4000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-3", Cpu: 4000, Memory: 100 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 3},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "ng2", SizeChange: 1},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"p-new-1", "p-new-2", "p-new-3"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestWillConsiderGpuAndStandardPoolForPodWhichDoesNotRequireGpu(t *testing.T) {
	options := defaultOptions()
	options.MaxNodesTotal = 100

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "gpu-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Ready: true, Group: "gpu-pool"},
			{Name: "std-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "std-pool"},
		},
		Pods: []PodConfig{
			{Name: "gpu-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Node: "gpu-node-1", ToleratesGpu: true},
			{Name: "std-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Node: "std-node-1", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "extra-std-pod", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Node: "", ToleratesGpu: true},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "std-pool", SizeChange: 1},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "std-pool", SizeChange: 1},
		ExpansionOptions: []GroupSizeChange{
			{GroupName: "std-pool", SizeChange: 1},
			{GroupName: "gpu-pool", SizeChange: 1},
		},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"extra-std-pod"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestWillConsiderOnlyGpuPoolForPodWhichDoesRequiresGpu(t *testing.T) {
	options := defaultOptions()
	options.MaxNodesTotal = 100

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "gpu-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Ready: true, Group: "gpu-pool"},
			{Name: "std-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "std-pool"},
		},
		Pods: []PodConfig{
			{Name: "gpu-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Node: "gpu-node-1", ToleratesGpu: true},
			{Name: "std-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Node: "std-node-1", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "extra-gpu-pod", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Node: "", ToleratesGpu: true},
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "gpu-pool", SizeChange: 1},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "gpu-pool", SizeChange: 1},
		ExpansionOptions: []GroupSizeChange{
			{GroupName: "gpu-pool", SizeChange: 1},
		},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"extra-gpu-pod"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

func TestWillConsiderAllPoolsWhichFitTwoPodsRequiringGpus(t *testing.T) {
	options := defaultOptions()
	options.MaxNodesTotal = 100

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "gpu-1-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Ready: true, Group: "gpu-1-pool"},
			{Name: "gpu-2-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 2, Ready: true, Group: "gpu-2-pool"},
			{Name: "gpu-4-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 4, Ready: true, Group: "gpu-4-pool"},
			{Name: "std-node-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Ready: true, Group: "std-pool"},
		},
		Pods: []PodConfig{
			{Name: "gpu-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 1, Node: "gpu-1-node-1", ToleratesGpu: true},
			{Name: "gpu-pod-2", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 2, Node: "gpu-2-node-1", ToleratesGpu: true},
			{Name: "gpu-pod-3", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 4, Node: "gpu-4-node-1", ToleratesGpu: true},
			{Name: "std-pod-1", Cpu: 2000, Memory: 1000 * utils.MiB, Gpu: 0, Node: "std-node-1", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "extra-gpu-pod-1", Cpu: 1, Memory: 1 * utils.MiB, Gpu: 1, Node: "", ToleratesGpu: true}, // CPU and mem negligible
			{Name: "extra-gpu-pod-2", Cpu: 1, Memory: 1 * utils.MiB, Gpu: 1, Node: "", ToleratesGpu: true}, // CPU and mem negligible
			{Name: "extra-gpu-pod-3", Cpu: 1, Memory: 1 * utils.MiB, Gpu: 1, Node: "", ToleratesGpu: true}, // CPU and mem negligible
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "gpu-1-pool", SizeChange: 3},
		Options:                 &options,
	}
	results := &ScaleTestResults{
		FinalOption: GroupSizeChange{GroupName: "gpu-1-pool", SizeChange: 3},
		ExpansionOptions: []GroupSizeChange{
			{GroupName: "gpu-1-pool", SizeChange: 3},
			{GroupName: "gpu-2-pool", SizeChange: 2},
			{GroupName: "gpu-4-pool", SizeChange: 1},
		},
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsTriggeredScaleUp: []string{"extra-gpu-pod-1", "extra-gpu-pod-2", "extra-gpu-pod-3"},
		},
	}

	simpleScaleUpTest(t, config, results)
}

// No scale up scenarios.
func TestNoScaleUpMaxCoresLimitHit(t *testing.T) {
	options := defaultOptions()
	options.MaxCoresTotal = 7
	options.MaxMemoryTotal = 1150

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 100, Gpu: 0, Ready: true, Group: "ng1"},
			{Name: "n2", Cpu: 4000, Memory: 1000, Gpu: 0, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "p1", Cpu: 1000, Memory: 0, Gpu: 0, Node: "n1", ToleratesGpu: false},
			{Name: "p2", Cpu: 3000, Memory: 0, Gpu: 0, Node: "n2", ToleratesGpu: false},
		},
		ExtraPods: []PodConfig{
			{Name: "p-new-1", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
			{Name: "p-new-2", Cpu: 2000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		Options: &options,
	}
	results := &ScaleTestResults{
		NoScaleUpReason: "exceeded quota: \"cluster-wide\"",
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsRemainUnschedulable: []string{"p-new-1", "p-new-2"},
		},
	}

	simpleNoScaleUpTest(t, config, results)
}

func TestNoCreateNodeGroupMaxCoresLimitHit(t *testing.T) {
	options := defaultOptions()
	options.MaxCoresTotal = 7
	options.MaxMemoryTotal = 100000

	largeNode := BuildTestNode("n", 8000, 8000)
	SetNodeReadyState(largeNode, true, time.Time{})
	largeNodeInfo := framework.NewTestNodeInfo(largeNode)

	config := &ScaleUpTestConfig{
		EnableAutoprovisioning: true,
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 2000, Memory: 1000, Gpu: 0, Ready: true, Group: "ng-small"},
		},
		Pods: []PodConfig{},
		ExtraPods: []PodConfig{
			{Name: "large-pod", Cpu: 8000, Memory: 0, Gpu: 0, Node: "", ToleratesGpu: false},
		},
		Options: &options,
		NodeTemplateConfigs: map[string]*NodeTemplateConfig{
			"n1-standard-8": {
				NodeGroupName: "autoprovisioned-n1-standard-8",
				MachineType:   "n1-standard-8",
				NodeInfo:      largeNodeInfo,
			},
		},
	}
	results := &ScaleTestResults{
		NoScaleUpReason: "Insufficient cpu",
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsRemainUnschedulable: []string{"large-pod"},
		},
	}

	simpleNoScaleUpTest(t, config, results)
}

func TestAllOrNothing(t *testing.T) {
	options := defaultOptions()
	extraPods := []PodConfig{}
	extraPodNames := []string{}
	for i := 0; i < 11; i++ {
		podName := fmt.Sprintf("pod-%d", i)
		extraPods = append(extraPods, PodConfig{Name: podName, Cpu: 1000, Memory: 100})
		extraPodNames = append(extraPodNames, podName)
	}

	config := &ScaleUpTestConfig{
		Nodes: []NodeConfig{
			{Name: "n1", Cpu: 1000, Memory: 1000, Gpu: 0, Ready: true, Group: "ng"},
		},
		Pods:         []PodConfig{},
		ExtraPods:    extraPods,
		Options:      &options,
		AllOrNothing: true,
	}

	result := &ScaleTestResults{
		NoScaleUpReason: "all-or-nothing",
		ScaleUpStatus: ScaleUpStatusInfo{
			PodsRemainUnschedulable: extraPodNames,
		},
	}

	simpleNoScaleUpTest(t, config, result)
}

func simpleScaleUpTest(t *testing.T, config *ScaleUpTestConfig, expectedResults *ScaleTestResults) {
	results := runSimpleScaleUpTest(t, config)
	assert.NotNil(t, results.GroupSizeChanges, "Expected scale up event")
	assert.NotNil(t, results.GroupSizeChanges[0], "Expected scale up event")
	assert.Equal(t, expectedResults.FinalOption, results.GroupSizeChanges[0])
	assert.True(t, results.ScaleUpStatus.WasSuccessful())
	nodeEventSeen := false
	for _, event := range results.Events {
		if strings.Contains(event, "TriggeredScaleUp") && strings.Contains(event, expectedResults.FinalOption.GroupName) {
			nodeEventSeen = true
		}
		if len(expectedResults.ScaleUpStatus.PodsRemainUnschedulable) == 0 {
			assert.NotRegexp(t, regexp.MustCompile("NotTriggerScaleUp"), event)
		}
	}
	assert.True(t, nodeEventSeen)
	if len(expectedResults.ExpansionOptions) > 0 {
		// Empty ExpansionOptions means we do not want to do any assertions
		// on contents of actual scaleUp options
		if config.ExpansionOptionToChoose != nil {
			// Check that option to choose is part of expected options.
			assert.Contains(t, expectedResults.ExpansionOptions, *config.ExpansionOptionToChoose, "final expected expansion option must be in expected expansion options")
			assert.Contains(t, results.ExpansionOptions, *config.ExpansionOptionToChoose, "final expected expansion option must be in expected expansion options")
		}
		assert.ElementsMatch(t, results.ExpansionOptions, expectedResults.ExpansionOptions,
			"actual and expected expansion options should be the same")
	}
	if expectedResults.GroupTargetSizes != nil {
		assert.Equal(t, expectedResults.GroupTargetSizes, results.GroupTargetSizes)
	}
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsTriggeredScaleUp, expectedResults.ScaleUpStatus.PodsTriggeredScaleUp,
		"actual and expected triggering pods should be the same")
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsRemainUnschedulable, expectedResults.ScaleUpStatus.PodsRemainUnschedulable,
		"actual and expected remaining pods should be the same")
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsAwaitEvaluation, expectedResults.ScaleUpStatus.PodsAwaitEvaluation,
		"actual and expected awaiting evaluation pods should be the same")
}

func simpleNoScaleUpTest(t *testing.T, config *ScaleUpTestConfig, expectedResults *ScaleTestResults) {
	results := runSimpleScaleUpTest(t, config)
	assert.Nil(t, results.GroupSizeChanges)
	assert.False(t, results.ScaleUpStatus.WasSuccessful())
	noScaleUpEventSeen := false
	for _, event := range results.Events {
		if strings.Contains(event, "NotTriggerScaleUp") {
			if strings.Contains(event, expectedResults.NoScaleUpReason) {
				noScaleUpEventSeen = true
			} else {
				// Surprisingly useful for debugging.
				fmt.Println("Event:", event)
			}
		}
		assert.NotRegexp(t, regexp.MustCompile("TriggeredScaleUp"), event)
	}
	assert.True(t, noScaleUpEventSeen)
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsTriggeredScaleUp, expectedResults.ScaleUpStatus.PodsTriggeredScaleUp,
		"actual and expected triggering pods should be the same")
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsRemainUnschedulable, expectedResults.ScaleUpStatus.PodsRemainUnschedulable,
		"actual and expected remaining pods should be the same")
	assert.ElementsMatch(t, results.ScaleUpStatus.PodsAwaitEvaluation, expectedResults.ScaleUpStatus.PodsAwaitEvaluation,
		"actual and expected awaiting evaluation pods should be the same")
}

func runSimpleScaleUpTest(t *testing.T, testConfig *ScaleUpTestConfig) *ScaleUpTestResult {
	now := time.Now()
	groupSizeChangesChannel := make(chan GroupSizeChange, 20)
	groupNodes := make(map[string][]*apiv1.Node)

	// build nodes
	nodes := make([]*apiv1.Node, 0, len(testConfig.Nodes))
	for _, n := range testConfig.Nodes {
		node := buildTestNode(n, now)
		nodes = append(nodes, node)
		if n.Group != "" {
			groupNodes[n.Group] = append(groupNodes[n.Group], node)
			node.Labels[nodeGroupLabel] = n.Group
		}
	}

	// build and setup pods
	pods := make([]*apiv1.Pod, len(testConfig.Pods))
	for i, p := range testConfig.Pods {
		pods[i] = buildTestPod(p)
	}
	extraPods := make([]*apiv1.Pod, len(testConfig.ExtraPods))
	for i, p := range testConfig.ExtraPods {
		extraPods[i] = buildTestPod(p)
	}
	podLister := kube_util.NewTestPodLister(pods)
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

	// setup node groups
	var provider *testprovider.TestCloudProvider
	onScaleUpFunc := func(nodeGroup string, increase int) error {
		groupSizeChangesChannel <- GroupSizeChange{GroupName: nodeGroup, SizeChange: increase}
		if testConfig.OnScaleUp != nil {
			return testConfig.OnScaleUp(nodeGroup, increase)
		}
		return nil
	}
	onCreateGroupFunc := func(nodeGroup string) error {
		if testConfig.OnCreateGroup != nil {
			return testConfig.OnCreateGroup(nodeGroup)
		}
		return fmt.Errorf("unexpected node group create: OnCreateGroup not defined")
	}
	if len(testConfig.NodeTemplateConfigs) > 0 {
		machineTypes := []string{}
		machineTemplates := map[string]*framework.NodeInfo{}
		for _, ntc := range testConfig.NodeTemplateConfigs {
			machineTypes = append(machineTypes, ntc.MachineType)
			machineTemplates[ntc.NodeGroupName] = ntc.NodeInfo
			machineTemplates[ntc.MachineType] = ntc.NodeInfo
		}
		provider = testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(onScaleUpFunc).WithOnNodeGroupCreate(onCreateGroupFunc).WithMachineTypes(machineTypes).WithMachineTemplates(machineTemplates).Build()
	} else {
		provider = testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(onScaleUpFunc).Build()
	}
	options := defaultOptions()
	if testConfig.Options != nil {
		options = *testConfig.Options
	}
	resourceLimiter := cloudprovider.NewResourceLimiter(
		map[string]int64{cloudprovider.ResourceNameCores: options.MinCoresTotal, cloudprovider.ResourceNameMemory: options.MinMemoryTotal},
		map[string]int64{cloudprovider.ResourceNameCores: options.MaxCoresTotal, cloudprovider.ResourceNameMemory: options.MaxMemoryTotal})
	provider.SetResourceLimiter(resourceLimiter)
	groupConfigs := make(map[string]*NodeGroupConfig)
	for _, group := range testConfig.Groups {
		groupConfigs[group.Name] = &group
	}
	for name, nodesInGroup := range groupNodes {
		groupConfig := groupConfigs[name]
		if groupConfig == nil {
			groupConfig = &NodeGroupConfig{
				Name:    name,
				MinSize: 1,
				MaxSize: 10,
			}
		}
		provider.AddNodeGroup(name, groupConfig.MinSize, groupConfig.MaxSize, len(nodesInGroup))
		for _, n := range nodesInGroup {
			provider.AddNode(name, n)
		}
	}

	// Build node groups without any nodes
	for name, ng := range groupConfigs {
		if provider.GetNodeGroup(name) == nil {
			tng := provider.BuildNodeGroup(name, ng.MinSize, ng.MaxSize, 0, true, false, testConfig.NodeTemplateConfigs[name].MachineType, &options.NodeGroupDefaults)
			provider.InsertNodeGroup(tng)
		}
	}
	// build orchestrator
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, kube_util.ScheduledPods(pods), nil, nil)
	assert.NoError(t, err)
	err = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
	assert.NoError(t, err)
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(options.NodeGroupDefaults), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	processors.ScaleStateNotifier.Register(nodegroupchange.NewNodeGroupChangeMetricsProducer(provider, metrics.DefaultMetrics, autoscalingCtx.TemplateNodeInfoRegistry))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))
	processors.NodeGroupSetProcessor = nodegroupset.NewDefaultNodeGroupSetProcessor([]string{nodeGroupLabel}, config.NodeGroupDifferenceRatios{})
	if testConfig.EnableAutoprovisioning {
		processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
		processors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 0}
	}
	cloudQuotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	fakeQuotasProvider := resourcequotas.NewFakeProvider(testConfig.ResourceQuotas)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewCombinedQuotasProvider([]resourcequotas.Provider{cloudQuotasProvider, fakeQuotasProvider}),
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	orchestrator := New()
	orchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	expander := NewMockReportingStrategy(t, testConfig.ExpansionOptionToChoose, nil)
	autoscalingCtx.ExpanderStrategy = expander

	// scale up
	scaleUpStatus, scaleUpErr := orchestrator.ScaleUp(context.Background(), extraPods, nodes, []*appsv1.DaemonSet{}, nodeInfos, testConfig.AllOrNothing)
	processors.ScaleUpStatusProcessor.Process(context.Background(), &autoscalingCtx, scaleUpStatus)

	// aggregate group size changes
	close(groupSizeChangesChannel)
	var groupSizeChanges []GroupSizeChange
	for change := range groupSizeChangesChannel {
		groupSizeChanges = append(groupSizeChanges, change)
	}

	// aggregate events
	eventsChannel := autoscalingCtx.Recorder.(*kube_record.FakeRecorder).Events
	close(eventsChannel)
	events := []string{}
	for event := range eventsChannel {
		events = append(events, event)
	}

	// build target sizes
	targetSizes := make(map[string]int)
	for _, group := range provider.NodeGroups(context.Background()) {
		targetSizes[group.Id()], _ = group.TargetSize(context.Background())
	}

	return &ScaleUpTestResult{
		ScaleUpError:     scaleUpErr,
		ScaleUpStatus:    simplifyScaleUpStatus(scaleUpStatus),
		GroupSizeChanges: groupSizeChanges,
		Events:           events,
		GroupTargetSizes: targetSizes,
		ExpansionOptions: expander.LastInputOptions(),
	}
}

func buildTestNode(n NodeConfig, now time.Time) *apiv1.Node {
	node := BuildTestNode(n.Name, n.Cpu, n.Memory)
	if n.Gpu > 0 {
		AddGpusToNode(node, n.Gpu)
	}
	SetNodeReadyState(node, n.Ready, now.Add(-2*time.Minute))
	return node
}

func buildTestPod(p PodConfig) *apiv1.Pod {
	pod := BuildTestPod(p.Name, p.Cpu, p.Memory)
	if p.Gpu > 0 {
		RequestGpuForPod(pod, p.Gpu)
	}
	if p.ToleratesGpu {
		TolerateGpuForPod(pod)
	}
	if p.Node != "" {
		pod.Spec.NodeName = p.Node
	}
	if p.NodeGroup != "" {
		pod.Spec.NodeSelector = map[string]string{nodeGroupLabel: p.NodeGroup}
	}
	return pod
}

func TestScaleUpUnhealthy(t *testing.T) {
	now := time.Now()
	someTimeAgo := now.Add(-2 * time.Minute)
	n1 := BuildTestNode("n1", 100, 1000)
	SetNodeReadyState(n1, true, someTimeAgo)
	n2 := BuildTestNode("n2", 1000, 1000)
	SetNodeReadyState(n2, true, someTimeAgo)
	nodes := []*apiv1.Node{n1, n2}

	p1 := BuildTestPod("p1", 80, 0)
	p2 := BuildTestPod("p2", 800, 0)
	p1.Spec.NodeName = "n1"
	p2.Spec.NodeName = "n2"
	pods := []*apiv1.Pod{p1, p2}

	podLister := kube_util.NewTestPodLister(pods)
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		t.Fatalf("No expansion is expected, but increased %s by %d", nodeGroup, increase)
		return nil
	}).Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 5)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng2", n2)

	options := defaultOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, pods, nil, nil)
	assert.NoError(t, err)
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))
	p3 := BuildTestPod("p-new", 550, 0)

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), []*apiv1.Pod{p3}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)

	assert.NoError(t, err)
	// Node group is unhealthy.
	assert.False(t, scaleUpStatus.WasSuccessful())
}

func TestBinpackingLimiter(t *testing.T) {
	n1 := BuildTestNode("n1", 1000, 1000)
	n2 := BuildTestNode("n2", 100000, 100000)
	now := time.Now()

	SetNodeReadyState(n1, true, now.Add(-2*time.Minute))
	SetNodeReadyState(n2, true, now.Add(-2*time.Minute))

	nodes := []*apiv1.Node{n1, n2}

	podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		return nil
	}).Build()

	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng2", n2)
	assert.NotNil(t, provider)

	options := defaultOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, nil, nil, nil)
	assert.NoError(t, err)
	err = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
	assert.NoError(t, err)
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

	extraPod := BuildTestPod("p-new", 500, 0)

	// We should stop binpacking after finding expansion option from first node group.
	processors.BinpackingLimiter = &MockBinpackingLimiter{}

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

	expander := NewMockReportingStrategy(t, nil, nil)
	autoscalingCtx.ExpanderStrategy = expander

	scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), []*apiv1.Pod{extraPod}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
	processors.ScaleUpStatusProcessor.Process(context.Background(), &autoscalingCtx, scaleUpStatus)
	assert.NoError(t, err)
	assert.True(t, scaleUpStatus.WasSuccessful())

	expansionOptions := expander.LastInputOptions()
	// Only 1 expansion option should be there. Without BinpackingLimiter there will be 2.
	assert.True(t, len(expansionOptions) == 1)
}

func TestScaleUpNoHelp(t *testing.T) {
	n1 := BuildTestNode("n1", 100, 1000)
	now := time.Now()
	SetNodeReadyState(n1, true, now.Add(-2*time.Minute))
	nodes := []*apiv1.Node{n1}

	p1 := BuildTestPod("p1", 80, 0)
	p1.Spec.NodeName = "n1"
	pods := []*apiv1.Pod{p1}

	podLister := kube_util.NewTestPodLister(pods)
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		t.Fatalf("No expansion is expected")
		return nil
	}).Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNode("ng1", n1)
	assert.NotNil(t, provider)

	options := defaultOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, pods, nil, nil)
	assert.NoError(t, err)
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))
	p3 := BuildTestPod("p-new", 500, 0)

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), []*apiv1.Pod{p3}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
	processors.ScaleUpStatusProcessor.Process(context.Background(), &autoscalingCtx, scaleUpStatus)

	assert.NoError(t, err)
	assert.False(t, scaleUpStatus.WasSuccessful())
	var event string
	select {
	case event = <-autoscalingCtx.Recorder.(*kube_record.FakeRecorder).Events:
	default:
		t.Fatal("No Event recorded, expected NotTriggerScaleUp event")
	}
	assert.Regexp(t, regexp.MustCompile("NotTriggerScaleUp"), event)
}

type constNodeGroupSetProcessor struct {
	similarNodeGroups []cloudprovider.NodeGroup
}

func (p *constNodeGroupSetProcessor) FindSimilarNodeGroups(ctx context.Context, _ *ca_context.AutoscalingContext, _ cloudprovider.NodeGroup, _ map[string]*framework.NodeInfo) ([]cloudprovider.NodeGroup, errors.AutoscalerError) {
	return p.similarNodeGroups, nil
}

func (p *constNodeGroupSetProcessor) BalanceScaleUpBetweenGroups(ctx context.Context, _ *ca_context.AutoscalingContext, _ []cloudprovider.NodeGroup, _ int) ([]nodegroupset.ScaleUpInfo, errors.AutoscalerError) {
	return nil, nil
}

func (p *constNodeGroupSetProcessor) CleanUp() {}

func TestComputeSimilarNodeGroups(t *testing.T) {
	podGroup1 := estimator.PodEquivalenceGroup{Pods: []*apiv1.Pod{BuildTestPod("p1", 100, 1000)}}
	podGroup2 := estimator.PodEquivalenceGroup{Pods: []*apiv1.Pod{BuildTestPod("p2", 100, 1000)}}
	podGroup3 := estimator.PodEquivalenceGroup{Pods: []*apiv1.Pod{BuildTestPod("p3", 100, 1000)}}

	testCases := []struct {
		name                  string
		nodeGroup             string
		similarNodeGroups     []string
		otherNodeGroups       []string
		balancingEnabled      bool
		schedulablePodGroups  map[string][]estimator.PodEquivalenceGroup
		wantSimilarNodeGroups []string
	}{
		{
			name:                  "no similar node groups",
			nodeGroup:             "ng1",
			otherNodeGroups:       []string{"pg1", "pg2"},
			balancingEnabled:      true,
			wantSimilarNodeGroups: []string{},
		},
		{
			name:                  "some similar node groups, but no schedulable pods",
			nodeGroup:             "ng1",
			similarNodeGroups:     []string{"ng2", "ng3"},
			otherNodeGroups:       []string{"pg1", "pg2"},
			balancingEnabled:      true,
			wantSimilarNodeGroups: []string{},
		},
		{
			name:              "some similar node groups and same schedulable pods, but balancing disabled",
			nodeGroup:         "ng1",
			similarNodeGroups: []string{"ng2", "ng3"},
			otherNodeGroups:   []string{"pg1", "pg2"},
			balancingEnabled:  false,
			schedulablePodGroups: map[string][]estimator.PodEquivalenceGroup{
				"ng1": {podGroup1},
				"ng2": {podGroup1},
				"ng3": {podGroup1},
				"pg1": {podGroup1},
				"pg2": {podGroup1},
			},
			wantSimilarNodeGroups: []string{},
		},
		{
			name:              "some similar node groups and same schedulable pods",
			nodeGroup:         "ng1",
			similarNodeGroups: []string{"ng2", "ng3"},
			otherNodeGroups:   []string{"pg1", "pg2"},
			balancingEnabled:  true,
			schedulablePodGroups: map[string][]estimator.PodEquivalenceGroup{
				"ng1": {podGroup1},
				"ng2": {podGroup1},
				"ng3": {podGroup1},
				"pg1": {podGroup1},
				"pg2": {podGroup1},
			},
			wantSimilarNodeGroups: []string{"ng2", "ng3"},
		},
		{
			name:              "similar node groups can schedule more pods",
			nodeGroup:         "ng1",
			similarNodeGroups: []string{"ng2", "ng3"},
			otherNodeGroups:   []string{"pg1", "pg2"},
			balancingEnabled:  true,
			schedulablePodGroups: map[string][]estimator.PodEquivalenceGroup{
				"ng1": {podGroup1},
				"ng2": {podGroup1, podGroup2},
				"ng3": {podGroup1, podGroup2, podGroup3},
				"pg1": {podGroup1, podGroup2},
				"pg2": {podGroup1, podGroup2, podGroup3},
			},
			wantSimilarNodeGroups: []string{"ng2", "ng3"},
		},
		{
			name:              "similar node groups can schedule different/no pods",
			nodeGroup:         "ng1",
			similarNodeGroups: []string{"ng2", "ng3"},
			otherNodeGroups:   []string{"pg1", "pg2"},
			balancingEnabled:  true,
			schedulablePodGroups: map[string][]estimator.PodEquivalenceGroup{
				"ng1": {podGroup1, podGroup2},
				"ng2": {podGroup1},
				"pg1": {podGroup1},
			},
			wantSimilarNodeGroups: []string{},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(string, int) error { return nil }).Build()
			nodeGroupSetProcessor := &constNodeGroupSetProcessor{}
			now := time.Now()

			allNodeGroups := []string{tc.nodeGroup}
			allNodeGroups = append(allNodeGroups, tc.similarNodeGroups...)
			allNodeGroups = append(allNodeGroups, tc.otherNodeGroups...)

			var nodes []*apiv1.Node
			for _, ng := range allNodeGroups {
				nodeName := fmt.Sprintf("%s-node", ng)
				node := BuildTestNode(nodeName, 100, 1000)
				SetNodeReadyState(node, true, now.Add(-2*time.Minute))
				nodes = append(nodes, node)

				provider.AddNodeGroup(ng, 0, 10, 1)
				provider.AddNode(ng, node)
			}

			for _, ng := range tc.similarNodeGroups {
				nodeGroupSetProcessor.similarNodeGroups = append(nodeGroupSetProcessor.similarNodeGroups, provider.GetNodeGroup(ng))
			}

			options := defaultOptions()
			options.BalanceSimilarNodeGroups = tc.balancingEnabled

			listers := kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(nil), nil, nil, nil, nil, nil, nil)
			templateNodeInfoRegistry := nodeinfosprovider.NewTemplateNodeInfoRegistry(nodeinfosprovider.NewDefaultTemplateNodeInfoProvider(nil, false))
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, nil, nil, nil)
			assert.NoError(t, err)
			_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(nodegroupchange.NewNodeGroupChangeObserversList()))
			assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

			suOrchestrator := &ScaleUpOrchestrator{}
			suOrchestrator.Initialize(&autoscalingCtx, &processors.AutoscalingProcessors{NodeGroupSetProcessor: nodeGroupSetProcessor}, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, nil)
			similarNodeGroups := suOrchestrator.ComputeSimilarNodeGroups(context.Background(), provider.GetNodeGroup(tc.nodeGroup), nodeInfos, tc.schedulablePodGroups, now)

			var gotSimilarNodeGroups []string
			for _, ng := range similarNodeGroups {
				gotSimilarNodeGroups = append(gotSimilarNodeGroups, ng.Id())
			}
			assert.ElementsMatch(t, gotSimilarNodeGroups, tc.wantSimilarNodeGroups)
		})
	}
}

func TestScaleUpBalanceGroups(t *testing.T) {
	// this will set the similar node groups to empty, it should be recomputed during scaleup
	emptySimilarNodeGroups := []string{}
	noSimilarNodeGroupsExpander := NewMockReportingStrategy(t, &GroupSizeChange{GroupName: "ng2", SizeChange: 2}, &emptySimilarNodeGroups)

	testCases := []struct {
		name             string
		expanderStrategy *MockReportingStrategy
	}{
		{
			name: "balance groups",
		},
		{
			name:             "balance groups recomputes similar nodegroups",
			expanderStrategy: noSimilarNodeGroupsExpander,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(string, int) error {
				return nil
			}).Build()

			type ngInfo struct {
				min, max, size int
			}
			testCfg := map[string]ngInfo{
				"ng1": {min: 1, max: 1, size: 1},
				"ng2": {min: 1, max: 2, size: 1},
				"ng3": {min: 1, max: 5, size: 1},
				"ng4": {min: 1, max: 5, size: 3},
			}
			podList := make([]*apiv1.Pod, 0, len(testCfg))
			nodes := make([]*apiv1.Node, 0)

			now := time.Now()

			for gid, gconf := range testCfg {
				provider.AddNodeGroup(gid, gconf.min, gconf.max, gconf.size)
				for i := 0; i < gconf.size; i++ {
					nodeName := fmt.Sprintf("%v-node-%v", gid, i)
					node := BuildTestNode(nodeName, 100, 1000)
					SetNodeReadyState(node, true, now.Add(-2*time.Minute))
					nodes = append(nodes, node)

					pod := BuildTestPod(fmt.Sprintf("%v-pod-%v", gid, i), 80, 0)
					pod.Spec.NodeName = nodeName
					podList = append(podList, pod)

					provider.AddNode(gid, node)
				}
			}

			options := defaultOptions()
			options.BalanceSimilarNodeGroups = true

			podLister := kube_util.NewTestPodLister(podList)
			listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, podList, nil, nil)
			assert.NoError(t, err)
			_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
			assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

			pods := make([]*apiv1.Pod, 0)
			for i := 0; i < 2; i++ {
				pods = append(pods, BuildTestPod(fmt.Sprintf("test-pod-%v", i), 80, 0))
			}

			if tc.expanderStrategy != nil {
				autoscalingCtx.ExpanderStrategy = tc.expanderStrategy
			}
			quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            quotasProvider,
				CustomResourcesProcessor: processors.CustomResourcesProcessor,
			})
			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
			scaleUpStatus, typedErr := suOrchestrator.ScaleUp(context.Background(), pods, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)

			assert.NoError(t, typedErr)
			assert.True(t, scaleUpStatus.WasSuccessful())
			groupMap := make(map[string]cloudprovider.NodeGroup, 3)
			for _, group := range provider.NodeGroups(context.Background()) {
				groupMap[group.Id()] = group
			}

			ng2size, err := groupMap["ng2"].TargetSize(context.Background())
			assert.NoError(t, err)
			ng3size, err := groupMap["ng3"].TargetSize(context.Background())
			assert.NoError(t, err)
			assert.Equal(t, 2, ng2size)
			assert.Equal(t, 2, ng3size)
		})
	}
}

func TestScaleUpBalanceGroupsRespectsQuota(t *testing.T) {
	tests := []struct {
		name            string
		initialSizes    map[string]int
		maxSize         int
		quotas          []resourcequotas.Quota
		newNodesNeeded  int    // one pending pod per new node; also the estimate the mock expander expects
		bestGroup       string // the group the mock expander picks; empty means ng1
		allOrNothing    bool   // passed through to ScaleUp
		firstGroupOnly  bool   // a custom NodeGroupSetProcessor puts every node in the best group
		wantSizes       map[string]int
		wantNotScaledUp bool // sizes stay at initialSizes
		wantNewNodesArg int  // newNodes passed to BalanceScaleUpBetweenGroups; set only with firstGroupOnly
	}{
		{
			name:           "per-group quota caps one group",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        5,
			newNodesNeeded: 7,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "quota-ng2",
					AppliesToFn: matchNodeGroups([]string{"ng2"}),
					LimitsVal:   map[string]int64{"cpu": 2},
				},
			},
			// ng2 has 1 node (1 core) and its quota allows 2, so it has room for 1. Balancing
			// gives ng2 that 1, and ng1 and ng3 share the other 6.
			wantSizes: map[string]int{"ng1": 4, "ng2": 2, "ng3": 4},
		},
		{
			name:           "shared quota including bestOption caps total before balancing",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 2, "ng3": 2},
			maxSize:        10,
			newNodesNeeded: 6,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared-quota",
					AppliesToFn: matchNodeGroups([]string{"ng1", "ng2", "ng3"}),
					LimitsVal:   map[string]int64{"nodes": 6},
				},
			},
			// 5 existing nodes, shared quota of 6 → room for 1. applyLimits caps total to 1.
			// ng1 (size 1) is smallest, so balance assigns it the 1 node.
			wantSizes: map[string]int{"ng1": 2, "ng2": 2, "ng3": 2},
		},
		{
			name:           "shared quota on similar groups only",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 2},
			maxSize:        10,
			newNodesNeeded: 6,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared-quota-ng2-ng3",
					AppliesToFn: matchNodeGroups([]string{"ng2", "ng3"}),
					LimitsVal:   map[string]int64{"nodes": 4},
				},
			},
			// ng2 and ng3 share room for 1 (3 nodes, limit 4). ng2, the smaller, takes it and
			// unconstrained ng1 takes the other 5.
			wantSizes: map[string]int{"ng1": 6, "ng2": 2, "ng3": 2},
		},
		{
			name:           "pre-filter excludes group already at quota limit",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        5,
			newNodesNeeded: 6,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "quota-ng2",
					AppliesToFn: matchNodeGroups([]string{"ng2"}),
					LimitsVal:   map[string]int64{"cpu": 1},
				},
			},
			// ng2 has 1 node (1 core), quota allows 1 core → no room.
			// Pre-filter excludes ng2 from balancing entirely. Only ng1 and ng3 participate.
			wantSizes: map[string]int{"ng1": 4, "ng2": 1, "ng3": 4},
		},
		{
			name:           "per-zone quota is used in full when the expander picks a zone with little room",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        10,
			newNodesNeeded: 9,
			bestGroup:      "ng2",
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "zone-ng1",
					AppliesToFn: matchNodeGroups([]string{"ng1"}),
					LimitsVal:   map[string]int64{"nodes": 6},
				},
				&resourcequotas.FakeQuota{
					Name:        "zone-ng2",
					AppliesToFn: matchNodeGroups([]string{"ng2"}),
					LimitsVal:   map[string]int64{"nodes": 2},
				},
				&resourcequotas.FakeQuota{
					Name:        "zone-ng3",
					AppliesToFn: matchNodeGroups([]string{"ng3"}),
					LimitsVal:   map[string]int64{"nodes": 2},
				},
			},
			// The zones have room for 5, 1 and 1. The expander picks ng2, and the set still gets
			// all 7 nodes the quotas allow.
			wantSizes: map[string]int{"ng1": 6, "ng2": 2, "ng3": 2},
		},
		{
			name:           "shared quota short of demand splits evenly",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        20,
			newNodesNeeded: 25,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared",
					AppliesToFn: resourcequotas.MatchEveryNode,
					LimitsVal:   map[string]int64{"nodes": 9},
				},
			},
			// Three groups share room for 6 and 25 are wanted, so the scale-up is capped at 6
			// and split evenly.
			wantSizes: map[string]int{"ng1": 3, "ng2": 3, "ng3": 3},
		},
		{
			name:           "all-or-nothing goes ahead when per-zone quotas together fit every pod",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        20,
			newNodesNeeded: 6,
			allOrNothing:   true,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "zone-ng1",
					AppliesToFn: matchNodeGroups([]string{"ng1"}),
					LimitsVal:   map[string]int64{"nodes": 3},
				},
				&resourcequotas.FakeQuota{
					Name:        "zone-ng2",
					AppliesToFn: matchNodeGroups([]string{"ng2"}),
					LimitsVal:   map[string]int64{"nodes": 3},
				},
				&resourcequotas.FakeQuota{
					Name:        "zone-ng3",
					AppliesToFn: matchNodeGroups([]string{"ng3"}),
					LimitsVal:   map[string]int64{"nodes": 3},
				},
			},
			// Each zone has room for 2. No zone fits the 6 pods alone, but the set does, so
			// all-or-nothing goes through.
			wantSizes: map[string]int{"ng1": 3, "ng2": 3, "ng3": 3},
		},
		{
			name:           "all-or-nothing aborts when the shared quota cannot fit every pod",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        20,
			newNodesNeeded: 9,
			allOrNothing:   true,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared",
					AppliesToFn: resourcequotas.MatchEveryNode,
					LimitsVal:   map[string]int64{"nodes": 9},
				},
			},
			// Room for 6 but 9 pods: all-or-nothing cannot place them all, so it scales nothing.
			wantSizes:       map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			wantNotScaledUp: true,
		},
		{
			name:           "global and per-zone quotas both apply without double counting",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 10},
			maxSize:        20,
			newNodesNeeded: 6,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "global",
					AppliesToFn: resourcequotas.MatchEveryNode,
					LimitsVal:   map[string]int64{"nodes": 16},
				},
				&resourcequotas.FakeQuota{
					Name:        "zone-ng1",
					AppliesToFn: matchNodeGroups([]string{"ng1"}),
					LimitsVal:   map[string]int64{"nodes": 2},
				},
			},
			// The global quota leaves room for 5 and ng1's own quota for 1. ng1 takes its 1,
			// and the global room carries the other 4 to ng2; neither quota is exceeded.
			wantSizes: map[string]int{"ng1": 2, "ng2": 14},
		},
		{
			name:           "smallest groups fill first within a shared quota",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 2, "ng3": 3, "ng4": 4},
			maxSize:        20,
			newNodesNeeded: 11,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared-ng3-ng4",
					AppliesToFn: matchNodeGroups([]string{"ng3", "ng4"}),
					LimitsVal:   map[string]int64{"nodes": 9},
				},
			},
			// ng3 and ng4 share room for 2. Smallest first, ng3 reaches 5 before that room runs
			// out and ng4 stays at 4; ng1 and ng2 take the rest.
			wantSizes: map[string]int{"ng1": 6, "ng2": 6, "ng3": 5, "ng4": 4},
		},
		{
			name:           "shared quota over a subset stays balanced across those groups",
			initialSizes:   map[string]int{"ng1": 1, "ng2": 1, "ng3": 1},
			maxSize:        20,
			newNodesNeeded: 6,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "shared-ng2-ng3",
					AppliesToFn: matchNodeGroups([]string{"ng2", "ng3"}),
					LimitsVal:   map[string]int64{"nodes": 4},
				},
			},
			// ng2 and ng3 share room for 2. They should take one each (2 and 2), not one group
			// taking both while the other is capped to zero.
			wantSizes: map[string]int{"ng1": 5, "ng2": 2, "ng3": 2},
		},
		{
			name:           "custom processor keeps the zones it chose",
			initialSizes:   map[string]int{"ng1": 5, "ng2": 1, "ng3": 1},
			maxSize:        20,
			newNodesNeeded: 10,
			firstGroupOnly: true,
			quotas: []resourcequotas.Quota{
				&resourcequotas.FakeQuota{
					Name:        "zone-of-ng1",
					AppliesToFn: matchNodeGroups([]string{"ng1"}),
					LimitsVal:   map[string]int64{"nodes": 13},
				},
			},
			// The processor places only in ng1, whose zone has room for 8. BalanceScaleUpBetweenGroups
			// must get newNodes=8, not 10, because a custom processor can act on the number it gets.
			// capScaleUpsByQuota would trim 10 back to 8, so wantSizes alone cannot catch this.
			wantSizes:       map[string]int{"ng1": 13, "ng2": 1, "ng3": 1},
			wantNewNodesArg: 8,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(string, int) error {
				return nil
			}).Build()

			gids := slices.Sorted(maps.Keys(tt.initialSizes))
			podList := make([]*apiv1.Pod, 0)
			nodes := make([]*apiv1.Node, 0)

			now := time.Now()

			for _, gid := range gids {
				size := tt.initialSizes[gid]
				provider.AddNodeGroup(gid, 1, tt.maxSize, size)
				for i := range size {
					nodeName := fmt.Sprintf("%v-node-%v", gid, i)
					node := BuildTestNode(nodeName, 100, 1000)
					node.Labels[nodeGroupLabel] = gid
					SetNodeReadyState(node, true, now.Add(-2*time.Minute))
					nodes = append(nodes, node)

					pod := BuildTestPod(fmt.Sprintf("%v-pod-%v", gid, i), 80, 0)
					pod.Spec.NodeName = nodeName
					podList = append(podList, pod)

					provider.AddNode(gid, node)
				}
			}

			options := defaultOptions()
			options.BalanceSimilarNodeGroups = true

			podLister := kube_util.NewTestPodLister(podList)
			listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			// Override NodeGroupSetProcessor to ignore nodeGroupLabel so ng1/ng2/ng3 are recognized as similar.
			processors.NodeGroupSetProcessor = nodegroupset.NewDefaultNodeGroupSetProcessor([]string{nodeGroupLabel}, config.NodeGroupDifferenceRatios{})
			firstGroupOnly := &firstGroupOnlyNodeGroupSetProcessor{NodeGroupSetProcessor: processors.NodeGroupSetProcessor}
			if tt.firstGroupOnly {
				processors.NodeGroupSetProcessor = firstGroupOnly
			}
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, podList, nil, nil)
			assert.NoError(t, err)
			_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
			assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

			pods := make([]*apiv1.Pod, 0)
			for i := range tt.newNodesNeeded {
				pods = append(pods, BuildTestPod(fmt.Sprintf("test-pod-%v", i), 80, 0))
			}

			autoscalingCtx.ExpanderStrategy = NewMockReportingStrategy(t, &GroupSizeChange{GroupName: cmp.Or(tt.bestGroup, "ng1"), SizeChange: tt.newNodesNeeded}, nil)

			cloudQuotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
			fakeQuotasProvider := resourcequotas.NewFakeProvider(tt.quotas)
			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            resourcequotas.NewCombinedQuotasProvider([]resourcequotas.Provider{cloudQuotasProvider, fakeQuotasProvider}),
				CustomResourcesProcessor: processors.CustomResourcesProcessor,
			})
			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
			scaleUpStatus, typedErr := suOrchestrator.ScaleUp(t.Context(), pods, nodes, []*appsv1.DaemonSet{}, nodeInfos, tt.allOrNothing)

			assert.NoError(t, typedErr)
			if tt.wantNotScaledUp {
				assert.False(t, scaleUpStatus.WasSuccessful())
			} else {
				assert.True(t, scaleUpStatus.WasSuccessful())
			}

			for _, group := range provider.NodeGroups(context.Background()) {
				size, err := group.TargetSize(context.Background())
				assert.NoError(t, err)
				assert.Equal(t, tt.wantSizes[group.Id()], size, "unexpected size for %s", group.Id())
			}
			assert.Equal(t, tt.wantNewNodesArg, firstGroupOnly.newNodes, "newNodes passed to BalanceScaleUpBetweenGroups")
		})
	}
}

// firstGroupOnlyNodeGroupSetProcessor finds similar node groups like the processor it wraps, but
// puts every node in the first group, as a processor that leaves some zones out on purpose would.
// It embeds the interface, so it is not a QuotaAwareNodeGroupSetProcessor.
type firstGroupOnlyNodeGroupSetProcessor struct {
	nodegroupset.NodeGroupSetProcessor
	newNodes int // sum of the newNodes arguments it got
}

func (p *firstGroupOnlyNodeGroupSetProcessor) BalanceScaleUpBetweenGroups(ctx context.Context, _ *ca_context.AutoscalingContext, groups []cloudprovider.NodeGroup, newNodes int) ([]nodegroupset.ScaleUpInfo, errors.AutoscalerError) {
	p.newNodes += newNodes
	ng := groups[0]
	size, err := ng.TargetSize(ctx)
	if err != nil {
		return nil, errors.ToAutoscalerError(errors.CloudProviderError, err)
	}
	return []nodegroupset.ScaleUpInfo{{Group: ng, CurrentSize: size, NewSize: size + newNodes, MaxSize: ng.MaxSize(ctx)}}, nil
}

func TestScaleUpAutoprovisionedNodeGroup(t *testing.T) {
	createdGroups := make(chan string, 10)
	expandedGroups := make(chan string, 10)

	p1 := BuildTestPod("p1", 80, 0)
	p2 := BuildTestPod("p2", 99999, 0) // unschedulable pod

	fakeClient := &fake.Clientset{}

	t1 := BuildTestNode("t1", 4000, 1000000)
	SetNodeReadyState(t1, true, time.Time{})
	ti1 := framework.NewTestNodeInfo(t1)

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		expandedGroups <- fmt.Sprintf("%s-%d", nodeGroup, increase)
		return nil
	}).WithOnNodeGroupCreate(func(nodeGroup string) error {
		createdGroups <- nodeGroup
		return nil
	}).WithMachineTypes([]string{"T1"}).WithMachineTemplates(map[string]*framework.NodeInfo{"T1": ti1}).Build()

	options := defaultOptions()
	podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)

	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))

	processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
	processors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 0}

	nodes := []*apiv1.Node{}
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), []*apiv1.Pod{p1, p2}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
	assert.NoError(t, err)
	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "autoprovisioned-T1", utils.GetStringFromChan(createdGroups))
	assert.Equal(t, "autoprovisioned-T1-1", utils.GetStringFromChan(expandedGroups))

	// Verify stale node group ID cleanup
	foundP2 := false
	for _, remainUnschedulable := range scaleUpStatus.PodsRemainUnschedulable {
		if remainUnschedulable.Pod.Name == "p2" {
			foundP2 = true
			assert.NotContains(t, remainUnschedulable.RejectedNodeGroups, "T1")
			assert.Contains(t, remainUnschedulable.RejectedNodeGroups, "autoprovisioned-T1")
		}
	}
	assert.True(t, foundP2, "p2 was not found in PodsRemainUnschedulable")
}

// notQuotaAwareNodeGroupSetProcessor hides the QuotaAwareNodeGroupSetProcessor method of the processor it embeds.
type notQuotaAwareNodeGroupSetProcessor struct {
	nodegroupset.NodeGroupSetProcessor
}

// createRenamingNodeGroupManager creates the node group under a new id, as a cloud provider that
// mints its own does, so balancing checks quota for an id the quota cache has not seen.
type createRenamingNodeGroupManager struct {
	*MockAutoprovisioningNodeGroupManager
	createdID string
}

func (m *createRenamingNodeGroupManager) CreateNodeGroup(autoscalingCtx *ca_context.AutoscalingContext, nodeGroup cloudprovider.NodeGroup) (nodegroups.CreateNodeGroupResult, errors.AutoscalerError) {
	tcp := autoscalingCtx.CloudProvider.(*testprovider.TestCloudProvider)
	tng := nodeGroup.(*testprovider.TestNodeGroup)
	created, err := tcp.BuildNodeGroup(m.createdID, 0, 1000, 0, false, true, tng.MachineType(), nil).Create(m.T.Context())
	if err != nil {
		return nodegroups.CreateNodeGroupResult{}, errors.ToAutoscalerError(errors.InternalError, err)
	}
	return nodegroups.CreateNodeGroupResult{MainCreatedNodeGroup: created}, nil
}

// TestScaleUpFailsClosedWhenCreatedGroupQuotaCannotBeEvaluated checks that ScaleUp fails when the
// quota of a node group it created cannot be evaluated, instead of treating the group as unlimited
// and going past the quota. A quota-aware processor finds this while balancing, for other processors
// capScaleUpsByQuota does. The created group gets a new id, or the checks before creation would skip it.
func TestScaleUpFailsClosedWhenCreatedGroupQuotaCannotBeEvaluated(t *testing.T) {
	for name, quotaAware := range map[string]bool{"quota-aware processor": true, "other processor": false} {
		t.Run(name, func(t *testing.T) {
			createdGroups := make(chan string, 10)
			expandedGroups := make(chan string, 10)

			p1 := BuildTestPod("p1", 80, 0)
			fakeClient := &fake.Clientset{}
			t1 := BuildTestNode("t1", 4000, 1000000)
			SetNodeReadyState(t1, true, time.Time{})
			ti1 := framework.NewTestNodeInfo(t1)

			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
				expandedGroups <- fmt.Sprintf("%s-%d", nodeGroup, increase)
				return nil
			}).WithOnNodeGroupCreate(func(nodeGroup string) error {
				createdGroups <- nodeGroup
				return nil
			}).WithMachineTypes([]string{"T1"}).WithMachineTemplates(map[string]*framework.NodeInfo{"T1": ti1}).Build()

			options := defaultOptions()
			podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
			listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)

			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))

			if !quotaAware {
				processors.NodeGroupSetProcessor = notQuotaAwareNodeGroupSetProcessor{processors.NodeGroupSetProcessor}
			}
			processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
			processors.NodeGroupManager = &createRenamingNodeGroupManager{
				MockAutoprovisioningNodeGroupManager: &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 0},
				createdID:                            "created-T1",
			}
			// Only the created id fails, so the candidate passes applyLimits and the error comes from balancing.
			quotaErr := errors.NewAutoscalerError(errors.CloudProviderError, "node resources unavailable")
			processors.CustomResourcesProcessor = &failingCustomResourcesProcessor{failFor: "created-T1", err: quotaErr}

			nodes := []*apiv1.Node{}
			_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(t.Context(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

			quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            quotasProvider,
				CustomResourcesProcessor: processors.CustomResourcesProcessor,
			})
			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
			scaleUpStatus, aErr := suOrchestrator.ScaleUp(t.Context(), []*apiv1.Pod{p1}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)

			// The created group's quota cannot be evaluated, so the scale-up fails there instead of
			// resizing it as if no quota applied. The group is created, but nothing reaches the executor.
			assert.Error(t, aErr)
			assert.False(t, scaleUpStatus.WasSuccessful())
			assert.Equal(t, "created-T1", utils.GetStringFromChan(createdGroups))
			assert.Len(t, expandedGroups, 0)
			createdNG := provider.GetNodeGroup("created-T1")
			if assert.NotNil(t, createdNG) {
				size, err := createdNG.TargetSize(t.Context())
				assert.NoError(t, err)
				assert.Equal(t, 0, size)
			}
		})
	}
}

// TestScaleUpAllOrNothingAbortsBeforeCreatingNodeGroup checks that quota room in a similar group
// past its max size does not let an all-or-nothing scale-up create a node group it cannot fill.
func TestScaleUpAllOrNothingAbortsBeforeCreatingNodeGroup(t *testing.T) {
	createdGroups := make(chan string, 10)
	expandedGroups := make(chan string, 10)

	t1 := BuildTestNode("t1", 1000, 1000000)
	SetNodeReadyState(t1, true, time.Time{})
	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		expandedGroups <- fmt.Sprintf("%s-%d", nodeGroup, increase)
		return nil
	}).WithOnNodeGroupCreate(func(nodeGroup string) error {
		createdGroups <- nodeGroup
		return nil
	}).WithMachineTypes([]string{"T1"}).WithMachineTemplates(map[string]*framework.NodeInfo{"T1": framework.NewTestNodeInfo(t1)}).Build()

	now := time.Now()
	provider.AddNodeGroup("ng1", 1, 10, 9)
	var nodes []*apiv1.Node
	for i := range 9 {
		node := BuildTestNode(fmt.Sprintf("ng1-node-%d", i), 1000, 1000000)
		node.Labels[nodeGroupLabel] = "ng1"
		SetNodeReadyState(node, true, now.Add(-2*time.Minute))
		provider.AddNode("ng1", node)
		nodes = append(nodes, node)
	}

	options := defaultOptions()
	options.BalanceSimilarNodeGroups = true
	listers := kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(nil), nil, nil, nil, nil, nil, nil)
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	processors.NodeGroupSetProcessor = nodegroupset.NewDefaultNodeGroupSetProcessor([]string{nodeGroupLabel}, config.NodeGroupDifferenceRatios{})
	processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
	processors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 0}
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(t.Context(), nodes, nil, nil, nil))
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(t.Context(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now)
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(t.Context(), nodes, now))
	// The mock expander makes ng1 the similar group of the group to create.
	similarNodeGroups := []string{"ng1"}
	autoscalingCtx.ExpanderStrategy = NewMockReportingStrategy(t, &GroupSizeChange{GroupName: "autoprovisioned-T1", SizeChange: 4}, &similarNodeGroups)

	// The group to create has quota room for 2. Its similar group ng1 has no quota, but room for
	// only 1 more node before its max size, so the 4 nodes needed do not fit.
	quotas := []resourcequotas.Quota{
		&resourcequotas.FakeQuota{
			Name:        "new-groups",
			AppliesToFn: func(n *apiv1.Node) bool { return n.Labels[nodeGroupLabel] != "ng1" },
			LimitsVal:   map[string]int64{resourcequotas.ResourceNodes: 2},
		},
	}
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewCombinedQuotasProvider([]resourcequotas.Provider{resourcequotas.NewCloudQuotasProvider(provider), resourcequotas.NewFakeProvider(quotas)}),
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	pods := make([]*apiv1.Pod, 0)
	for i := range 4 {
		pods = append(pods, BuildTestPod(fmt.Sprintf("p%d", i), 600, 0))
	}
	scaleUpStatus, aErr := suOrchestrator.ScaleUp(t.Context(), pods, nodes, []*appsv1.DaemonSet{}, nodeInfos, true)

	assert.NoError(t, aErr)
	assert.False(t, scaleUpStatus.WasSuccessful())
	assert.Len(t, createdGroups, 0, "created node groups")
	assert.Len(t, expandedGroups, 0, "expanded node groups")
}

func TestScaleUpBalanceAutoprovisionedNodeGroups(t *testing.T) {
	createdGroups := make(chan string, 10)
	expandedGroups := make(chan string, 10)

	p1 := BuildTestPod("p1", 80, 0)
	p2 := BuildTestPod("p2", 80, 0)
	p3 := BuildTestPod("p3", 80, 0)
	p4 := BuildTestPod("p4", 99999, 0) // unschedulable pod

	fakeClient := &fake.Clientset{}

	t1 := BuildTestNode("t1", 100, 1000000)
	SetNodeReadyState(t1, true, time.Time{})
	ti1 := framework.NewTestNodeInfo(t1)

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		expandedGroups <- fmt.Sprintf("%s-%d", nodeGroup, increase)
		return nil
	}).WithOnNodeGroupCreate(func(nodeGroup string) error {
		createdGroups <- nodeGroup
		return nil
	}).WithMachineTypes([]string{"T1"}).WithMachineTemplates(map[string]*framework.NodeInfo{"T1": ti1}).Build()

	options := defaultOptions()
	options.BalanceSimilarNodeGroups = true

	podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)

	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))

	processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
	processors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 2}

	nodes := []*apiv1.Node{}
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), []*apiv1.Pod{p1, p2, p3, p4}, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
	assert.NoError(t, err)
	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "autoprovisioned-T1", utils.GetStringFromChan(createdGroups))
	expandedGroupMap := map[string]bool{}
	for i := 0; i < 3; i++ {
		expandedGroupMap[utils.GetStringFromChan(expandedGroups)] = true
	}
	assert.True(t, expandedGroupMap["autoprovisioned-T1-1"])
	assert.True(t, expandedGroupMap["autoprovisioned-T1-1-1"])
	assert.True(t, expandedGroupMap["autoprovisioned-T1-2-1"])

	// Verify stale node group ID cleanup
	foundP4 := false
	for _, remainUnschedulable := range scaleUpStatus.PodsRemainUnschedulable {
		if remainUnschedulable.Pod.Name == "p4" {
			foundP4 = true
			assert.NotContains(t, remainUnschedulable.RejectedNodeGroups, "T1")
			assert.Contains(t, remainUnschedulable.RejectedNodeGroups, "autoprovisioned-T1")
		}
	}
	assert.True(t, foundP4, "p4 was not found in PodsRemainUnschedulable")
}

func TestScaleUpToMeetNodeGroupMinSize(t *testing.T) {
	podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
		assert.Equal(t, "ng1", nodeGroup)
		assert.Equal(t, 1, increase)
		return nil
	}).Build()
	resourceLimiter := cloudprovider.NewResourceLimiter(
		map[string]int64{cloudprovider.ResourceNameCores: 0, cloudprovider.ResourceNameMemory: 0},
		map[string]int64{cloudprovider.ResourceNameCores: 48, cloudprovider.ResourceNameMemory: 1000},
	)
	provider.SetResourceLimiter(resourceLimiter)

	// Test cases:
	// ng1: current size 1, min size 3, cores limit 48, memory limit 1000 => scale up with 1 new node.
	// ng2: current size 1, min size 1, cores limit 48, memory limit 1000 => no scale up.
	n1 := BuildTestNode("n1", 16000, 32)
	SetNodeReadyState(n1, true, time.Now())
	n2 := BuildTestNode("n2", 16000, 32)
	SetNodeReadyState(n2, true, time.Now())
	provider.AddNodeGroup("ng1", 3, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng2", n2)

	options := defaultOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)

	nodes := []*apiv1.Node{n1, n2}
	err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, nil, nil, nil)
	assert.NoError(t, err)
	_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

	quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            quotasProvider,
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	suOrchestrator := New()
	suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
	scaleUpStatus, err := suOrchestrator.ScaleUpToNodeGroupMinSize(context.Background(), nodes, nodeInfos, nil)
	assert.NoError(t, err)
	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, 1, len(scaleUpStatus.ScaleUpInfos))
	assert.Equal(t, 2, scaleUpStatus.ScaleUpInfos[0].NewSize)
	assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
}

func TestScaleUpToNodeGroupMinSize_PriorScaleUpsAndLimits(t *testing.T) {
	t.Run("prior scale-up with MIG GPUs consumes GPU quota via node group", func(t *testing.T) {
		ctx := context.Background()
		podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
		listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

		const gpuType = "nvidia-tesla-v100"
		provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
			t.Errorf("unexpected scale-up for node group %s by %d", nodeGroup, increase)
			return nil
		}).Build()
		gpuLabelKey := provider.GPULabel(ctx)

		// Existing live MIG node only exposes MIG slices in Allocatable, so physical GPU count
		// must come from the node group's template rather than NodeGroupForNode on a synthetic node.
		migNode := BuildTestNode("mig-n1", 4000, 1000)
		SetNodeReadyState(migNode, true, time.Now())
		migNode.Labels = map[string]string{gpuLabelKey: gpuType}
		migNode.Status.Allocatable["nvidia.com/mig-2g.24gb"] = *resource.NewQuantity(16, resource.DecimalSI)

		migTemplate := BuildTestNode("mig-template", 4000, 1000)
		migTemplate.Labels = map[string]string{gpuLabelKey: gpuType}
		migTemplate.Status.Capacity[gpu.ResourceNvidiaGPU] = *resource.NewQuantity(4, resource.DecimalSI)

		gpuNode := BuildTestNode("gpu-n1", 4000, 1000)
		SetNodeReadyState(gpuNode, true, time.Now())
		gpuNode.Labels = map[string]string{gpuLabelKey: gpuType}
		gpuNode.Status.Capacity[gpu.ResourceNvidiaGPU] = *resource.NewQuantity(4, resource.DecimalSI)
		gpuNode.Status.Allocatable[gpu.ResourceNvidiaGPU] = *resource.NewQuantity(4, resource.DecimalSI)

		provider.AddNodeGroup("ng-mig", 1, 10, 2)
		provider.AddNode("ng-mig", migNode)
		provider.AddNodeGroup("ng-gpu", 3, 10, 1)
		provider.AddNode("ng-gpu", gpuNode)
		provider.SetMachineTemplates(map[string]*framework.NodeInfo{
			"ng-mig": framework.NewTestNodeInfo(migTemplate),
		})

		// 4 GPUs on mig-n1 + 4 GPUs on gpu-n1 + 4 GPUs from prior scale-up of ng-mig = 12 GPUs,
		// leaving 0 GPUs for ng-gpu minimum enforcement.
		resourceLimiter := cloudprovider.NewResourceLimiter(
			map[string]int64{cloudprovider.ResourceNameCores: 0, cloudprovider.ResourceNameMemory: 0, gpuType: 0},
			map[string]int64{cloudprovider.ResourceNameCores: 100, cloudprovider.ResourceNameMemory: 100000, gpuType: 12},
		)
		provider.SetResourceLimiter(resourceLimiter)

		options := defaultOptions()
		processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
		autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
		assert.NoError(t, err)

		nodes := []*apiv1.Node{migNode, gpuNode}
		assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
		assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now()))
		nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
		// Use the live MIG node as the cached template so physical GPUs can only be resolved via suInfo.Group.
		nodeInfos["ng-mig"] = framework.NewTestNodeInfo(migNode)
		clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
		assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, time.Now()))

		trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
			QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
			CustomResourcesProcessor: processors.CustomResourcesProcessor,
		})
		suOrchestrator := New()
		suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

		priorScaleUps := []nodegroupset.ScaleUpInfo{
			{
				Group:       provider.GetNodeGroup("ng-mig"),
				CurrentSize: 1,
				NewSize:     2,
				MaxSize:     10,
			},
		}
		scaleUpStatus, aErr := suOrchestrator.ScaleUpToNodeGroupMinSize(ctx, nodes, nodeInfos, priorScaleUps)
		assert.NoError(t, aErr)
		assert.Equal(t, status.ScaleUpNotNeeded, scaleUpStatus.Result)
	})

	t.Run("breaks after reaching MaxNodesTotal without duplicate warning events", func(t *testing.T) {
		ctx := context.Background()
		podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
		listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
		provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
			t.Errorf("unexpected scale-up for node group %s by %d", nodeGroup, increase)
			return nil
		}).Build()

		var nodes []*apiv1.Node
		for _, id := range []string{"ng1", "ng2", "ng3"} {
			n := BuildTestNode(id+"-n0", 1000, 1000)
			SetNodeReadyState(n, true, time.Now())
			provider.AddNodeGroup(id, 3, 10, 1)
			provider.AddNode(id, n)
			nodes = append(nodes, n)
		}

		options := defaultOptions()
		options.MaxNodesTotal = 3
		processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
		fakeClient := &fake.Clientset{}
		autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
		assert.NoError(t, err)
		fakeRecorder := autoscalingCtx.Recorder.(*kube_record.FakeRecorder)
		autoscalingCtx.LogRecorder, err = clusterstate_utils.NewStatusMapRecorder(fakeClient, "kube-system", fakeRecorder, true, "cluster-autoscaler-status")
		assert.NoError(t, err)

		assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
		assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now()))
		nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
		clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
		assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, time.Now()))

		trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
			QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
			CustomResourcesProcessor: processors.CustomResourcesProcessor,
		})
		suOrchestrator := New()
		suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

		scaleUpStatus, aErr := suOrchestrator.ScaleUpToNodeGroupMinSize(ctx, nodes, nodeInfos, nil)
		assert.NoError(t, aErr)
		assert.Equal(t, status.ScaleUpNotNeeded, scaleUpStatus.Result)

		eventsCh := autoscalingCtx.Recorder.(*kube_record.FakeRecorder).Events
		maxNodesEvents := 0
		for {
			select {
			case ev := <-eventsCh:
				if strings.Contains(ev, "MaxNodesTotalReached") {
					maxNodesEvents++
				}
			default:
				goto done
			}
		}
	done:
		assert.Equal(t, 1, maxNodesEvents, "should emit MaxNodesTotalReached only once before breaking")
	})

	t.Run("fails closed when prior scale-up node info is missing", func(t *testing.T) {
		ctx := context.Background()
		podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
		listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
		provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
			t.Errorf("unexpected scale-up for node group %s by %d", nodeGroup, increase)
			return nil
		}).Build()

		n1 := BuildTestNode("n1", 1000, 1000)
		SetNodeReadyState(n1, true, time.Now())
		provider.AddNodeGroup("ng1", 3, 10, 1)
		provider.AddNode("ng1", n1)
		provider.AddNodeGroup("ng-prior", 0, 10, 1)

		options := defaultOptions()
		processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
		autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
		assert.NoError(t, err)

		nodes := []*apiv1.Node{n1}
		assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
		assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now()))
		nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
		delete(nodeInfos, "ng-prior")
		clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
		assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, time.Now()))

		trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
			QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
			CustomResourcesProcessor: processors.CustomResourcesProcessor,
		})
		suOrchestrator := New()
		suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

		priorScaleUps := []nodegroupset.ScaleUpInfo{
			{
				Group:       provider.GetNodeGroup("ng-prior"),
				CurrentSize: 0,
				NewSize:     1,
				MaxSize:     10,
			},
		}
		scaleUpStatus, aErr := suOrchestrator.ScaleUpToNodeGroupMinSize(ctx, nodes, nodeInfos, priorScaleUps)
		assert.Error(t, aErr)
		assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)
	})

	t.Run("skips prior scale-up accounting when no group is below min size", func(t *testing.T) {
		ctx := context.Background()
		podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
		listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
		provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
			t.Errorf("unexpected scale-up for node group %s by %d", nodeGroup, increase)
			return nil
		}).Build()

		n1 := BuildTestNode("n1", 1000, 1000)
		SetNodeReadyState(n1, true, time.Now())
		provider.AddNodeGroup("ng1", 1, 10, 1)
		provider.AddNode("ng1", n1)
		provider.AddNodeGroup("ng-prior", 0, 10, 1)

		options := defaultOptions()
		processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
		autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
		assert.NoError(t, err)

		nodes := []*apiv1.Node{n1}
		assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
		assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now()))
		nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
		delete(nodeInfos, "ng-prior")
		clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
		assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, time.Now()))

		trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
			QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
			CustomResourcesProcessor: processors.CustomResourcesProcessor,
		})
		suOrchestrator := New()
		suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

		priorScaleUps := []nodegroupset.ScaleUpInfo{
			{
				Group:       provider.GetNodeGroup("ng-prior"),
				CurrentSize: 0,
				NewSize:     1,
				MaxSize:     10,
			},
		}
		scaleUpStatus, aErr := suOrchestrator.ScaleUpToNodeGroupMinSize(ctx, nodes, nodeInfos, priorScaleUps)
		assert.NoError(t, aErr)
		assert.Equal(t, status.ScaleUpNotNeeded, scaleUpStatus.Result)
	})
}

func TestScaleupAsyncNodeGroupsEnabled(t *testing.T) {
	t1 := BuildTestNode("t1", 100, 0)
	SetNodeReadyState(t1, true, time.Time{})
	ti1 := framework.NewTestNodeInfo(t1)

	t2 := BuildTestNode("t2", 0, 100)
	SetNodeReadyState(t2, true, time.Time{})
	ti2 := framework.NewTestNodeInfo(t2)

	testCases := []struct {
		upcomingNodeGroupsNames []string
		podsToAdd               []*apiv1.Pod
		isUpcomingMockMap       map[string]bool
		machineTypes            []string
		machineTemplates        map[string]*framework.NodeInfo
		expectedCreatedGroups   map[string]bool
		expectedExpandedGroups  map[string]int
	}{
		{
			upcomingNodeGroupsNames: []string{"T1"},
			podsToAdd:               []*apiv1.Pod{BuildTestPod("p1", 80, 0), BuildTestPod("p2", 80, 0)},
			isUpcomingMockMap:       map[string]bool{"autoprovisioned-T1": true},
			machineTypes:            []string{"T1"},
			machineTemplates:        map[string]*framework.NodeInfo{"T1": ti1},
			expectedCreatedGroups:   map[string]bool{},
			expectedExpandedGroups:  map[string]int{"autoprovisioned-T1": 2},
		},
		{
			upcomingNodeGroupsNames: []string{},
			podsToAdd:               []*apiv1.Pod{BuildTestPod("p1", 80, 0)},
			isUpcomingMockMap:       map[string]bool{},
			machineTypes:            []string{"T1"},
			machineTemplates:        map[string]*framework.NodeInfo{"T1": ti1},
			expectedCreatedGroups:   map[string]bool{"autoprovisioned-T1": true, "autoprovisioned-T1-1": true},
			expectedExpandedGroups:  map[string]int{"autoprovisioned-T1": 1},
		},
		{
			upcomingNodeGroupsNames: []string{"T1"},
			podsToAdd:               []*apiv1.Pod{BuildTestPod("p3", 0, 100), BuildTestPod("p2", 0, 100)},
			isUpcomingMockMap:       map[string]bool{"autoprovisioned-T1": true},
			machineTypes:            []string{"T1", "T2"},
			machineTemplates:        map[string]*framework.NodeInfo{"T1": ti1, "T2": ti2},
			expectedCreatedGroups:   map[string]bool{"autoprovisioned-T2": true, "autoprovisioned-T2-1": true},
			expectedExpandedGroups:  map[string]int{"autoprovisioned-T2": 2},
		},
	}

	for _, tc := range testCases {
		createdGroups := make(map[string]bool)
		expandedGroups := make(map[string]int)
		fakeClient := &fake.Clientset{}

		provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, increase int) error {
			expandedGroups[nodeGroup] += increase
			return nil
		}).WithOnNodeGroupCreate(func(nodeGroup string) error {
			createdGroups[nodeGroup] = true
			return nil
		}).WithMachineTypes(tc.machineTypes).WithMachineTemplates(tc.machineTemplates).Build()

		for _, upcomingNodeName := range tc.upcomingNodeGroupsNames {
			provider.AddNodeGroup(upcomingNodeName, 0, 10, 0)
		}

		options := defaultOptions()
		options.AsyncNodeGroupsEnabled = true

		podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
		listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
		processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
		autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
		assert.NoError(t, err)

		clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))

		processors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
		processors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 1}
		processors.AsyncNodeGroupStateChecker = &asyncnodegroups.MockAsyncNodeGroupStateChecker{IsUpcomingNodeGroup: tc.isUpcomingMockMap}

		nodes := []*apiv1.Node{}
		nodeInfos, _ := nodeinfosprovider.NewDefaultTemplateNodeInfoProvider(nil, false).Process(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())

		quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
		trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
			QuotaProvider:            quotasProvider,
			CustomResourcesProcessor: processors.CustomResourcesProcessor,
		})
		suOrchestrator := New()
		suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)
		scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), tc.podsToAdd, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
		assert.NoError(t, err)
		assert.True(t, scaleUpStatus.WasSuccessful())

		assert.Equal(t, len(tc.expectedCreatedGroups), len(createdGroups))
		assert.Equal(t, len(tc.expectedExpandedGroups), len(expandedGroups))

		for groupName := range tc.expectedCreatedGroups {
			assert.True(t, createdGroups[groupName], "Missing created node group: %v. Got %v", groupName, createdGroups)
		}
		for groupName, expectedExpandedGroupValue := range tc.expectedExpandedGroups {
			assert.Equal(t, expectedExpandedGroupValue, expandedGroups[groupName])
		}
		consideredNodeGroupNames := nodeGroupIds(scaleUpStatus.ConsideredNodeGroups)
		for name := range tc.expectedCreatedGroups {
			assert.True(t, consideredNodeGroupNames[name], "Missing considered node group: %v. Got %v", name, consideredNodeGroupNames)
		}
	}
}

func nodeGroupIds(nodeGroups []cloudprovider.NodeGroup) map[string]bool {
	result := make(map[string]bool)
	for _, ng := range nodeGroups {
		result[ng.Id()] = true
	}
	return result
}

func TestAuthErrorHandling(t *testing.T) {
	metrics.RegisterAll(false)
	options := defaultOptions()
	config := &ScaleUpTestConfig{
		Groups: []NodeGroupConfig{
			{Name: "ng1", MaxSize: 2},
		},
		Nodes: []NodeConfig{
			{Name: "ng1-n1", Cpu: 1500, Memory: 1000 * utils.MiB, Ready: true, Group: "ng1"},
		},
		ExtraPods: []PodConfig{
			{Name: "p1", Cpu: 1000},
		},
		OnScaleUp: func(group string, i int) error {
			return errors.NewAutoscalerError(errors.AutoscalerErrorType("authError"), "auth error")
		},
		Options: &options,
	}
	results := runSimpleScaleUpTest(t, config)
	assert.Equal(t, errors.AutoscalerErrorType("authError"), results.ScaleUpError.Type())
	assert.Equal(t, "failed to increase node group size: auth error", results.ScaleUpError.Error())
	assertLegacyRegistryEntry(t, "cluster_autoscaler_failed_scale_ups_total{dra_drivers=\"\",gpu_name=\"\",gpu_resource_name=\"\",reason=\"authError\"} 1")
}

func TestScaleUpSimulationForSkippedNodeGroups(t *testing.T) {
	node1 := BuildTestNode("n1", 2000, 2000)
	SetNodeReadyState(node1, true, time.Time{})
	nodeInfo1 := framework.NewTestNodeInfo(node1)

	node2 := BuildTestNode("n2", 1000, 1000)
	SetNodeReadyState(node2, true, time.Time{})
	nodeInfo2 := framework.NewTestNodeInfo(node2)

	node3 := BuildTestNode("n3", 1000, 1000)
	SetNodeReadyState(node3, true, time.Time{})
	nodeInfo3 := framework.NewTestNodeInfo(node3)

	// p1 needs 1500 cpu. It fits n1 but not n2 or n3.
	p1 := BuildTestPod("p1", 1500, 1500)
	// p2 asks for 3000 cpu, so it will fail to schedule on n1, n2, and n3.
	p2 := BuildTestPod("p2", 3000, 3000)
	// p3 asks for 500 cpu, which fits n2.
	p3 := BuildTestPod("p3", 500, 500)

	provider := testprovider.NewTestCloudProviderBuilder().
		WithMachineTypes([]string{"ng1", "ng2", "ng3"}).
		WithMachineTemplates(map[string]*framework.NodeInfo{"ng1": nodeInfo1, "ng2": nodeInfo2, "ng3": nodeInfo3}).
		WithOnScaleUp(func(string, int) error { return nil }).Build()

	// ng1 will be skipped due to MaxLimitReached (MaxSize=1, current size=1)
	provider.AddNodeGroup("ng1", 0, 1, 1)
	// ng2 will not be skipped (MaxSize=2, current size=1)
	provider.AddNodeGroup("ng2", 0, 2, 1)
	// ng3 will be skipped due to MaxLimitReached (MaxSize=1, current size=1)
	provider.AddNodeGroup("ng3", 0, 1, 1)
	provider.AddNode("ng1", node1)
	provider.AddNode("ng2", node2)
	provider.AddNode("ng3", node3)

	testCases := []struct {
		name                                         string
		pods                                         []*apiv1.Pod
		scaleUpSimulationForSkippedNodeGroupsEnabled bool
		expectedResult                               status.ScaleUpResult
		expectedNoScaleUpInfo                        map[string]status.NoScaleUpInfo
	}{
		{
			name:           "feature flag is disabled: ng2 is rejected and ng1 and ng3 are skipped for both p1 and p2",
			pods:           []*apiv1.Pod{p1, p2},
			expectedResult: status.ScaleUpNoOptionsAvailable,
			expectedNoScaleUpInfo: map[string]status.NoScaleUpInfo{
				p1.Name: {
					Pod: p1,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
					},
					SkippedNodeGroups: map[string]status.Reasons{
						"ng1": NotReadyReason,
						"ng3": NotReadyReason,
					},
				},
				p2.Name: {
					Pod: p2,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
					},
					SkippedNodeGroups: map[string]status.Reasons{
						"ng1": NotReadyReason,
						"ng3": NotReadyReason,
					},
				},
			},
		},
		{
			name: "feature flag is enabled: ng3 moves to rejected for p1 and ng1 and ng3 move to rejected for p2",
			// ng1 satisfies the predicates of p1, so it remains skipped for p1, but it does not for p2, so it is moved to rejected for p2.
			pods: []*apiv1.Pod{p1, p2},
			scaleUpSimulationForSkippedNodeGroupsEnabled: true,
			expectedResult: status.ScaleUpNoOptionsAvailable,
			expectedNoScaleUpInfo: map[string]status.NoScaleUpInfo{
				p1.Name: {
					Pod: p1,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
						"ng3": NewRejectedReasons(""),
					},
					SkippedNodeGroups: map[string]status.Reasons{
						"ng1": NotReadyReason,
					},
				},
				p2.Name: {
					Pod: p2,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
						"ng1": NewRejectedReasons(""),
						"ng3": NewRejectedReasons(""),
					},
				},
			},
		},
		{
			name: "feature flag is enabled: partial scale-up successful - p3 triggers scale up, p1 and p2 behave the same as in the previous test case",
			pods: []*apiv1.Pod{p1, p2, p3},
			scaleUpSimulationForSkippedNodeGroupsEnabled: true,
			expectedResult: status.ScaleUpSuccessful,
			expectedNoScaleUpInfo: map[string]status.NoScaleUpInfo{
				p1.Name: {
					Pod: p1,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
						"ng3": NewRejectedReasons(""),
					},
					SkippedNodeGroups: map[string]status.Reasons{
						"ng1": NotReadyReason,
					},
				},
				p2.Name: {
					Pod: p2,
					RejectedNodeGroups: map[string]status.Reasons{
						"ng2": NewRejectedReasons(""),
						"ng1": NewRejectedReasons(""),
						"ng3": NewRejectedReasons(""),
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			options := config.DefaultAutoscalingOptions()
			// enable this flag to test the simulation run for the skipped node groups
			options.ScaleUpSimulationForSkippedNodeGroupsEnabled = tc.scaleUpSimulationForSkippedNodeGroupsEnabled

			podLister := kube_util.NewTestPodLister([]*apiv1.Pod{})
			listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)
			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			fakeClient := &fake.Clientset{}

			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, fakeClient, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)

			nodes := []*apiv1.Node{node1, node2, node3}
			err = autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, nil, nil, nil)
			assert.NoError(t, err)
			_ = autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, time.Now())
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
			assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, time.Now()))

			quotasProvider := resourcequotas.NewCloudQuotasProvider(provider)
			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            quotasProvider,
				CustomResourcesProcessor: processors.CustomResourcesProcessor,
			})

			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

			scaleUpStatus, err := suOrchestrator.ScaleUp(context.Background(), tc.pods, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
			assert.NoError(t, err)
			assert.Equal(t, tc.expectedResult, scaleUpStatus.Result)

			remaining := scaleUpStatus.PodsRemainUnschedulable
			assert.Equal(t, len(tc.expectedNoScaleUpInfo), len(remaining))
			for _, actualInfo := range remaining {
				expectedInfo, expectedInfoFound := tc.expectedNoScaleUpInfo[actualInfo.Pod.Name]
				assert.True(t, expectedInfoFound, "Unexpected pod found in remaining pods: "+actualInfo.Pod.Name)
				assert.Equal(t, len(expectedInfo.SkippedNodeGroups), len(actualInfo.SkippedNodeGroups))
				assert.Equal(t, len(expectedInfo.RejectedNodeGroups), len(actualInfo.RejectedNodeGroups))
				for ng := range expectedInfo.SkippedNodeGroups {
					assert.Contains(t, actualInfo.SkippedNodeGroups, ng)
				}
				for ng := range expectedInfo.RejectedNodeGroups {
					assert.Contains(t, actualInfo.RejectedNodeGroups, ng)
				}
			}
			// This assertion ensures that the skipped node group simulation did not mutate the Schedulable status of the original equivalence groups.
			// Without cloning the "partial scale-up successful" case would fail as p1 would be marked as schedulable on ng1 and would be added to podsAwaitEvaluation.
			assert.Empty(t, scaleUpStatus.PodsAwaitEvaluation)
		})
	}
}

func assertLegacyRegistryEntry(t *testing.T, entry string) {
	req, err := http.NewRequest("GET", "/", nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	handler := http.HandlerFunc(legacyregistry.Handler().ServeHTTP)
	handler.ServeHTTP(rr, req)
	// Check that the status code is what we expect.
	if status := rr.Code; status != http.StatusOK {
		t.Errorf("handler returned wrong status code: got %v want %v",
			status, http.StatusOK)
	}
	// Check that the failed scale up reason is set correctly.
	assert.Contains(t, rr.Body.String(), entry)
}

func simplifyScaleUpStatus(scaleUpStatus *status.ScaleUpStatus) ScaleUpStatusInfo {
	remainUnschedulable := []string{}
	for _, nsi := range scaleUpStatus.PodsRemainUnschedulable {
		remainUnschedulable = append(remainUnschedulable, nsi.Pod.Name)
	}
	consideredNodeGroups := []string{}
	for _, ng := range scaleUpStatus.ConsideredNodeGroups {
		consideredNodeGroups = append(consideredNodeGroups, ng.Id())
	}
	return ScaleUpStatusInfo{
		Result:                  scaleUpStatus.Result,
		PodsTriggeredScaleUp:    ExtractPodNames(scaleUpStatus.PodsTriggeredScaleUp),
		PodsRemainUnschedulable: remainUnschedulable,
		PodsAwaitEvaluation:     ExtractPodNames(scaleUpStatus.PodsAwaitEvaluation),
		ConsideredNodeGroups:    consideredNodeGroups,
	}
}

func newEstimatorBuilder() estimator.EstimatorBuilder {
	estimatorBuilder, _ := estimator.NewEstimatorBuilder(
		estimator.BinpackingEstimatorName,
		estimator.NewThresholdBasedEstimationLimiter(nil),
		estimator.NewDecreasingPodOrderer(),
		nil,
		false,
	)

	return estimatorBuilder
}

func matchNodeGroups(nodeGroups []string) func(*apiv1.Node) bool {
	return func(n *apiv1.Node) bool {
		return slices.Contains(nodeGroups, n.Labels[nodeGroupLabel])
	}
}

func TestMarkFailedGroupsAsUnschedulable(t *testing.T) {
	reason := NewRejectedReasons("stockout")

	p1 := BuildTestPod("p1", 100, 100)
	p2 := BuildTestPod("p2", 100, 100)
	p3 := BuildTestPod("p3", 100, 100)

	eg1 := &equivalence.PodGroup{
		Pods:              []*apiv1.Pod{p1},
		SchedulableGroups: []string{"ng1"},
		Schedulable:       true,
	}
	eg2 := &equivalence.PodGroup{
		Pods:              []*apiv1.Pod{p2},
		SchedulableGroups: []string{"ng2"},
		Schedulable:       true,
	}
	eg3 := &equivalence.PodGroup{
		Pods:              []*apiv1.Pod{p3},
		SchedulableGroups: []string{"ng1", "ng2"},
		Schedulable:       true,
	}

	podEquivalenceGroups := []*equivalence.PodGroup{eg1, eg2, eg3}
	failedGroups := map[string]bool{"ng2": true}

	markFailedGroupsAsUnschedulable(podEquivalenceGroups, failedGroups, reason)

	assert.True(t, eg1.Schedulable)
	assert.False(t, eg2.Schedulable)
	assert.True(t, eg3.Schedulable)

	assert.Equal(t, reason, eg2.SchedulingErrors["ng2"])
	assert.Equal(t, reason, eg3.SchedulingErrors["ng2"])
	assert.NotContains(t, eg1.SchedulingErrors, "ng2")
}

func TestScaleUpPartialSuccessPopulatesPodsRemainUnschedulableParallel(t *testing.T) {
	options := defaultOptions()
	options.ParallelScaleUp = true
	options.BalanceSimilarNodeGroups = true

	config := &ScaleUpTestConfig{
		Groups: []NodeGroupConfig{
			{Name: "ng1", MaxSize: 2},
			{Name: "ng2", MaxSize: 2},
		},
		Nodes: []NodeConfig{
			{Name: "ng1-n1", Cpu: 1000, Memory: 1000, Ready: true, Group: "ng1"},
			{Name: "ng2-n1", Cpu: 1000, Memory: 1000, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "fill-ng1", Cpu: 1000, Node: "ng1-n1"},
			{Name: "fill-ng2", Cpu: 1000, Node: "ng2-n1"},
		},
		ExtraPods: []PodConfig{
			{Name: "p1", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng1"},
			{Name: "p2", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng2"},
		},
		OnScaleUp: func(group string, i int) error {
			if group == "ng2" {
				return fmt.Errorf("provider error for ng2")
			}
			return nil
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 1},
		Options:                 &options,
	}

	result := runSimpleScaleUpTest(t, config)

	assert.Equal(t, status.ScaleUpError, result.ScaleUpStatus.Result)
	assert.Contains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p2")
	assert.NotContains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p1")
}

func TestScaleUpPartialSuccessPopulatesPodsRemainUnschedulableSync(t *testing.T) {
	options := defaultOptions()
	options.BalanceSimilarNodeGroups = true
	// ParallelScaleUp defaults to false in DefaultAutoscalingOptions.
	// Keeping it explicit for protection, if the default ever changes.
	options.ParallelScaleUp = false

	config := &ScaleUpTestConfig{
		Groups: []NodeGroupConfig{
			{Name: "ng1", MaxSize: 2},
			{Name: "ng2", MaxSize: 2},
		},
		Nodes: []NodeConfig{
			{Name: "ng1-n1", Cpu: 1000, Memory: 1000, Ready: true, Group: "ng1"},
			{Name: "ng2-n1", Cpu: 1000, Memory: 1000, Ready: true, Group: "ng2"},
		},
		Pods: []PodConfig{
			{Name: "fill-ng1", Cpu: 1000, Node: "ng1-n1"},
			{Name: "fill-ng2", Cpu: 1000, Node: "ng2-n1"},
		},
		ExtraPods: []PodConfig{
			{Name: "p1_1", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng1"},
			{Name: "p1_2", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng1"},
			{Name: "p2_1", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng2"},
			{Name: "p2_2", Cpu: 900, Memory: 0, Gpu: 0, ToleratesGpu: false, NodeGroup: "ng2"},
		},
		OnScaleUp: func(group string, i int) error {
			if group == "ng2" {
				return fmt.Errorf("provider error for ng2")
			}
			return nil
		},
		ExpansionOptionToChoose: &GroupSizeChange{GroupName: "ng2", SizeChange: 2},
		Options:                 &options,
	}

	result := runSimpleScaleUpTest(t, config)

	assert.Equal(t, status.ScaleUpError, result.ScaleUpStatus.Result)
	assert.Contains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p2_1")
	assert.Contains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p2_2")
	assert.NotContains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p1_1")
	assert.NotContains(t, result.ScaleUpStatus.PodsRemainUnschedulable, "p1_2")
}

func TestScaleUpPartialFailureLimitsMinSizeEnforcement(t *testing.T) {
	testCases := []struct {
		desc                    string
		parallel                bool
		wantExecutedScaleUps    int
		wantMinSizeNodeIncrease int
	}{
		{
			// The first resize succeeds, the second fails and the third is never attempted.
			desc:                    "synchronous scale up",
			parallel:                false,
			wantExecutedScaleUps:    1,
			wantMinSizeNodeIncrease: 2,
		},
		{
			desc:                    "parallel scale up",
			parallel:                true,
			wantExecutedScaleUps:    2,
			wantMinSizeNodeIncrease: 1,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.desc, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now()

			// Fail the second resize call, regardless of which balanced group it targets.
			var resizeCalls atomic.Int32
			provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(nodeGroup string, _ int) error {
				if resizeCalls.Add(1) == 2 {
					return fmt.Errorf("provider error for %s", nodeGroup)
				}
				return nil
			}).Build()
			provider.SetResourceLimiter(cloudprovider.NewResourceLimiter(
				map[string]int64{cloudprovider.ResourceNameCores: 0, cloudprovider.ResourceNameMemory: 0},
				map[string]int64{cloudprovider.ResourceNameCores: 100, cloudprovider.ResourceNameMemory: 100000},
			))

			// ng1, ng2 and ng3 are full and similar. ng-min is below its minimum and too small for the pending pods.
			var nodes []*apiv1.Node
			var scheduledPods []*apiv1.Pod
			for _, id := range []string{"ng1", "ng2", "ng3"} {
				n := BuildTestNode(id+"-n1", 1000, 1000)
				SetNodeReadyState(n, true, now.Add(-2*time.Minute))
				provider.AddNodeGroup(id, 1, 10, 1)
				provider.AddNode(id, n)
				nodes = append(nodes, n)
				scheduledPods = append(scheduledPods, BuildScheduledTestPod(id+"-fill", 1000, 0, n.Name))
			}
			minNode := BuildTestNode("ng-min-n1", 500, 1000)
			SetNodeReadyState(minNode, true, now.Add(-2*time.Minute))
			provider.AddNodeGroup("ng-min", 5, 10, 1)
			provider.AddNode("ng-min", minNode)
			nodes = append(nodes, minNode)
			var pendingPods []*apiv1.Pod
			for i := range 3 {
				pendingPods = append(pendingPods, BuildTestPod(fmt.Sprintf("p%d", i), 900, 0))
			}

			options := defaultOptions()
			options.BalanceSimilarNodeGroups = true
			options.ParallelScaleUp = tc.parallel
			// Four existing nodes leave three slots, one per balanced resize.
			options.MaxNodesTotal = 7
			processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(scheduledPods), nil, nil, nil, nil, nil, nil), provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, scheduledPods, nil, nil))
			assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now))
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.DefaultNodeGroupAutoscalingOptions()), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
			assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, now))

			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
				CustomResourcesProcessor: processors.CustomResourcesProcessor,
			})
			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

			// Regular scale-up reports only the resizes that went through.
			scaleUpStatus, aErr := suOrchestrator.ScaleUp(ctx, pendingPods, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
			assert.Error(t, aErr)
			assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)
			assert.Len(t, scaleUpStatus.FailedResizeNodeGroups, 1)
			assert.Len(t, scaleUpStatus.ScaleUpInfos, tc.wantExecutedScaleUps)
			for _, info := range scaleUpStatus.ScaleUpInfos {
				assert.NotEqual(t, scaleUpStatus.FailedResizeNodeGroups[0].Id(), info.Group.Id())
			}

			// Minimum enforcement only gets the slots that the successful resizes left.
			minSizeStatus, aErr := suOrchestrator.ScaleUpToNodeGroupMinSize(ctx, nodes, nodeInfos, scaleUpStatus.ScaleUpInfos)
			assert.NoError(t, aErr)
			if assert.Len(t, minSizeStatus.ScaleUpInfos, 1) {
				info := minSizeStatus.ScaleUpInfos[0]
				assert.Equal(t, "ng-min", info.Group.Id())
				assert.Equal(t, tc.wantMinSizeNodeIncrease, info.NewSize-info.CurrentSize)
			}
		})
	}
}

func TestScaleUpMetricsEmission(t *testing.T) {
	now := time.Now()
	gpuNode := &apiv1.Node{
		Status: apiv1.NodeStatus{
			Capacity: apiv1.ResourceList{
				apiv1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
			},
		},
	}
	gpuNode.Labels = map[string]string{
		"TestGPULabel/accelerator": "nvidia-tesla-k80",
	}

	slices := []*resourceapi.ResourceSlice{
		{
			Spec: resourceapi.ResourceSliceSpec{
				Driver: "dra.net",
			},
		},
	}

	provider := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(id string, delta int) error { return nil }).Build()
	provider.AddNodeGroup("ng1", 0, 10, 0)
	provider.SetMachineTemplates(map[string]*framework.NodeInfo{
		"ng1": framework.NewNodeInfo(gpuNode, slices),
	})

	options := defaultOptions()
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	podLister := kube_util.NewTestPodLister(nil)
	listers := kube_util.NewListerRegistry(nil, nil, podLister, nil, nil, nil, nil, nil, nil)

	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)

	mockMetrics := &mockMetrics{}
	mockMetrics.On("RegisterScaleUp", 2, "nvidia.com/gpu", "nvidia-tesla-k80", "dra.net").Return()

	producer := nodegroupchange.NewNodeGroupChangeMetricsProducer(provider, mockMetrics, templateNodeInfoRegistry)
	processors.ScaleStateNotifier.Register(producer)

	executor := newScaleUpExecutor(&autoscalingCtx, processors.ScaleStateNotifier, processors.AsyncNodeGroupStateChecker)

	nodeGroup := provider.GetNodeGroup("ng1")

	err = executor.executeScaleUp(context.Background(), nodegroupset.ScaleUpInfo{
		Group:       nodeGroup,
		CurrentSize: 0,
		NewSize:     2,
		MaxSize:     10,
	}, now, false)
	assert.NoError(t, err)

	mockMetrics.AssertCalled(t, "RegisterScaleUp", 2, "nvidia.com/gpu", "nvidia-tesla-k80", "dra.net")
}

type mockMetrics struct {
	mock.Mock
}

func (m *mockMetrics) RegisterFailedScaleUp(reason metrics.FailedScaleUpReason, gpuResourceName string, gpuType string, draDriverNames string) {
	m.Called(reason, gpuResourceName, gpuType, draDriverNames)
}

func (m *mockMetrics) RegisterFailedNodeCreations(reason metrics.FailedScaleUpReason, nodesCount int) {
	m.Called(reason, nodesCount)
}

func (m *mockMetrics) RegisterScaleUp(nodesCount int, gpuResourceName string, gpuType string, draDriverNames string) {
	m.Called(nodesCount, gpuResourceName, gpuType, draDriverNames)
}

// failingCustomResourcesProcessor makes the quota tracker's node resource lookup fail for one node
// group, which is the only way CheckQuota can return an error. The tracker caches the lookup per
// node group, so only a group with no nodes yet reaches it during a scale-up.
type failingCustomResourcesProcessor struct {
	failFor string
	err     errors.AutoscalerError
}

func (p *failingCustomResourcesProcessor) FilterOutNodesWithUnreadyResources(_ context.Context, _ *ca_context.AutoscalingContext, allNodes, readyNodes []*apiv1.Node, _ *drasnapshot.Snapshot, _ *csisnapshot.Snapshot) ([]*apiv1.Node, []*apiv1.Node) {
	return allNodes, readyNodes
}

func (p *failingCustomResourcesProcessor) GetNodeResourceTargets(_ context.Context, _ *ca_context.AutoscalingContext, _ *apiv1.Node, nodeGroup cloudprovider.NodeGroup) ([]customresources.CustomResourceTarget, errors.AutoscalerError) {
	if nodeGroup != nil && nodeGroup.Id() == p.failFor {
		return nil, p.err
	}
	return nil, nil
}

func (p *failingCustomResourcesProcessor) CleanUp() {}

// quotaCapTestEnv is the smallest environment capScaleUpsByQuota needs: node groups with and
// without nodes, and a tracker built over whichever quotas the case wants.
type quotaCapTestEnv struct {
	orchestrator *ScaleUpOrchestrator
	tracker      *resourcequotas.Tracker
	nodeInfos    map[string]*framework.NodeInfo
	groups       map[string]cloudprovider.NodeGroup
}

func newQuotaCapTestEnv(t *testing.T, quotas []resourcequotas.Quota, crp customresources.CustomResourcesProcessor) *quotaCapTestEnv {
	t.Helper()
	ctx := t.Context()

	n1 := BuildTestNode("n1", 1000, 1000)
	n2 := BuildTestNode("n2", 1000, 1000)
	n1.Labels[nodeGroupLabel] = "ng1"
	n2.Labels[nodeGroupLabel] = "ng2"
	now := time.Now()
	SetNodeReadyState(n1, true, now.Add(-2*time.Minute))
	SetNodeReadyState(n2, true, now.Add(-2*time.Minute))
	nodes := []*apiv1.Node{n1, n2}

	provider := testprovider.NewTestCloudProviderBuilder().Build()
	provider.AddNodeGroup("ng1", 1, 10, 1)
	provider.AddNodeGroup("ng2", 1, 10, 1)
	provider.AddNode("ng1", n1)
	provider.AddNode("ng2", n2)
	// ng3 has no nodes, so the tracker has nothing cached for it, the way a node group created
	// during this scale-up would not.
	provider.AddNodeGroup("ng3", 0, 10, 0)

	options := defaultOptions()
	listers := kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(nil), nil, nil, nil, nil, nil, nil)
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	if crp != nil {
		processors.CustomResourcesProcessor = crp
	}
	autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
	assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now))

	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewFakeProvider(quotas),
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	tracker, err := trackerFactory.NewMaxQuotasTracker(ctx, &autoscalingCtx, nodes)
	if err != nil {
		t.Fatalf("could not build quota tracker: %v", err)
	}

	orchestrator := New()
	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(options.NodeGroupDefaults), autoscalingCtx.TemplateNodeInfoRegistry)
	orchestrator.Initialize(&autoscalingCtx, processors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()
	// A node group with no nodes has no template of its own, so it borrows one, which is what
	// processCreateNodeGroupResult does for a node group created during the scale-up.
	nodeInfos["ng3"] = nodeInfos["ng2"]

	return &quotaCapTestEnv{
		orchestrator: orchestrator,
		tracker:      tracker,
		nodeInfos:    nodeInfos,
		groups: map[string]cloudprovider.NodeGroup{
			"ng1": provider.GetNodeGroup("ng1"),
			"ng2": provider.GetNodeGroup("ng2"),
			"ng3": provider.GetNodeGroup("ng3"),
		},
	}
}

func TestCapScaleUpsByQuotaFailsClosed(t *testing.T) {
	quotaErr := errors.NewAutoscalerError(errors.CloudProviderError, "custom resources unavailable")

	testCases := []struct {
		name           string
		crp            customresources.CustomResourcesProcessor
		dropNodeInfoOf string
	}{
		{
			name: "quota cannot be evaluated",
			crp:  &failingCustomResourcesProcessor{failFor: "ng3", err: quotaErr},
		},
		{
			name:           "node group has no node info",
			dropNodeInfoOf: "ng3",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			env := newQuotaCapTestEnv(t, nil, tc.crp)
			if tc.dropNodeInfoOf != "" {
				delete(env.nodeInfos, tc.dropNodeInfoOf)
			}
			scaleUpInfos := []nodegroupset.ScaleUpInfo{
				{Group: env.groups["ng1"], CurrentSize: 1, NewSize: 3, MaxSize: 10},
				{Group: env.groups["ng3"], CurrentSize: 0, NewSize: 2, MaxSize: 10},
			}

			capped, aErr := env.orchestrator.capScaleUpsByQuota(t.Context(), scaleUpInfos, env.nodeInfos, env.tracker)

			assert.Error(t, aErr)
			assert.Nil(t, capped)
		})
	}
}

func TestCapScaleUpsByQuotaSharedQuota(t *testing.T) {
	// One quota over both groups: what the first group reserves has to be gone from the second's
	// headroom, and a group left with nothing has to drop out of the plan.
	quotas := []resourcequotas.Quota{
		&resourcequotas.FakeQuota{
			Name:        "shared",
			AppliesToFn: resourcequotas.MatchEveryNode,
			LimitsVal:   map[string]int64{string(apiv1.ResourceCPU): 5},
		},
	}
	env := newQuotaCapTestEnv(t, quotas, nil)
	scaleUpInfos := []nodegroupset.ScaleUpInfo{
		{Group: env.groups["ng1"], CurrentSize: 1, NewSize: 4, MaxSize: 10},
		{Group: env.groups["ng2"], CurrentSize: 1, NewSize: 4, MaxSize: 10},
	}

	capped, aErr := env.orchestrator.capScaleUpsByQuota(t.Context(), scaleUpInfos, env.nodeInfos, env.tracker)

	assert.NoError(t, aErr)
	sizes := map[string]int{}
	for _, sui := range capped {
		sizes[sui.Group.Id()] = sui.NewSize
	}
	assert.Equal(t, map[string]int{"ng1": 4}, sizes)
}

func TestApplyLimitsBoundsSharedQuotaAndLeavesTrackerUnchanged(t *testing.T) {
	quotas := []resourcequotas.Quota{
		&resourcequotas.FakeQuota{
			Name:        "shared",
			AppliesToFn: resourcequotas.MatchEveryNode,
			LimitsVal:   map[string]int64{resourcequotas.ResourceNodes: 8},
		},
	}
	env := newQuotaCapTestEnv(t, quotas, nil)
	similar := []cloudprovider.NodeGroup{env.groups["ng2"], env.groups["ng3"]}

	// Usage is 2 (ng1 and ng2 have a node each), so the shared room is 6. A request for 25 is
	// bounded to that 6: the shared quota counts once, not once per group.
	allowed, aErr := env.orchestrator.applyLimits(t.Context(), 25, env.tracker, env.groups["ng1"], similar, env.nodeInfos)
	assert.NoError(t, aErr)
	assert.Equal(t, 6, allowed)

	// applyLimits reserves on a clone, so the live tracker is unspent and a second call gets the same bound.
	again, aErr := env.orchestrator.applyLimits(t.Context(), 25, env.tracker, env.groups["ng1"], similar, env.nodeInfos)
	assert.NoError(t, aErr)
	assert.Equal(t, 6, again)
}

func TestApplyLimitsCountsSimilarGroupsUpToMaxSize(t *testing.T) {
	quotas := []resourcequotas.Quota{
		&resourcequotas.FakeQuota{
			Name:        "ng1-only",
			AppliesToFn: matchNodeGroups([]string{"ng1"}),
			LimitsVal:   map[string]int64{resourcequotas.ResourceNodes: 3},
		},
	}
	env := newQuotaCapTestEnv(t, quotas, nil)
	similar := []cloudprovider.NodeGroup{env.groups["ng2"], env.groups["ng3"]}

	// ng1's quota leaves room for 2. ng2 and ng3 have no quota, but can only grow by 9 and
	// 10 to their max size, so 21 of the 25 wanted are allowed.
	allowed, aErr := env.orchestrator.applyLimits(t.Context(), 25, env.tracker, env.groups["ng1"], similar, env.nodeInfos)
	assert.NoError(t, aErr)
	assert.Equal(t, 21, allowed)
}

func TestApplyLimitsSkipsSimilarGroupWithUnevaluableQuota(t *testing.T) {
	quotas := []resourcequotas.Quota{
		&resourcequotas.FakeQuota{
			Name:        "ng1-only",
			AppliesToFn: matchNodeGroups([]string{"ng1"}),
			LimitsVal:   map[string]int64{resourcequotas.ResourceNodes: 3},
		},
	}
	quotaErr := errors.NewAutoscalerError(errors.CloudProviderError, "custom resources unavailable")
	env := newQuotaCapTestEnv(t, quotas, &failingCustomResourcesProcessor{failFor: "ng3", err: quotaErr})
	similar := []cloudprovider.NodeGroup{env.groups["ng3"], env.groups["ng2"]}

	// ng1's quota leaves room for 2 and ng3's quota cannot be evaluated, so ng3 is left out
	// and ng2 adds the 9 its max size allows. Counting ng3 anyway would give 21.
	allowed, aErr := env.orchestrator.applyLimits(t.Context(), 25, env.tracker, env.groups["ng1"], similar, env.nodeInfos)
	assert.NoError(t, aErr)
	assert.Equal(t, 11, allowed)
}

type failingNodeGroupListProcessor struct {
	err error
}

func (p *failingNodeGroupListProcessor) Process(_ context.Context, _ *ca_context.AutoscalingContext, nodeGroups []cloudprovider.NodeGroup, nodeInfos map[string]*framework.NodeInfo, _ []*apiv1.Pod) ([]cloudprovider.NodeGroup, map[string]*framework.NodeInfo, error) {
	return nodeGroups, nodeInfos, p.err
}

func (p *failingNodeGroupListProcessor) CleanUp() {}

type failingQuotasProvider struct {
	err error
}

func (p *failingQuotasProvider) Quotas(_ context.Context) ([]resourcequotas.Quota, error) {
	return nil, p.err
}

type failingNodeGroupManager struct {
	err errors.AutoscalerError
}

func (m *failingNodeGroupManager) CreateNodeGroup(_ *ca_context.AutoscalingContext, _ cloudprovider.NodeGroup) (nodegroups.CreateNodeGroupResult, errors.AutoscalerError) {
	return nodegroups.CreateNodeGroupResult{}, m.err
}

func (m *failingNodeGroupManager) CreateNodeGroupAsync(_ *ca_context.AutoscalingContext, _ cloudprovider.NodeGroup, _ nodegroups.AsyncNodeGroupInitializer) (nodegroups.CreateNodeGroupResult, errors.AutoscalerError) {
	return nodegroups.CreateNodeGroupResult{}, m.err
}

func (m *failingNodeGroupManager) RemoveUnneededNodeGroups(_ context.Context, _ *ca_context.AutoscalingContext) ([]cloudprovider.NodeGroup, error) {
	return nil, nil
}

func (m *failingNodeGroupManager) CleanUp() {}

type failingNodeGroupSetProcessor struct {
	nodegroupset.NoOpNodeGroupSetProcessor
	err errors.AutoscalerError
}

func (p *failingNodeGroupSetProcessor) BalanceScaleUpBetweenGroups(_ context.Context, _ *ca_context.AutoscalingContext, _ []cloudprovider.NodeGroup, _ int) ([]nodegroupset.ScaleUpInfo, errors.AutoscalerError) {
	return nil, p.err
}

func TestScaleUpErrorsPopulateConsideredNodeGroups(t *testing.T) {
	errInjected := fmt.Errorf("injected error")
	aErrInjected := errors.NewAutoscalerError(errors.CloudProviderError, "injected error")

	testCases := []struct {
		name                   string
		maxNodesTotal          int
		enableAutoprovisioning bool
		overrideProcessors     func(*processors.AutoscalingProcessors)
		quotaProvider          resourcequotas.Provider
		wantConsidered         []string
	}{
		{
			name: "NodeGroupListProcessor error",
			overrideProcessors: func(p *processors.AutoscalingProcessors) {
				p.NodeGroupListProcessor = &failingNodeGroupListProcessor{err: errInjected}
			},
			wantConsidered: []string{"ng1", "ng2"},
		},
		{
			name:           "NewQuotasTracker error",
			quotaProvider:  &failingQuotasProvider{err: errInjected},
			wantConsidered: []string{"ng1", "ng2"},
		},
		{
			name:           "GetCappedNewNodeCount error",
			maxNodesTotal:  1, // cluster already has 1 node in ng1
			wantConsidered: []string{"ng1", "ng2"},
		},
		{
			name:                   "CreateNodeGroup error",
			enableAutoprovisioning: true,
			overrideProcessors: func(p *processors.AutoscalingProcessors) {
				p.NodeGroupManager = &failingNodeGroupManager{err: aErrInjected}
			},
			wantConsidered: []string{"ng1", "autoprovisioned-T1"},
		},
		{
			name:                   "balanceScaleUps error after node group creation",
			enableAutoprovisioning: true,
			overrideProcessors: func(p *processors.AutoscalingProcessors) {
				p.NodeGroupSetProcessor = &failingNodeGroupSetProcessor{err: aErrInjected}
			},
			wantConsidered: []string{"ng1", "autoprovisioned-T1", "autoprovisioned-T1-1"},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now()

			n1 := BuildTestNode("n1", 1000, 1000)
			n1.Labels = map[string]string{nodeGroupLabel: "ng1"}
			SetNodeReadyState(n1, true, now.Add(-2*time.Minute))
			nodes := []*apiv1.Node{n1}

			templateNode := BuildTestNode("template-node", 2000, 2000)
			SetNodeReadyState(templateNode, true, now.Add(-2*time.Minute))
			templateNodeInfo := framework.NewTestNodeInfo(templateNode)

			providerBuilder := testprovider.NewTestCloudProviderBuilder().
				WithOnScaleUp(func(string, int) error { return nil })
			if tc.enableAutoprovisioning {
				providerBuilder = providerBuilder.
					WithOnNodeGroupCreate(func(string) error { return nil }).
					WithMachineTypes([]string{"T1"}).
					WithMachineTemplates(map[string]*framework.NodeInfo{
						"T1":                   templateNodeInfo,
						"autoprovisioned-T1":   templateNodeInfo,
						"autoprovisioned-T1-1": templateNodeInfo,
					})
			} else {
				providerBuilder = providerBuilder.
					WithMachineTemplates(map[string]*framework.NodeInfo{"ng2": templateNodeInfo})
			}
			provider := providerBuilder.Build()
			// ng1 is at max size (skipped); ng2 can scale up.
			provider.AddNodeGroup("ng1", 1, 1, 1)
			provider.AddNode("ng1", n1)
			if !tc.enableAutoprovisioning {
				provider.AddNodeGroup("ng2", 0, 5, 0)
			}

			pTrigger := BuildTestPod("p-trigger", 1500, 500)
			pUnsched := BuildTestPod("p-unsched", 5000, 500)
			pods := []*apiv1.Pod{pTrigger, pUnsched}

			options := defaultOptions()
			options.MaxNodesTotal = tc.maxNodesTotal

			listers := kube_util.NewListerRegistry(nil, nil, kube_util.NewTestPodLister(nil), nil, nil, nil, nil, nil, nil)
			autoscalingProcessors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
			if tc.enableAutoprovisioning {
				autoscalingProcessors.NodeGroupListProcessor = &MockAutoprovisioningNodeGroupListProcessor{T: t}
				autoscalingProcessors.NodeGroupManager = &MockAutoprovisioningNodeGroupManager{T: t, ExtraGroups: 1}
			}
			if tc.overrideProcessors != nil {
				tc.overrideProcessors(autoscalingProcessors)
			}

			autoscalingCtx, err := NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
			assert.NoError(t, err)
			assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(ctx, nodes, nil, nil, nil))
			assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(ctx, &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now))
			nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

			clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, NewBackoff(), nodegroupconfig.NewDefaultNodeGroupConfigProcessor(options.NodeGroupDefaults), autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(autoscalingProcessors.ScaleStateNotifier))
			assert.NoError(t, clusterState.UpdateNodes(ctx, nodes, now))

			quotaProvider := tc.quotaProvider
			if quotaProvider == nil {
				quotaProvider = resourcequotas.NewCloudQuotasProvider(provider)
			}
			trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
				QuotaProvider:            quotaProvider,
				CustomResourcesProcessor: autoscalingProcessors.CustomResourcesProcessor,
			})

			suOrchestrator := New()
			suOrchestrator.Initialize(&autoscalingCtx, autoscalingProcessors, clusterState, newEstimatorBuilder(), taints.TaintConfig{}, trackerFactory)

			scaleUpStatus, aErr := suOrchestrator.ScaleUp(ctx, pods, nodes, []*appsv1.DaemonSet{}, nodeInfos, false)
			assert.Error(t, aErr)
			assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)

			simplified := simplifyScaleUpStatus(scaleUpStatus)
			assert.ElementsMatch(t, tc.wantConsidered, simplified.ConsideredNodeGroups)
			assert.ElementsMatch(t, []string{"p-trigger", "p-unsched"}, simplified.PodsRemainUnschedulable)
		})
	}
}
