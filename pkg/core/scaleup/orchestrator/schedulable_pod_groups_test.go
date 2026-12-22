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

package orchestrator

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/clusterstate"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	cacontext "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup/equivalence"
	coretest "sigs.k8s.io/cluster-autoscaler/pkg/core/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/estimator"
	"sigs.k8s.io/cluster-autoscaler/pkg/expander"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupconfig"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	processorstest "sigs.k8s.io/cluster-autoscaler/pkg/processors/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	kubeutil "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	utilstest "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

// recordingSnapshot records schedulable pod groups simulations, i.e. predicate checks and node
// additions done against node group templates.
type recordingSnapshot struct {
	clustersnapshot.ClusterSnapshot
	// templates maps template node names to node group ids.
	templates map[string]string
	// checks counts predicate checks per node group.
	checks map[string]int
	// forks counts template nodes added to the snapshot (one per snapshot fork) per node group.
	forks map[string]int
	// onCheck, if set, is called after each predicate check against a node group template.
	onCheck func(nodeGroupId string, checks int)
	// onFork, if set, is called after a node group template was added to the snapshot, before any
	// predicate check against it.
	onFork func(nodeGroupId string, forks int)
}

func newRecordingSnapshot(snapshot clustersnapshot.ClusterSnapshot) *recordingSnapshot {
	return &recordingSnapshot{
		ClusterSnapshot: snapshot,
		templates:       map[string]string{},
		checks:          map[string]int{},
		forks:           map[string]int{},
	}
}

func (s *recordingSnapshot) AddNodeInfo(nodeInfo *framework.NodeInfo) error {
	if nodeGroupId, found := s.templates[nodeInfo.Node().Name]; found {
		s.forks[nodeGroupId]++
		if s.onFork != nil {
			s.onFork(nodeGroupId, s.forks[nodeGroupId])
		}
	}
	return s.ClusterSnapshot.AddNodeInfo(nodeInfo)
}

func (s *recordingSnapshot) CheckPredicates(pod *apiv1.Pod, nodeName string) clustersnapshot.SchedulingError {
	err := s.ClusterSnapshot.CheckPredicates(pod, nodeName)
	if nodeGroupId, found := s.templates[nodeName]; found {
		s.checks[nodeGroupId]++
		if s.onCheck != nil {
			s.onCheck(nodeGroupId, s.checks[nodeGroupId])
		}
	}
	return err
}

func (s *recordingSnapshot) evaluatedNodeGroups() []string {
	var result []string
	for nodeGroupId := range s.forks {
		result = append(result, nodeGroupId)
	}
	slices.Sort(result)
	return result
}

// sortingNodeGroupListProcessor makes the binpacking order deterministic.
type sortingNodeGroupListProcessor struct{}

func (sortingNodeGroupListProcessor) Process(_ context.Context, _ *cacontext.AutoscalingContext, nodeGroups []cloudprovider.NodeGroup,
	nodeInfos map[string]*framework.NodeInfo, _ []*apiv1.Pod) ([]cloudprovider.NodeGroup, map[string]*framework.NodeInfo, error) {
	slices.SortFunc(nodeGroups, func(a, b cloudprovider.NodeGroup) int { return strings.Compare(a.Id(), b.Id()) })
	return nodeGroups, nodeInfos, nil
}

func (sortingNodeGroupListProcessor) CleanUp() {}

// firstOptionStrategy picks the first expansion option and records the options it was given. If
// rejectAll is set, it filters out all options.
type firstOptionStrategy struct {
	options   []expander.Option
	rejectAll bool
}

func (s *firstOptionStrategy) BestOption(_ context.Context, options []expander.Option, _ map[string]*framework.NodeInfo) *expander.Option {
	s.options = options
	if len(options) == 0 || s.rejectAll {
		return nil
	}
	return &options[0]
}

// stopAfterOptionsLimiter stops binpacking once the given number of expansion options was found.
type stopAfterOptionsLimiter struct {
	options int
}

func (l *stopAfterOptionsLimiter) InitBinpacking(*cacontext.AutoscalingContext, []cloudprovider.NodeGroup) {
}
func (l *stopAfterOptionsLimiter) MarkProcessed(*cacontext.AutoscalingContext, string) {}
func (l *stopAfterOptionsLimiter) StopBinpacking(_ context.Context, _ *cacontext.AutoscalingContext, options []expander.Option) bool {
	return len(options) >= l.options
}
func (l *stopAfterOptionsLimiter) FinalizeBinpacking(*cacontext.AutoscalingContext, []expander.Option) {
}

type lazyTestNodeGroup struct {
	id        string
	cpu, mem  int64
	size, max int
}

type lazyTestEnv struct {
	provider     *testprovider.TestCloudProvider
	orchestrator *ScaleUpOrchestrator
	snapshot     *recordingSnapshot
	nodes        []*apiv1.Node
	nodeInfos    map[string]*framework.NodeInfo
	expander     *firstOptionStrategy
	// failScaleUp holds node groups whose scale-ups fail.
	failScaleUp map[string]bool
}

func newLazyTestEnv(t testing.TB, nodeGroups []lazyTestNodeGroup, modifyOptions func(*config.AutoscalingOptions), stopAfterOptions int) *lazyTestEnv {
	t.Helper()
	return buildLazyTestEnv(t, nodeGroups, modifyOptions, stopAfterOptions, nil)
}

// newLazyTestEnvWithAutoprovisioning returns a test environment without node groups, in which a node
// group can be autoprovisioned (created during the scale-up) for each machine type template.
func newLazyTestEnvWithAutoprovisioning(t *testing.T, machineTemplates map[string]*framework.NodeInfo, modifyOptions func(*config.AutoscalingOptions)) *lazyTestEnv {
	t.Helper()
	return buildLazyTestEnv(t, nil, modifyOptions, 0, machineTemplates)
}

func buildLazyTestEnv(t testing.TB, nodeGroups []lazyTestNodeGroup, modifyOptions func(*config.AutoscalingOptions), stopAfterOptions int, machineTemplates map[string]*framework.NodeInfo) *lazyTestEnv {
	t.Helper()
	now := time.Now()
	failScaleUp := map[string]bool{}
	providerBuilder := testprovider.NewTestCloudProviderBuilder().WithOnScaleUp(func(id string, _ int) error {
		if failScaleUp[id] {
			return fmt.Errorf("scale-up of %s failed", id)
		}
		return nil
	})
	if machineTemplates != nil {
		var machineTypes []string
		for machineType := range machineTemplates {
			machineTypes = append(machineTypes, machineType)
		}
		providerBuilder = providerBuilder.WithOnNodeGroupCreate(func(string) error { return nil }).WithMachineTypes(machineTypes).WithMachineTemplates(machineTemplates)
	}
	provider := providerBuilder.Build()

	var nodes []*apiv1.Node
	for _, ng := range nodeGroups {
		provider.AddNodeGroup(ng.id, 0, ng.max, ng.size)
		for i := 0; i < ng.size; i++ {
			node := utilstest.BuildTestNode(fmt.Sprintf("%s-node-%d", ng.id, i), ng.cpu, ng.mem)
			utilstest.SetNodeReadyState(node, true, now.Add(-2*time.Minute))
			provider.AddNode(ng.id, node)
			nodes = append(nodes, node)
		}
	}

	options := config.AutoscalingOptions{
		EstimatorName:                  estimator.BinpackingEstimatorName,
		MaxCoresTotal:                  config.DefaultMaxClusterCores,
		MaxMemoryTotal:                 config.DefaultMaxClusterMemory * units.GiB,
		MaxNodeGroupBinpackingDuration: 1 * time.Second,
		// Tests of the eager computation disable it explicitly.
		LazySchedulablePodGroupsEnabled: true,
	}
	if modifyOptions != nil {
		modifyOptions(&options)
	}

	listers := kubeutil.NewListerRegistry(nil, nil, kubeutil.NewTestPodLister(nil), nil, nil, nil, nil, nil, nil)
	processors, templateNodeInfoRegistry := processorstest.NewTestProcessors(options)
	processors.NodeGroupListProcessor = sortingNodeGroupListProcessor{}
	if machineTemplates != nil {
		processors.NodeGroupListProcessor = &coretest.MockAutoprovisioningNodeGroupListProcessor{T: t.(*testing.T)}
		processors.NodeGroupManager = &coretest.MockAutoprovisioningNodeGroupManager{T: t.(*testing.T)}
	}
	if stopAfterOptions > 0 {
		processors.BinpackingLimiter = &stopAfterOptionsLimiter{options: stopAfterOptions}
	}
	autoscalingCtx, err := coretest.NewScaleTestAutoscalingContext(options, &fake.Clientset{}, listers, provider, nil, nil, templateNodeInfoRegistry)
	assert.NoError(t, err)
	assert.NoError(t, autoscalingCtx.ClusterSnapshot.SetClusterState(context.Background(), nodes, nil, nil, nil))
	assert.NoError(t, autoscalingCtx.TemplateNodeInfoRegistry.Recompute(context.Background(), &autoscalingCtx, nodes, []*appsv1.DaemonSet{}, taints.TaintConfig{}, now))
	nodeInfos := autoscalingCtx.TemplateNodeInfoRegistry.GetNodeInfos()

	snapshot := newRecordingSnapshot(autoscalingCtx.ClusterSnapshot)
	for nodeGroupId, nodeInfo := range nodeInfos {
		snapshot.templates[nodeInfo.Node().Name] = nodeGroupId
	}
	for machineType, nodeInfo := range machineTemplates {
		// Autoprovisioned node group candidates use the machine type template as is.
		snapshot.templates[nodeInfo.Node().Name] = "autoprovisioned-" + machineType
	}
	autoscalingCtx.ClusterSnapshot = snapshot

	clusterState := clusterstate.NewClusterStateRegistry(provider, autoscalingCtx.LogRecorder, coretest.NewBackoff(),
		nodegroupconfig.NewDefaultNodeGroupConfigProcessor(config.NodeGroupAutoscalingOptions{MaxNodeProvisionTime: 15 * time.Minute}),
		autoscalingCtx.TemplateNodeInfoRegistry, clusterstate.WithScaleStateNotifier(processors.ScaleStateNotifier))
	assert.NoError(t, clusterState.UpdateNodes(context.Background(), nodes, now))

	strategy := &firstOptionStrategy{}
	autoscalingCtx.ExpanderStrategy = strategy

	estimatorBuilder, err := estimator.NewEstimatorBuilder(estimator.BinpackingEstimatorName, estimator.NewThresholdBasedEstimationLimiter(nil), estimator.NewDecreasingPodOrderer(), nil, false)
	assert.NoError(t, err)
	trackerFactory := resourcequotas.NewTrackerFactory(resourcequotas.TrackerOptions{
		QuotaProvider:            resourcequotas.NewCloudQuotasProvider(provider),
		CustomResourcesProcessor: processors.CustomResourcesProcessor,
	})
	o := New()
	o.Initialize(&autoscalingCtx, processors, clusterState, estimatorBuilder, taints.TaintConfig{}, trackerFactory)

	return &lazyTestEnv{provider: provider, orchestrator: o, snapshot: snapshot, nodes: nodes, nodeInfos: nodeInfos, expander: strategy, failScaleUp: failScaleUp}
}

func (e *lazyTestEnv) scaleUp(t testing.TB, pods ...*apiv1.Pod) *status.ScaleUpStatus {
	t.Helper()
	scaleUpStatus, err := e.tryScaleUp(false, pods...)
	assert.NoError(t, err)
	return scaleUpStatus
}

func (e *lazyTestEnv) tryScaleUp(allOrNothing bool, pods ...*apiv1.Pod) (*status.ScaleUpStatus, errors.AutoscalerError) {
	return e.orchestrator.ScaleUp(context.Background(), pods, e.nodes, []*appsv1.DaemonSet{}, e.nodeInfos, allOrNothing)
}

// scaleUpWithFakeTime runs a scale-up in a synctest bubble, so that sleeps in snapshot hooks and the
// maximum durations use fake time instead of the wall clock. Only the scale-up runs in the bubble:
// the scheduler framework of the test autoscaling context starts goroutines which never stop.
func (e *lazyTestEnv) scaleUpWithFakeTime(t *testing.T, pods ...*apiv1.Pod) *status.ScaleUpStatus {
	t.Helper()
	scaleUpStatus, err := e.tryScaleUpWithFakeTime(t, false, pods...)
	assert.NoError(t, err)
	return scaleUpStatus
}

// tryScaleUpWithFakeTime is tryScaleUp in a synctest bubble, see scaleUpWithFakeTime.
func (e *lazyTestEnv) tryScaleUpWithFakeTime(t *testing.T, allOrNothing bool, pods ...*apiv1.Pod) (scaleUpStatus *status.ScaleUpStatus, err errors.AutoscalerError) {
	t.Helper()
	synctest.Test(t, func(*testing.T) {
		scaleUpStatus, err = e.tryScaleUp(allOrNothing, pods...)
	})
	return scaleUpStatus, err
}

func podNames(pods []*apiv1.Pod) []string {
	var names []string
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	slices.Sort(names)
	return names
}

func remainingPodNames(infos []status.NoScaleUpInfo) []string {
	var names []string
	for _, info := range infos {
		names = append(names, info.Pod.Name)
	}
	slices.Sort(names)
	return names
}

func TestLazySchedulablePodGroupsOnlyEvaluatesNodeGroupsReachedByBinpacking(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 1)

	// Three distinct pod equivalence groups, all fitting every node group.
	scaleUpStatus := env.scaleUp(t,
		utilstest.BuildTestPod("p1", 500, 0),
		utilstest.BuildTestPod("p2", 400, 0),
		utilstest.BuildTestPod("p3", 300, 0),
	)

	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
	// Binpacking stopped after ng1, and all pods are schedulable, so ng2 and ng3 are never simulated.
	assert.Equal(t, []string{"ng1"}, env.snapshot.evaluatedNodeGroups())
	// All pod equivalence groups are evaluated within a single snapshot fork.
	assert.Equal(t, 1, env.snapshot.forks["ng1"])
	assert.Equal(t, 3, env.snapshot.checks["ng1"])
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Empty(t, scaleUpStatus.PodsAwaitEvaluation)
}

func TestLazySchedulablePodGroupsWithoutBinpackingLimitEvaluatesEachNodeGroupOnce(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 2000, mem: 1000, size: 1, max: 10},
		{id: "ng3", cpu: 3000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) { o.BalanceSimilarNodeGroups = true }, 0)

	scaleUpStatus := env.scaleUp(t,
		utilstest.BuildTestPod("p1", 500, 0),
		utilstest.BuildTestPod("p2", 1500, 0),
		utilstest.BuildTestPod("p3", 2500, 0),
		utilstest.BuildTestPod("p4", 5000, 0),
	)

	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Len(t, env.expander.options, 3)
	// Without a binpacking limit every node group is evaluated, each exactly once (no extra forks
	// for similarity checks).
	assert.Equal(t, []string{"ng1", "ng2", "ng3"}, env.snapshot.evaluatedNodeGroups())
	for _, ng := range []string{"ng1", "ng2", "ng3"} {
		assert.Equal(t, 1, env.snapshot.forks[ng], ng)
	}
	assert.Equal(t, []string{"p4"}, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
	assert.Len(t, scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups, 3)
}

func TestLazySchedulablePodGroupsPodsNotEvaluatedAgainstAllNodeGroupsAwaitEvaluation(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 4000, mem: 1000, size: 1, max: 10},
		{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 1)

	scaleUpStatus := env.scaleUp(t,
		utilstest.BuildTestPod("small", 500, 0),
		utilstest.BuildTestPod("big", 3000, 0),
		utilstest.BuildTestPod("huge", 10000, 0),
	)

	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
	// Binpacking stopped after ng1, and ng2 and ng3 are never simulated.
	assert.Equal(t, []string{"ng1"}, env.snapshot.evaluatedNodeGroups())
	// big and huge weren't evaluated against ng2 and ng3, so they await evaluation rather than being
	// reported as unschedulable, which would emit misleading events and back off controllers of
	// injected pods.
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"big", "huge"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsNoOptionsReportsAllNodeGroups(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 1)

	scaleUpStatus := env.scaleUp(t, utilstest.BuildTestPod("huge", 10000, 0))

	assert.Equal(t, status.ScaleUpNoOptionsAvailable, scaleUpStatus.Result)
	assert.Equal(t, []string{"huge"}, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
	assert.Len(t, scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups, 2)
	assert.Empty(t, scaleUpStatus.PodsAwaitEvaluation)
}

func TestLazySchedulablePodGroupsSimilarNodeGroups(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
		// Similar to ng1 and ng2, but skipped because it reached its max size.
		{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 1},
		// Not similar.
		{id: "ng4", cpu: 2000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) { o.BalanceSimilarNodeGroups = true }, 1)

	pods := make([]*apiv1.Pod, 0, 4)
	for i := 0; i < 4; i++ {
		pods = append(pods, utilstest.BuildTestPod(fmt.Sprintf("p%d", i), 800, 0))
	}
	scaleUpStatus := env.scaleUp(t, pods...)

	assert.True(t, scaleUpStatus.WasSuccessful())
	// ng2 is simulated as a similar node group of ng1, once. The skipped ng3 is never simulated,
	// and neither is ng4, which binpacking didn't reach.
	assert.Equal(t, []string{"ng1", "ng2"}, env.snapshot.evaluatedNodeGroups())
	assert.Equal(t, 1, env.snapshot.forks["ng2"])
	var scaledUp []string
	for _, info := range scaleUpStatus.ScaleUpInfos {
		scaledUp = append(scaledUp, info.Group.Id())
	}
	slices.Sort(scaledUp)
	assert.Equal(t, []string{"ng1", "ng2"}, scaledUp)
}

func TestLazySchedulablePodGroupsSkippedNodeGroupsSimulatedOnlyForFullyEvaluatedPods(t *testing.T) {
	for _, tc := range []struct {
		name             string
		stopAfterOptions int
		wantChecksNg2    int
		wantChecksNg3    int
		wantForksNg3     int
		wantRemaining    []string
		wantAwait        []string
	}{
		{
			name:          "all node groups evaluated",
			wantChecksNg2: 2,
			wantChecksNg3: 1,
			wantForksNg3:  1,
			wantRemaining: []string{"huge"},
		},
		{
			name:             "binpacking stopped",
			stopAfterOptions: 1,
			wantAwait:        []string{"huge"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
				// Skipped because it reached its max size.
				{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 1},
			}, func(o *config.AutoscalingOptions) { o.ScaleUpSimulationForSkippedNodeGroupsEnabled = true }, tc.stopAfterOptions)

			scaleUpStatus := env.scaleUp(t, utilstest.BuildTestPod("small", 500, 0), utilstest.BuildTestPod("huge", 10000, 0))

			assert.True(t, scaleUpStatus.WasSuccessful())
			// The skipped ng3 is simulated only for pods which were evaluated against all node groups, and
			// not at all if there are none.
			assert.Equal(t, tc.wantChecksNg2, env.snapshot.checks["ng2"])
			assert.Equal(t, tc.wantChecksNg3, env.snapshot.checks["ng3"])
			assert.Equal(t, tc.wantForksNg3, env.snapshot.forks["ng3"])
			assert.Equal(t, tc.wantRemaining, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
			assert.Equal(t, tc.wantAwait, podNames(scaleUpStatus.PodsAwaitEvaluation))
			if len(tc.wantRemaining) > 0 {
				// As with eager evaluation, the skipped node group is simulated for the pod, which is
				// rejected by it.
				assert.Contains(t, scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups, "ng3")
			}
		})
	}
}

func TestLazySchedulablePodGroupsPartiallyEvaluatedBestOption(t *testing.T) {
	for _, tc := range []struct {
		name       string
		nodeGroups []lazyTestNodeGroup
		pods       []*apiv1.Pod
		// wantOptions is the number of expansion options binpacking found.
		wantOptions int
	}{
		{
			name:        "single node group",
			nodeGroups:  []lazyTestNodeGroup{{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10}},
			pods:        []*apiv1.Pod{utilstest.BuildTestPod("p1", 500, 0), utilstest.BuildTestPod("p2", 400, 0)},
			wantOptions: 1,
		},
		{
			// The other pods fit ng2 too. Binpacking continues with ng2 after ng1 exceeded its maximum
			// duration, but ng1, the first option, is picked.
			name: "other node group fits the pods",
			nodeGroups: []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
			},
			pods: []*apiv1.Pod{
				utilstest.BuildTestPod("p0", 800, 0),
				utilstest.BuildTestPod("p1", 800, 0),
				utilstest.BuildTestPod("p2", 800, 0),
				utilstest.BuildTestPod("p3", 800, 0),
			},
			wantOptions: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, tc.nodeGroups, func(o *config.AutoscalingOptions) {
				o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
			}, 0)
			// ng1 exceeds the maximum duration after its first pod group.
			env.snapshot.onCheck = func(id string, count int) {
				if id == "ng1" && count == 1 {
					time.Sleep(60 * time.Millisecond)
				}
			}

			scaleUpStatus := env.scaleUpWithFakeTime(t, tc.pods...)

			// The partial result of ng1 is kept: ng1 is scaled up for the pod group it was evaluated
			// for, so the loop makes progress.
			assert.True(t, scaleUpStatus.WasSuccessful())
			assert.Equal(t, 1, env.snapshot.checks["ng1"])
			assert.Len(t, env.expander.options, tc.wantOptions)
			if assert.Len(t, scaleUpStatus.ScaleUpInfos, 1) {
				assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
			}
			assert.Len(t, scaleUpStatus.PodsTriggeredScaleUp, 1)
			// The other pods weren't evaluated against ng1, so binpacking didn't consider ng1 for them:
			// they await evaluation, rather than being reported as unhelpable or not at all.
			assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
			assert.Len(t, scaleUpStatus.PodsAwaitEvaluation, len(tc.pods)-1)
			assert.ElementsMatch(t, podNames(tc.pods), append(podNames(scaleUpStatus.PodsTriggeredScaleUp), podNames(scaleUpStatus.PodsAwaitEvaluation)...))
		})
	}
}

func TestLazySchedulablePodGroupsNodeGroupMaxDurationExceededEverywhere(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) {
		o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
	}, 0)
	// Every node group exceeds the maximum duration before evaluating any pod group.
	env.snapshot.onFork = func(_ string, forks int) {
		if forks == 1 {
			time.Sleep(60 * time.Millisecond)
		}
	}

	scaleUpStatus := env.scaleUpWithFakeTime(t, utilstest.BuildTestPod("p1", 500, 0))

	// No node group could be evaluated, so the pod awaits evaluation instead of being reported as
	// unschedulable.
	assert.Equal(t, status.ScaleUpNoOptionsAvailable, scaleUpStatus.Result)
	assert.Empty(t, env.snapshot.checks)
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"p1"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsPartiallyEvaluatedNodeGroupOtherOptionChosen(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 4000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) {
		o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
	}, 0)
	// ng2 exceeds the maximum duration before evaluating any pod group.
	env.snapshot.onFork = func(id string, forks int) {
		if id == "ng2" && forks == 1 {
			time.Sleep(60 * time.Millisecond)
		}
	}

	scaleUpStatus := env.scaleUpWithFakeTime(t, utilstest.BuildTestPod("small", 500, 0), utilstest.BuildTestPod("big", 3000, 0))

	// small is scaled up on ng1.
	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
	assert.Equal(t, []string{"small"}, podNames(scaleUpStatus.PodsTriggeredScaleUp))
	// big fits no other node group, and wasn't evaluated against ng2, so it awaits evaluation.
	assert.Zero(t, env.snapshot.checks["ng2"])
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"big"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsDisabledEvaluatesAllNodeGroups(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) {
		o.LazySchedulablePodGroupsEnabled = false
		// Doesn't apply when lazy computation is disabled.
		o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
	}, 1)
	// Every node group would exceed the maximum duration after its first pod group.
	env.snapshot.onCheck = func(_ string, count int) {
		if count == 1 {
			time.Sleep(60 * time.Millisecond)
		}
	}

	scaleUpStatus := env.scaleUpWithFakeTime(t, utilstest.BuildTestPod("p1", 500, 0), utilstest.BuildTestPod("huge", 10000, 0))

	assert.True(t, scaleUpStatus.WasSuccessful())
	assert.Equal(t, "ng1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
	// All node groups are evaluated for all pods before binpacking, each exactly once, even though
	// binpacking stopped after ng1, so huge is reported as rejected by all of them.
	assert.Equal(t, []string{"ng1", "ng2", "ng3"}, env.snapshot.evaluatedNodeGroups())
	for _, ng := range []string{"ng1", "ng2", "ng3"} {
		assert.Equal(t, 1, env.snapshot.forks[ng], ng)
		assert.Equal(t, 2, env.snapshot.checks[ng], ng)
	}
	assert.Equal(t, []string{"huge"}, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
	assert.Len(t, scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups, 3)
	assert.Empty(t, scaleUpStatus.PodsAwaitEvaluation)
}

func TestLazySchedulablePodGroupsPartiallyEvaluatedNodeGroupBalancing(t *testing.T) {
	singlePods := make([]*apiv1.Pod, 0, 4)
	for i := 0; i < 4; i++ {
		singlePods = append(singlePods, utilstest.BuildTestPod(fmt.Sprintf("p%d", i), 800, 0))
	}
	// Two pod groups of two replicas each; the slow node group is evaluated for one of them,
	// whichever comes first.
	var replicatedPods []*apiv1.Pod
	for _, rs := range []string{"a", "b"} {
		for i := 0; i < 2; i++ {
			replicatedPods = append(replicatedPods, utilstest.SetRSPodSpec(utilstest.BuildTestPod(fmt.Sprintf("%s%d", rs, i), 800, 0), rs))
		}
	}
	for _, tc := range []struct {
		name string
		// slowNodeGroup exceeds the maximum duration after its first pod group.
		slowNodeGroup string
		pods          []*apiv1.Pod
		wantNewSizes  []string
		wantTriggered int
	}{
		{
			// The complete result of ng1, the first option, is not a subset of the partial one of the
			// similar ng2, so they are not balanced: ng1 is scaled up alone for all pods, which would
			// otherwise be split.
			name:          "partially evaluated similar node group",
			slowNodeGroup: "ng2",
			pods:          singlePods,
			wantNewSizes:  []string{"ng1:5"},
			wantTriggered: 4,
		},
		{
			// The partial result of ng1, the first option, is a subset of the complete one of the
			// similar ng2, so they are balanced: the evaluated pod group's two nodes are split between
			// them. The other pod group wasn't evaluated against ng1, so it awaits evaluation.
			name:          "partially evaluated main node group",
			slowNodeGroup: "ng1",
			pods:          replicatedPods,
			wantNewSizes:  []string{"ng1:2", "ng2:2"},
			wantTriggered: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
			}, func(o *config.AutoscalingOptions) {
				o.BalanceSimilarNodeGroups = true
				o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
			}, 0)
			env.snapshot.onCheck = func(id string, count int) {
				if id == tc.slowNodeGroup && count == 1 {
					time.Sleep(60 * time.Millisecond)
				}
			}

			scaleUpStatus := env.scaleUpWithFakeTime(t, tc.pods...)

			assert.True(t, scaleUpStatus.WasSuccessful())
			// The partially evaluated node group is not simulated again, e.g. when looked up as a
			// similar node group.
			assert.Equal(t, 1, env.snapshot.forks[tc.slowNodeGroup])
			var newSizes []string
			for _, info := range scaleUpStatus.ScaleUpInfos {
				newSizes = append(newSizes, fmt.Sprintf("%s:%d", info.Group.Id(), info.NewSize))
			}
			slices.Sort(newSizes)
			assert.Equal(t, tc.wantNewSizes, newSizes)
			assert.Len(t, scaleUpStatus.PodsTriggeredScaleUp, tc.wantTriggered)
			assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
			assert.Len(t, scaleUpStatus.PodsAwaitEvaluation, len(tc.pods)-tc.wantTriggered)
			assert.ElementsMatch(t, podNames(tc.pods), append(podNames(scaleUpStatus.PodsTriggeredScaleUp), podNames(scaleUpStatus.PodsAwaitEvaluation)...))
		})
	}
}

func TestLazySchedulablePodGroupsFailedScaleUpNodeGroupsNotReached(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 1)
	env.failScaleUp["ng1"] = true

	scaleUpStatus, err := env.tryScaleUp(false, utilstest.BuildTestPod("p1", 500, 0))

	assert.Error(t, err)
	assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)
	// Scaling up ng1 failed. p1 wasn't evaluated against ng2, which binpacking didn't reach, so it
	// awaits evaluation.
	assert.Zero(t, env.snapshot.forks["ng2"])
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"p1"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsAllOptionsFilteredOut(t *testing.T) {
	for _, tc := range []struct {
		name                string
		stopAfterOptions    int
		wantRemaining       []string
		wantAwaitEvaluation []string
	}{
		{
			name:          "all node groups evaluated",
			wantRemaining: []string{"p1"},
		},
		{
			name:                "binpacking stopped",
			stopAfterOptions:    1,
			wantAwaitEvaluation: []string{"p1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
			}, nil, tc.stopAfterOptions)
			env.expander.rejectAll = true

			scaleUpStatus := env.scaleUp(t, utilstest.BuildTestPod("p1", 500, 0))

			assert.Equal(t, status.ScaleUpNoOptionsAvailable, scaleUpStatus.Result)
			assert.Equal(t, tc.wantRemaining, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
			assert.Equal(t, tc.wantAwaitEvaluation, podNames(scaleUpStatus.PodsAwaitEvaluation))
			if len(tc.wantRemaining) > 0 {
				// p1 was schedulable on both node groups before all options were filtered out. As with
				// eager evaluation, it is rejected by both.
				rejected := scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups
				assert.Equal(t, ExpansionOptionsFilteredOutReason, rejected["ng1"])
				assert.Equal(t, ExpansionOptionsFilteredOutReason, rejected["ng2"])
			}
		})
	}
}

func TestLazySchedulablePodGroupsSkippedNodeGroupsWithoutNodeGroupMaxDuration(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{
			name:    "lazy computation enabled",
			enabled: true,
		},
		{
			name:    "lazy computation disabled",
			enabled: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				// Skipped because it reached its max size.
				{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 1},
			}, func(o *config.AutoscalingOptions) {
				o.LazySchedulablePodGroupsEnabled = tc.enabled
				o.ScaleUpSimulationForSkippedNodeGroupsEnabled = true
				o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
			}, 0)
			// Simulating ng3 takes longer than the maximum duration for a single node group.
			env.snapshot.onCheck = func(id string, count int) {
				if id == "ng3" && count == 1 {
					time.Sleep(60 * time.Millisecond)
				}
			}

			scaleUpStatus := env.scaleUpWithFakeTime(t, utilstest.BuildTestPod("huge1", 10000, 0), utilstest.BuildTestPod("huge2", 20000, 0))

			// The maximum duration only applies to binpacking: the skipped node group is simulated for
			// both pods, as before.
			assert.Equal(t, status.ScaleUpNoOptionsAvailable, scaleUpStatus.Result)
			assert.Equal(t, 2, env.snapshot.checks["ng3"])
			assert.Equal(t, []string{"huge1", "huge2"}, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
			for _, info := range scaleUpStatus.PodsRemainUnschedulable {
				assert.Contains(t, info.RejectedNodeGroups, "ng3")
				assert.NotContains(t, info.SkippedNodeGroups, "ng3")
			}
		})
	}
}

func TestLazySchedulablePodGroupsAllOrNothingPartiallyEvaluatedNodeGroup(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		// Fits a only.
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		// Fits a and b, but exceeds the maximum duration during binpacking after one of them.
		{id: "ng2", cpu: 2000, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) {
		o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
	}, 0)
	env.snapshot.onCheck = func(id string, count int) {
		if id == "ng2" && count == 1 {
			time.Sleep(60 * time.Millisecond)
		}
	}

	scaleUpStatus, err := env.tryScaleUpWithFakeTime(t, true, utilstest.BuildTestPod("a", 500, 0), utilstest.BuildTestPod("b", 1500, 0))

	assert.NoError(t, err)
	// Neither ng1's option nor ng2's partial option fits all pods, so there are no options. With eager
	// evaluation ng2's option would have fit both pods, so neither the pod which fits ng2 nor the one
	// which wasn't evaluated against it may be reported as unhelpable ("no scale-up options
	// available"): both pods await evaluation.
	assert.Equal(t, status.ScaleUpNoOptionsAvailable, scaleUpStatus.Result)
	assert.Equal(t, 1, env.snapshot.checks["ng2"])
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"a", "b"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsFailedScaleUpPodFitsOnlyPartiallyEvaluatedNodeGroup(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		// Fits a and d, chosen, but its scale-up fails.
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		// Fits a and d, but exceeds the maximum duration during binpacking before evaluating any pod
		// group.
		{id: "ng2", cpu: 2000, mem: 1000, size: 1, max: 10},
		// Fits d only.
		{id: "ng3", cpu: 300, mem: 1000, size: 1, max: 10},
	}, func(o *config.AutoscalingOptions) {
		o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
	}, 0)
	env.failScaleUp["ng1"] = true
	env.snapshot.onFork = func(id string, forks int) {
		if id == "ng2" && forks == 1 {
			time.Sleep(60 * time.Millisecond)
		}
	}

	scaleUpStatus, err := env.tryScaleUpWithFakeTime(t, false, utilstest.BuildTestPod("d", 200, 0), utilstest.BuildTestPod("a", 500, 0))

	assert.Error(t, err)
	assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)
	// After scaling up ng1 failed, a is unschedulable, but it wasn't evaluated against ng2, so it
	// awaits evaluation. d still fits ng3, so as with eager evaluation it is neither.
	assert.Zero(t, env.snapshot.checks["ng2"])
	assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
	assert.Equal(t, []string{"a"}, podNames(scaleUpStatus.PodsAwaitEvaluation))
}

func TestLazySchedulablePodGroupsCreatedNodeGroupKeepsPartialResult(t *testing.T) {
	for _, tc := range []struct {
		name        string
		extraGroups int
	}{
		{
			name: "no extra node groups",
		},
		{
			// Schedulable pod groups of the created main node group are computed again, completely,
			// for balancing.
			name:        "extra node groups",
			extraGroups: 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			template := utilstest.BuildTestNode("t1", 1000, 1000)
			utilstest.SetNodeReadyState(template, true, time.Now())
			env := newLazyTestEnvWithAutoprovisioning(t, map[string]*framework.NodeInfo{"T1": framework.NewTestNodeInfo(template)}, func(o *config.AutoscalingOptions) {
				o.MaxNodeGroupSchedulablePodGroupsDuration = 20 * time.Millisecond
			})
			env.orchestrator.processors.NodeGroupManager.(*coretest.MockAutoprovisioningNodeGroupManager).ExtraGroups = tc.extraGroups
			// The autoprovisioned node group candidate exceeds the maximum duration during binpacking,
			// after its first pod group.
			env.snapshot.onCheck = func(id string, count int) {
				if id == "autoprovisioned-T1" && count == 1 {
					time.Sleep(60 * time.Millisecond)
				}
			}

			scaleUpStatus := env.scaleUpWithFakeTime(t, utilstest.BuildTestPod("p1", 500, 0), utilstest.BuildTestPod("p2", 400, 0))

			// The candidate is created and scaled up for the pod group it was evaluated for.
			assert.True(t, scaleUpStatus.WasSuccessful())
			assert.Equal(t, "autoprovisioned-T1", scaleUpStatus.ScaleUpInfos[0].Group.Id())
			assert.Len(t, scaleUpStatus.PodsTriggeredScaleUp, 1)
			// Binpacking considered the created node group only for that pod group, also if its
			// schedulable pod groups were computed again, so the other pod group awaits evaluation
			// instead of being reported as unhelpable or not reported at all.
			assert.Empty(t, scaleUpStatus.PodsRemainUnschedulable)
			assert.Len(t, scaleUpStatus.PodsAwaitEvaluation, 1)
			assert.ElementsMatch(t, []string{"p1", "p2"}, append(podNames(scaleUpStatus.PodsTriggeredScaleUp), podNames(scaleUpStatus.PodsAwaitEvaluation)...))
		})
	}
}

func TestLazySchedulablePodGroupsErrorAfterBestOption(t *testing.T) {
	for _, tc := range []struct {
		name                string
		stopAfterOptions    int
		wantRemaining       []string
		wantAwaitEvaluation []string
	}{
		{
			name:          "all node groups evaluated",
			wantRemaining: []string{"p1"},
		},
		{
			name:                "binpacking stopped",
			stopAfterOptions:    1,
			wantAwaitEvaluation: []string{"p1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := newLazyTestEnv(t, []lazyTestNodeGroup{
				{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
				{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
			}, func(o *config.AutoscalingOptions) {
				// The cluster is full: capping the best option's node count fails.
				o.MaxNodesTotal = 2
			}, tc.stopAfterOptions)

			scaleUpStatus, err := env.tryScaleUp(false, utilstest.BuildTestPod("p1", 500, 0))

			assert.Error(t, err)
			assert.Equal(t, status.ScaleUpError, scaleUpStatus.Result)
			assert.Equal(t, tc.wantRemaining, remainingPodNames(scaleUpStatus.PodsRemainUnschedulable))
			assert.Equal(t, tc.wantAwaitEvaluation, podNames(scaleUpStatus.PodsAwaitEvaluation))
			if len(tc.wantRemaining) > 0 {
				// As with eager evaluation, p1 is rejected by all node groups.
				rejected := scaleUpStatus.PodsRemainUnschedulable[0].RejectedNodeGroups
				assert.Equal(t, ScaleUpExecutionErrorReason, rejected["ng1"])
				assert.Equal(t, ScaleUpExecutionErrorReason, rejected["ng2"])
			}
		})
	}
}

func TestSchedulablePodGroupsCache(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng2", cpu: 1000, mem: 1000, size: 1, max: 10},
		{id: "ng3", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 0)
	ng1, ng2, ng3 := env.provider.GetNodeGroup("ng1"), env.provider.GetNodeGroup("ng2"), env.provider.GetNodeGroup("ng3")
	egs := equivalence.BuildPodGroups([]*apiv1.Pod{
		utilstest.BuildTestPod("fits", 500, 0),
		utilstest.BuildTestPod("too-big", 5000, 0),
	})
	ctx := context.Background()

	cache := newSchedulablePodGroupsCache(env.orchestrator, egs, env.nodeInfos, []cloudprovider.NodeGroup{ng1, ng2})
	assert.Equal(t, 2, cache.notReached())

	// Computed on first request, served from the cache afterwards.
	podGroups, found := cache.Get(ctx, "ng1")
	assert.True(t, found)
	assert.Len(t, podGroups, 1)
	_, _ = cache.Get(ctx, "ng1")
	assert.Equal(t, 1, env.snapshot.forks["ng1"])
	assert.Equal(t, 2, env.snapshot.checks["ng1"])
	assert.Equal(t, 1, cache.evaluations)
	assert.Equal(t, 1, cache.notReached())

	// Node groups which aren't eligible are unknown and never simulated.
	_, found = cache.Get(ctx, "ng3")
	assert.False(t, found)
	assert.Zero(t, env.snapshot.forks["ng3"])

	// Set makes a node group eligible without simulating it.
	cache.Set(ng3, podGroups)
	podGroups, found = cache.Get(ctx, "ng3")
	assert.True(t, found)
	assert.Len(t, podGroups, 1)
	assert.Zero(t, env.snapshot.forks["ng3"])

	cache.Delete("ng2")
	_, found = cache.Get(ctx, "ng2")
	assert.False(t, found)
	assert.Zero(t, cache.notReached())
	assert.Zero(t, env.snapshot.forks["ng2"])
}

func TestSchedulablePodGroupsStopOnContextDone(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 0)
	ng1 := env.provider.GetNodeGroup("ng1")
	egs := equivalence.BuildPodGroups([]*apiv1.Pod{
		utilstest.BuildTestPod("p1", 500, 0),
		utilstest.BuildTestPod("p2", 400, 0),
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	podGroups, evaluated := env.orchestrator.schedulablePodGroups(ctx, egs, ng1, env.nodeInfos["ng1"], true)
	assert.Empty(t, podGroups)
	assert.Zero(t, evaluated)
	assert.Zero(t, env.snapshot.checks["ng1"])

	// The exported function never returns partial results.
	podGroups = env.orchestrator.SchedulablePodGroups(ctx, egs, ng1, env.nodeInfos["ng1"])
	assert.Len(t, podGroups, 2)
}

// BenchmarkLazySchedulablePodGroups measures scale-ups with many node groups and pod equivalence
// groups, counting node group simulations (snapshot forks for schedulable pod groups):
//   - binpacking stopping after the first option, when all pods fit it (best case for lazy evaluation),
//   - binpacking evaluating all node groups (no limiter stop, the cost of eager evaluation),
//   - binpacking stopping after the first option, when almost all pods fit no node group (the
//     unschedulable pods await evaluation, without simulating the remaining node groups),
//   - binpacking stopping after the first option, when all node groups are similar to it (worst
//     case for balancing: similar node groups are simulated in the first binpacking iteration).
func BenchmarkLazySchedulablePodGroups(b *testing.B) {
	const (
		nodeGroupCount = 50
		podGroupCount  = 100
	)
	for _, bc := range []struct {
		name             string
		stopAfterOptions int
		unschedulable    bool
		balanceSimilar   bool
		lazyDisabled     bool
	}{
		{name: "lazy computation disabled", stopAfterOptions: 1, lazyDisabled: true},
		{name: "stop after first option, all pods fit", stopAfterOptions: 1},
		{name: "evaluate all node groups", stopAfterOptions: nodeGroupCount + 1},
		{name: "stop after first option, 99% pods fit nowhere", stopAfterOptions: 1, unschedulable: true},
		// All node groups are identical, so they are all similar to the first one and simulated
		// in the first binpacking iteration.
		{name: "stop after first option, all node groups similar", stopAfterOptions: 1, balanceSimilar: true},
	} {
		b.Run(bc.name, func(b *testing.B) {
			var nodeGroups []lazyTestNodeGroup
			for i := 0; i < nodeGroupCount; i++ {
				nodeGroups = append(nodeGroups, lazyTestNodeGroup{id: fmt.Sprintf("ng%03d", i), cpu: 4000, mem: 16000, size: 1, max: 1000})
			}
			var forks int
			for b.Loop() {
				b.StopTimer()
				env := newLazyTestEnv(b, nodeGroups, func(o *config.AutoscalingOptions) {
					o.BalanceSimilarNodeGroups = bc.balanceSimilar
					o.LazySchedulablePodGroupsEnabled = !bc.lazyDisabled
				}, bc.stopAfterOptions)
				pods := make([]*apiv1.Pod, 0, podGroupCount)
				for i := 0; i < podGroupCount; i++ {
					cpu := int64(100 + i)
					if bc.unschedulable && i > 0 {
						cpu = int64(100000 + i)
					}
					pods = append(pods, utilstest.BuildTestPod(fmt.Sprintf("p%d", i), cpu, 0))
				}
				b.StartTimer()
				env.scaleUp(b, pods...)
				forks = 0
				for _, count := range env.snapshot.forks {
					forks += count
				}
			}
			b.ReportMetric(float64(forks), "node-group-simulations/op")
		})
	}
}

func TestSchedulablePodGroupsCacheKeepsPartialResults(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 0)
	ng1 := env.provider.GetNodeGroup("ng1")
	buildPodGroups := func() []*equivalence.PodGroup {
		return equivalence.BuildPodGroups([]*apiv1.Pod{
			utilstest.BuildTestPod("p1", 500, 0),
			utilstest.BuildTestPod("p2", 400, 0),
			utilstest.BuildTestPod("too-big", 5000, 0),
			utilstest.BuildTestPod("p3", 300, 0),
		})
	}
	egs := buildPodGroups()
	cache := newSchedulablePodGroupsCache(env.orchestrator, egs, env.nodeInfos, []cloudprovider.NodeGroup{ng1})

	// Context done after three of the four pod groups were checked: the result for those three is
	// kept, and only they record a scheduling result. Pod groups are evaluated in their (random)
	// order, so which three is only known from the cache.
	ctx, cancel := context.WithCancel(context.Background())
	env.snapshot.onCheck = func(id string, count int) {
		if id == "ng1" && count == 3 {
			cancel()
		}
	}
	podGroups, found := cache.Get(ctx, "ng1")
	assert.True(t, found)
	assert.Equal(t, 3, env.snapshot.checks["ng1"])
	assert.Zero(t, cache.evaluations)
	evaluated := cache.partial["ng1"]
	assert.Len(t, evaluated, 3)
	// The partially evaluated node group was reached, but only the evaluated pod groups were
	// evaluated against it.
	assert.Zero(t, cache.notReached())
	evaluatedOn, _ := cache.partialResults()
	for _, eg := range egs {
		wantEvaluatedOn := 0
		if evaluated[eg] {
			wantEvaluatedOn = 1
		}
		assert.Equal(t, wantEvaluatedOn, evaluatedOn[eg], eg.Pods[0].Name)
	}
	wantSchedulable := 0
	for _, eg := range egs {
		name := eg.Pods[0].Name
		switch {
		case !evaluated[eg]:
			assert.False(t, eg.Schedulable, name)
			assert.Empty(t, eg.SchedulableGroups, name)
			assert.Empty(t, eg.SchedulingErrors, name)
		case name == "too-big":
			assert.False(t, eg.Schedulable, name)
			assert.Contains(t, eg.SchedulingErrors, "ng1", name)
		default:
			wantSchedulable++
			assert.True(t, eg.Schedulable, name)
			assert.Equal(t, []string{"ng1"}, eg.SchedulableGroups, name)
		}
	}
	assert.Len(t, podGroups, wantSchedulable)

	// A partially evaluated node group is not computed again, e.g. when looked up as a similar node
	// group.
	env.snapshot.onCheck = nil
	podGroups, found = cache.Get(context.Background(), "ng1")
	assert.True(t, found)
	assert.Len(t, podGroups, wantSchedulable)
	assert.Equal(t, 3, env.snapshot.checks["ng1"])

	// Computing all node groups (lazy computation disabled) has no time limit.
	egs = buildPodGroups()
	cache = newSchedulablePodGroupsCache(env.orchestrator, egs, env.nodeInfos, []cloudprovider.NodeGroup{ng1})
	cache.computeAll(ctx)
	podGroups, found = cache.Get(context.Background(), "ng1")
	assert.True(t, found)
	assert.Len(t, podGroups, 3)
	assert.Equal(t, 1, cache.evaluations)
	assert.Empty(t, cache.partial)
	for _, eg := range egs {
		if eg.Pods[0].Name == "too-big" {
			assert.False(t, eg.Schedulable)
			assert.Contains(t, eg.SchedulingErrors, "ng1")
		} else {
			assert.True(t, eg.Schedulable)
			assert.Equal(t, []string{"ng1"}, eg.SchedulableGroups)
		}
	}
}

func TestSchedulablePodGroupsCachePartialResults(t *testing.T) {
	env := newLazyTestEnv(t, []lazyTestNodeGroup{
		{id: "ng1", cpu: 1000, mem: 1000, size: 1, max: 10},
	}, nil, 0)
	ng1 := env.provider.GetNodeGroup("ng1")
	egs := equivalence.BuildPodGroups([]*apiv1.Pod{
		utilstest.BuildTestPod("fits1", 500, 0),
		utilstest.BuildTestPod("too-big", 5000, 0),
		utilstest.BuildTestPod("fits2", 400, 0),
	})
	cache := newSchedulablePodGroupsCache(env.orchestrator, egs, env.nodeInfos, []cloudprovider.NodeGroup{ng1})

	// ng1 is partially evaluated: the context is done after two pod groups were checked.
	ctx, cancel := context.WithCancel(context.Background())
	env.snapshot.onCheck = func(id string, count int) {
		if id == "ng1" && count == 2 {
			cancel()
		}
	}
	_, found := cache.Get(ctx, "ng1")
	assert.True(t, found)
	evaluated := cache.partial["ng1"]
	assert.Len(t, evaluated, 2)

	// Only pod groups which were evaluated against ng1 count, and only the ones which fit it fit a
	// partially evaluated node group. Pod groups are evaluated in their (random) order, so which
	// ones were evaluated is only known from the cache.
	evaluatedOn, fits := cache.partialResults()
	for _, eg := range egs {
		name := eg.Pods[0].Name
		wantEvaluatedOn := 0
		if evaluated[eg] {
			wantEvaluatedOn = 1
		}
		assert.Equal(t, wantEvaluatedOn, evaluatedOn[eg], name)
		assert.Equal(t, evaluated[eg] && name != "too-big", fits[eg], name)
	}
}
