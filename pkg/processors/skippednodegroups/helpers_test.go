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
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	clocktesting "k8s.io/utils/clock/testing"
	testprovider "sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
	. "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

type skipReason string

func (r skipReason) Reasons() []string { return []string{string(r)} }

var (
	backoffReason = skipReason("in backoff after failed scale-up")
	maxSizeReason = skipReason("max node group size reached")
)

const (
	smallNodeGroup   = "ng-small"
	bigNodeGroup     = "ng-big"
	taintedNodeGroup = "ng-tainted"
	noTemplateGroup  = "ng-no-template"
)

type testNodeGroup struct {
	id       string
	reason   status.Reasons
	template *apiv1.Node // nil means no template NodeInfo
}

func ngSmall() testNodeGroup {
	return testNodeGroup{
		id:       smallNodeGroup,
		reason:   backoffReason,
		template: templateNode("small-template", 1000, 1000, nil, nil),
	}
}

func ngBig() testNodeGroup {
	return testNodeGroup{
		id:       bigNodeGroup,
		reason:   maxSizeReason,
		template: templateNode("big-template", 8000, 8000, map[string]string{"tier": "big"}, nil),
	}
}

func ngTainted() testNodeGroup {
	return testNodeGroup{
		id:       taintedNodeGroup,
		reason:   backoffReason,
		template: templateNode("tainted-template", 8000, 8000, nil, []apiv1.Taint{{Key: "dedicated", Value: "x", Effect: apiv1.TaintEffectNoSchedule}}),
	}
}

type mockTemplateNodeInfoRegistry struct {
	nodeInfos map[string]*framework.NodeInfo
}

func (r *mockTemplateNodeInfoRegistry) GetNodeInfo(id string) (*framework.NodeInfo, bool) {
	ni, ok := r.nodeInfos[id]
	return ni, ok
}

func (r *mockTemplateNodeInfoRegistry) GetNodeInfos() map[string]*framework.NodeInfo {
	return maps.Clone(r.nodeInfos)
}

func (r *mockTemplateNodeInfoRegistry) Recompute(context.Context, *ca_context.AutoscalingContext, []*apiv1.Node, []*appsv1.DaemonSet, taints.TaintConfig, time.Time) errors.AutoscalerError {
	return nil
}

func (r *mockTemplateNodeInfoRegistry) setTemplate(nodeGroup string, node *apiv1.Node) {
	r.nodeInfos[nodeGroup] = framework.NewTestNodeInfo(node)
}

func newTestEvaluator(t *testing.T) *Evaluator {
	t.Helper()
	eval, _ := newTestEvaluatorWithClock(t, nil)
	return eval
}

func newTestEvaluatorWithClock(t *testing.T, modify func(*EvaluatorOptions)) (*Evaluator, *clocktesting.FakePassiveClock) {
	t.Helper()
	fakeClock := clocktesting.NewFakePassiveClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	opts := DefaultEvaluatorOptions()
	opts.Clock = fakeClock
	opts.PairsPerSecond = 0 // Unlimited: tests should not depend on the rate limiter.
	if modify != nil {
		modify(&opts)
	}
	return NewEvaluator(framework.NewTestFrameworkHandleOrDie(t), opts), fakeClock
}

func advanceClock(c *clocktesting.FakePassiveClock, d time.Duration) {
	c.SetTime(c.Now().Add(d))
}

func cachedVerdictKeys(eval *Evaluator) []verdictKey {
	eval.verdicts.mu.Lock()
	defer eval.verdicts.mu.Unlock()
	keys := make([]verdictKey, 0, len(eval.verdicts.cache))
	for k := range eval.verdicts.cache {
		keys = append(keys, k)
	}
	return keys
}

// newTestContext builds an AutoscalingContext with the feature enabled, a test cloud provider,
// a mock TemplateNodeInfoRegistry, and a skipped map containing every provided node group.
func newTestContext(nodeGroups ...testNodeGroup) (*ca_context.AutoscalingContext, map[string]status.Reasons, *mockTemplateNodeInfoRegistry) {
	provider := testprovider.NewTestCloudProviderBuilder().Build()
	registry := &mockTemplateNodeInfoRegistry{nodeInfos: map[string]*framework.NodeInfo{}}
	skipped := make(map[string]status.Reasons, len(nodeGroups))
	for _, ng := range nodeGroups {
		provider.AddNodeGroup(ng.id, 0, 10, 0)
		skipped[ng.id] = ng.reason
		if ng.template != nil {
			registry.setTemplate(ng.id, ng.template)
		}
	}
	ctx := &ca_context.AutoscalingContext{
		AutoscalingOptions:       config.AutoscalingOptions{ScaleUpSimulationForSkippedNodeGroupsEnabled: true},
		CloudProvider:            provider,
		TemplateNodeInfoRegistry: registry,
	}
	return ctx, skipped, registry
}

// buildScaleUpStatus builds a ScaleUpStatus with every remaining pod referencing the given skipped map.
func buildScaleUpStatus(ctx *ca_context.AutoscalingContext, skipped map[string]status.Reasons, pods ...*apiv1.Pod) *status.ScaleUpStatus {
	st := &status.ScaleUpStatus{
		Result:               status.ScaleUpNoOptionsAvailable,
		ConsideredNodeGroups: ctx.CloudProvider.NodeGroups(context.Background()),
	}
	for _, pod := range pods {
		st.PodsRemainUnschedulable = append(st.PodsRemainUnschedulable, status.NoScaleUpInfo{
			Pod:                pod,
			RejectedNodeGroups: map[string]status.Reasons{},
			SkippedNodeGroups:  skipped,
		})
	}
	return st
}

// assertAttribution checks that ns has exactly wantRejected (node group -> failing predicate)
// in RejectedNodeGroups (with pod-free cached errors) and every other node group of skipped in
// SkippedNodeGroups.
func assertAttribution(t *testing.T, ns status.NoScaleUpInfo, skipped map[string]status.Reasons, wantRejected map[string]string, msgAndArgs ...any) {
	t.Helper()
	wantSkipped := make(map[string]status.Reasons, len(skipped))
	for ng, reason := range skipped {
		if _, isRejected := wantRejected[ng]; !isRejected {
			wantSkipped[ng] = reason
		}
	}
	assert.Equal(t, wantSkipped, ns.SkippedNodeGroups, msgAndArgs...)
	assert.Equal(t, wantRejected, failingPredicates(t, ns.RejectedNodeGroups), msgAndArgs...)
	for ng := range wantRejected {
		assertPodFree(t, ns.RejectedNodeGroups[ng], []*apiv1.Pod{ns.Pod}, msgAndArgs...)
	}
}

// assertPodFree checks that a rejection served from the cache keeps its reasons but no longer
// references the pod it was evaluated for, which would show up as the pod's name in Error(): cached
// verdicts are shared by all pods of a group and must not pin a pod in memory.
func assertPodFree(t *testing.T, reason status.Reasons, pods []*apiv1.Pod, msgAndArgs ...any) {
	t.Helper()
	schedErr, ok := reason.(clustersnapshot.SchedulingError)
	if !assert.True(t, ok, "expected a SchedulingError, got %T", reason) {
		return
	}
	assert.NotEmpty(t, schedErr.Reasons(), msgAndArgs...)
	for _, pod := range pods {
		assert.NotContains(t, schedErr.Error(), pod.Name, msgAndArgs...)
	}
}

func assertGroupsShareMaps(t *testing.T, st *status.ScaleUpStatus) {
	t.Helper()
	firstByController := map[string]status.NoScaleUpInfo{}
	for _, ns := range st.PodsRemainUnschedulable {
		if len(ns.Pod.OwnerReferences) == 0 {
			continue
		}
		controller := string(ns.Pod.OwnerReferences[0].UID)
		first, found := firstByController[controller]
		if !found {
			firstByController[controller] = ns
			continue
		}
		assert.Equal(t, fmt.Sprintf("%p", first.SkippedNodeGroups), fmt.Sprintf("%p", ns.SkippedNodeGroups), "pods of one group should share the skipped map")
		assert.Equal(t, fmt.Sprintf("%p", first.RejectedNodeGroups), fmt.Sprintf("%p", ns.RejectedNodeGroups), "pods of one group should share the rejected map")
	}
}

func templateNode(name string, millicpu, mem int64, labels map[string]string, taints []apiv1.Taint) *apiv1.Node {
	node := BuildTestNode(name, millicpu, mem*1024*1024)
	SetNodeReadyState(node, true, time.Time{})
	for k, v := range labels {
		node.Labels[k] = v
	}
	node.Spec.Taints = taints
	return node
}

func smallPod(name string) *apiv1.Pod {
	return BuildTestPod(name, 500, 100*1024*1024, MarkUnschedulable(), WithControllerOwnerRef("small-rs", "ReplicaSet", "small-rs-uid"))
}

func bigPod(name string) *apiv1.Pod {
	return BuildTestPod(name, 4000, 100*1024*1024, MarkUnschedulable(), WithControllerOwnerRef("big-rs", "ReplicaSet", "big-rs-uid"))
}

func selectorPod(name string) *apiv1.Pod {
	pod := BuildTestPod(name, 500, 100*1024*1024, MarkUnschedulable(), WithControllerOwnerRef("selector-rs", "ReplicaSet", "selector-rs-uid"))
	pod.Spec.NodeSelector = map[string]string{"tier": "big"}
	return pod
}

// affinityPod is a small pod without a controller that requires another pod (app=db) on its node.
func affinityPod(name string) *apiv1.Pod {
	return BuildTestPod(name, 500, 100*1024*1024, MarkUnschedulable(), WithPodAffinity(map[string]string{"app": "db"}, apiv1.LabelHostname))
}

func failingPredicates(t *testing.T, rejected map[string]status.Reasons) map[string]string {
	t.Helper()
	if len(rejected) == 0 {
		return nil
	}
	out := make(map[string]string, len(rejected))
	for ng, reasons := range rejected {
		out[ng] = failingPredicate(t, reasons)
	}
	return out
}

func failingPredicate(t *testing.T, reasons status.Reasons) string {
	t.Helper()
	schedErr, ok := reasons.(clustersnapshot.SchedulingError)
	if !assert.True(t, ok, "expected a SchedulingError, got %T", reasons) {
		return ""
	}
	return schedErr.FailingPredicateName()
}
