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

package reconciler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	bufferslisters "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/listers/autoscaling.x-k8s.io/v1beta1"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	appsv1listers "k8s.io/client-go/listers/apps/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/common"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	cbmetrics "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

type resolverFunc func(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error)

func (f resolverFunc) Resolve(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error) {
	return f(ctx, buffer)
}

type fakePodResolverFunc func(ctx context.Context, namespace string, template *corev1.PodTemplateSpec) (*corev1.Pod, error)

func (f fakePodResolverFunc) Resolve(ctx context.Context, namespace string, template *corev1.PodTemplateSpec) (*corev1.Pod, error) {
	return f(ctx, namespace, template)
}

func newTestSourcePodTemplate(name string, limits corev1.ResourceList) *corev1.PodTemplate {
	return testutil.NewPodTemplate(
		testutil.WithPodTemplateName(name),
		testutil.WithNamespace[*corev1.PodTemplate]("default"),
		func(pt *corev1.PodTemplate) {
			pt.Template.Spec.Containers = []corev1.Container{
				{
					Name:  "app",
					Image: "pause",
					Resources: corev1.ResourceRequirements{
						Limits: limits,
					},
				},
			}
		},
	)
}

func newReadyConditionAt(status metav1.ConditionStatus, reason, msg string, t metav1.Time) metav1.Condition {
	return metav1.Condition{
		Type:               capacitybuffer.ReadyForProvisioningCondition,
		Status:             status,
		Reason:             reason,
		Message:            msg,
		LastTransitionTime: t,
	}
}

func newSyncBufferLister(t *testing.T, buffers ...*v1beta1.CapacityBuffer) (cache.Indexer, bufferslisters.CapacityBufferLister) {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, b := range buffers {
		if err := indexer.Add(b.DeepCopy()); err != nil {
			t.Fatalf("indexer.Add(%s) failed: %v", b.Name, err)
		}
	}
	return indexer, bufferslisters.NewCapacityBufferLister(indexer)
}

func newSyncDeploymentLister(t *testing.T, deployments ...*appsv1.Deployment) appsv1listers.DeploymentLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, d := range deployments {
		if err := indexer.Add(d.DeepCopy()); err != nil {
			t.Fatalf("indexer.Add(%s) failed: %v", d.Name, err)
		}
	}
	return appsv1listers.NewDeploymentLister(indexer)
}

func newSyncReplicaSetLister(t *testing.T, replicaSets ...*appsv1.ReplicaSet) appsv1listers.ReplicaSetLister {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
	})
	for _, rs := range replicaSets {
		if err := indexer.Add(rs.DeepCopy()); err != nil {
			t.Fatalf("indexer.Add(%s) failed: %v", rs.Name, err)
		}
	}
	return appsv1listers.NewReplicaSetLister(indexer)
}

func TestReconciler_SkipsUnhandledAndNilBuffers(t *testing.T) {
	fakeK8s := fakeclient.NewSimpleClientset()
	client, err := cbclient.NewCapacityBufferClient(nil, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}

	rec := New(client, Options{
		FakePodResolver: fakepods.NewDefaultingResolver(),
	})

	unhandled := testutil.NewBuffer(
		testutil.WithName("b-unhandled"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
	)
	wantStatus := *unhandled.Status.DeepCopy()

	_, errs := rec.reconcileBuffers(t.Context(), []*v1beta1.CapacityBuffer{nil, unhandled})
	if len(errs) != 0 {
		t.Fatalf("reconcileBuffers([nil, b-unhandled]) errors = %v, want none", errs)
	}
	if !apiequality.Semantic.DeepEqual(wantStatus, unhandled.Status) {
		t.Errorf("reconcileBuffers([nil, b-unhandled]) mutated status (-want +got):\n%s", cmp.Diff(wantStatus, unhandled.Status))
	}
}

func TestReconciler_CustomResolverEmptyPodTemplateSpecReturnsError(t *testing.T) {
	fakeK8s := fakeclient.NewSimpleClientset()
	client, err := cbclient.NewCapacityBufferClient(nil, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}

	rec := New(client, Options{})
	rec.resolvers = []resolver{
		resolverFunc(func(context.Context, *v1beta1.CapacityBuffer) (*resolvedSpec, error) {
			return &resolvedSpec{PodTemplateSpec: nil}, nil
		}),
	}

	buf := testutil.NewBuffer(
		testutil.WithName("b-empty-spec"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithReplicas(1),
		testutil.WithActiveProvisioningStrategy(),
	)

	managed, errs := rec.reconcileBuffers(t.Context(), []*v1beta1.CapacityBuffer{buf})
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "empty pod template spec") {
		t.Fatalf("reconcileBuffers([b-empty-spec]) errors = %v, want error containing %q", errs, "empty pod template spec")
	}
	if len(managed) != 0 {
		t.Errorf("reconcileBuffers([b-empty-spec]) managedTemplates = %v, want empty", managed)
	}
	cond := meta.FindStatusCondition(buf.Status.Conditions, capacitybuffer.ReadyForProvisioningCondition)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		t.Errorf("reconcileBuffers([b-empty-spec]) ReadyForProvisioning = %+v, want False", cond)
	}
}

func TestReconciler_NamespaceReconcile(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	fakeClock := testingclock.NewFakeClock(now)
	sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	quota := testutil.NewResourceQuota(
		testutil.WithResourceQuotaName("cpu-quota"),
		testutil.WithNamespace[*corev1.ResourceQuota]("default"),
		testutil.WithResourceQuotaHard(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}),
	)

	olderBuf := testutil.NewBuffer(
		testutil.WithName("b-older"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
		testutil.WithReplicas(2),
		testutil.WithActiveProvisioningStrategy(),
	)
	olderBuf.UID = "uid-older"
	olderBuf.CreationTimestamp = metav1.NewTime(now.Add(-2 * time.Minute))

	newerBuf := testutil.NewBuffer(
		testutil.WithName("b-newer"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
		testutil.WithReplicas(3),
		testutil.WithActiveProvisioningStrategy(),
	)
	newerBuf.UID = "uid-newer"
	newerBuf.CreationTimestamp = metav1.NewTime(now.Add(-1 * time.Minute))

	otherStrategy := "other.strategy"
	filteredOutBuf := testutil.NewBuffer(
		testutil.WithName("b-other"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
		testutil.WithReplicas(1),
	)
	filteredOutBuf.UID = "uid-other"
	filteredOutBuf.Spec.ProvisioningStrategy = &otherStrategy

	fakeBuffers := buffersfake.NewSimpleClientset(olderBuf, newerBuf, filteredOutBuf)
	fakeK8s := fakeclient.NewSimpleClientset(sourcePT, quota)

	// Track Get calls for managed PodTemplates; ensureManagedPodTemplate performs 1 lookup
	// before creating each template, while quota allocation should reuse the in-memory
	// template and perform 0 extra Get calls.
	managedPTGets := map[string]int{}
	fakeK8s.PrependReactor("get", "podtemplates", func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.GetAction).GetName()
		if common.HasManagedPodTemplateName(name) {
			managedPTGets[name]++
		}
		return false, nil, nil
	})

	statusUpdates := 0
	fakeBuffers.PrependReactor("update", "capacitybuffers", func(k8stesting.Action) (bool, runtime.Object, error) {
		statusUpdates++
		return false, nil, nil
	})

	indexer, bufferLister := newSyncBufferLister(t, olderBuf, newerBuf, filteredOutBuf)
	client, err := cbclient.NewCapacityBufferClient(fakeBuffers, fakeK8s, bufferLister, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}

	recCache := cbmetrics.NewReconciliationCache()
	rec := New(client, Options{
		FakePodResolver:     fakepods.NewDefaultingResolver(),
		Strategies:          []string{capacitybuffer.ActiveProvisioningStrategy, ""},
		Clock:               fakeClock,
		ReconciliationCache: recCache,
	})

	if err := rec.Reconcile(t.Context(), "default"); err != nil {
		t.Fatalf("Reconcile(default) returned unexpected error: %v", err)
	}

	if statusUpdates != 2 {
		t.Errorf("Reconcile(default) status updates = %d, want 2 (filtered-out buffer skipped)", statusUpdates)
	}
	for _, name := range []string{common.ManagedPodTemplateName(olderBuf.UID), common.ManagedPodTemplateName(newerBuf.UID)} {
		if managedPTGets[name] != 1 {
			t.Errorf("managed PodTemplate %q Get count = %d, want 1 (quota allocator must reuse in-memory template)", name, managedPTGets[name])
		}
	}

	gotOlder, err := fakeBuffers.AutoscalingV1beta1().CapacityBuffers("default").Get(t.Context(), "b-older", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get(b-older) failed: %v", err)
	}
	if gotOlder.Status.Replicas == nil || *gotOlder.Status.Replicas != 2 {
		t.Errorf("b-older Status.Replicas = %v, want 2", gotOlder.Status.Replicas)
	}
	if cond := meta.FindStatusCondition(gotOlder.Status.Conditions, capacitybuffer.LimitedByQuotasCondition); cond == nil || cond.Status != metav1.ConditionFalse {
		t.Errorf("b-older LimitedByQuotas = %+v, want False", cond)
	}

	gotNewer, err := fakeBuffers.AutoscalingV1beta1().CapacityBuffers("default").Get(t.Context(), "b-newer", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get(b-newer) failed: %v", err)
	}
	if gotNewer.Status.Replicas == nil || *gotNewer.Status.Replicas != 1 {
		t.Errorf("b-newer Status.Replicas = %v, want 1 (capped by cpu-quota)", gotNewer.Status.Replicas)
	}
	if cond := meta.FindStatusCondition(gotNewer.Status.Conditions, capacitybuffer.LimitedByQuotasCondition); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("b-newer LimitedByQuotas = %+v, want True", cond)
	}

	snapshot := recCache.Snapshot()
	for _, buf := range []*v1beta1.CapacityBuffer{gotOlder, gotNewer, filteredOutBuf} {
		ts, ok := snapshot[buf.UID]
		if !ok || !ts.Equal(now) {
			t.Errorf("ReconciliationCache.Snapshot()[%s] = (%v, %v), want (%v, true)", buf.UID, ts, ok, now)
		}
	}

	// Sync cache with persisted buffers and re-reconcile: steady state must perform 0 status writes.
	if err := indexer.Update(gotOlder.DeepCopy()); err != nil {
		t.Fatalf("indexer.Update(b-older) failed: %v", err)
	}
	if err := indexer.Update(gotNewer.DeepCopy()); err != nil {
		t.Fatalf("indexer.Update(b-newer) failed: %v", err)
	}
	statusUpdates = 0
	if err := rec.Reconcile(t.Context(), "default"); err != nil {
		t.Fatalf("second Reconcile(default) returned unexpected error: %v", err)
	}
	if statusUpdates != 0 {
		t.Errorf("steady-state Reconcile(default) status updates = %d, want 0", statusUpdates)
	}
}

func TestReconciler_ContextCancellationDoesNotMutateOrPersistStatus(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))

	newHealthyBuffer := func(name string) *v1beta1.CapacityBuffer {
		buf := testutil.NewBuffer(
			testutil.WithName(name),
			testutil.WithUID[*v1beta1.CapacityBuffer](types.UID(name+"-uid")),
			testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
			testutil.WithPodTemplateRef("src-pt"),
			testutil.WithReplicas(2),
			testutil.WithActiveProvisioningStrategy(),
		)
		buf.Status.PodTemplateRef = &v1beta1.LocalObjectRef{Name: common.ManagedPodTemplateName(buf.UID)}
		buf.Status.PodTemplateGeneration = new(int64(1))
		buf.Status.Replicas = new(int32(2))
		buf.Status.ProvisioningStrategy = new(capacitybuffer.ActiveProvisioningStrategy)
		buf.Status.Conditions = []metav1.Condition{
			newReadyConditionAt(metav1.ConditionTrue, capacitybuffer.AttributesSetSuccessfullyReason, "ready", t0),
		}
		return buf
	}

	tests := []struct {
		name             string
		preCancel        bool
		cancelInResolve  bool
		cancelInEnsurePT bool
		wantResolveCalls int
	}{
		{
			name:             "pre_canceled_context",
			preCancel:        true,
			wantResolveCalls: 0,
		},
		{
			name:             "canceled_during_fake_pod_resolve",
			cancelInResolve:  true,
			wantResolveCalls: 1,
		},
		{
			name:             "canceled_during_ensure_pod_template",
			cancelInEnsurePT: true,
			wantResolveCalls: 1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.preCancel {
				cancel()
			}

			sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
			b1 := newHealthyBuffer("b1")
			b2 := newHealthyBuffer("b2")
			wantB1Status := *b1.Status.DeepCopy()
			wantB2Status := *b2.Status.DeepCopy()

			fakeBuffers := buffersfake.NewSimpleClientset(b1, b2)
			statusUpdates := 0
			fakeBuffers.PrependReactor("update", "capacitybuffers", func(k8stesting.Action) (bool, runtime.Object, error) {
				statusUpdates++
				return false, nil, nil
			})

			fakeK8s := fakeclient.NewSimpleClientset(sourcePT)
			if tc.cancelInEnsurePT {
				fakeK8s.PrependReactor("create", "podtemplates", func(k8stesting.Action) (bool, runtime.Object, error) {
					cancel()
					return true, nil, context.Canceled
				})
			}

			_, bufferLister := newSyncBufferLister(t, b1, b2)
			client, err := cbclient.NewCapacityBufferClient(fakeBuffers, fakeK8s, bufferLister, nil, nil, nil, nil, nil, nil, nil, nil)
			if err != nil {
				t.Fatalf("NewCapacityBufferClient() failed: %v", err)
			}

			resolveCalls := 0
			defaultResolver := fakepods.NewDefaultingResolver()
			fakePodResolver := fakePodResolverFunc(func(callCtx context.Context, ns string, tmpl *corev1.PodTemplateSpec) (*corev1.Pod, error) {
				resolveCalls++
				if tc.cancelInResolve {
					cancel()
					return nil, context.Canceled
				}
				return defaultResolver.Resolve(callCtx, ns, tmpl)
			})

			rec := New(client, Options{
				FakePodResolver: fakePodResolver,
				Strategies:      []string{capacitybuffer.ActiveProvisioningStrategy, ""},
			})

			err = rec.Reconcile(ctx, "default")
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Reconcile() error = %v, want context.Canceled", err)
			}
			if resolveCalls != tc.wantResolveCalls {
				t.Errorf("fakePodResolver calls = %d, want %d", resolveCalls, tc.wantResolveCalls)
			}
			if statusUpdates != 0 {
				t.Errorf("status updates on canceled context = %d, want 0", statusUpdates)
			}

			for name, want := range map[string]v1beta1.CapacityBufferStatus{"b1": wantB1Status, "b2": wantB2Status} {
				got, getErr := fakeBuffers.AutoscalingV1beta1().CapacityBuffers("default").Get(t.Context(), name, metav1.GetOptions{})
				if getErr != nil {
					t.Fatalf("Get(%s) failed: %v", name, getErr)
				}
				if !apiequality.Semantic.DeepEqual(want, got.Status) {
					t.Errorf("%s status mutated on canceled context (-want +got):\n%s", name, cmp.Diff(want, got.Status))
				}
			}
		})
	}
}

func TestReconciler_PerRequestTimeoutMarksNotReadyWithoutFlippingLimitedByQuotas(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithUID[*v1beta1.CapacityBuffer]("uid-b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
		testutil.WithReplicas(5),
		testutil.WithActiveProvisioningStrategy(),
	)
	managedPT := podTemplateFromSpec(&sourcePT.Template, buf)
	quota := testutil.NewResourceQuota(
		testutil.WithResourceQuotaName("cpu-quota"),
		testutil.WithNamespace[*corev1.ResourceQuota]("default"),
		testutil.WithResourceQuotaHard(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}),
	)
	buf.Status.PodTemplateRef = &v1beta1.LocalObjectRef{Name: managedPT.Name}
	buf.Status.PodTemplateGeneration = new(int64(1))
	buf.Status.Replicas = new(int32(2))
	buf.Status.ProvisioningStrategy = new(capacitybuffer.ActiveProvisioningStrategy)
	buf.Status.Conditions = []metav1.Condition{
		newReadyConditionAt(metav1.ConditionTrue, capacitybuffer.AttributesSetSuccessfullyReason, "ready", t0),
		{
			Type:               capacitybuffer.LimitedByQuotasCondition,
			Status:             metav1.ConditionTrue,
			Reason:             capacitybuffer.LimitedByQuotasReason,
			Message:            "Buffer replicas limited from 5 to 2 due to quotas: cpu-quota",
			LastTransitionTime: t0,
		},
	}

	fakeBuffers := buffersfake.NewSimpleClientset(buf)
	fakeK8s := fakeclient.NewSimpleClientset(sourcePT, managedPT, quota)
	_, bufferLister := newSyncBufferLister(t, buf)
	client, err := cbclient.NewCapacityBufferClient(fakeBuffers, fakeK8s, bufferLister, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}

	rec := New(client, Options{
		FakePodResolver: fakePodResolverFunc(func(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
			return nil, context.DeadlineExceeded
		}),
		Strategies: []string{capacitybuffer.ActiveProvisioningStrategy, ""},
	})

	if err := rec.Reconcile(t.Context(), "default"); err == nil {
		t.Fatalf("Reconcile(default) = nil, want error on per-request timeout")
	}

	got, err := fakeBuffers.AutoscalingV1beta1().CapacityBuffers("default").Get(t.Context(), "b1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get(b1) failed: %v", err)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, capacitybuffer.ReadyForProvisioningCondition)
	if readyCond == nil || readyCond.Status != metav1.ConditionFalse {
		t.Errorf("ReadyForProvisioning = %+v, want False", readyCond)
	}
	quotaCond := meta.FindStatusCondition(got.Status.Conditions, capacitybuffer.LimitedByQuotasCondition)
	if quotaCond == nil || quotaCond.Status != metav1.ConditionTrue {
		t.Errorf("LimitedByQuotas = %+v, want unchanged True", quotaCond)
	}
}
