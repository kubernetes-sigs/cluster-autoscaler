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
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	scalefake "k8s.io/client-go/scale/fake"
	k8stesting "k8s.io/client-go/testing"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

func TestPodTemplateRefResolver_NilRefReturnsUnhandled(t *testing.T) {
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newPodTemplateRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(testutil.WithName("b1"), testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"))

	got, err := res.Resolve(t.Context(), buf)
	if err != nil || got != nil {
		t.Fatalf("Resolve(nil PodTemplateRef) = (%+v, %v), want (nil, nil)", got, err)
	}
}

func TestPodTemplateRefResolver_RejectsManagedPodTemplateName(t *testing.T) {
	managedPT := newTestSourcePodTemplate("capacitybuffer-other-uid-managed-pod-template", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(managedPT), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	fakePodCalls := 0
	res := newPodTemplateRefResolver(client, fakePodResolverFunc(func(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
		fakePodCalls++
		return nil, errors.New("should not call fakePodResolver for managed podTemplateRef")
	}))
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef(managedPT.Name),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || !errors.Is(err, errManagedPodTemplateRef) {
		t.Fatalf("Resolve(%q) = (%+v, %v), want (nil, %v)", managedPT.Name, got, err, errManagedPodTemplateRef)
	}
	if fakePodCalls != 0 {
		t.Errorf("fakePodResolver calls = %d, want 0", fakePodCalls)
	}
}

func TestPodTemplateRefResolver_NilFakePodResolverReturnsError(t *testing.T) {
	sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(sourcePT), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newPodTemplateRefResolver(client, nil)
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || err == nil || !strings.Contains(err.Error(), "fake pod resolver is not configured") {
		t.Fatalf("Resolve(nil fakePodResolver) = (%+v, %v), want fake pod resolver error", got, err)
	}
}

func TestPodTemplateRefResolver_MissingSourcePodTemplateReturnsNotFound(t *testing.T) {
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newPodTemplateRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("missing-pt"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || !apierrors.IsNotFound(err) {
		t.Fatalf("Resolve(missing-pt) = (%+v, %v), want (nil, NotFound)", got, err)
	}
}

func TestPodTemplateRefResolver_WrapsFakePodResolverError(t *testing.T) {
	errFakePod := errors.New("dry-run rejected pod")
	sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(sourcePT), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newPodTemplateRefResolver(client, fakePodResolverFunc(func(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
		return nil, errFakePod
	}))
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || !errors.Is(err, errFakePod) {
		t.Fatalf("Resolve(src-pt) = (%+v, %v), want (nil, wrapping %v)", got, err, errFakePod)
	}
}

func TestPodTemplateRefResolver_StripsServiceAccountVolume(t *testing.T) {
	sourcePT := newTestSourcePodTemplate("src-pt", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")})
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(sourcePT), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newPodTemplateRefResolver(client, fakePodResolverFunc(func(_ context.Context, _ string, tmpl *corev1.PodTemplateSpec) (*corev1.Pod, error) {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "web"}},
			Spec:       *tmpl.Spec.DeepCopy(),
		}
		p.Spec.Volumes = []corev1.Volume{{Name: "data"}, {Name: "kube-api-access-xyz"}}
		return p, nil
	}))
	buf := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithPodTemplateRef("src-pt"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if err != nil {
		t.Fatalf("Resolve(src-pt) unexpected error: %v", err)
	}
	if got == nil || got.PodTemplateSpec == nil {
		t.Fatalf("Resolve(src-pt) = %+v, want non-nil PodTemplateSpec", got)
	}
	if got.ScalableReplicas != nil {
		t.Errorf("Resolve(src-pt) ScalableReplicas = %v, want nil", *got.ScalableReplicas)
	}
	wantVolumes := []corev1.Volume{{Name: "data"}}
	if diff := cmp.Diff(wantVolumes, got.PodTemplateSpec.Spec.Volumes); diff != "" {
		t.Errorf("Resolve(src-pt) Volumes diff (-want +got):\n%s", diff)
	}
}

func TestScalableRefResolver_NilRefReturnsUnhandled(t *testing.T) {
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(testutil.WithName("b1"), testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"))

	got, err := res.Resolve(t.Context(), buf)
	if err != nil || got != nil {
		t.Fatalf("Resolve(nil ScalableRef) = (%+v, %v), want (nil, nil)", got, err)
	}
}

func TestScalableRefResolver_LivePodResolutionSkipsFakePodResolver(t *testing.T) {
	gv := schema.GroupVersion{Group: "example.io", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("Widget"), meta.RESTScopeNamespace)

	fakeScale := &scalefake.FakeScaleClient{}
	fakeScale.AddReactor("get", "widgets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &autoscalingv1.Scale{
			ObjectMeta: metav1.ObjectMeta{Name: "my-widget", Namespace: "default"},
			Status: autoscalingv1.ScaleStatus{
				Replicas: 4,
				Selector: "app=widget",
			},
		}, nil
	})

	olderPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "widget-old",
			Namespace:         "default",
			Labels:            map[string]string{"app": "widget"},
			CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)),
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-old",
			Containers: []corev1.Container{{Name: "app", Image: "widget:v1"}},
		},
	}
	newerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "widget-new",
			Namespace:         "default",
			Labels:            map[string]string{"app": "widget"},
			CreationTimestamp: metav1.NewTime(time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)),
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-new",
			Containers: []corev1.Container{{Name: "app", Image: "widget:v2"}},
		},
	}

	fakeK8s := fakeclient.NewSimpleClientset(olderPod, newerPod)
	client, err := cbclient.NewCapacityBufferClient(nil, fakeK8s, nil, nil, nil, nil, nil, nil, nil, fakeScale, mapper)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}

	fakePodCalls := 0
	res := newScalableRefResolver(client, fakePodResolverFunc(func(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
		fakePodCalls++
		return nil, errors.New("should not call fakePodResolver when live pod exists")
	}))

	buf := testutil.NewBuffer(
		testutil.WithName("b-widget"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("example.io", "Widget", "my-widget"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if err != nil {
		t.Fatalf("Resolve(live Widget) unexpected error: %v", err)
	}
	if fakePodCalls != 0 {
		t.Errorf("fakePodResolver calls = %d, want 0", fakePodCalls)
	}
	if got == nil || got.PodTemplateSpec == nil {
		t.Fatalf("Resolve(live Widget) = %+v, want non-nil PodTemplateSpec", got)
	}
	if got.ScalableReplicas == nil || *got.ScalableReplicas != 4 {
		t.Errorf("Resolve(live Widget) ScalableReplicas = %v, want 4", got.ScalableReplicas)
	}
	if got.PodTemplateSpec.Spec.NodeName != "" {
		t.Errorf("Resolve(live Widget) NodeName = %q, want empty", got.PodTemplateSpec.Spec.NodeName)
	}
	if len(got.PodTemplateSpec.Spec.Containers) != 1 || got.PodTemplateSpec.Spec.Containers[0].Image != "widget:v2" {
		t.Errorf("Resolve(live Widget) containers = %+v, want newest pod image widget:v2", got.PodTemplateSpec.Spec.Containers)
	}
}

func TestScalableRefResolver_UnsupportedKindReturnsError(t *testing.T) {
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(
		testutil.WithName("b-unsupported"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("example.io", "Unsupported", "obj"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || err == nil {
		t.Fatalf("Resolve(Unsupported) = (%+v, %v), want error", got, err)
	}
	if !strings.Contains(err.Error(), "example.io/Unsupported") {
		t.Errorf("Resolve(Unsupported) error = %q, want kind %q", err.Error(), "example.io/Unsupported")
	}
}

func TestScalableRefResolver_MissingObjectWithLivePodErrorReportsBoth(t *testing.T) {
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, newSyncDeploymentLister(t), nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(
		testutil.WithName("b-missing-deploy"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("apps", "Deployment", "missing-deploy"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || err == nil {
		t.Fatalf("Resolve(missing-deploy) = (%+v, %v), want error", got, err)
	}
	if !strings.Contains(err.Error(), "failed to resolve live pod") || !strings.Contains(err.Error(), "failed to resolve scalable object") {
		t.Errorf("Resolve(missing-deploy) error = %q, want both live pod and scalable object errors", err.Error())
	}
}

func TestScalableRefResolver_MissingObjectWithoutLivePodErrorReportsScalableError(t *testing.T) {
	gv := schema.GroupVersion{Group: "apps", Version: "v1"}
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.Add(gv.WithKind("Deployment"), meta.RESTScopeNamespace)

	fakeScale := &scalefake.FakeScaleClient{}
	fakeScale.AddReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &autoscalingv1.Scale{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-deploy", Namespace: "default"},
			Status:     autoscalingv1.ScaleStatus{Replicas: 0, Selector: "app=none"},
		}, nil
	})

	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, newSyncDeploymentLister(t), nil, fakeScale, mapper)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, fakepods.NewDefaultingResolver())
	buf := testutil.NewBuffer(
		testutil.WithName("b-missing-deploy"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("apps", "Deployment", "missing-deploy"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || err == nil {
		t.Fatalf("Resolve(missing-deploy) = (%+v, %v), want error", got, err)
	}
	if strings.Contains(err.Error(), "failed to resolve live pod") {
		t.Errorf("Resolve(missing-deploy) error = %q, did not expect live pod error", err.Error())
	}
	if !strings.Contains(err.Error(), "failed to resolve scalable object") || !apierrors.IsNotFound(err) {
		t.Errorf("Resolve(missing-deploy) error = %v, want wrapped NotFound scalable object error", err)
	}
}

func TestScalableRefResolver_NilFakePodResolverReturnsError(t *testing.T) {
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(2)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "pause"}},
				},
			},
		},
	}
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, newSyncDeploymentLister(t, deploy), nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, nil)
	buf := testutil.NewBuffer(
		testutil.WithName("b-deploy"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("apps", "Deployment", "web"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || err == nil || !strings.Contains(err.Error(), "fake pod resolver is not configured") {
		t.Fatalf("Resolve(nil fakePodResolver) = (%+v, %v), want fake pod resolver error", got, err)
	}
}

func TestScalableRefResolver_WrapsFakePodResolverError(t *testing.T) {
	errFakePod := errors.New("dry-run failed for scalable object")
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: new(int32(2)),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "app", Image: "pause"}},
				},
			},
		},
	}
	client, err := cbclient.NewCapacityBufferClient(nil, fakeclient.NewSimpleClientset(), nil, nil, nil, nil, nil, newSyncDeploymentLister(t, deploy), nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() failed: %v", err)
	}
	res := newScalableRefResolver(client, fakePodResolverFunc(func(context.Context, string, *corev1.PodTemplateSpec) (*corev1.Pod, error) {
		return nil, errFakePod
	}))
	buf := testutil.NewBuffer(
		testutil.WithName("b-deploy"),
		testutil.WithNamespace[*v1beta1.CapacityBuffer]("default"),
		testutil.WithScalableRef("apps", "Deployment", "web"),
	)

	got, err := res.Resolve(t.Context(), buf)
	if got != nil || !errors.Is(err, errFakePod) {
		t.Fatalf("Resolve(web) = (%+v, %v), want (nil, wrapping %v)", got, err, errFakePod)
	}
}
