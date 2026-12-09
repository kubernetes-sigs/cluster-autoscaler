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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	fakeclient "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

func TestPodTemplateFromSpec(t *testing.T) {
	longBufferName := strings.Repeat("a", 253)
	testCases := []struct {
		name   string
		pts    *corev1.PodTemplateSpec
		buffer *v1beta1.CapacityBuffer
		want   *corev1.PodTemplate
	}{
		{
			name: "basic_pod_template_spec",
			pts: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "foo"},
					Annotations: map[string]string{"anno": "bar"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c1"}},
				},
			},
			buffer: &v1beta1.CapacityBuffer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-buffer",
					Namespace: "test-ns",
					UID:       "123-uid",
				},
			},
			want: &corev1.PodTemplate{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "capacitybuffer-123-uid-managed-pod-template",
					Namespace: "test-ns",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: capacitybuffer.CapacityBufferApiVersion,
							Kind:       capacitybuffer.CapacityBufferKind,
							Name:       "test-buffer",
							UID:        "123-uid",
							Controller: ptr.To(true),
						},
					},
				},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels:      map[string]string{"app": "foo"},
						Annotations: map[string]string{"anno": "bar"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "c1"}},
					},
				},
			},
		},
		{
			name: "max_length_buffer_name_uses_uid",
			pts: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{"app": "foo"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c1"}},
				},
			},
			buffer: &v1beta1.CapacityBuffer{
				ObjectMeta: metav1.ObjectMeta{
					Name:      longBufferName,
					Namespace: "test-ns",
					UID:       "11111111-2222-3333-4444-555555555555",
				},
			},
			want: &corev1.PodTemplate{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "capacitybuffer-11111111-2222-3333-4444-555555555555-managed-pod-template",
					Namespace: "test-ns",
					OwnerReferences: []metav1.OwnerReference{
						{
							APIVersion: capacitybuffer.CapacityBufferApiVersion,
							Kind:       capacitybuffer.CapacityBufferKind,
							Name:       longBufferName,
							UID:        "11111111-2222-3333-4444-555555555555",
							Controller: ptr.To(true),
						},
					},
				},
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{"app": "foo"},
					},
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{Name: "c1"}},
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := podTemplateFromSpec(tc.pts, tc.buffer)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("podTemplateFromSpec() diff (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPodTemplateSpecFromPod(t *testing.T) {
	testCases := []struct {
		name string
		pod  *corev1.Pod
		want *corev1.PodTemplateSpec
	}{
		{
			name: "pod without service account volumes",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "foo"},
					Annotations: map[string]string{"anno": "bar"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c1"}},
				},
			},
			want: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "foo"},
					Annotations: map[string]string{"anno": "bar"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "c1"}},
				},
			},
		},
		{
			name: "pod with service account volumes",
			pod: &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "foo"},
					Annotations: map[string]string{"anno": "bar"},
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{Name: "vol-1"},
						{Name: "kube-api-access-abcde"},
					},
					Containers: []corev1.Container{
						{
							Name: "c1",
							VolumeMounts: []corev1.VolumeMount{
								{Name: "vol-1", MountPath: "/vol-1"},
								{Name: "kube-api-access-abcde", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
							},
						},
					},
					InitContainers: []corev1.Container{
						{
							Name: "i1",
							VolumeMounts: []corev1.VolumeMount{
								{Name: "vol-1", MountPath: "/vol-1"},
								{Name: "kube-api-access-abcde", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"},
							},
						},
					},
				},
			},
			want: &corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{"app": "foo"},
					Annotations: map[string]string{"anno": "bar"},
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{
						{Name: "vol-1"},
					},
					Containers: []corev1.Container{
						{
							Name: "c1",
							VolumeMounts: []corev1.VolumeMount{
								{Name: "vol-1", MountPath: "/vol-1"},
							},
						},
					},
					InitContainers: []corev1.Container{
						{
							Name: "i1",
							VolumeMounts: []corev1.VolumeMount{
								{Name: "vol-1", MountPath: "/vol-1"},
							},
						},
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := podTemplateSpecFromPod(tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("podTemplateSpecFromPod() diff (-want +got):\n%s", diff)
			}
		})
	}
}

func newManagedPodTemplateFixture(t *testing.T) (*v1beta1.CapacityBuffer, *corev1.PodTemplateSpec, *corev1.PodTemplate, *corev1.PodTemplate) {
	t.Helper()
	buffer := testutil.NewBuffer(
		testutil.WithName("b1"),
		testutil.WithUID[*v1beta1.CapacityBuffer]("uid-1"),
	)
	spec := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{"app": "foo"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "c1", Image: "nginx"}},
		},
	}
	desired := podTemplateFromSpec(spec, buffer)
	unowned := desired.DeepCopy()
	unowned.OwnerReferences = nil
	return buffer, spec, desired, unowned
}

func TestEnsureManagedPodTemplate_CreatesWhenNotFound(t *testing.T) {
	buffer, spec, desired, _ := newManagedPodTemplateFixture(t)
	fakeBufs := buffersfake.NewSimpleClientset(buffer.DeepCopy())
	fakeK8s := fakeclient.NewSimpleClientset()
	cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}

	got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
	if err != nil {
		t.Fatalf("ensureManagedPodTemplate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(desired.OwnerReferences, got.OwnerReferences); diff != "" {
		t.Errorf("ensureManagedPodTemplate() OwnerReferences diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(desired.Template, got.Template); diff != "" {
		t.Errorf("ensureManagedPodTemplate() Template diff (-want +got):\n%s", diff)
	}
}

func TestEnsureManagedPodTemplate_SkipsUpdateWhenUnchanged(t *testing.T) {
	buffer, spec, desired, _ := newManagedPodTemplateFixture(t)
	fakeBufs := buffersfake.NewSimpleClientset(buffer.DeepCopy())
	fakeK8s := fakeclient.NewSimpleClientset(desired.DeepCopy())
	cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}
	fakeK8s.ClearActions()
	fakeBufs.ClearActions()

	got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
	if err != nil {
		t.Fatalf("ensureManagedPodTemplate() unexpected error: %v", err)
	}
	if got == nil {
		t.Fatalf("ensureManagedPodTemplate() = nil, want non-nil")
	}
	for _, action := range fakeK8s.Actions() {
		if action.GetVerb() == "update" || action.GetVerb() == "create" {
			t.Errorf("ensureManagedPodTemplate() performed unexpected write action: %+v", action)
		}
	}
	for _, action := range fakeBufs.Actions() {
		if action.GetVerb() == "get" {
			t.Errorf("ensureManagedPodTemplate() performed unexpected direct CapacityBuffer get: %+v", action)
		}
	}
}

func TestEnsureManagedPodTemplate_RestoresMissingOwnerReferences(t *testing.T) {
	buffer, spec, desired, unowned := newManagedPodTemplateFixture(t)
	fakeBufs := buffersfake.NewSimpleClientset(buffer.DeepCopy())
	fakeK8s := fakeclient.NewSimpleClientset(unowned)
	cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}

	got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
	if err != nil {
		t.Fatalf("ensureManagedPodTemplate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(desired.OwnerReferences, got.OwnerReferences); diff != "" {
		t.Errorf("ensureManagedPodTemplate() OwnerReferences diff (-want +got):\n%s", diff)
	}
}

func TestEnsureManagedPodTemplate_AdoptsActiveBufferAndPreservesMetadata(t *testing.T) {
	buffer, spec, desired, _ := newManagedPodTemplateFixture(t)
	existing := desired.DeepCopy()
	existing.ResourceVersion = "42"
	existing.Labels = map[string]string{"env": "prod"}
	existing.Annotations = map[string]string{"note": "keep"}
	existing.Template.Spec.Containers[0].Image = "stale-image"
	existing.OwnerReferences = []metav1.OwnerReference{
		{APIVersion: "apps/v1", Kind: "Deployment", Name: "foreign", UID: "foreign-uid", Controller: new(true)},
	}

	fakeBufs := buffersfake.NewSimpleClientset(buffer.DeepCopy())
	fakeK8s := fakeclient.NewSimpleClientset(existing)
	cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}

	got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
	if err != nil {
		t.Fatalf("ensureManagedPodTemplate() unexpected error: %v", err)
	}
	if got.ResourceVersion != "42" {
		t.Errorf("ensureManagedPodTemplate() ResourceVersion = %q, want %q", got.ResourceVersion, "42")
	}
	if diff := cmp.Diff(desired.OwnerReferences, got.OwnerReferences); diff != "" {
		t.Errorf("ensureManagedPodTemplate() OwnerReferences diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(desired.Template, got.Template); diff != "" {
		t.Errorf("ensureManagedPodTemplate() Template diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[string]string{"env": "prod"}, got.Labels); diff != "" {
		t.Errorf("ensureManagedPodTemplate() Labels diff (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[string]string{"note": "keep"}, got.Annotations); diff != "" {
		t.Errorf("ensureManagedPodTemplate() Annotations diff (-want +got):\n%s", diff)
	}
}

func TestEnsureManagedPodTemplate_SkipsWhenLiveBufferInactive(t *testing.T) {
	now := metav1.NewTime(time.Unix(1700000000, 0))
	buffer, spec, _, unowned := newManagedPodTemplateFixture(t)
	skipCases := []struct {
		name    string
		bufObjs []runtime.Object
	}{
		{
			name: "live_buffer_terminating",
			bufObjs: []runtime.Object{
				testutil.NewBuffer(
					testutil.WithName("b1"),
					testutil.WithUID[*v1beta1.CapacityBuffer]("uid-1"),
					func(b *v1beta1.CapacityBuffer) { b.DeletionTimestamp = &now },
				),
			},
		},
		{
			name:    "live_buffer_not_found",
			bufObjs: nil,
		},
		{
			name: "live_buffer_uid_differs",
			bufObjs: []runtime.Object{
				testutil.NewBuffer(
					testutil.WithName("b1"),
					testutil.WithUID[*v1beta1.CapacityBuffer]("uid-2"),
				),
			},
		},
	}

	for _, tc := range skipCases {
		t.Run(tc.name, func(t *testing.T) {
			fakeK8s := fakeclient.NewSimpleClientset(unowned.DeepCopy())
			fakeBufs := buffersfake.NewSimpleClientset(tc.bufObjs...)
			cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			if err != nil {
				t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
			}
			fakeK8s.ClearActions()

			got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
			if !errors.Is(err, errBufferNotActive) || got != nil {
				t.Fatalf("ensureManagedPodTemplate() = (%v, %v), want (nil, %v)", got, err, errBufferNotActive)
			}
			for _, action := range fakeK8s.Actions() {
				if action.GetVerb() == "update" || action.GetVerb() == "create" {
					t.Errorf("ensureManagedPodTemplate() performed unexpected write action: %+v", action)
				}
			}
		})
	}
}

func TestEnsureManagedPodTemplate_ReturnsErrorOnLiveBufferGetFailure(t *testing.T) {
	buffer, spec, _, unowned := newManagedPodTemplateFixture(t)
	fakeK8s := fakeclient.NewSimpleClientset(unowned)
	fakeBufs := buffersfake.NewSimpleClientset(buffer.DeepCopy())
	cbClient, err := cbclient.NewCapacityBufferClient(fakeBufs, fakeK8s, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewCapacityBufferClient() unexpected error: %v", err)
	}
	fakeBufs.PrependReactor("get", "capacitybuffers", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, fmt.Errorf("apiserver unavailable")
	})
	fakeK8s.ClearActions()

	got, err := ensureManagedPodTemplate(t.Context(), cbClient, buffer, spec)
	if err == nil || errors.Is(err, errBufferNotActive) {
		t.Fatalf("ensureManagedPodTemplate() = (%v, %v), want non-sentinel error", got, err)
	}
	if got != nil {
		t.Fatalf("ensureManagedPodTemplate() = %v, want nil", got)
	}
	for _, action := range fakeK8s.Actions() {
		if action.GetVerb() == "update" || action.GetVerb() == "create" {
			t.Errorf("ensureManagedPodTemplate() performed unexpected write action: %+v", action)
		}
	}
}
