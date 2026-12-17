/*
Copyright 2025 The Kubernetes Authors.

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

package fakepods

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	core "k8s.io/client-go/testing"
)

func TestDryRunResolver(t *testing.T) {
	namespace := "default"
	templateName := "test-template"
	podName := "test-pod"

	podTemplate := &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:       templateName,
			Namespace:  namespace,
			Generation: 1,
		},
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{"app": "test"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "nginx",
						Image: "nginx",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse("1"),
							},
						},
					},
				},
			},
		},
	}

	fakeClient := fake.NewClientset()
	fakeClient.PrependReactor("create", "pods", func(action core.Action) (handled bool, ret runtime.Object, err error) {
		createAction, ok := action.(core.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		pod := createAction.GetObject().(*corev1.Pod)

		// Verify dry run
		dryRun := createAction.GetCreateOptions().DryRun
		if len(dryRun) != 1 || dryRun[0] != metav1.DryRunAll {
			return false, nil, nil
		}

		// Simulate defaulting/mutation
		pod.Name = podName
		var newContainers []corev1.Container
		for _, c := range pod.Spec.Containers {
			for res, quantity := range c.Resources.Limits {
				if _, ok := c.Resources.Requests[res]; !ok {
					if c.Resources.Requests == nil {
						c.Resources.Requests = make(corev1.ResourceList)
					}
					c.Resources.Requests[res] = quantity
				}
			}
			newContainers = append(newContainers, c)
		}
		pod.Spec.Containers = newContainers
		return true, pod, nil
	})

	resolver := NewDryRunResolver(fakeClient)

	pod, err := resolver.Resolve(t.Context(), podTemplate.Namespace, &podTemplate.Template)
	assert.NoError(t, err)
	assert.Equal(t, podName, pod.Name)
	assert.Equal(t, corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, pod.Spec.Containers[0].Resources.Requests)
}

func TestDryRunResolver_DeterministicNameAndError(t *testing.T) {
	namespace := "test-ns"
	template := &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "nginx",
				},
			},
		},
	}

	var observedCreates []core.CreateActionImpl
	fakeClient := fake.NewClientset()
	fakeClient.PrependReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(core.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		observedCreates = append(observedCreates, createAction)
		pod := createAction.GetObject().(*corev1.Pod)

		name := pod.Name
		if name == "" {
			name = fmt.Sprintf("%srand%d", pod.GenerateName, len(observedCreates))
		}
		return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), name, errors.New("maximum cpu usage per Container is 1, but request is 2"))
	})

	resolver := NewDryRunResolver(fakeClient)

	pod1, err1 := resolver.Resolve(t.Context(), namespace, template)
	pod2, err2 := resolver.Resolve(t.Context(), namespace, template)
	podOtherNS, errOtherNS := resolver.Resolve(t.Context(), "default", template)

	assert.Nil(t, pod1)
	assert.Nil(t, pod2)
	assert.Nil(t, podOtherNS)
	require.Error(t, err1)
	require.Error(t, err2)
	require.Error(t, errOtherNS)
	assert.True(t, apierrors.IsForbidden(err1))
	assert.Equal(t, err1.Error(), err2.Error())
	assert.Contains(t, err1.Error(), `"capacity-buffer-fake-pod-0298d4e3"`)
	assert.Contains(t, errOtherNS.Error(), `"capacity-buffer-fake-pod-37a8eec1"`)

	require.Len(t, observedCreates, 3)
	wantNamespaces := []string{namespace, namespace, "default"}
	wantNames := []string{"capacity-buffer-fake-pod-0298d4e3", "capacity-buffer-fake-pod-0298d4e3", "capacity-buffer-fake-pod-37a8eec1"}
	for i, action := range observedCreates {
		pod := action.GetObject().(*corev1.Pod)
		assert.Equal(t, wantNamespaces[i], action.GetNamespace(), "call %d action namespace", i)
		assert.Equal(t, wantNamespaces[i], pod.Namespace, "call %d namespace", i)
		assert.Equal(t, wantNames[i], pod.Name, "call %d name", i)
		assert.Empty(t, pod.GenerateName, "call %d generateName", i)
		assert.Equal(t, []string{metav1.DryRunAll}, action.GetCreateOptions().DryRun, "call %d dryRun", i)
	}
}

func TestDryRunResolver_AlreadyExistsFallback(t *testing.T) {
	namespace := "collision-ns"
	template := &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Name:         "caller-name",
			GenerateName: "caller-gen-",
			Labels:       map[string]string{"app": "test"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "app",
					Image: "nginx",
				},
			},
		},
	}

	var createCalls int
	fakeClient := fake.NewClientset()
	fakeClient.PrependReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(core.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		createCalls++
		pod := createAction.GetObject().(*corev1.Pod)
		assert.Equal(t, namespace, createAction.GetNamespace())
		assert.Equal(t, namespace, pod.Namespace)
		assert.Equal(t, []string{metav1.DryRunAll}, createAction.GetCreateOptions().DryRun)
		assert.Equal(t, map[string]string{"app": "test"}, pod.Labels)

		if createCalls == 1 {
			assert.Equal(t, "capacity-buffer-fake-pod-4ac196b4", pod.Name)
			assert.Empty(t, pod.GenerateName)
			return true, nil, apierrors.NewAlreadyExists(corev1.Resource("pods"), pod.Name)
		}

		assert.Empty(t, pod.Name)
		assert.Equal(t, "capacity-buffer-fake-pod-", pod.GenerateName)
		assert.Equal(t, "nginx", pod.Spec.Containers[0].Image)

		pod.Name = pod.GenerateName + "abcde"
		return true, pod, nil
	})

	resolver := NewDryRunResolver(fakeClient)
	pod, err := resolver.Resolve(t.Context(), namespace, template)

	require.NoError(t, err)
	require.NotNil(t, pod)
	assert.Equal(t, 2, createCalls)
	assert.Equal(t, "capacity-buffer-fake-pod-abcde", pod.Name)
	assert.Equal(t, "caller-name", template.Name)
	assert.Equal(t, "caller-gen-", template.GenerateName)
}

func TestDryRunResolver_AlreadyExistsFallbackError(t *testing.T) {
	namespace := "collision-ns"
	template := &corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
		},
	}

	var createCalls int
	fallbackErr := apierrors.NewForbidden(corev1.Resource("pods"), "capacity-buffer-fake-pod-abcde", errors.New("denied on fallback"))
	fakeClient := fake.NewClientset()
	fakeClient.PrependReactor("create", "pods", func(action core.Action) (bool, runtime.Object, error) {
		createAction, ok := action.(core.CreateActionImpl)
		if !ok {
			return false, nil, nil
		}
		createCalls++
		pod := createAction.GetObject().(*corev1.Pod)
		if createCalls == 1 {
			return true, nil, apierrors.NewAlreadyExists(corev1.Resource("pods"), pod.Name)
		}
		return true, nil, fallbackErr
	})

	resolver := NewDryRunResolver(fakeClient)
	pod, err := resolver.Resolve(t.Context(), namespace, template)

	assert.Nil(t, pod)
	assert.Equal(t, 2, createCalls)
	assert.ErrorIs(t, err, fallbackErr)
}
