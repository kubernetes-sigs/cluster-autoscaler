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

package builder

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	resourceapi "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider/test"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/debuggingsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/loop"
	testutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

func TestAutoscalerBuilderNoError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := testutils.GetTestContextWithCancel(t)

		options := config.DefaultAutoscalingOptions()
		options.CloudProviderName = "gce"

		debuggingSnapshotter := debuggingsnapshot.NewDebuggingSnapshotter(false)
		kubeClient := fake.NewClientset()

		mgr, err := manager.New(&rest.Config{}, manager.Options{
			Metrics: metricsserver.Options{
				BindAddress: "0",
			},
			HealthProbeBindAddress: "0",
		})
		assert.NoError(t, err)

		autoscaler, trigger, err := New(options).
			WithDebuggingSnapshotter(debuggingSnapshotter).
			WithManager(mgr).
			WithKubeClient(kubeClient).
			WithInformerFactory(informers.NewSharedInformerFactory(kubeClient, 0)).
			WithCloudProvider(test.NewCloudProvider(nil)).
			WithPodObserver(&loop.UnschedulablePodObserver{}).
			Build(ctx)

		assert.NoError(t, err)
		assert.NotNil(t, autoscaler)
		assert.NotNil(t, trigger)

		cancel()

		// Synctest drain: Background goroutines (like MetricAsyncRecorder) often use uninterruptible time.Sleep loops.
		// In a synctest bubble, these are "durable" sleeps. We must advance the virtual clock to allow these goroutines to wake up, observe the
		// closed context channel, and terminate gracefully.
		time.Sleep(1 * time.Second)
	})
}

func TestHasDeviceTaintRulesAPI(t *testing.T) {
	t.Run("nil client returns false", func(t *testing.T) {
		assert.False(t, hasDeviceTaintRulesAPI(nil))
	})

	t.Run("group version not discovered returns false", func(t *testing.T) {
		client := fake.NewClientset()
		assert.False(t, hasDeviceTaintRulesAPI(client))
	})

	t.Run("resource.k8s.io/v1 without devicetaintrules returns false", func(t *testing.T) {
		client := fake.NewClientset()
		client.Resources = []*metav1.APIResourceList{
			{
				GroupVersion: resourceapi.SchemeGroupVersion.String(),
				APIResources: []metav1.APIResource{
					{Name: "resourceslices"},
					{Name: "deviceclasses"},
					{Name: "resourceclaims"},
				},
			},
		}
		assert.False(t, hasDeviceTaintRulesAPI(client))
	})

	t.Run("resource.k8s.io/v1 with devicetaintrules returns true", func(t *testing.T) {
		client := fake.NewClientset()
		client.Resources = []*metav1.APIResourceList{
			{
				GroupVersion: resourceapi.SchemeGroupVersion.String(),
				APIResources: []metav1.APIResource{
					{Name: "resourceslices"},
					{Name: "deviceclasses"},
					{Name: "resourceclaims"},
					{Name: "devicetaintrules"},
				},
			},
		}
		assert.True(t, hasDeviceTaintRulesAPI(client))
	})
}

func TestAutoscalerBuilderDRADeviceTaintRulesGating(t *testing.T) {
	for _, tc := range []struct {
		name              string
		advertiseTaintAPI bool
		wantTaintWatch    bool
	}{
		{
			name:              "does not watch devicetaintrules when API is not served",
			advertiseTaintAPI: false,
			wantTaintWatch:    false,
		},
		{
			name:              "watches devicetaintrules when API is served",
			advertiseTaintAPI: true,
			wantTaintWatch:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := testutils.GetTestContextWithCancel(t)

				options := config.DefaultAutoscalingOptions()
				options.CloudProviderName = "gce"
				options.DynamicResourceAllocationEnabled = true

				debuggingSnapshotter := debuggingsnapshot.NewDebuggingSnapshotter(false)
				kubeClient := fake.NewClientset()

				resources := []metav1.APIResource{
					{Name: "resourceslices"},
					{Name: "deviceclasses"},
					{Name: "resourceclaims"},
				}
				if tc.advertiseTaintAPI {
					resources = append(resources, metav1.APIResource{Name: "devicetaintrules"})
				} else {
					kubeClient.PrependReactor("list", "devicetaintrules", func(action k8stesting.Action) (bool, runtime.Object, error) {
						return true, nil, apierrors.NewNotFound(resourceapi.Resource("devicetaintrules"), "")
					})
					kubeClient.PrependWatchReactor("devicetaintrules", func(action k8stesting.Action) (bool, watch.Interface, error) {
						return true, nil, apierrors.NewNotFound(resourceapi.Resource("devicetaintrules"), "")
					})
				}
				kubeClient.Resources = []*metav1.APIResourceList{
					{
						GroupVersion: resourceapi.SchemeGroupVersion.String(),
						APIResources: resources,
					},
				}

				mgr, err := manager.New(&rest.Config{}, manager.Options{
					Metrics: metricsserver.Options{
						BindAddress: "0",
					},
					HealthProbeBindAddress: "0",
				})
				assert.NoError(t, err)

				autoscaler, trigger, err := New(options).
					WithDebuggingSnapshotter(debuggingSnapshotter).
					WithManager(mgr).
					WithKubeClient(kubeClient).
					WithInformerFactory(informers.NewSharedInformerFactory(kubeClient, 0)).
					WithCloudProvider(test.NewCloudProvider(nil)).
					WithPodObserver(&loop.UnschedulablePodObserver{}).
					Build(ctx)

				assert.NoError(t, err)
				assert.NotNil(t, autoscaler)
				assert.NotNil(t, trigger)

				sawTaintRuleAction := false
				for _, action := range kubeClient.Actions() {
					if action.GetResource().Resource == "devicetaintrules" {
						sawTaintRuleAction = true
						break
					}
				}
				assert.Equal(t, tc.wantTaintWatch, sawTaintRuleAction)

				cancel()
				time.Sleep(1 * time.Second)
			})
		})
	}
}
