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

package framework

import (
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/client-go/informers"
	clientsetfake "k8s.io/client-go/kubernetes/fake"
	schedulerconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerconfiglatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
)

func TestNewHandleDisablesVolumeBindingReserve(t *testing.T) {
	defaultConfig, err := schedulerconfiglatest.Default()
	if err != nil {
		t.Fatalf("schedulerconfiglatest.Default(): unexpected error: %v", err)
	}
	explicitConfig := defaultConfig.DeepCopy()
	reserve := &explicitConfig.Profiles[0].Plugins.Reserve
	reserve.Enabled = append(reserve.Enabled, schedulerconfig.Plugin{Name: names.VolumeBinding})

	for name, schedConfig := range map[string]*schedulerconfig.KubeSchedulerConfiguration{
		"default config":                    defaultConfig,
		"VolumeBinding enabled for Reserve": explicitConfig,
	} {
		t.Run(name, func(t *testing.T) {
			wantConfig := schedConfig.DeepCopy()
			handle, err := NewHandle(t.Context(), informers.NewSharedInformerFactory(clientsetfake.NewSimpleClientset(), 0), schedConfig, true, true)
			if err != nil {
				t.Fatalf("NewHandle(): unexpected error: %v", err)
			}

			var reservePlugins []string
			for _, plugin := range handle.Framework.ListPlugins().Reserve.Enabled {
				reservePlugins = append(reservePlugins, plugin.Name)
			}
			if slices.Contains(reservePlugins, names.VolumeBinding) || !slices.Contains(reservePlugins, names.DynamicResources) {
				t.Errorf("Reserve plugins = %v, want %s without %s", reservePlugins, names.DynamicResources, names.VolumeBinding)
			}
			if diff := cmp.Diff(wantConfig, schedConfig); diff != "" {
				t.Errorf("NewHandle() modified the scheduler config (-want +got): %s", diff)
			}
		})
	}
}
