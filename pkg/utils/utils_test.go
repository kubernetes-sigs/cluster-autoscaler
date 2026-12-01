/*
Copyright 2021 The Kubernetes Authors.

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

package utils

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	apiv1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/test"
)

func TestPodSpecSemanticallyEqual(t *testing.T) {
	projectedSAVol := test.BuildServiceTokenProjectedVolumeSource("path")

	tests := []struct {
		name   string
		p1Spec apiv1.PodSpec
		p2Spec apiv1.PodSpec
		result bool
	}{
		{
			name: "two pods with projected volume sources",
			p1Spec: apiv1.PodSpec{
				Volumes: []apiv1.Volume{
					{Name: "projected1", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
				},
			},
			p2Spec: apiv1.PodSpec{
				Volumes: []apiv1.Volume{
					{Name: "projected2", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
				},
			},
			result: true,
		},
		{
			name: "two pods with different ENV",
			p1Spec: apiv1.PodSpec{
				Containers: []apiv1.Container{
					{Env: []apiv1.EnvVar{{Name: "foo", Value: "bar"}}},
				},
				InitContainers: []apiv1.Container{
					{Env: []apiv1.EnvVar{{Name: "foo", Value: "bar"}}},
				},
			},
			p2Spec: apiv1.PodSpec{
				Containers: []apiv1.Container{
					{Env: []apiv1.EnvVar{{Name: "baz", Value: "foo"}}},
				},
				InitContainers: []apiv1.Container{
					{Env: []apiv1.EnvVar{{Name: "baz", Value: "bar"}}},
				},
			},
			result: true,
		},
		{
			name: "two pods with different volumes",
			p1Spec: apiv1.PodSpec{
				Volumes: []apiv1.Volume{
					{Name: "vol1", VolumeSource: apiv1.VolumeSource{EmptyDir: &apiv1.EmptyDirVolumeSource{Medium: ""}}},
				},
			},
			p2Spec: apiv1.PodSpec{
				Volumes: []apiv1.Volume{
					{Name: "vol2", VolumeSource: apiv1.VolumeSource{EmptyDir: &apiv1.EmptyDirVolumeSource{Medium: ""}}},
				},
			},
			result: false,
		},
		{
			name: "two pod different containers",
			p1Spec: apiv1.PodSpec{
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar"},
				},
			},
			p2Spec: apiv1.PodSpec{
				Containers: []apiv1.Container{
					{Image: "foo/baz", Name: "foobaz"},
				},
			},
			result: false,
		},
		{
			name: "two pods with different hostnames",
			p1Spec: apiv1.PodSpec{
				Hostname: "foo",
			},
			p2Spec: apiv1.PodSpec{
				Hostname: "bar",
			},
			result: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := PodSpecSemanticallyEqual(tt.p1Spec, tt.p2Spec)
			assert.Equal(t, tt.result, result)
		})
	}
}

func TestPodSpecSemanticallyEqualDoesNotMutateInputs(t *testing.T) {
	newPod := func(projectedVolumeName string) *apiv1.Pod {
		return &apiv1.Pod{Spec: apiv1.PodSpec{
			Volumes: []apiv1.Volume{{
				Name:         projectedVolumeName,
				VolumeSource: apiv1.VolumeSource{Projected: &apiv1.ProjectedVolumeSource{}},
			}},
			Containers: []apiv1.Container{{
				Name:         "main",
				Env:          []apiv1.EnvVar{{Name: "FOO", Value: "bar"}},
				VolumeMounts: []apiv1.VolumeMount{{Name: projectedVolumeName, MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"}},
			}},
			InitContainers: []apiv1.Container{{
				Name:         "init",
				Env:          []apiv1.EnvVar{{Name: "FOO", Value: "bar"}},
				VolumeMounts: []apiv1.VolumeMount{{Name: projectedVolumeName, MountPath: "/var/run/secrets/kubernetes.io/serviceaccount"}},
			}},
		}}
	}
	p1, p2 := newPod("kube-api-access-abcde"), newPod("kube-api-access-fghij")
	p1Before, p2Before := p1.DeepCopy(), p2.DeepCopy()

	if !PodSpecSemanticallyEqual(p1.Spec, p2.Spec) {
		t.Fatalf("PodSpecSemanticallyEqual() = false, want true")
	}
	if diff := cmp.Diff(p1Before, p1); diff != "" {
		t.Errorf("PodSpecSemanticallyEqual() mutated the first pod (-before +after):\n%s", diff)
	}
	if diff := cmp.Diff(p2Before, p2); diff != "" {
		t.Errorf("PodSpecSemanticallyEqual() mutated the second pod (-before +after):\n%s", diff)
	}
}

func TestSanitizePodSpec(t *testing.T) {
	projectedSAVol := test.BuildServiceTokenProjectedVolumeSource("path")

	tests := []struct {
		name          string
		inputPodSpec  apiv1.PodSpec
		outputPodSpec apiv1.PodSpec
	}{
		{
			name: "pod spec with only projected volumes",
			inputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Volumes: []apiv1.Volume{
					{Name: "projected1", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
					{Name: "projected2", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
				},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar", VolumeMounts: []apiv1.VolumeMount{{Name: "projected1"}}},
				},
				InitContainers: []apiv1.Container{
					{Image: "foo/baz", Name: "foobaz", VolumeMounts: []apiv1.VolumeMount{{Name: "projected2"}}},
				},
			},
			outputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar"},
				},
				InitContainers: []apiv1.Container{
					{Image: "foo/baz", Name: "foobaz"},
				},
			},
		},
		{
			name: "pod spec with only non-projected volumes",
			inputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Volumes: []apiv1.Volume{
					{Name: "volume-nz94a", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
					{Name: "volume-nz94b", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
				},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94a"}}},
					{Image: "foo/baz", Name: "foo/baz", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94b"}}},
				},
			},
			outputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Volumes: []apiv1.Volume{
					{Name: "volume-nz94a", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
					{Name: "volume-nz94b", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
				},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94a"}}},
					{Image: "foo/baz", Name: "foo/baz", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94b"}}},
				},
			},
		},
		{
			name: "pod spec with a mix of volume types",
			inputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Volumes: []apiv1.Volume{
					{Name: "volume-nz94b", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
					{Name: "kube-api-access-nz94a", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
					{Name: "projected2", VolumeSource: apiv1.VolumeSource{Projected: projectedSAVol}},
					{Name: "empty-dir", VolumeSource: apiv1.VolumeSource{EmptyDir: &apiv1.EmptyDirVolumeSource{Medium: ""}}},
				},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar", VolumeMounts: []apiv1.VolumeMount{{Name: "kube-api-access-nz94a"}}},
					{Image: "foo/baz", Name: "foo/baz", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94b"}, {Name: "kube-api-access-nz94a"}, {Name: "empty-dir"}, {Name: "projected2"}}},
					{Image: "foo/qux", Name: "foo/qux"},
				},
			},
			outputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Volumes: []apiv1.Volume{
					{Name: "volume-nz94b", VolumeSource: apiv1.VolumeSource{FlexVolume: &apiv1.FlexVolumeSource{Driver: "testDriver"}}},
					{Name: "empty-dir", VolumeSource: apiv1.VolumeSource{EmptyDir: &apiv1.EmptyDirVolumeSource{Medium: ""}}},
				},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar"},
					{Image: "foo/baz", Name: "foo/baz", VolumeMounts: []apiv1.VolumeMount{{Name: "volume-nz94b"}, {Name: "empty-dir"}}},
					{Image: "foo/qux", Name: "foo/qux"},
				},
			},
		},
		{
			name: "pod spec with env",
			inputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar", Env: []apiv1.EnvVar{{Name: "foo", Value: "bar"}}},
				},
				InitContainers: []apiv1.Container{
					{Image: "foo/baz", Name: "foobaz", Env: []apiv1.EnvVar{{Name: "foo2", Value: "bar2"}}},
				},
			},
			outputPodSpec: apiv1.PodSpec{
				NodeSelector: map[string]string{"foo": "bar"},
				Containers: []apiv1.Container{
					{Image: "foo/bar", Name: "foobar"},
				},
				InitContainers: []apiv1.Container{
					{Image: "foo/baz", Name: "foobaz"},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sanitizePodSpec(tt.inputPodSpec)
			assert.True(t, assert.ObjectsAreEqualValues(tt.outputPodSpec, got), "\ngot: %#v\nwant: %#v", got, tt.outputPodSpec)
		})
	}
}

// TestPodSpecsEqualSanitizedFieldCoverage fails when upstream adds fields to any struct that
// podSpecsEqual compares with typed code, so the comparator can be extended before it silently
// ignores a new field.
func TestPodSpecsEqualSanitizedFieldCoverage(t *testing.T) {
	expected := map[reflect.Type][]string{
		reflect.TypeOf(apiv1.PodSpec{}): {"Volumes", "InitContainers", "Containers", "EphemeralContainers", "RestartPolicy",
			"TerminationGracePeriodSeconds", "ActiveDeadlineSeconds", "DNSPolicy", "NodeSelector", "ServiceAccountName",
			"DeprecatedServiceAccount", "AutomountServiceAccountToken", "NodeName", "HostNetwork", "HostPID", "HostIPC",
			"ShareProcessNamespace", "SecurityContext", "ImagePullSecrets", "Hostname", "Subdomain", "Affinity", "SchedulerName",
			"Tolerations", "HostAliases", "PriorityClassName", "Priority", "DNSConfig", "ReadinessGates", "RuntimeClassName",
			"EnableServiceLinks", "PreemptionPolicy", "Overhead", "TopologySpreadConstraints", "SetHostnameAsFQDN", "OS",
			"HostUsers", "SchedulingGates", "ResourceClaims", "Resources", "HostnameOverride", "SchedulingGroup", "EvictionResponders"},
		reflect.TypeOf(apiv1.Container{}): {"Name", "Image", "Command", "Args", "WorkingDir", "Ports", "EnvFrom", "Env", "Resources",
			"ResizePolicy", "RestartPolicy", "RestartPolicyRules", "VolumeMounts", "VolumeDevices", "LivenessProbe", "ReadinessProbe",
			"StartupProbe", "Lifecycle", "TerminationMessagePath", "TerminationMessagePolicy", "ImagePullPolicy", "SecurityContext",
			"Stdin", "StdinOnce", "TTY"},
		reflect.TypeOf(apiv1.ResourceRequirements{}):      {"Limits", "Requests", "Claims"},
		reflect.TypeOf(apiv1.ContainerPort{}):             {"Name", "HostPort", "ContainerPort", "Protocol", "HostIP"},
		reflect.TypeOf(apiv1.ContainerResizePolicy{}):     {"ResourceName", "RestartPolicy"},
		reflect.TypeOf(apiv1.Toleration{}):                {"Key", "Operator", "Value", "Effect", "TolerationSeconds"},
		reflect.TypeOf(apiv1.TopologySpreadConstraint{}):  {"MaxSkew", "TopologyKey", "WhenUnsatisfiable", "LabelSelector", "MinDomains", "NodeAffinityPolicy", "NodeTaintsPolicy", "MatchLabelKeys"},
		reflect.TypeOf(apiv1.Affinity{}):                  {"NodeAffinity", "PodAffinity", "PodAntiAffinity"},
		reflect.TypeOf(apiv1.NodeAffinity{}):              {"RequiredDuringSchedulingIgnoredDuringExecution", "PreferredDuringSchedulingIgnoredDuringExecution"},
		reflect.TypeOf(apiv1.NodeSelector{}):              {"NodeSelectorTerms"},
		reflect.TypeOf(apiv1.NodeSelectorTerm{}):          {"MatchExpressions", "MatchFields"},
		reflect.TypeOf(apiv1.NodeSelectorRequirement{}):   {"Key", "Operator", "Values"},
		reflect.TypeOf(apiv1.PreferredSchedulingTerm{}):   {"Weight", "Preference"},
		reflect.TypeOf(apiv1.PodAffinity{}):               {"RequiredDuringSchedulingIgnoredDuringExecution", "PreferredDuringSchedulingIgnoredDuringExecution"},
		reflect.TypeOf(apiv1.PodAntiAffinity{}):           {"RequiredDuringSchedulingIgnoredDuringExecution", "PreferredDuringSchedulingIgnoredDuringExecution"},
		reflect.TypeOf(apiv1.PodAffinityTerm{}):           {"LabelSelector", "Namespaces", "TopologyKey", "NamespaceSelector", "MatchLabelKeys", "MismatchLabelKeys"},
		reflect.TypeOf(apiv1.WeightedPodAffinityTerm{}):   {"Weight", "PodAffinityTerm"},
		reflect.TypeOf(metav1.LabelSelector{}):            {"MatchLabels", "MatchExpressions"},
		reflect.TypeOf(metav1.LabelSelectorRequirement{}): {"Key", "Operator", "Values"},
		reflect.TypeOf(apiv1.PodOS{}):                     {"Name"},
		reflect.TypeOf(apiv1.PodReadinessGate{}):          {"ConditionType"},
		reflect.TypeOf(apiv1.PodSchedulingGate{}):         {"Name"},
		reflect.TypeOf(apiv1.LocalObjectReference{}):      {"Name"},
	}
	for typ, want := range expected {
		var got []string
		for i := 0; i < typ.NumField(); i++ {
			got = append(got, typ.Field(i).Name)
		}
		assert.Equal(t, want, got, "fields of %v changed; update podSpecsEqual in utils.go", typ)
	}
}

func TestPodSpecsEqualSanitizedParityWithSemanticDeepEqual(t *testing.T) {
	base := func() apiv1.PodSpec {
		return apiv1.PodSpec{
			SchedulerName:                 "default-scheduler",
			RestartPolicy:                 apiv1.RestartPolicyAlways,
			TerminationGracePeriodSeconds: ptr.To[int64](30),
			Priority:                      ptr.To[int32](10),
			NodeSelector:                  map[string]string{"pool": "a"},
			Tolerations:                   []apiv1.Toleration{{Key: "k", Operator: apiv1.TolerationOpEqual, Value: "v", Effect: apiv1.TaintEffectNoSchedule, TolerationSeconds: ptr.To[int64](5)}},
			TopologySpreadConstraints: []apiv1.TopologySpreadConstraint{{
				MaxSkew: 1, TopologyKey: apiv1.LabelTopologyZone, WhenUnsatisfiable: apiv1.DoNotSchedule,
				LabelSelector:  &metav1.LabelSelector{MatchLabels: map[string]string{"app": "x"}},
				MatchLabelKeys: []string{"pod-template-hash"},
			}},
			Affinity: &apiv1.Affinity{
				NodeAffinity: &apiv1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &apiv1.NodeSelector{
					NodeSelectorTerms: []apiv1.NodeSelectorTerm{{MatchExpressions: []apiv1.NodeSelectorRequirement{{Key: "z", Operator: apiv1.NodeSelectorOpIn, Values: []string{"a", "b"}}}}},
				}},
				PodAntiAffinity: &apiv1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []apiv1.PodAffinityTerm{{
					LabelSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpIn, Values: []string{"x"}}}},
					TopologyKey:   apiv1.LabelHostname,
				}}},
			},
			Containers: []apiv1.Container{{
				Name:  "c",
				Image: "img",
				Ports: []apiv1.ContainerPort{{ContainerPort: 80, HostPort: 8080, Protocol: apiv1.ProtocolTCP}},
				Resources: apiv1.ResourceRequirements{
					Requests: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("1"), apiv1.ResourceMemory: resource.MustParse("1Gi")},
				},
			}},
		}
	}
	mutations := []struct {
		name string
		fn   func(*apiv1.PodSpec)
	}{
		{"identity", func(*apiv1.PodSpec) {}},
		{"cpu 1000m equals 1", func(s *apiv1.PodSpec) {
			s.Containers[0].Resources.Requests[apiv1.ResourceCPU] = resource.MustParse("1000m")
		}},
		{"cpu differs", func(s *apiv1.PodSpec) {
			s.Containers[0].Resources.Requests[apiv1.ResourceCPU] = resource.MustParse("2")
		}},
		{"empty limits map", func(s *apiv1.PodSpec) { s.Containers[0].Resources.Limits = apiv1.ResourceList{} }},
		{"zero limit present", func(s *apiv1.PodSpec) {
			s.Containers[0].Resources.Limits = apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("0")}
		}},
		{"empty node selector", func(s *apiv1.PodSpec) { s.NodeSelector = map[string]string{} }},
		{"nil node selector", func(s *apiv1.PodSpec) { s.NodeSelector = nil }},
		{"empty tolerations", func(s *apiv1.PodSpec) { s.Tolerations = []apiv1.Toleration{} }},
		{"nil tolerations", func(s *apiv1.PodSpec) { s.Tolerations = nil }},
		{"toleration seconds nil", func(s *apiv1.PodSpec) { s.Tolerations[0].TolerationSeconds = nil }},
		{"toleration seconds differ", func(s *apiv1.PodSpec) { s.Tolerations[0].TolerationSeconds = ptr.To[int64](6) }},
		{"grace nil", func(s *apiv1.PodSpec) { s.TerminationGracePeriodSeconds = nil }},
		{"priority differs", func(s *apiv1.PodSpec) { s.Priority = ptr.To[int32](11) }},
		{"tsc selector nil", func(s *apiv1.PodSpec) { s.TopologySpreadConstraints[0].LabelSelector = nil }},
		{"tsc empty match label keys", func(s *apiv1.PodSpec) { s.TopologySpreadConstraints[0].MatchLabelKeys = []string{} }},
		{"tsc min domains", func(s *apiv1.PodSpec) { s.TopologySpreadConstraints[0].MinDomains = ptr.To[int32](2) }},
		{"affinity nil", func(s *apiv1.PodSpec) { s.Affinity = nil }},
		{"affinity empty", func(s *apiv1.PodSpec) { s.Affinity = &apiv1.Affinity{} }},
		{"anti affinity topology", func(s *apiv1.PodSpec) {
			s.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey = apiv1.LabelTopologyZone
		}},
		{"anti affinity empty namespaces", func(s *apiv1.PodSpec) {
			s.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].Namespaces = []string{}
		}},
		{"anti affinity ns selector empty", func(s *apiv1.PodSpec) {
			s.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].NamespaceSelector = &metav1.LabelSelector{}
		}},
		{"node affinity values", func(s *apiv1.PodSpec) {
			s.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Values = []string{"a"}
		}},
		{"node affinity preferred", func(s *apiv1.PodSpec) {
			s.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = []apiv1.PreferredSchedulingTerm{{Weight: 1}}
		}},
		{"container image", func(s *apiv1.PodSpec) { s.Containers[0].Image = "img2" }},
		{"container empty command", func(s *apiv1.PodSpec) { s.Containers[0].Command = []string{} }},
		{"container args", func(s *apiv1.PodSpec) { s.Containers[0].Args = []string{"x"} }},
		{"container port protocol", func(s *apiv1.PodSpec) { s.Containers[0].Ports[0].Protocol = apiv1.ProtocolUDP }},
		{"container empty ports", func(s *apiv1.PodSpec) { s.Containers[0].Ports = []apiv1.ContainerPort{} }},
		{"container restart policy", func(s *apiv1.PodSpec) {
			s.Containers[0].RestartPolicy = ptr.To(apiv1.ContainerRestartPolicyAlways)
		}},
		{"container probe", func(s *apiv1.PodSpec) {
			s.Containers[0].ReadinessProbe = &apiv1.Probe{PeriodSeconds: 3}
		}},
		{"container empty security context", func(s *apiv1.PodSpec) { s.Containers[0].SecurityContext = &apiv1.SecurityContext{} }},
		{"container env", func(s *apiv1.PodSpec) { s.Containers[0].Env = []apiv1.EnvVar{{Name: "A", Value: "B"}} }},
		{"container empty env", func(s *apiv1.PodSpec) { s.Containers[0].Env = []apiv1.EnvVar{} }},
		{"container volume mount", func(s *apiv1.PodSpec) {
			s.Containers[0].VolumeMounts = []apiv1.VolumeMount{{Name: "v", MountPath: "/v"}}
		}},
		{"container claims", func(s *apiv1.PodSpec) {
			s.Containers[0].Resources.Claims = []apiv1.ResourceClaim{{Name: "gpu"}}
		}},
		{"init container", func(s *apiv1.PodSpec) { s.InitContainers = []apiv1.Container{{Name: "init"}} }},
		{"empty init containers", func(s *apiv1.PodSpec) { s.InitContainers = []apiv1.Container{} }},
		{"pod resources", func(s *apiv1.PodSpec) {
			s.Resources = &apiv1.ResourceRequirements{Limits: apiv1.ResourceList{apiv1.ResourceCPU: resource.MustParse("2")}}
		}},
		{"pod resources empty", func(s *apiv1.PodSpec) { s.Resources = &apiv1.ResourceRequirements{} }},
		{"overhead", func(s *apiv1.PodSpec) {
			s.Overhead = apiv1.ResourceList{apiv1.ResourceMemory: resource.MustParse("10Mi")}
		}},
		{"volumes", func(s *apiv1.PodSpec) {
			s.Volumes = []apiv1.Volume{{Name: "v", VolumeSource: apiv1.VolumeSource{EmptyDir: &apiv1.EmptyDirVolumeSource{}}}}
		}},
		{"empty volumes", func(s *apiv1.PodSpec) { s.Volumes = []apiv1.Volume{} }},
		{"pod security context", func(s *apiv1.PodSpec) { s.SecurityContext = &apiv1.PodSecurityContext{RunAsUser: ptr.To[int64](1)} }},
		{"host network", func(s *apiv1.PodSpec) { s.HostNetwork = true }},
		{"os", func(s *apiv1.PodSpec) { s.OS = &apiv1.PodOS{Name: apiv1.Linux} }},
		{"scheduling gates", func(s *apiv1.PodSpec) { s.SchedulingGates = []apiv1.PodSchedulingGate{{Name: "g"}} }},
		{"image pull secrets empty", func(s *apiv1.PodSpec) { s.ImagePullSecrets = []apiv1.LocalObjectReference{} }},
		{"preemption policy", func(s *apiv1.PodSpec) { s.PreemptionPolicy = ptr.To(apiv1.PreemptNever) }},
		{"resource claims", func(s *apiv1.PodSpec) {
			s.ResourceClaims = []apiv1.PodResourceClaim{{Name: "gpu", ResourceClaimName: ptr.To("claim")}}
		}},
		{"dns config", func(s *apiv1.PodSpec) { s.DNSConfig = &apiv1.PodDNSConfig{Nameservers: []string{"1.1.1.1"}} }},
	}

	specs := make([]apiv1.PodSpec, len(mutations))
	for i, m := range mutations {
		specs[i] = base()
		m.fn(&specs[i])
	}
	for i := range specs {
		for j := range specs {
			name := fmt.Sprintf("%s vs %s", mutations[i].name, mutations[j].name)
			want := apiequality.Semantic.DeepEqual(specs[i], specs[j])
			got := PodSpecsEqualSanitizedPtr(&specs[i], &specs[j])
			assert.Equal(t, want, got, name)
			assert.Equal(t, want, PodSpecsEqualSanitized(specs[i], specs[j]), name)
		}
	}
}
