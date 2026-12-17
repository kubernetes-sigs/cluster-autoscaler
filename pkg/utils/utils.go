/*
Copyright 2019 The Kubernetes Authors.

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
	"context"
	"maps"
	"slices"

	apiv1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	klog "k8s.io/klog/v2"

	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
)

// GetNodeGroupSizeMap return a map of node group id and its target size
func GetNodeGroupSizeMap(ctx context.Context, cloudProvider cloudprovider.CloudProvider) map[string]int {
	logger := klog.FromContext(ctx)
	nodeGroups := cloudProvider.NodeGroups(ctx)
	nodeGroupSize := make(map[string]int, len(nodeGroups))
	for _, nodeGroup := range nodeGroups {
		size, err := nodeGroup.TargetSize(ctx)
		if err != nil {
			logger.Error(err, "Error while checking node group size", "nodeGroupId", nodeGroup.Id())
			continue
		}
		nodeGroupSize[nodeGroup.Id()] = size
	}
	return nodeGroupSize
}

// FilterOutNodes filters out nodesToFilterOut from nodes
func FilterOutNodes(nodes []*apiv1.Node, nodesToFilterOut []*apiv1.Node) []*apiv1.Node {
	if len(nodes) == 0 {
		return nil
	}
	if len(nodesToFilterOut) == 0 {
		filtered := make([]*apiv1.Node, len(nodes))
		copy(filtered, nodes)
		return filtered
	}
	filtered := make([]*apiv1.Node, 0, len(nodes))
	if len(nodesToFilterOut) > 4 {
		filterSet := make(map[string]struct{}, len(nodesToFilterOut))
		for _, nodeToFilter := range nodesToFilterOut {
			filterSet[nodeToFilter.Name] = struct{}{}
		}
		for _, node := range nodes {
			if _, found := filterSet[node.Name]; !found {
				filtered = append(filtered, node)
			}
		}
		return filtered
	}
	for _, node := range nodes {
		found := false
		for _, nodeToFilter := range nodesToFilterOut {
			if nodeToFilter.Name == node.Name {
				found = true
				break
			}
		}
		if !found {
			filtered = append(filtered, node)
		}
	}

	return filtered
}

// SanitizePodSpec returns a copy of podSpec with non-scheduling fields (projected volumes/mounts,
// hostname, container env) stripped without mutating the input spec.
func SanitizePodSpec(podSpec apiv1.PodSpec) apiv1.PodSpec {
	return sanitizePodSpec(podSpec)
}

// PodSpecsEqualSanitized compares two already-sanitized PodSpecs for semantic equality.
func PodSpecsEqualSanitized(p1Spec, p2Spec apiv1.PodSpec) bool {
	return PodSpecsEqualSanitizedPtr(&p1Spec, &p2Spec)
}

// PodSpecsEqualSanitizedPtr compares two already-sanitized PodSpecs for semantic equality
// without copying them. It is exactly equivalent to apiequality.Semantic.DeepEqual(*p1, *p2):
// nil and empty slices/maps are equal, resource.Quantity values are compared numerically and
// pointers are compared by pointee. Common scheduling-relevant fields are compared with typed
// zero-allocation code; rarely-set complex fields fall back to Semantic.DeepEqual only when set.
func PodSpecsEqualSanitizedPtr(p1, p2 *apiv1.PodSpec) bool {
	if p1 == p2 {
		return true
	}
	if p1 == nil || p2 == nil {
		return false
	}
	return podSpecsEqual(p1, p2, false)
}

func hasProjectedVolumes(p *apiv1.PodSpec) bool {
	for i := range p.Volumes {
		if p.Volumes[i].Projected != nil {
			return true
		}
	}
	return false
}

// PodSpecSemanticallyEqualPtr compares two PodSpecs for semantic equality after ignoring
// non-scheduling fields (hostname, container env, projected volumes/mounts), avoiding
// struct copies and allocations when neither spec has projected volumes.
func PodSpecSemanticallyEqualPtr(p1, p2 *apiv1.PodSpec) bool {
	if p1 == p2 {
		return true
	}
	if p1 == nil || p2 == nil {
		return false
	}
	if len(p1.Containers) != len(p2.Containers) ||
		len(p1.InitContainers) != len(p2.InitContainers) ||
		p1.SchedulerName != p2.SchedulerName ||
		p1.PriorityClassName != p2.PriorityClassName ||
		p1.ServiceAccountName != p2.ServiceAccountName ||
		p1.NodeName != p2.NodeName ||
		!maps.Equal(p1.NodeSelector, p2.NodeSelector) {
		return false
	}
	p1Proj := hasProjectedVolumes(p1)
	p2Proj := hasProjectedVolumes(p2)
	if !p1Proj && !p2Proj {
		return podSpecsEqual(p1, p2, true)
	}
	s1 := p1
	if p1Proj {
		san := sanitizePodSpec(*p1)
		s1 = &san
	}
	s2 := p2
	if p2Proj {
		san := sanitizePodSpec(*p2)
		s2 = &san
	}
	return podSpecsEqual(s1, s2, true)
}

// PodSpecSemanticallyEqual returns true if two pod specs are similar after dropping
// the fields we don't care about
// Due to the generated suffixes, a strict DeepEquals check will fail and generate
// an equivalence group per pod which is undesirable.
// Projected volumes do not impact scheduling so we should ignore them
func PodSpecSemanticallyEqual(p1 apiv1.PodSpec, p2 apiv1.PodSpec) bool {
	return PodSpecSemanticallyEqualPtr(&p1, &p2)
}

// semanticEqualFallback compares two pointers to values of the same type with
// apiequality.Semantic.DeepEqual. Callers pass pointers so large values are not boxed.
func semanticEqualFallback(a, b any) bool {
	return apiequality.Semantic.DeepEqual(a, b)
}

func ptrValueEqual[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// stringMapsEqual matches Semantic semantics for map[string]string (nil == empty).
func stringMapsEqual(a, b map[string]string) bool {
	return maps.Equal(a, b)
}

// comparableSlicesEqual matches Semantic semantics for slices of comparable,
// pointer-free element types (nil == empty).
func comparableSlicesEqual[T comparable](a, b []T) bool {
	return slices.Equal(a, b)
}

func resourceListsEqual(a, b apiv1.ResourceList) bool {
	if len(a) != len(b) {
		return false
	}
	for name, qa := range a {
		qb, ok := b[name]
		if !ok || qa.Cmp(qb) != 0 {
			return false
		}
	}
	return true
}

func resourceRequirementsEqual(a, b *apiv1.ResourceRequirements) bool {
	if !resourceListsEqual(a.Limits, b.Limits) || !resourceListsEqual(a.Requests, b.Requests) {
		return false
	}
	if len(a.Claims) == 0 && len(b.Claims) == 0 {
		return true
	}
	return semanticEqualFallback(&a.Claims, &b.Claims)
}

func labelSelectorRequirementsEqual(a, b []metav1.LabelSelectorRequirement) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Operator != b[i].Operator || !slices.Equal(a[i].Values, b[i].Values) {
			return false
		}
	}
	return true
}

func labelSelectorsEqual(a, b *metav1.LabelSelector) bool {
	if a == nil || b == nil {
		return a == b
	}
	return stringMapsEqual(a.MatchLabels, b.MatchLabels) && labelSelectorRequirementsEqual(a.MatchExpressions, b.MatchExpressions)
}

func nodeSelectorRequirementsEqual(a, b []apiv1.NodeSelectorRequirement) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Operator != b[i].Operator || !slices.Equal(a[i].Values, b[i].Values) {
			return false
		}
	}
	return true
}

func nodeSelectorTermsEqual(a, b *apiv1.NodeSelectorTerm) bool {
	return nodeSelectorRequirementsEqual(a.MatchExpressions, b.MatchExpressions) &&
		nodeSelectorRequirementsEqual(a.MatchFields, b.MatchFields)
}

func nodeAffinitiesEqual(a, b *apiv1.NodeAffinity) bool {
	if a == nil || b == nil {
		return a == b
	}
	ra, rb := a.RequiredDuringSchedulingIgnoredDuringExecution, b.RequiredDuringSchedulingIgnoredDuringExecution
	if ra == nil || rb == nil {
		if ra != rb {
			return false
		}
	} else {
		if len(ra.NodeSelectorTerms) != len(rb.NodeSelectorTerms) {
			return false
		}
		for i := range ra.NodeSelectorTerms {
			if !nodeSelectorTermsEqual(&ra.NodeSelectorTerms[i], &rb.NodeSelectorTerms[i]) {
				return false
			}
		}
	}
	pa, pb := a.PreferredDuringSchedulingIgnoredDuringExecution, b.PreferredDuringSchedulingIgnoredDuringExecution
	if len(pa) != len(pb) {
		return false
	}
	for i := range pa {
		if pa[i].Weight != pb[i].Weight || !nodeSelectorTermsEqual(&pa[i].Preference, &pb[i].Preference) {
			return false
		}
	}
	return true
}

func podAffinityTermsEqual(a, b *apiv1.PodAffinityTerm) bool {
	return a.TopologyKey == b.TopologyKey &&
		labelSelectorsEqual(a.LabelSelector, b.LabelSelector) &&
		slices.Equal(a.Namespaces, b.Namespaces) &&
		labelSelectorsEqual(a.NamespaceSelector, b.NamespaceSelector) &&
		slices.Equal(a.MatchLabelKeys, b.MatchLabelKeys) &&
		slices.Equal(a.MismatchLabelKeys, b.MismatchLabelKeys)
}

func podAffinityTermListsEqual(a, b []apiv1.PodAffinityTerm) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !podAffinityTermsEqual(&a[i], &b[i]) {
			return false
		}
	}
	return true
}

func weightedPodAffinityTermListsEqual(a, b []apiv1.WeightedPodAffinityTerm) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Weight != b[i].Weight || !podAffinityTermsEqual(&a[i].PodAffinityTerm, &b[i].PodAffinityTerm) {
			return false
		}
	}
	return true
}

func podAffinitiesEqual(a, b *apiv1.PodAffinity) bool {
	if a == nil || b == nil {
		return a == b
	}
	return podAffinityTermListsEqual(a.RequiredDuringSchedulingIgnoredDuringExecution, b.RequiredDuringSchedulingIgnoredDuringExecution) &&
		weightedPodAffinityTermListsEqual(a.PreferredDuringSchedulingIgnoredDuringExecution, b.PreferredDuringSchedulingIgnoredDuringExecution)
}

func podAntiAffinitiesEqual(a, b *apiv1.PodAntiAffinity) bool {
	if a == nil || b == nil {
		return a == b
	}
	return podAffinityTermListsEqual(a.RequiredDuringSchedulingIgnoredDuringExecution, b.RequiredDuringSchedulingIgnoredDuringExecution) &&
		weightedPodAffinityTermListsEqual(a.PreferredDuringSchedulingIgnoredDuringExecution, b.PreferredDuringSchedulingIgnoredDuringExecution)
}

func affinitiesEqual(a, b *apiv1.Affinity) bool {
	if a == nil || b == nil {
		return a == b
	}
	return nodeAffinitiesEqual(a.NodeAffinity, b.NodeAffinity) &&
		podAffinitiesEqual(a.PodAffinity, b.PodAffinity) &&
		podAntiAffinitiesEqual(a.PodAntiAffinity, b.PodAntiAffinity)
}

func tolerationsEqual(a, b []apiv1.Toleration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Key != b[i].Key || a[i].Operator != b[i].Operator || a[i].Value != b[i].Value ||
			a[i].Effect != b[i].Effect || !ptrValueEqual(a[i].TolerationSeconds, b[i].TolerationSeconds) {
			return false
		}
	}
	return true
}

func topologySpreadConstraintsEqual(a, b []apiv1.TopologySpreadConstraint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		ca, cb := &a[i], &b[i]
		if ca.MaxSkew != cb.MaxSkew || ca.TopologyKey != cb.TopologyKey || ca.WhenUnsatisfiable != cb.WhenUnsatisfiable ||
			!ptrValueEqual(ca.MinDomains, cb.MinDomains) ||
			!ptrValueEqual(ca.NodeAffinityPolicy, cb.NodeAffinityPolicy) ||
			!ptrValueEqual(ca.NodeTaintsPolicy, cb.NodeTaintsPolicy) ||
			!slices.Equal(ca.MatchLabelKeys, cb.MatchLabelKeys) ||
			!labelSelectorsEqual(ca.LabelSelector, cb.LabelSelector) {
			return false
		}
	}
	return true
}

func containersEqual(a, b *apiv1.Container, ignoreEnv bool) bool {
	if a.Name != b.Name || a.Image != b.Image || a.WorkingDir != b.WorkingDir ||
		a.TerminationMessagePath != b.TerminationMessagePath ||
		a.TerminationMessagePolicy != b.TerminationMessagePolicy ||
		a.ImagePullPolicy != b.ImagePullPolicy ||
		a.Stdin != b.Stdin || a.StdinOnce != b.StdinOnce || a.TTY != b.TTY ||
		!ptrValueEqual(a.RestartPolicy, b.RestartPolicy) ||
		!slices.Equal(a.Command, b.Command) || !slices.Equal(a.Args, b.Args) ||
		!comparableSlicesEqual(a.Ports, b.Ports) ||
		!comparableSlicesEqual(a.ResizePolicy, b.ResizePolicy) ||
		!resourceRequirementsEqual(&a.Resources, &b.Resources) {
		return false
	}
	if (len(a.EnvFrom) != 0 || len(b.EnvFrom) != 0) && !semanticEqualFallback(&a.EnvFrom, &b.EnvFrom) {
		return false
	}
	if !ignoreEnv && (len(a.Env) != 0 || len(b.Env) != 0) && !semanticEqualFallback(&a.Env, &b.Env) {
		return false
	}
	if (len(a.RestartPolicyRules) != 0 || len(b.RestartPolicyRules) != 0) && !semanticEqualFallback(&a.RestartPolicyRules, &b.RestartPolicyRules) {
		return false
	}
	if (len(a.VolumeMounts) != 0 || len(b.VolumeMounts) != 0) && !semanticEqualFallback(&a.VolumeMounts, &b.VolumeMounts) {
		return false
	}
	if (len(a.VolumeDevices) != 0 || len(b.VolumeDevices) != 0) && !semanticEqualFallback(&a.VolumeDevices, &b.VolumeDevices) {
		return false
	}
	if (a.LivenessProbe != nil || b.LivenessProbe != nil) && !semanticEqualFallback(&a.LivenessProbe, &b.LivenessProbe) {
		return false
	}
	if (a.ReadinessProbe != nil || b.ReadinessProbe != nil) && !semanticEqualFallback(&a.ReadinessProbe, &b.ReadinessProbe) {
		return false
	}
	if (a.StartupProbe != nil || b.StartupProbe != nil) && !semanticEqualFallback(&a.StartupProbe, &b.StartupProbe) {
		return false
	}
	if (a.Lifecycle != nil || b.Lifecycle != nil) && !semanticEqualFallback(&a.Lifecycle, &b.Lifecycle) {
		return false
	}
	if (a.SecurityContext != nil || b.SecurityContext != nil) && !semanticEqualFallback(&a.SecurityContext, &b.SecurityContext) {
		return false
	}
	return true
}

func containerListsEqual(a, b []apiv1.Container, ignoreEnv bool) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !containersEqual(&a[i], &b[i], ignoreEnv) {
			return false
		}
	}
	return true
}

// podSpecsEqual is a typed, allocation-free (for common pods) equivalent of
// apiequality.Semantic.DeepEqual(*a, *b). Every PodSpec field must be compared here;
// TestPodSpecsEqualSanitizedFieldCoverage guards against new upstream fields.
func podSpecsEqual(a, b *apiv1.PodSpec, ignoreHostnameAndEnv bool) bool {
	if a.RestartPolicy != b.RestartPolicy || a.DNSPolicy != b.DNSPolicy ||
		a.ServiceAccountName != b.ServiceAccountName || a.DeprecatedServiceAccount != b.DeprecatedServiceAccount ||
		a.NodeName != b.NodeName || a.HostNetwork != b.HostNetwork || a.HostPID != b.HostPID || a.HostIPC != b.HostIPC ||
		(!ignoreHostnameAndEnv && a.Hostname != b.Hostname) || a.Subdomain != b.Subdomain || a.SchedulerName != b.SchedulerName ||
		a.PriorityClassName != b.PriorityClassName ||
		!ptrValueEqual(a.TerminationGracePeriodSeconds, b.TerminationGracePeriodSeconds) ||
		!ptrValueEqual(a.ActiveDeadlineSeconds, b.ActiveDeadlineSeconds) ||
		!ptrValueEqual(a.AutomountServiceAccountToken, b.AutomountServiceAccountToken) ||
		!ptrValueEqual(a.ShareProcessNamespace, b.ShareProcessNamespace) ||
		!ptrValueEqual(a.Priority, b.Priority) ||
		!ptrValueEqual(a.RuntimeClassName, b.RuntimeClassName) ||
		!ptrValueEqual(a.EnableServiceLinks, b.EnableServiceLinks) ||
		!ptrValueEqual(a.PreemptionPolicy, b.PreemptionPolicy) ||
		!ptrValueEqual(a.SetHostnameAsFQDN, b.SetHostnameAsFQDN) ||
		!ptrValueEqual(a.HostUsers, b.HostUsers) ||
		!ptrValueEqual(a.HostnameOverride, b.HostnameOverride) ||
		!ptrValueEqual(a.OS, b.OS) ||
		!stringMapsEqual(a.NodeSelector, b.NodeSelector) ||
		!resourceListsEqual(a.Overhead, b.Overhead) ||
		!comparableSlicesEqual(a.ImagePullSecrets, b.ImagePullSecrets) ||
		!comparableSlicesEqual(a.ReadinessGates, b.ReadinessGates) ||
		!comparableSlicesEqual(a.SchedulingGates, b.SchedulingGates) ||
		!tolerationsEqual(a.Tolerations, b.Tolerations) ||
		!topologySpreadConstraintsEqual(a.TopologySpreadConstraints, b.TopologySpreadConstraints) ||
		!affinitiesEqual(a.Affinity, b.Affinity) ||
		!containerListsEqual(a.Containers, b.Containers, ignoreHostnameAndEnv) ||
		!containerListsEqual(a.InitContainers, b.InitContainers, ignoreHostnameAndEnv) {
		return false
	}
	if a.Resources != nil || b.Resources != nil {
		if a.Resources == nil || b.Resources == nil || !resourceRequirementsEqual(a.Resources, b.Resources) {
			return false
		}
	}
	if (len(a.Volumes) != 0 || len(b.Volumes) != 0) && !semanticEqualFallback(&a.Volumes, &b.Volumes) {
		return false
	}
	if (len(a.EphemeralContainers) != 0 || len(b.EphemeralContainers) != 0) && !semanticEqualFallback(&a.EphemeralContainers, &b.EphemeralContainers) {
		return false
	}
	if (len(a.HostAliases) != 0 || len(b.HostAliases) != 0) && !semanticEqualFallback(&a.HostAliases, &b.HostAliases) {
		return false
	}
	if (len(a.ResourceClaims) != 0 || len(b.ResourceClaims) != 0) && !semanticEqualFallback(&a.ResourceClaims, &b.ResourceClaims) {
		return false
	}
	if (len(a.EvictionResponders) != 0 || len(b.EvictionResponders) != 0) && !semanticEqualFallback(&a.EvictionResponders, &b.EvictionResponders) {
		return false
	}
	if (a.SecurityContext != nil || b.SecurityContext != nil) && !semanticEqualFallback(&a.SecurityContext, &b.SecurityContext) {
		return false
	}
	if (a.DNSConfig != nil || b.DNSConfig != nil) && !semanticEqualFallback(&a.DNSConfig, &b.DNSConfig) {
		return false
	}
	if (a.SchedulingGroup != nil || b.SchedulingGroup != nil) && !semanticEqualFallback(&a.SchedulingGroup, &b.SchedulingGroup) {
		return false
	}
	return true
}

func sanitizePodSpec(podSpec apiv1.PodSpec) apiv1.PodSpec {
	projectedCount := 0
	var singleProjectedName string
	for i := range podSpec.Volumes {
		if podSpec.Volumes[i].Projected != nil {
			projectedCount++
			singleProjectedName = podSpec.Volumes[i].Name
		}
	}

	var projectedVolumeNames map[string]struct{}
	if projectedCount == 0 {
		if len(podSpec.Volumes) == 0 {
			podSpec.Volumes = nil
		}
	} else {
		if projectedCount > 1 {
			projectedVolumeNames = make(map[string]struct{}, projectedCount)
		}
		var volumes []apiv1.Volume
		if remaining := len(podSpec.Volumes) - projectedCount; remaining > 0 {
			volumes = make([]apiv1.Volume, 0, remaining)
		}
		for i := range podSpec.Volumes {
			if podSpec.Volumes[i].Projected == nil {
				volumes = append(volumes, podSpec.Volumes[i])
			} else if projectedVolumeNames != nil {
				projectedVolumeNames[podSpec.Volumes[i].Name] = struct{}{}
			}
		}
		podSpec.Volumes = volumes
	}

	podSpec.Containers = sanitizeContainers(podSpec.Containers, projectedCount, singleProjectedName, projectedVolumeNames)
	podSpec.InitContainers = sanitizeContainers(podSpec.InitContainers, projectedCount, singleProjectedName, projectedVolumeNames)
	podSpec.Hostname = ""
	return podSpec
}

func isProjectedVolumeName(name string, projectedCount int, singleProjectedName string, projectedVolumeNames map[string]struct{}) bool {
	if projectedCount == 0 {
		return false
	}
	if projectedCount == 1 {
		return name == singleProjectedName
	}
	_, ok := projectedVolumeNames[name]
	return ok
}

func sanitizeContainers(containers []apiv1.Container, projectedCount int, singleProjectedName string, projectedVolumeNames map[string]struct{}) []apiv1.Container {
	if len(containers) == 0 {
		return containers
	}
	needsClone := false
	for i := range containers {
		c := &containers[i]
		if c.Env != nil {
			needsClone = true
			break
		}
		if c.VolumeMounts != nil {
			if len(c.VolumeMounts) == 0 {
				needsClone = true
				break
			}
			if projectedCount > 0 {
				for j := range c.VolumeMounts {
					if isProjectedVolumeName(c.VolumeMounts[j].Name, projectedCount, singleProjectedName, projectedVolumeNames) {
						needsClone = true
						break
					}
				}
				if needsClone {
					break
				}
			}
		}
	}
	if !needsClone {
		return containers
	}

	cloned := slices.Clone(containers)
	for i := range cloned {
		cloned[i].Env = nil
		mounts := cloned[i].VolumeMounts
		if mounts == nil {
			continue
		}
		if len(mounts) == 0 {
			cloned[i].VolumeMounts = nil
			continue
		}
		if projectedCount == 0 {
			continue
		}
		dropCount := 0
		for j := range mounts {
			if isProjectedVolumeName(mounts[j].Name, projectedCount, singleProjectedName, projectedVolumeNames) {
				dropCount++
			}
		}
		if dropCount == 0 {
			continue
		}
		if dropCount == len(mounts) {
			cloned[i].VolumeMounts = nil
			continue
		}
		filtered := make([]apiv1.VolumeMount, 0, len(mounts)-dropCount)
		for j := range mounts {
			if !isProjectedVolumeName(mounts[j].Name, projectedCount, singleProjectedName, projectedVolumeNames) {
				filtered = append(filtered, mounts[j])
			}
		}
		cloned[i].VolumeMounts = filtered
	}
	return cloned
}
