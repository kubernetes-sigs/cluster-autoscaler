/*
Copyright 2017 The Kubernetes Authors.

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

package pod

import (
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/pkg/kubelet/types"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	resourcehelper "k8s.io/component-helpers/resource"
)

const (
	// DaemonSetPodAnnotationKey - annotation use to informs the cluster-autoscaler controller when a pod needs to be considered as a Daemonset's Pod.
	DaemonSetPodAnnotationKey = "cluster-autoscaler.kubernetes.io/daemonset-pod"
)

// IsDaemonSetPod returns true if the Pod should be considered as Pod managed by a DaemonSet
func IsDaemonSetPod(pod *apiv1.Pod) bool {
	controllerRef := metav1.GetControllerOfNoCopy(pod)
	if controllerRef != nil && controllerRef.Kind == "DaemonSet" {
		return true
	}
	if len(pod.Annotations) == 0 {
		return false
	}
	return pod.Annotations[DaemonSetPodAnnotationKey] == "true"
}

// IsMirrorPod checks whether the pod is a mirror pod.
func IsMirrorPod(pod *apiv1.Pod) bool {
	if len(pod.Annotations) == 0 {
		return false
	}
	_, found := pod.Annotations[types.ConfigMirrorAnnotationKey]
	return found
}

// IsStaticPod returns true if the pod is a static pod.
func IsStaticPod(pod *apiv1.Pod) bool {
	if len(pod.Annotations) > 0 {
		if source, ok := pod.Annotations[types.ConfigSourceAnnotationKey]; ok {
			return source != types.ApiserverSource
		}
	}
	return false
}

// FilterRecreatablePods filters pods that will be recreated by their controllers
func FilterRecreatablePods(pods []*apiv1.Pod) []*apiv1.Pod {
	filtered := make([]*apiv1.Pod, 0, len(pods))
	for _, p := range pods {
		if !isRecreatablePod(p) {
			continue
		}
		filtered = append(filtered, p)
	}
	return filtered
}

// isRecreatablePod is equivalent to !(IsStaticPod(p) || IsMirrorPod(p) || IsDaemonSetPod(p)),
// but checks the cheap controller reference first and reads the annotations map at most once
// per key, skipping all map lookups for pods without annotations.
func isRecreatablePod(p *apiv1.Pod) bool {
	if controllerRef := metav1.GetControllerOfNoCopy(p); controllerRef != nil && controllerRef.Kind == "DaemonSet" {
		return false
	}
	annotations := p.Annotations
	if len(annotations) == 0 {
		return true
	}
	if source, ok := annotations[types.ConfigSourceAnnotationKey]; ok && source != types.ApiserverSource {
		return false
	}
	if _, found := annotations[types.ConfigMirrorAnnotationKey]; found {
		return false
	}
	return annotations[DaemonSetPodAnnotationKey] != "true"
}

// ClearPodNodeNames removes node name from pods
func ClearPodNodeNames(pods []*apiv1.Pod) []*apiv1.Pod {
	if len(pods) == 0 {
		return []*apiv1.Pod{}
	}
	copies := make([]apiv1.Pod, len(pods))
	newPods := make([]*apiv1.Pod, len(pods))
	for i, podPtr := range pods {
		copies[i] = *podPtr
		copies[i].Spec.NodeName = ""
		newPods[i] = &copies[i]
	}
	return newPods
}

// PodRequests calculates Pod requests using a common resource helper shared with the scheduler
func PodRequests(pod *apiv1.Pod) apiv1.ResourceList {
	inPlacePodVerticalScalingEnabled := utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScaling)
	podLevelResourcesEnabled := utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResources)

	return resourcehelper.PodRequests(pod, resourcehelper.PodResourcesOptions{
		UseStatusResources:    inPlacePodVerticalScalingEnabled,
		SkipPodLevelResources: !podLevelResourcesEnabled,
	})
}

// HasEffectiveStatusResources reports whether pod carries status-level resize or
// allocation state that can diverge from container spec requests when
// UseStatusResources is enabled.
func HasEffectiveStatusResources(pod *apiv1.Pod, inPlacePodLevelResourcesVerticalScalingEnabled bool) bool {
	if inPlacePodLevelResourcesVerticalScalingEnabled &&
		pod.Status.AllocatedResources != nil &&
		pod.Status.Resources != nil &&
		pod.Status.Resources.Requests != nil {
		return true
	}
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == apiv1.PodResizePending {
			if pod.Status.Conditions[i].Reason == apiv1.PodReasonInfeasible {
				return true
			}
			break
		}
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if cs.AllocatedResources != nil || (cs.Resources != nil && cs.Resources.Requests != nil) {
			return true
		}
	}
	for i := range pod.Status.InitContainerStatuses {
		cs := &pod.Status.InitContainerStatuses[i]
		if cs.AllocatedResources != nil || (cs.Resources != nil && cs.Resources.Requests != nil) {
			return true
		}
	}
	return false
}

func canUseFastPodRequests(pod *apiv1.Pod) bool {
	if pod == nil {
		return false
	}
	if len(pod.Spec.Overhead) > 0 {
		return false
	}
	if pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0 &&
		utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResources) {
		return false
	}
	if HasEffectiveStatusResources(pod, false) &&
		utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScaling) {
		return false
	}
	return true
}

func isRestartableInitContainer(container *apiv1.Container) bool {
	return container.RestartPolicy != nil && *container.RestartPolicy == apiv1.ContainerRestartPolicyAlways
}

// PodCPUMemoryRequests computes a pod's aggregate CPU and memory requests with the
// exact same semantics as PodRequests, avoiding temporary ResourceList map allocations
// for standard pods.
func PodCPUMemoryRequests(pod *apiv1.Pod) (cpu resource.Quantity, memory resource.Quantity) {
	if !canUseFastPodRequests(pod) {
		reqs := PodRequests(pod)
		return reqs[apiv1.ResourceCPU], reqs[apiv1.ResourceMemory]
	}

	if len(pod.Spec.Containers) == 1 && len(pod.Spec.InitContainers) == 0 {
		reqs := pod.Spec.Containers[0].Resources.Requests
		return reqs[apiv1.ResourceCPU], reqs[apiv1.ResourceMemory]
	}

	for i := range pod.Spec.Containers {
		reqs := pod.Spec.Containers[i].Resources.Requests
		if len(reqs) == 0 {
			continue
		}
		if q, ok := reqs[apiv1.ResourceCPU]; ok {
			if q.Sign() < 0 {
				full := PodRequests(pod)
				return full[apiv1.ResourceCPU], full[apiv1.ResourceMemory]
			}
			cpu.Add(q)
		}
		if q, ok := reqs[apiv1.ResourceMemory]; ok {
			if q.Sign() < 0 {
				full := PodRequests(pod)
				return full[apiv1.ResourceCPU], full[apiv1.ResourceMemory]
			}
			memory.Add(q)
		}
	}

	if len(pod.Spec.InitContainers) > 0 {
		var restartableCPU, restartableMem resource.Quantity
		var maxInitCPU, maxInitMem resource.Quantity
		for i := range pod.Spec.InitContainers {
			c := &pod.Spec.InitContainers[i]
			reqs := c.Resources.Requests
			cCPU, hasCPU := reqs[apiv1.ResourceCPU]
			cMem, hasMem := reqs[apiv1.ResourceMemory]
			if (hasCPU && cCPU.Sign() < 0) || (hasMem && cMem.Sign() < 0) {
				full := PodRequests(pod)
				return full[apiv1.ResourceCPU], full[apiv1.ResourceMemory]
			}
			if isRestartableInitContainer(c) {
				if hasCPU {
					cpu.Add(cCPU)
					restartableCPU.Add(cCPU)
					if restartableCPU.Cmp(maxInitCPU) > 0 {
						maxInitCPU = restartableCPU.DeepCopy()
					}
				}
				if hasMem {
					memory.Add(cMem)
					restartableMem.Add(cMem)
					if restartableMem.Cmp(maxInitMem) > 0 {
						maxInitMem = restartableMem.DeepCopy()
					}
				}
			} else {
				if hasCPU || !restartableCPU.IsZero() {
					var combined resource.Quantity
					combined.Add(restartableCPU)
					if hasCPU {
						combined.Add(cCPU)
					}
					if combined.Cmp(maxInitCPU) > 0 {
						maxInitCPU = combined
					}
				}
				if hasMem || !restartableMem.IsZero() {
					var combined resource.Quantity
					combined.Add(restartableMem)
					if hasMem {
						combined.Add(cMem)
					}
					if combined.Cmp(maxInitMem) > 0 {
						maxInitMem = combined
					}
				}
			}
		}
		if maxInitCPU.Cmp(cpu) > 0 {
			cpu = maxInitCPU
		}
		if maxInitMem.Cmp(memory) > 0 {
			memory = maxInitMem
		}
	}

	return cpu, memory
}

// PodResourceRequest computes a pod's aggregate request for a single resourceName
// with the exact same semantics as PodRequests, avoiding temporary ResourceList
// map allocations for standard pods.
func PodResourceRequest(pod *apiv1.Pod, resourceName apiv1.ResourceName) resource.Quantity {
	if !canUseFastPodRequests(pod) {
		return PodRequests(pod)[resourceName]
	}

	if len(pod.Spec.Containers) == 1 && len(pod.Spec.InitContainers) == 0 {
		return pod.Spec.Containers[0].Resources.Requests[resourceName]
	}

	var total resource.Quantity
	for i := range pod.Spec.Containers {
		if q, ok := pod.Spec.Containers[i].Resources.Requests[resourceName]; ok {
			if q.Sign() < 0 {
				return PodRequests(pod)[resourceName]
			}
			total.Add(q)
		}
	}

	if len(pod.Spec.InitContainers) > 0 {
		var restartable, maxInit resource.Quantity
		for i := range pod.Spec.InitContainers {
			c := &pod.Spec.InitContainers[i]
			q, ok := c.Resources.Requests[resourceName]
			if ok && q.Sign() < 0 {
				return PodRequests(pod)[resourceName]
			}
			if isRestartableInitContainer(c) {
				if ok {
					total.Add(q)
					restartable.Add(q)
					if restartable.Cmp(maxInit) > 0 {
						maxInit = restartable.DeepCopy()
					}
				}
			} else if ok || !restartable.IsZero() {
				var combined resource.Quantity
				combined.Add(restartable)
				if ok {
					combined.Add(q)
				}
				if combined.Cmp(maxInit) > 0 {
					maxInit = combined
				}
			}
		}
		if maxInit.Cmp(total) > 0 {
			total = maxInit
		}
	}

	return total
}

// PodHasResourceRequest reports whether PodRequests(pod) would contain any
// resource name satisfying match, avoiding map allocation for standard pods.
func PodHasResourceRequest(pod *apiv1.Pod, match func(apiv1.ResourceName) bool) bool {
	if !canUseFastPodRequests(pod) {
		for resourceName := range PodRequests(pod) {
			if match(resourceName) {
				return true
			}
		}
		return false
	}
	for i := range pod.Spec.Containers {
		for resourceName := range pod.Spec.Containers[i].Resources.Requests {
			if match(resourceName) {
				return true
			}
		}
	}
	for i := range pod.Spec.InitContainers {
		for resourceName := range pod.Spec.InitContainers[i].Resources.Requests {
			if match(resourceName) {
				return true
			}
		}
	}
	return false
}

// GetPodFromTemplate generates a Pod from a PodTemplateSpec.
//
// Source: https://github.com/kubernetes/kubernetes/blob/f366ba158ab7f0370e4e988dca8b0330a5952f43/pkg/controller/controller_utils.go#L562
func GetPodFromTemplate(template *apiv1.PodTemplateSpec) *apiv1.Pod {
	desiredLabels := getPodsLabelSet(template)
	desiredFinalizers := getPodsFinalizers(template)
	desiredAnnotations := getPodsAnnotationSet(template)

	pod := &apiv1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      desiredLabels,
			Annotations: desiredAnnotations,
			Finalizers:  desiredFinalizers,
		},
	}

	pod.Spec = template.Spec
	return pod
}

func getPodsLabelSet(template *apiv1.PodTemplateSpec) labels.Set {
	desiredLabels := make(labels.Set)
	for k, v := range template.Labels {
		desiredLabels[k] = v
	}
	return desiredLabels
}

func getPodsFinalizers(template *apiv1.PodTemplateSpec) []string {
	desiredFinalizers := make([]string, len(template.Finalizers))
	copy(desiredFinalizers, template.Finalizers)
	return desiredFinalizers
}

func getPodsAnnotationSet(template *apiv1.PodTemplateSpec) labels.Set {
	desiredAnnotations := make(labels.Set)
	for k, v := range template.Annotations {
		desiredAnnotations[k] = v
	}
	return desiredAnnotations
}
