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

package translators

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiv1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/common"
)

const serviceAccountVolumeNamePrefix = "kube-api-access-"

var errBufferNotActive = errors.New("capacity buffer is no longer active")

// ensureManagedPodTemplate creates or updates the UID-named managed PodTemplate for buffer.
// It returns errBufferNotActive when an existing PodTemplate is not owned by buffer and the
// live CapacityBuffer is deleting, gone, or replaced by a different UID.
func ensureManagedPodTemplate(ctx context.Context, client *cbclient.CapacityBufferClient, buffer *apiv1.CapacityBuffer, spec *corev1.PodTemplateSpec) (*corev1.PodTemplate, error) {
	target := podTemplateFromSpec(spec, buffer)
	existing, err := client.GetPodTemplate(buffer.Namespace, target.Name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return client.CreatePodTemplate(ctx, target)
		}
		return nil, err
	}

	if err := verifyCanAdoptManagedPodTemplate(ctx, client, buffer, existing); err != nil {
		return nil, err
	}

	if equality.Semantic.DeepEqual(existing.Template, target.Template) &&
		equality.Semantic.DeepEqual(existing.OwnerReferences, target.OwnerReferences) {
		return existing, nil
	}
	existing.OwnerReferences = target.OwnerReferences
	existing.Template = target.Template
	return client.UpdatePodTemplate(ctx, existing)
}

// verifyCanAdoptManagedPodTemplate checks that buffer is still active before adopting existing.
// During --cascade=orphan, GC clears PodTemplate ownerReferences while the CapacityBuffer still
// holds the "orphan" finalizer, which can arrive on podTemplateInformer before bufferInformer
// observes DeletionTimestamp. Returns errBufferNotActive when the live buffer is deleting,
// gone, or replaced by a different UID.
func verifyCanAdoptManagedPodTemplate(ctx context.Context, client *cbclient.CapacityBufferClient, buffer *apiv1.CapacityBuffer, existing *corev1.PodTemplate) error {
	existingController := metav1.GetControllerOfNoCopy(existing)
	if existingController != nil && existingController.UID == buffer.UID {
		return nil
	}
	logger := klog.FromContext(ctx)
	liveBuf, err := client.GetCapacityBufferDirect(ctx, buffer.Namespace, buffer.Name)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			logger.V(4).Info("Skipping adoption of pod template: CapacityBuffer not found", "podTemplate", klog.KObj(existing), "capacityBuffer", klog.KObj(buffer), "uid", buffer.UID)
			return errBufferNotActive
		}
		return fmt.Errorf("verifying owning CapacityBuffer %s/%s before adopting pod template %s: %w", buffer.Namespace, buffer.Name, existing.Name, err)
	}
	if liveBuf.UID != buffer.UID || liveBuf.DeletionTimestamp != nil {
		logger.V(4).Info("Skipping adoption of pod template: CapacityBuffer is deleting or replaced", "podTemplate", klog.KObj(existing), "capacityBuffer", klog.KObj(buffer), "uid", buffer.UID)
		return errBufferNotActive
	}
	return nil
}

func podTemplateFromSpec(pts *corev1.PodTemplateSpec, buffer *apiv1.CapacityBuffer) *corev1.PodTemplate {
	return &corev1.PodTemplate{
		ObjectMeta: metav1.ObjectMeta{
			Name:      common.ManagedPodTemplateName(buffer.UID),
			Namespace: buffer.Namespace,
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion: capacitybuffer.CapacityBufferApiVersion,
					Kind:       capacitybuffer.CapacityBufferKind,
					Name:       buffer.Name,
					UID:        buffer.UID,
					Controller: ptr.To(true),
				},
			},
		},
		Template: corev1.PodTemplateSpec{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      pts.Labels,
				Annotations: pts.Annotations,
			},
			Spec: pts.Spec,
		},
	}
}

func getPodTemplateSpecFromPod(pod *corev1.Pod) *corev1.PodTemplateSpec {
	p := pod.DeepCopy()
	cleanUpServiceAccountVolume(p)
	return &corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      p.Labels,
			Annotations: p.Annotations,
		},
		Spec: p.Spec,
	}
}

// cleanUpServiceAccountVolume removes kube-api-access volume from the pod spec.
//
// Pod returned from server dry run call has kube-api-access volume attached
// with a random suffix (kube-api-access-xxxxx). While this does not affect
// the behavior of the buffer, it triggers unnecessary updates of the managed
// pod template, as the volume name is different with every server dry run request.
// This function prevents these redundant updates.
func cleanUpServiceAccountVolume(pod *corev1.Pod) {
	var volumes []corev1.Volume
	for _, volume := range pod.Spec.Volumes {
		if !strings.HasPrefix(volume.Name, serviceAccountVolumeNamePrefix) {
			volumes = append(volumes, volume)
		}
	}
	pod.Spec.Volumes = volumes
	for i, c := range pod.Spec.Containers {
		var mounts []corev1.VolumeMount
		for _, mount := range c.VolumeMounts {
			if !strings.HasPrefix(mount.Name, serviceAccountVolumeNamePrefix) {
				mounts = append(mounts, mount)
			}
		}
		pod.Spec.Containers[i].VolumeMounts = mounts
	}
	for i, c := range pod.Spec.InitContainers {
		var mounts []corev1.VolumeMount
		for _, mount := range c.VolumeMounts {
			if !strings.HasPrefix(mount.Name, serviceAccountVolumeNamePrefix) {
				mounts = append(mounts, mount)
			}
		}
		pod.Spec.InitContainers[i].VolumeMounts = mounts
	}
}
