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

package common

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
)

const (
	podTemplateNamePrefix = "capacitybuffer-"
	podTemplateNameSuffix = "-managed-pod-template"
)

// ManagedPodTemplateName returns the deterministic managed PodTemplate name for a CapacityBuffer UID.
func ManagedPodTemplateName(bufferUID types.UID) string {
	return podTemplateNamePrefix + string(bufferUID) + podTemplateNameSuffix
}

// HasManagedPodTemplateName reports whether name matches the reserved managed PodTemplate pattern.
func HasManagedPodTemplateName(name string) bool {
	minLen := len(podTemplateNamePrefix) + len(podTemplateNameSuffix)
	return len(name) >= minLen && strings.HasPrefix(name, podTemplateNamePrefix) && strings.HasSuffix(name, podTemplateNameSuffix)
}

// SetBufferAsReadyForProvisioning updates the passed buffer object with the rest of the attributes and sets its condition to ready
func SetBufferAsReadyForProvisioning(buffer *v1.CapacityBuffer, PodTemplateRef *v1.LocalObjectRef, podTemplateGeneration *int64, replicas *int32, provStrategy *string) {
	buffer.Status.PodTemplateRef = PodTemplateRef
	buffer.Status.Replicas = replicas
	buffer.Status.PodTemplateGeneration = podTemplateGeneration
	buffer.Status.ProvisioningStrategy = mapEmptyProvStrategyToDefault(provStrategy)
	readyCondition := metav1.Condition{
		Type:               capacitybuffer.ReadyForProvisioningCondition,
		Status:             metav1.ConditionTrue,
		Message:            "ready",
		Reason:             capacitybuffer.AttributesSetSuccessfullyReason,
		LastTransitionTime: metav1.Time{Time: time.Now()},
	}
	if buffer.Status.Conditions == nil {
		buffer.Status.Conditions = make([]metav1.Condition, 0)
	}
	meta.SetStatusCondition(&buffer.Status.Conditions, readyCondition)
}

// SetBufferAsNotReadyForProvisioning updates the passed buffer object with the rest of the attributes and sets its condition to not ready with the passed error
func SetBufferAsNotReadyForProvisioning(buffer *v1.CapacityBuffer, PodTemplateRef *v1.LocalObjectRef, podTemplateGeneration *int64, replicas *int32, provStrategy *string, err error) {
	errorMessage := "Buffer not ready for provisioning"
	if err != nil {
		errorMessage = fmt.Sprintf("%s: %s", errorMessage, err.Error())
	}

	buffer.Status.PodTemplateRef = PodTemplateRef
	buffer.Status.Replicas = replicas
	buffer.Status.PodTemplateGeneration = podTemplateGeneration
	buffer.Status.ProvisioningStrategy = mapEmptyProvStrategyToDefault(provStrategy)
	notReadyCondition := metav1.Condition{
		Type:               capacitybuffer.ReadyForProvisioningCondition,
		Status:             metav1.ConditionFalse,
		Message:            errorMessage,
		Reason:             "error",
		LastTransitionTime: metav1.Time{Time: time.Now()},
	}
	if buffer.Status.Conditions == nil {
		buffer.Status.Conditions = make([]metav1.Condition, 0)
	}
	meta.SetStatusCondition(&buffer.Status.Conditions, notReadyCondition)
}

func mapEmptyProvStrategyToDefault(ps *string) *string {
	if ps != nil && *ps == "" {
		defaultProvStrategy := capacitybuffer.ActiveProvisioningStrategy
		ps = &defaultProvStrategy
	}
	return ps
}

// UpdateBufferStatusToFailedProvisioning updates the status of the passed buffer and set Provisioning to false with the passes reason and message
func UpdateBufferStatusToFailedProvisioning(buffer *v1.CapacityBuffer, reason, errorMessage string) bool {
	newCondition := metav1.Condition{
		Type:               capacitybuffer.ProvisioningCondition,
		Status:             metav1.ConditionFalse,
		Message:            errorMessage,
		Reason:             reason,
		LastTransitionTime: metav1.Time{Time: time.Now()},
	}
	if buffer.Status.Conditions == nil {
		buffer.Status.Conditions = make([]metav1.Condition, 0)
	}
	return meta.SetStatusCondition(&buffer.Status.Conditions, newCondition)
}

// UpdateBufferStatusToSuccessfullyProvisioning updates the status of the passed buffer and set Provisioning to true with the passes reason
func UpdateBufferStatusToSuccessfullyProvisioning(buffer *v1.CapacityBuffer, reason string) {
	newCondition := metav1.Condition{
		Type:               capacitybuffer.ProvisioningCondition,
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		LastTransitionTime: metav1.Time{Time: time.Now()},
	}
	if buffer.Status.Conditions == nil {
		buffer.Status.Conditions = make([]metav1.Condition, 0)
	}
	meta.SetStatusCondition(&buffer.Status.Conditions, newCondition)
}

// MarkBufferAsLimitedByQuota adds or updates the LimitedByQuotas condition with True
// value and a human-readable message about exceeded quotas.
func MarkBufferAsLimitedByQuota(buffer *v1.CapacityBuffer, desiredReplicas, allowedReplicas int32, exceededQuotas []string) {
	// Sort quota names so the condition Message stays identical regardless of
	// input order (e.g., informer map iteration) and StatusUpdater's DeepEqual
	// skips no-op status writes.
	sorted := slices.Clone(exceededQuotas)
	slices.Sort(sorted)
	msg := fmt.Sprintf(
		"Buffer replicas limited from %d to %d due to quotas: %s", desiredReplicas, allowedReplicas, strings.Join(sorted, ", "),
	)
	buffer.Status.Replicas = &allowedReplicas
	UpdateBufferStatusLimitedByQuotas(buffer, true, msg)
}

// UpdateBufferStatusLimitedByQuotas adds or updates the LimitedByQuotas condition
func UpdateBufferStatusLimitedByQuotas(buffer *v1.CapacityBuffer, isLimited bool, message string) {
	status := metav1.ConditionFalse
	if isLimited {
		status = metav1.ConditionTrue
	}

	newCondition := metav1.Condition{
		Type:               capacitybuffer.LimitedByQuotasCondition,
		Status:             status,
		Message:            message,
		Reason:             capacitybuffer.LimitedByQuotasReason,
		LastTransitionTime: metav1.Time{Time: time.Now()},
		ObservedGeneration: buffer.Generation,
	}

	if buffer.Status.Conditions == nil {
		buffer.Status.Conditions = make([]metav1.Condition, 0)
	}
	meta.SetStatusCondition(&buffer.Status.Conditions, newCondition)
}
