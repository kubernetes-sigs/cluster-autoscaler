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

package fakepods

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	podutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

// DryRunResolver creates a fully defaulted and validated Pod using server-side dry-run.
type DryRunResolver struct {
	client kubernetes.Interface
}

// NewDryRunResolver returns a new instance of DryRunResolver.
func NewDryRunResolver(client kubernetes.Interface) *DryRunResolver {
	return &DryRunResolver{
		client: client,
	}
}

// Resolve builds a Pod based on the provided template.
//
// It performs a dry-run create request to the API server, so the Pod goes through
// the Pod defaulting logic, mutation webhooks and validation webhooks. Resulting Pod
// should be identical to a real Pod created with the same spec. The template's
// OwnerReferences are set on the Pod, so that admission webhooks that act on the
// pod's owning workload handle it like the workload's pods.
func (r *DryRunResolver) Resolve(ctx context.Context, namespace string, template *corev1.PodTemplateSpec) (*corev1.Pod, error) {
	pod := podutils.GetPodFromTemplate(template)
	pod.GenerateName = "fake-pod-"
	pod.OwnerReferences = slices.Clone(template.OwnerReferences)

	createdPod, err := r.client.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{
		DryRun: []string{metav1.DryRunAll},
	})
	if err != nil {
		klog.ErrorS(err, "Failed to create dry-run pod for template", "podTemplate", klog.KObj(template))
		return nil, err
	}

	return createdPod, nil
}
