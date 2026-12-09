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
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
)

// resolvedSpec holds the defaulted PodTemplateSpec resolved from a buffer's spec,
// along with the referenced scalable object's replica count when applicable.
type resolvedSpec struct {
	PodTemplateSpec  *corev1.PodTemplateSpec
	ScalableReplicas *int32
}

// resolver resolves a buffer's spec into a resolvedSpec.
// Returns (nil, nil) when it does not handle the buffer's spec.
type resolver interface {
	Resolve(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error)
}

func defaultResolvers(client *cbclient.CapacityBufferClient, fakePodResolver fakepods.Resolver) []resolver {
	return []resolver{
		newPodTemplateRefResolver(client, fakePodResolver),
		newScalableRefResolver(client, fakePodResolver),
	}
}
