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

package reconciler

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
)

// podTemplateRefResolver resolves podTemplateRef buffers into a resolvedSpec.
type podTemplateRefResolver struct {
	client   *cbclient.CapacityBufferClient
	resolver fakepods.Resolver
}

func newPodTemplateRefResolver(client *cbclient.CapacityBufferClient, resolver fakepods.Resolver) *podTemplateRefResolver {
	return &podTemplateRefResolver{
		client:   client,
		resolver: resolver,
	}
}

func (r *podTemplateRefResolver) Resolve(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error) {
	if buffer.Spec.PodTemplateRef == nil {
		return nil, nil
	}
	if r.resolver == nil {
		return nil, errors.New("fake pod resolver is not configured")
	}
	sourcePodTemplate, err := r.client.GetPodTemplate(buffer.Namespace, buffer.Spec.PodTemplateRef.Name)
	if err != nil {
		return nil, err
	}
	fakePod, err := r.resolver.Resolve(ctx, buffer.Namespace, &sourcePodTemplate.Template)
	if err != nil {
		return nil, fmt.Errorf("failed to create fake pod: %w", err)
	}
	return &resolvedSpec{PodTemplateSpec: podTemplateSpecFromPod(fakePod)}, nil
}
