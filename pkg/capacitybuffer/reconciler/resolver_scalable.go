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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/klog/v2"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	scalableobject "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/reconciler/scalable_objects"
)

// scalableRefResolver resolves scalableRef buffers into a resolvedSpec.
type scalableRefResolver struct {
	fakePodResolver    fakepods.Resolver
	scaleResolver      *scalableobject.ScaleObjectPodResolver
	supportedResolvers map[string]scalableobject.ScalableObjectTemplateResolver
}

func newScalableRefResolver(client *cbclient.CapacityBufferClient, fakePodResolver fakepods.Resolver) *scalableRefResolver {
	supportedResolvers := map[string]scalableobject.ScalableObjectTemplateResolver{}
	for _, scalableObject := range scalableobject.GetSupportedScalableObjectResolvers(client) {
		supportedResolvers[scalableObject.GetResolverKey()] = scalableObject
	}
	scaleResolver := scalableobject.NewScaleObjectPodResolver(client)

	return &scalableRefResolver{
		fakePodResolver:    fakePodResolver,
		supportedResolvers: supportedResolvers,
		scaleResolver:      scaleResolver,
	}
}

func (r *scalableRefResolver) useSupportedResolvers(buffer *v1beta1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	resolverKey := scalableobject.GetResolverKey(buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind)
	scalableObj, found := r.supportedResolvers[resolverKey]
	if found {
		return scalableObj.GetTemplateAndReplicas(buffer.Namespace, buffer.Spec.ScalableRef.Name)
	}
	err := fmt.Errorf("kind %v/%v is not supported to use pod template", buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind)
	return nil, nil, err
}

func (r *scalableRefResolver) useScaleResolver(buffer *v1beta1.CapacityBuffer) (*corev1.PodTemplateSpec, *int32, error) {
	return r.scaleResolver.GetTemplateAndReplicas(buffer.Namespace, buffer.Spec.ScalableRef.APIGroup, buffer.Spec.ScalableRef.Kind, buffer.Spec.ScalableRef.Name)
}

func (r *scalableRefResolver) Resolve(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error) {
	if buffer.Spec.ScalableRef == nil {
		return nil, nil
	}

	// 1. Try resolving a live pod.
	// This is the preferred method as it uses the exact spec from a running pod, which is fully defaulted.
	// TODO: plumb ctx through ScaleObjectPodResolver.GetTemplateAndReplicas and
	// CapacityBufferClient live-pod lookups so they can be canceled in flight.
	spec, replicas, livePodErr := r.useScaleResolver(buffer)
	// TODO: if fetching the live pod fails, but resolving the scalable object spec
	// succeeds, error from fetching the live pod is hidden from the user. We should
	// record an event here.
	if livePodErr != nil {
		klog.ErrorS(livePodErr, "capacity buffer scalable objects resolver: failed to resolve live pod", "buffer", klog.KObj(buffer))
	}
	if spec != nil {
		return &resolvedSpec{PodTemplateSpec: spec, ScalableReplicas: replicas}, nil
	}

	// 2. Resolve from scalable resource.
	// If live pod is not available, we fetch the spec from the scalable resource and
	// call server dry run on a pod with that spec to trigger pod defaulting and mutation webhooks.
	spec, replicas, resolveErr := r.useSupportedResolvers(buffer)
	if resolveErr != nil {
		if livePodErr != nil {
			return nil, fmt.Errorf("failed to resolve live pod: %w, failed to resolve scalable object: %w", livePodErr, resolveErr)
		}
		return nil, fmt.Errorf("failed to resolve scalable object: %w", resolveErr)
	}

	if r.fakePodResolver == nil {
		return nil, errors.New("fake pod resolver is not configured")
	}
	fakePod, err := r.fakePodResolver.Resolve(ctx, buffer.Namespace, spec)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve pod spec: %w", err)
	}
	return &resolvedSpec{PodTemplateSpec: podTemplateSpecFromPod(fakePod), ScalableReplicas: replicas}, nil
}
