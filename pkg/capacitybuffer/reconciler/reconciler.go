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

// Package reconciler resolves CapacityBuffer specs, runs policy validators,
// materializes managed PodTemplates, allocates namespace ResourceQuotas, and
// persists buffer status updates.
package reconciler

import (
	"context"
	"errors"
	"fmt"
	"sort"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/common"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/filters"
	cbmetrics "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/updater"
)

// Validator checks whether a resolved CapacityBuffer is allowed to be provisioned.
// Returning a non-nil error marks the buffer ReadyForProvisioning=False and
// requeues the namespace with backoff so validators reading unwatched external
// caches can recover without waiting for the periodic resync.
// Returned errors are written to ReadyForProvisioning.Message (user-facing) and
// must be deterministic across retries to avoid redundant status updates.
// Implementations must not mutate buffer or podSpec.
type Validator interface {
	Validate(ctx context.Context, buffer *v1beta1.CapacityBuffer, podSpec *corev1.PodTemplateSpec) error
}

// Options configures a CapacityBuffer Reconciler.
type Options struct {
	// FakePodResolver resolves defaulted fake Pods from pod templates (for example
	// via server-side dry-run). Required for PodTemplateRef and fallback ScalableRef resolution.
	FakePodResolver fakepods.Resolver

	// Strategies lists the ProvisioningStrategy values this reconciler manages.
	// An empty string matches buffers with an unset or empty spec.provisioningStrategy.
	Strategies []string

	// Validators run read-only policy checks against each resolved PodTemplateSpec
	// before the managed PodTemplate is created or updated.
	Validators []Validator

	// Clock provides timestamps for ReconciliationCache updates. Defaults to clock.RealClock{}.
	Clock clock.Clock

	// ReconciliationCache optionally records per-buffer reconciliation timestamps for metrics.
	ReconciliationCache *cbmetrics.ReconciliationCache
}

// Reconciler reconciles all CapacityBuffers within a namespace.
//
// Buffers must be reconciled per namespace because ResourceQuota allocation
// depends on the combined requests of all active buffers in the namespace.
type Reconciler struct {
	client                  *cbclient.CapacityBufferClient
	strategyFilter          filter.Filter
	resolvers               []resolver
	validators              []Validator
	quotaAllocator          *resourceQuotaAllocator
	statusUpdater           updater.StatusUpdater
	clock                   clock.Clock
	reconciliationTimeCache *cbmetrics.ReconciliationCache
}

// New creates a Reconciler configured with opts.
func New(client *cbclient.CapacityBufferClient, opts Options) *Reconciler {
	clk := opts.Clock
	if clk == nil {
		clk = clock.RealClock{}
	}
	return &Reconciler{
		client:                  client,
		strategyFilter:          filter.NewStrategyFilter(opts.Strategies),
		resolvers:               defaultResolvers(client, opts.FakePodResolver),
		validators:              opts.Validators,
		quotaAllocator:          newResourceQuotaAllocator(client),
		statusUpdater:           *updater.NewStatusUpdater(client),
		clock:                   clk,
		reconciliationTimeCache: opts.ReconciliationCache,
	}
}

// Reconcile reconciles all CapacityBuffers in the given namespace.
func (r *Reconciler) Reconcile(ctx context.Context, namespace string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	klog.V(5).InfoS("CapacityBuffer controller: reconciling namespace", "namespace", namespace)
	buffers, err := r.client.ListCapacityBuffers(namespace)
	if err != nil {
		return err
	}

	// Filter the desired provisioning strategy.
	// Note: We process ALL buffers in the namespace that match the strategy.
	filteredBuffers, filteredOutBuffers := r.strategyFilter.Filter(ctx, buffers)
	r.updateReconciliationTimeCache(filteredOutBuffers)
	if len(filteredBuffers) == 0 {
		return nil
	}

	// Sort buffers deterministically by CreationTimestamp, then Name. Stable order
	// is required to prevent flakiness of resource quotas allocation.
	sort.Slice(filteredBuffers, func(i, j int) bool {
		if filteredBuffers[i].CreationTimestamp.Time.Equal(filteredBuffers[j].CreationTimestamp.Time) {
			return filteredBuffers[i].Name < filteredBuffers[j].Name
		}
		return filteredBuffers[i].CreationTimestamp.Before(&filteredBuffers[j].CreationTimestamp)
	})

	// Resolve, validate, materialize managed PodTemplates, and compute replicas.
	managedTemplates, reconcileErrors := r.reconcileBuffers(ctx, filteredBuffers)
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, err := range reconcileErrors {
		runtime.HandleError(fmt.Errorf("capacity buffer controller error: %w", err))
	}

	// Allocate resource quotas using the in-memory materialized PodTemplates.
	allocationErrors := r.quotaAllocator.allocate(namespace, filteredBuffers, managedTemplates)
	for _, err := range allocationErrors {
		runtime.HandleError(fmt.Errorf("capacity buffer controller error: %w", err))
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	// Update buffer status by calling API server.
	// TODO: plumb ctx through StatusUpdater.Update and CapacityBufferClient.UpdateCapacityBuffer
	// so in-flight status writes can be canceled during shutdown.
	updatedBuffers, updateErrors := r.statusUpdater.Update(filteredBuffers)
	r.updateReconciliationTimeCache(updatedBuffers)
	for _, err := range updateErrors {
		runtime.HandleError(fmt.Errorf("capacity buffer controller error: %w", err))
	}

	if len(reconcileErrors) > 0 || len(allocationErrors) > 0 || len(updateErrors) > 0 {
		return errors.New("encountered errors during reconciliation")
	}

	return nil
}

func (r *Reconciler) reconcileBuffers(ctx context.Context, buffers []*v1beta1.CapacityBuffer) (map[string]*corev1.PodTemplate, []error) {
	var errs []error
	managedTemplates := make(map[string]*corev1.PodTemplate, len(buffers))
	for _, buffer := range buffers {
		if ctx.Err() != nil {
			break
		}
		if buffer == nil || buffer.DeletionTimestamp != nil {
			continue
		}
		managedPT, err := r.reconcileBuffer(ctx, buffer)
		if err != nil {
			errs = append(errs, fmt.Errorf("capacity buffer %s/%s: %w", buffer.Namespace, buffer.Name, err))
			continue
		}
		if managedPT != nil {
			managedTemplates[buffer.Name] = managedPT
		}
	}
	return managedTemplates, errs
}

func (r *Reconciler) reconcileBuffer(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*corev1.PodTemplate, error) {
	managedPT, scalableReplicas, err := r.preparePodTemplate(ctx, buffer)
	if err != nil {
		if ctx.Err() != nil {
			return nil, err
		}
		common.SetBufferAsNotReadyForProvisioning(buffer, nil, nil, nil, buffer.Spec.ProvisioningStrategy, err)
		if errors.Is(err, errManagedPodTemplateRef) {
			// Deterministic spec error; do not requeue the namespace.
			return nil, nil
		}
		return nil, err
	}
	if managedPT == nil {
		return nil, nil
	}

	numberOfPods, err := getBufferNumberOfPods(buffer, managedPT.Template, scalableReplicas)
	if err != nil {
		conditionErr := fmt.Errorf("couldn't get number of replicas for buffer: %w", err)
		common.SetBufferAsNotReadyForProvisioning(buffer, &v1beta1.LocalObjectRef{Name: managedPT.Name}, &managedPT.Generation, nil, buffer.Spec.ProvisioningStrategy, conditionErr)
		// Not returning an error here, as it would trigger requeue. Hitting this case means
		// the buffer is misconfigured and consecutive reconciliations will also fail until
		// the buffer spec or a related object (pod template, scalable object) is fixed.
		return nil, nil
	}

	common.SetBufferAsReadyForProvisioning(buffer, &v1beta1.LocalObjectRef{Name: managedPT.Name}, &managedPT.Generation, &numberOfPods, buffer.Spec.ProvisioningStrategy)
	return managedPT, nil
}

func (r *Reconciler) preparePodTemplate(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*corev1.PodTemplate, *int32, error) {
	resolved, err := r.resolve(ctx, buffer)
	if err != nil {
		return nil, nil, err
	}
	if resolved == nil {
		return nil, nil, nil
	}
	if resolved.PodTemplateSpec == nil {
		return nil, nil, fmt.Errorf("resolver returned empty pod template spec for buffer %s/%s", buffer.Namespace, buffer.Name)
	}
	if err := r.validate(ctx, buffer, resolved.PodTemplateSpec); err != nil {
		return nil, nil, err
	}
	managedPT, err := ensureManagedPodTemplate(ctx, r.client, buffer, resolved.PodTemplateSpec)
	if err != nil {
		if errors.Is(err, errBufferNotActive) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("failed to create or update managed pod template: %w", err)
	}
	return managedPT, resolved.ScalableReplicas, nil
}

func (r *Reconciler) resolve(ctx context.Context, buffer *v1beta1.CapacityBuffer) (*resolvedSpec, error) {
	for _, specResolver := range r.resolvers {
		resolved, err := specResolver.Resolve(ctx, buffer)
		if err != nil || resolved != nil {
			return resolved, err
		}
	}
	return nil, nil
}

func (r *Reconciler) validate(ctx context.Context, buffer *v1beta1.CapacityBuffer, podSpec *corev1.PodTemplateSpec) error {
	for _, validator := range r.validators {
		if err := validator.Validate(ctx, buffer, podSpec); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) updateReconciliationTimeCache(buffers []*v1beta1.CapacityBuffer) {
	if r.reconciliationTimeCache == nil || len(buffers) == 0 {
		return
	}
	r.reconciliationTimeCache.Update(buffers, r.clock.Now())
}
