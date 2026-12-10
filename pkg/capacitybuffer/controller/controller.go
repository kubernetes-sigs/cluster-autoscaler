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

package controller

import (
	"context"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"

	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	"k8s.io/utils/clock"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	cbmetrics "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/reconciler"
	scalableobject "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/reconciler/scalable_objects"
)

// NamespaceReconciler reconciles all CapacityBuffers within a namespace.
type NamespaceReconciler interface {
	Reconcile(ctx context.Context, namespace string) error
}

// BufferController performs updates on Buffers and convert them to pods to be injected
type BufferController interface {
	// Start starts the controller, blocks until context is done.
	Start(ctx context.Context) error
	// SetupWithManager registers the controller, and the controllers it owns, with the
	// passed manager. The context bounds the lifetime of the registered controllers.
	SetupWithManager(ctx context.Context, mgr ctrl.Manager) error
}

type bufferController struct {
	client     *cbclient.CapacityBufferClient
	reconciler NamespaceReconciler
	queue      workqueue.TypedRateLimitingInterface[string]
}

// NewBufferController creates a BufferController backed by namespaceReconciler.
func NewBufferController(
	client *cbclient.CapacityBufferClient,
	namespaceReconciler NamespaceReconciler,
) BufferController {
	bc := &bufferController{
		client:     client,
		reconciler: namespaceReconciler,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[string](), workqueue.TypedRateLimitingQueueConfig[string]{Name: "CapacityBuffers"},
		),
	}
	bc.configureEventHandlers()
	return bc
}

// InitializeAndRunDefaultBufferController creates the default Capacity buffer controller and processing interval metric collector
// and runs each of them asynchronously
func InitializeAndRunDefaultBufferController(
	ctx context.Context,
	mgr ctrl.Manager,
	client *cbclient.CapacityBufferClient,
	resolver fakepods.Resolver,
) error {
	realClock := clock.RealClock{}
	reconciledBuffersCache := cbmetrics.NewReconciliationCache()
	// Accepting empty string as it represents nil value for ProvisioningStrategy
	defaultStrategies := []string{capacitybuffer.ActiveProvisioningStrategy, ""}
	bufController := NewDefaultBufferController(client, reconciler.Options{
		FakePodResolver:     resolver,
		Strategies:          defaultStrategies,
		ReconciliationCache: reconciledBuffersCache,
		Clock:               realClock,
	})
	if err := bufController.SetupWithManager(ctx, mgr); err != nil {
		return err
	}

	cbmetrics.RegisterReconciliationTimestampCollector(client, defaultStrategies, reconciledBuffersCache, realClock)
	return nil
}

// NewDefaultBufferController creates a BufferController backed by the default Reconciler configured with opts.
func NewDefaultBufferController(
	client *cbclient.CapacityBufferClient,
	opts reconciler.Options,
) BufferController {
	return NewBufferController(client, reconciler.New(client, opts))
}

func (c *bufferController) configureEventHandlers() {
	// CapacityBuffer Informer
	addEventHandler(c.client.GetBufferInformer(), cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			c.enqueueNamespace(obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldBuf := oldObj.(*v1.CapacityBuffer)
			newBuf := newObj.(*v1.CapacityBuffer)

			// 1. Resync (periodic refresh): reconcile. We want to periodically reconcile
			// all the buffers in case we missed watching a resource that could influence
			// the buffer state.
			if oldBuf.ResourceVersion == newBuf.ResourceVersion {
				c.enqueueNamespace(newObj)
				return
			}

			// 2. Generation changes (spec changes): reconcile.
			if oldBuf.Generation != newBuf.Generation {
				c.enqueueNamespace(newObj)
				return
			}
		},
		DeleteFunc: func(obj interface{}) {
			c.enqueueNamespace(obj)
		},
	})

	// ResourceQuota Informer
	addEventHandler(c.client.GetResourceQuotaInformer(), cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			c.enqueueNamespace(obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldQuota := oldObj.(*corev1.ResourceQuota)
			newQuota := newObj.(*corev1.ResourceQuota)

			// Reconcile only on Status changes (Status.Hard and Status.Used)
			if equality.Semantic.DeepEqual(oldQuota.Status.Hard, newQuota.Status.Hard) &&
				equality.Semantic.DeepEqual(oldQuota.Status.Used, newQuota.Status.Used) {
				return
			}
			c.enqueueNamespace(oldObj)
		},
		DeleteFunc: func(obj interface{}) {
			c.enqueueNamespace(obj)
		},
	})

	// PodTemplate Informer
	addEventHandler(c.client.GetPodTemplateInformer(), cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			c.enqueueBuffersReferencingPodTemplate(obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldMeta, err := meta.Accessor(oldObj)
			if err != nil {
				klog.ErrorS(err, "CapacityBuffer controller: failed to get meta for object")
				return
			}
			newMeta, err := meta.Accessor(newObj)
			if err != nil {
				klog.ErrorS(err, "CapacityBuffer controller: failed to get meta for object")
				return
			}
			if oldMeta.GetGeneration() == newMeta.GetGeneration() &&
				equality.Semantic.DeepEqual(oldMeta.GetOwnerReferences(), newMeta.GetOwnerReferences()) {
				return
			}
			c.enqueueBuffersReferencingPodTemplate(newObj)
		},
		DeleteFunc: func(obj interface{}) {
			c.enqueueBuffersReferencingPodTemplate(obj)
		},
	})

	// Deployment Informer
	addEventHandler(c.client.GetDeploymentInformer(), c.scalableObjectHandlerFuncs(scalableobject.ApiGroupApps, scalableobject.DeploymentKind))

	// ReplicaSet Informer
	addEventHandler(c.client.GetReplicaSetInformer(), c.scalableObjectHandlerFuncs(scalableobject.ApiGroupApps, scalableobject.ReplicaSetKind))

	// StatefulSet Informer
	addEventHandler(c.client.GetStatefulSetInformer(), c.scalableObjectHandlerFuncs(scalableobject.ApiGroupApps, scalableobject.StatefulSetKind))

	// Job Informer
	addEventHandler(c.client.GetJobInformer(), c.scalableObjectHandlerFuncs(scalableobject.ApiGroupBatch, scalableobject.JobKind))

	// ReplicationController Informer
	addEventHandler(c.client.GetReplicationControllerInformer(), c.scalableObjectHandlerFuncs(scalableobject.ApiGroupCore, scalableobject.ReplicationControllerKind))
}

// addEventHandler registers the handler on the informer and reports a failed registration.
func addEventHandler(informer cache.SharedIndexInformer, handler cache.ResourceEventHandler) {
	if _, err := informer.AddEventHandler(handler); err != nil {
		runtime.HandleError(fmt.Errorf("capacity buffer controller: failed to add event handler: %w", err))
	}
}

func (c *bufferController) scalableObjectHandlerFuncs(apiGroup, kind string) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			c.enqueueBuffersReferencingScalableObject(obj, apiGroup, kind)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldMeta, err := meta.Accessor(oldObj)
			if err != nil {
				klog.ErrorS(err, "CapacityBuffer controller: failed to get meta for object", "apiGroup", apiGroup, "kind", kind)
				return
			}
			newMeta, err := meta.Accessor(newObj)
			if err != nil {
				klog.ErrorS(err, "CapacityBuffer controller: failed to get meta for object", "apiGroup", apiGroup, "kind", kind)
				return
			}
			if oldMeta.GetGeneration() == newMeta.GetGeneration() {
				return
			}
			c.enqueueBuffersReferencingScalableObject(newObj, apiGroup, kind)
		},
		DeleteFunc: func(obj interface{}) {
			c.enqueueBuffersReferencingScalableObject(obj, apiGroup, kind)
		},
	}
}

func (c *bufferController) enqueueNamespace(obj interface{}) {
	var ns string
	if object, ok := obj.(interface{ GetNamespace() string }); ok {
		ns = object.GetNamespace()
	}
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if object, ok := tombstone.Obj.(interface{ GetNamespace() string }); ok {
			ns = object.GetNamespace()
		}
	}
	if ns != "" {
		c.queue.Add(ns)
	}
}

func (c *bufferController) enqueueBuffersReferencingPodTemplate(obj interface{}) {
	template, ok := obj.(*corev1.PodTemplate)
	if !ok {
		// handle tombstone
		if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			if cast, ok := tombstone.Obj.(*corev1.PodTemplate); ok {
				template = cast
			}
		}
	}
	if template == nil {
		return
	}

	// Use indexer to find buffers referencing this template
	buffers, err := c.client.GetBufferInformer().GetIndexer().ByIndex(cbclient.PodTemplateRefIndex, template.Name)
	if err != nil {
		runtime.HandleError(fmt.Errorf("error looking up buffers for pod template %s: %w", template.Name, err))
		return
	}

	for _, obj := range buffers {
		buffer := obj.(*v1.CapacityBuffer)
		if buffer.Namespace == template.Namespace {
			c.queue.Add(buffer.Namespace)
			return // we reconcile the whole namespace, so finding one buffer is enough to trigger it.
		}
	}
}

func (c *bufferController) enqueueBuffersReferencingScalableObject(obj interface{}, apiGroup, kind string) {
	object, err := meta.Accessor(obj)
	if err != nil {
		// handle tombstone
		if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			if cast, ok := tombstone.Obj.(metav1.Object); ok {
				object = cast
			}
		}
	}
	if object == nil {
		return
	}

	// Use indexer to find buffers referencing this scalable object
	buffers, err := c.client.GetBufferInformer().GetIndexer().ByIndex(cbclient.ScalableRefIndex, object.GetName())
	if err != nil {
		runtime.HandleError(fmt.Errorf("error looking up buffers for scalable object %s/%s: %w", kind, object.GetName(), err))
		return
	}

	for _, obj := range buffers {
		buffer := obj.(*v1.CapacityBuffer)
		if buffer.Namespace == object.GetNamespace() && buffer.Spec.ScalableRef != nil &&
			buffer.Spec.ScalableRef.Kind == kind && buffer.Spec.ScalableRef.APIGroup == apiGroup {
			c.queue.Add(buffer.Namespace)
			return // we reconcile the whole namespace, so finding one buffer is enough to trigger it.
		}
	}
}

// SetupWithManager registers the controller and its dynamic watch controller with the
// passed manager.
func (c *bufferController) SetupWithManager(ctx context.Context, mgr ctrl.Manager) error {
	if err := mgr.Add(c); err != nil {
		return fmt.Errorf("failed to add capacity buffer controller to manager: %w", err)
	}

	watcher := newDynamicWatcher(dynamicWatcherOptions{
		BaseContext: ctx,
		Cache:       mgr.GetCache(),
		Client:      mgr.GetClient(),
		Mapper:      mgr.GetRESTMapper(),
		// Events on a watched object are turned into a reconciliation of the namespace
		// that object's buffers live in.
		EnqueueNamespace: func(namespace string) {
			c.queue.Add(namespace)
		},
	})
	return watcher.SetupWithManager(mgr)
}

// Start starts the controller, blocking until context is done.
func (c *bufferController) Start(ctx context.Context) error {
	defer runtime.HandleCrashWithContext(ctx)

	klog.InfoS("Starting CapacityBuffer controller workers")

	// Note: We assume the client passed to us has informers that are running and synced.
	// CapacityBufferClient.NewCapacityBufferClientFromClients waits for sync before returning.

	// Launch a single worker (namespace processing is serial per namespace anyway)
	var wg sync.WaitGroup
	wg.Go(func() { c.runWorker(ctx) })
	<-ctx.Done()
	klog.InfoS("Stopping CapacityBuffer controller")
	c.queue.ShutDown()
	wg.Wait()
	klog.InfoS("Stopped CapacityBuffer controller")
	return nil
}

func (c *bufferController) runWorker(ctx context.Context) {
	for c.processNextItem(ctx) {
	}
}

func (c *bufferController) processNextItem(ctx context.Context) bool {
	key, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(key)

	if ctx.Err() != nil {
		return true
	}

	err := c.reconciler.Reconcile(ctx, key)

	if err == nil {
		c.queue.Forget(key)
	} else if ctx.Err() == nil {
		// Put the item back on the queue to handle it later
		c.queue.AddRateLimited(key)
		runtime.HandleErrorWithContext(ctx, err, "capacity buffer controller: error reconciling namespace, requeueing", "namespace", key)
	}
	return true
}
