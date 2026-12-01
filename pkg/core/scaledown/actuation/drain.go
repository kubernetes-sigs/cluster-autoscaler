/*
Copyright 2022 The Kubernetes Authors.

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

package actuation

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	policyv1beta1 "k8s.io/api/policy/v1beta1"
	kube_errors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
	kubelet_config "k8s.io/kubernetes/pkg/kubelet/apis/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	capacitybufferpodlister "sigs.k8s.io/cluster-autoscaler/pkg/processors/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/fake"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"

	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/daemonset"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	pod_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

const (
	// DefaultEvictionRetryTime is the time after CA retries failed pod eviction.
	DefaultEvictionRetryTime = 10 * time.Second
	// DefaultPodEvictionHeadroom is the extra time we wait to catch situations when the pod is ignoring SIGTERM and
	// is killed with SIGKILL after GracePeriodSeconds elapses
	DefaultPodEvictionHeadroom = 30 * time.Second
)

type evictionRegister interface {
	RegisterEviction(*apiv1.Pod)
}

// Evictor keeps configurations of pod eviction
type Evictor struct {
	EvictionRetryTime                time.Duration
	PodEvictionHeadroom              time.Duration
	evictionRegister                 evictionRegister
	shutdownGracePeriodByPodPriority []kubelet_config.ShutdownGracePeriodByPodPriority
	fullDsEviction                   bool
}

// NewEvictor returns an instance of Evictor.
func NewEvictor(evictionRegister evictionRegister, shutdownGracePeriodByPodPriority []kubelet_config.ShutdownGracePeriodByPodPriority, fullDsEviction bool) Evictor {
	sort.Slice(shutdownGracePeriodByPodPriority, func(i, j int) bool {
		return shutdownGracePeriodByPodPriority[i].Priority < shutdownGracePeriodByPodPriority[j].Priority
	})

	return Evictor{
		EvictionRetryTime:                DefaultEvictionRetryTime,
		PodEvictionHeadroom:              DefaultPodEvictionHeadroom,
		evictionRegister:                 evictionRegister,
		shutdownGracePeriodByPodPriority: shutdownGracePeriodByPodPriority,
		fullDsEviction:                   fullDsEviction,
	}
}

// DrainNode groups pods in the node in to priority groups and, evicts pods in the ascending order of priorities.
// If priority evictor is not enable, eviction of daemonSet pods is the best effort.
func (e Evictor) DrainNode(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeInfo *framework.NodeInfo) (map[string]status.PodEvictionResult, error) {
	return e.drainNode(ctx, autoscalingCtx, nodeInfo, false)
}

// drainNodeForce performs similar logic to DrainNode, but forcefully deletes pods on drain failure.
func (e Evictor) drainNodeForce(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeInfo *framework.NodeInfo) (map[string]status.PodEvictionResult, error) {
	return e.drainNode(ctx, autoscalingCtx, nodeInfo, true)
}

// drainNode implements the shared logic for draining a node, with the 'force' parameter
// determining whether to forcefully delete pods upon eviction failure.
func (e Evictor) drainNode(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeInfo *framework.NodeInfo, force bool) (map[string]status.PodEvictionResult, error) {
	node := nodeInfo.Node()
	dsPods, pods := podsToEvict(nodeInfo, autoscalingCtx.DaemonSetEvictionForOccupiedNodes)
	if e.fullDsEviction {
		return e.drainNodeWithPodsBasedOnPodPriority(ctx, autoscalingCtx, node, append(pods, dsPods...), nil, force)
	}
	return e.drainNodeWithPodsBasedOnPodPriority(ctx, autoscalingCtx, node, pods, dsPods, force)
}

// EvictDaemonSetPods creates eviction objects for all DaemonSet pods on the node.
// Eviction of DaemonSet pods are best effort. Does not wait for evictions to finish.
func (e Evictor) EvictDaemonSetPods(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, nodeInfo *framework.NodeInfo) (map[string]status.PodEvictionResult, error) {
	node := nodeInfo.Node()
	dsPods, _ := podsToEvict(nodeInfo, autoscalingCtx.DaemonSetEvictionForEmptyNodes)
	return e.drainNodeWithPodsBasedOnPodPriority(ctx, autoscalingCtx, node, nil, dsPods, false) // force option applies only to full eviction pods
}

type podClientCache struct {
	coreV1     corev1client.CoreV1Interface
	lastNS     string
	lastClient corev1client.PodInterface
	byNS       map[string]corev1client.PodInterface
}

func (c *podClientCache) forNamespace(ns string) corev1client.PodInterface {
	if c.lastClient != nil && c.lastNS == ns {
		return c.lastClient
	}
	if c.byNS != nil {
		if client, ok := c.byNS[ns]; ok {
			c.lastNS = ns
			c.lastClient = client
			return client
		}
	}
	client := c.coreV1.Pods(ns)
	if c.lastClient != nil {
		if c.byNS == nil {
			c.byNS = make(map[string]corev1client.PodInterface, 4)
			c.byNS[c.lastNS] = c.lastClient
		}
		c.byNS[ns] = client
	}
	c.lastNS = ns
	c.lastClient = client
	return client
}

func populateUnattemptedEvictions(evictionResults map[string]status.PodEvictionResult, remainingGroups []podEvictionGroup) {
	for _, group := range remainingGroups {
		for _, pod := range group.FullEvictionPods {
			if _, exists := evictionResults[pod.Name]; !exists {
				evictionResults[pod.Name] = status.PodEvictionResult{
					Pod:      pod,
					TimedOut: false,
					Err:      errors.NewAutoscalerErrorf(errors.UnexpectedScaleDownStateError, "Eviction did not attempted for the pod %s because some of the previous evictions failed", pod.Name),
				}
			}
		}
	}
}

// drainNodeWithPodsBasedOnPodPriority performs drain logic on the node based on pod priorities.
// Removes all pods, giving each pod group up to ShutdownGracePeriodSeconds to finish. The list of pods to evict has to be provided.
func (e Evictor) drainNodeWithPodsBasedOnPodPriority(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, node *apiv1.Node, fullEvictionPods, bestEffortEvictionPods []*apiv1.Pod, force bool) (map[string]status.PodEvictionResult, error) {
	logger := klog.FromContext(ctx)
	evictionResults := make(map[string]status.PodEvictionResult, len(fullEvictionPods))
	podClients := &podClientCache{coreV1: autoscalingCtx.ClientSet.CoreV1()}

	groups := groupByPriority(e.shutdownGracePeriodByPodPriority, fullEvictionPods, bestEffortEvictionPods)

	for i, group := range groups {
		// If there are no pods in a particular range,
		// then do not wait for pods in that priority range.
		if len(group.FullEvictionPods) == 0 && len(group.BestEffortEvictionPods) == 0 {
			continue
		}

		var err error
		evictionResults, err = e.initiateEviction(ctx, autoscalingCtx, podClients, node, group.FullEvictionPods, group.BestEffortEvictionPods, evictionResults, group.ShutdownGracePeriodSeconds, force)
		if err != nil {
			populateUnattemptedEvictions(evictionResults, groups[i+1:])
			return evictionResults, err
		}

		// Evictions created successfully, wait ShutdownGracePeriodSeconds + podEvictionHeadroom to see if fullEviction pods really disappeared.
		evictionResults, err = e.waitPodsToDisappear(ctx, podClients, node, group.FullEvictionPods, evictionResults, group.ShutdownGracePeriodSeconds)
		if err != nil {
			populateUnattemptedEvictions(evictionResults, groups[i+1:])
			return evictionResults, err
		}
	}
	if loggerV := logger.V(1); loggerV.Enabled() {
		loggerV.Info("All pods removed node", "node", klog.KObj(node))
	}
	return evictionResults, nil
}

func (e Evictor) waitPodsToDisappear(ctx context.Context, podClients *podClientCache, node *apiv1.Node, pods []*apiv1.Pod, evictionResults map[string]status.PodEvictionResult,
	maxTermination int64) (map[string]status.PodEvictionResult, error) {
	if len(pods) == 0 {
		return evictionResults, nil
	}
	logger := klog.FromContext(ctx)
	var allGone bool
	for start := time.Now(); time.Since(start) < time.Duration(maxTermination)*time.Second+e.PodEvictionHeadroom; time.Sleep(5 * time.Second) {
		allGone = true
		for _, pod := range pods {
			podReturned, err := podClients.forNamespace(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
			if err == nil && (podReturned == nil || podReturned.Spec.NodeName == node.Name) {
				if loggerV := logger.V(1); loggerV.Enabled() {
					loggerV.Info("Not deleted yet", "pod", klog.KObj(pod))
				}
				allGone = false
				break
			}
			if err != nil && !kube_errors.IsNotFound(err) {
				logger.Error(err, "Failed to check pod", "pod", klog.KObj(pod))
				allGone = false
				break
			}
		}
		if allGone {
			return evictionResults, nil
		}
	}

	for _, pod := range pods {
		podReturned, err := podClients.forNamespace(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil && (podReturned == nil || podReturned.Name == "" || podReturned.Spec.NodeName == node.Name) {
			evictionResults[pod.Name] = status.PodEvictionResult{Pod: pod, TimedOut: true, Err: nil}
		} else if err != nil && !kube_errors.IsNotFound(err) {
			evictionResults[pod.Name] = status.PodEvictionResult{Pod: pod, TimedOut: true, Err: err}
		} else {
			evictionResults[pod.Name] = status.PodEvictionResult{Pod: pod, TimedOut: false, Err: nil}
		}
	}

	return evictionResults, errors.NewAutoscalerErrorf(errors.TransientError, "Failed to drain node %s/%s: pods remaining after timeout", node.Namespace, node.Name)
}

func (e Evictor) initiateEviction(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, podClients *podClientCache, node *apiv1.Node, fullEvictionPods, bestEffortEvictionPods []*apiv1.Pod, evictionResults map[string]status.PodEvictionResult,
	maxTermination int64, force bool) (map[string]status.PodEvictionResult, error) {

	retryUntil := time.Now().Add(autoscalingCtx.MaxPodEvictionTime)
	totalPods := len(fullEvictionPods) + len(bestEffortEvictionPods)
	if totalPods == 1 {
		if len(fullEvictionPods) == 1 {
			pod := fullEvictionPods[0]
			podClient := podClients.forNamespace(pod.Namespace)
			res := e.evictPod(ctx, autoscalingCtx, podClient, pod, retryUntil, maxTermination, true, force)
			evictionResults[pod.Name] = res
			if res.WasEvictionSuccessful() {
				metrics.RegisterEvictions(1, metrics.PodEvictionSucceed)
				return evictionResults, nil
			}
			metrics.RegisterEvictions(1, metrics.PodEvictionFailed)
			return evictionResults, errors.NewAutoscalerErrorf(errors.ApiCallError, "Failed to drain node %s/%s, due to following errors: %v", node.Namespace, node.Name, []error{res.Err})
		}
		pod := bestEffortEvictionPods[0]
		podClient := podClients.forNamespace(pod.Namespace)
		_ = e.evictPod(ctx, autoscalingCtx, podClient, pod, retryUntil, maxTermination, false, false)
		return evictionResults, nil
	}

	results := make([]status.PodEvictionResult, len(fullEvictionPods))
	var wg sync.WaitGroup
	wg.Add(totalPods)

	for i, pod := range fullEvictionPods {
		podClient := podClients.forNamespace(pod.Namespace)
		go func(idx int, pod *apiv1.Pod, podClient corev1client.PodInterface) {
			defer wg.Done()
			results[idx] = e.evictPod(ctx, autoscalingCtx, podClient, pod, retryUntil, maxTermination, true, force)
		}(i, pod, podClient)
	}

	for _, pod := range bestEffortEvictionPods {
		podClient := podClients.forNamespace(pod.Namespace)
		go func(pod *apiv1.Pod, podClient corev1client.PodInterface) {
			defer wg.Done()
			_ = e.evictPod(ctx, autoscalingCtx, podClient, pod, retryUntil, maxTermination, false, false) // force option applies only to full eviction pods
		}(pod, podClient)
	}

	wg.Wait()

	var evictionErrs []error
	succeeded := 0
	failed := 0
	for _, evictionResult := range results {
		evictionResults[evictionResult.Pod.Name] = evictionResult
		if evictionResult.WasEvictionSuccessful() {
			succeeded++
		} else {
			failed++
			evictionErrs = append(evictionErrs, evictionResult.Err)
		}
	}
	if succeeded > 0 {
		metrics.RegisterEvictions(succeeded, metrics.PodEvictionSucceed)
	}
	if failed > 0 {
		metrics.RegisterEvictions(failed, metrics.PodEvictionFailed)
	}
	if len(evictionErrs) != 0 {
		return evictionResults, errors.NewAutoscalerErrorf(errors.ApiCallError, "Failed to drain node %s/%s, due to following errors: %v", node.Namespace, node.Name, evictionErrs)
	}
	return evictionResults, nil
}

func (e Evictor) evictPod(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, podClient corev1client.PodInterface, podToEvict *apiv1.Pod, retryUntil time.Time, maxTermination int64, fullEvictionPod bool, force bool) status.PodEvictionResult {
	logger := klog.FromContext(ctx)
	autoscalingCtx.Recorder.Eventf(podToEvict, apiv1.EventTypeNormal, "ScaleDown", "deleting pod for node scale down")

	termination := int64(apiv1.DefaultTerminationGracePeriodSeconds)
	if podToEvict.Spec.TerminationGracePeriodSeconds != nil {
		termination = *podToEvict.Spec.TerminationGracePeriodSeconds
	}
	if maxTermination > 0 && termination > maxTermination {
		termination = maxTermination
	}

	var lastError error
	for first := true; first || time.Now().Before(retryUntil); time.Sleep(e.EvictionRetryTime) {
		first = false
		eviction := &policyv1beta1.Eviction{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: podToEvict.Namespace,
				Name:      podToEvict.Name,
			},
			DeleteOptions: &metav1.DeleteOptions{
				GracePeriodSeconds: &termination,
			},
		}
		lastError = podClient.Evict(ctx, eviction)
		if lastError == nil || kube_errors.IsNotFound(lastError) {
			if e.evictionRegister != nil {
				e.evictionRegister.RegisterEviction(podToEvict)
			}
			return status.PodEvictionResult{Pod: podToEvict, TimedOut: false, Err: nil}
		}
	}
	logger.Error(lastError, "Failed to evict pod", "pod", klog.KObj(podToEvict))
	if force {
		// If eviction failed, forcefully delete the pod
		if err := forceDeletePod(ctx, autoscalingCtx, podClient, podToEvict); err != nil {
			return status.PodEvictionResult{Pod: podToEvict, TimedOut: false, Err: err}
		}
		if e.evictionRegister != nil {
			e.evictionRegister.RegisterEviction(podToEvict)
		}
		return status.PodEvictionResult{Pod: podToEvict, TimedOut: false, Err: nil}
	}
	if fullEvictionPod {
		autoscalingCtx.Recorder.Eventf(podToEvict, apiv1.EventTypeWarning, "ScaleDownFailed", "failed to delete pod for ScaleDown")
	}
	return status.PodEvictionResult{Pod: podToEvict, TimedOut: true, Err: fmt.Errorf("failed to evict pod %s/%s within allowed timeout (last error: %v)", podToEvict.Namespace, podToEvict.Name, lastError)}
}

func podsToEvict(nodeInfo *framework.NodeInfo, evictDsByDefault bool) (dsPods, nonDsPods []*apiv1.Pod) {
	nodePods := nodeInfo.Pods()
	for i, podInfo := range nodePods {
		if pod_util.IsMirrorPod(podInfo.Pod) {
			continue
		} else if fake.IsFake(podInfo.Pod) {
			continue
		} else if capacitybufferpodlister.IsFakeCapacityBuffersPod(podInfo.Pod) {
			continue
		} else if pod_util.IsDaemonSetPod(podInfo.Pod) {
			dsPods = append(dsPods, podInfo.Pod)
		} else {
			if nonDsPods == nil {
				nonDsPods = make([]*apiv1.Pod, 0, len(nodePods)-i)
			}
			nonDsPods = append(nonDsPods, podInfo.Pod)
		}
	}
	dsPodsToEvict := daemonset.PodsToEvict(dsPods, evictDsByDefault)
	return dsPodsToEvict, nonDsPods
}

func forceDeletePod(ctx context.Context, autoscalingCtx *ca_context.AutoscalingContext, podClient corev1client.PodInterface, pod *apiv1.Pod) error {
	logger := klog.FromContext(ctx)
	logger.Info("Starting force deletion of pod", "pod", klog.KObj(pod))
	if err := podClient.Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		logger.Error(err, "Failed to forcefully delete pod", "pod", klog.KObj(pod))
		autoscalingCtx.Recorder.Eventf(pod, apiv1.EventTypeWarning, "ScaleDownFailed", "failed to forcefully delete pod for ScaleDown")
		return fmt.Errorf("failed to forcefully delete unevicted pod %s/%s (last error: %v)", pod.Namespace, pod.Name, err)
	}
	return nil
}

type podEvictionGroup struct {
	kubelet_config.ShutdownGracePeriodByPodPriority
	FullEvictionPods       []*apiv1.Pod
	BestEffortEvictionPods []*apiv1.Pod
}
