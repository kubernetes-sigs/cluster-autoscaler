/*
Copyright 2016 The Kubernetes Authors.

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

package kubernetes

import (
	"slices"
	"sync/atomic"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	client "k8s.io/client-go/kubernetes"
	v1appslister "k8s.io/client-go/listers/apps/v1"
	v1batchlister "k8s.io/client-go/listers/batch/v1"
	v1lister "k8s.io/client-go/listers/core/v1"
	v1policylister "k8s.io/client-go/listers/policy/v1"
	"k8s.io/client-go/tools/cache"
	podv1 "k8s.io/kubernetes/pkg/api/v1/pod"
)

func cloneAnnotationsWithoutLastApplied(annotations map[string]string) map[string]string {
	if len(annotations) <= 1 {
		return nil
	}
	cloned := make(map[string]string, len(annotations)-1)
	for k, v := range annotations {
		if k != apiv1.LastAppliedConfigAnnotation {
			cloned[k] = v
		}
	}
	return cloned
}

func trimObjectMetaCopy(meta *metav1.ObjectMeta) bool {
	hasManagedFields := len(meta.ManagedFields) > 0
	_, hasLastApplied := meta.Annotations[apiv1.LastAppliedConfigAnnotation]
	if !hasManagedFields && !hasLastApplied {
		return false
	}
	meta.ManagedFields = nil
	if hasLastApplied {
		meta.Annotations = cloneAnnotationsWithoutLastApplied(meta.Annotations)
	}
	return true
}

// TrimNodeForAutoscaler strips high-memory Node fields unused by Cluster Autoscaler
// (ManagedFields, Status.Images, and LastAppliedConfigAnnotation) using a non-aliasing shallow copy.
func TrimNodeForAutoscaler(obj any) (any, error) {
	node, ok := obj.(*apiv1.Node)
	if !ok || node == nil {
		return obj, nil
	}
	hasManagedFields := len(node.ManagedFields) > 0
	hasImages := len(node.Status.Images) > 0
	_, hasLastApplied := node.Annotations[apiv1.LastAppliedConfigAnnotation]
	if !hasManagedFields && !hasImages && !hasLastApplied {
		return node, nil
	}
	nodeCopy := *node
	nodeCopy.ManagedFields = nil
	nodeCopy.Status.Images = nil
	if hasLastApplied {
		nodeCopy.Annotations = cloneAnnotationsWithoutLastApplied(node.Annotations)
	}
	return &nodeCopy, nil
}

// TrimPodForAutoscaler strips high-memory Pod metadata unused by Cluster Autoscaler
// (ManagedFields and LastAppliedConfigAnnotation) using a non-aliasing shallow copy.
func TrimPodForAutoscaler(obj any) (any, error) {
	pod, ok := obj.(*apiv1.Pod)
	if !ok || pod == nil {
		return obj, nil
	}
	hasManagedFields := len(pod.ManagedFields) > 0
	_, hasLastApplied := pod.Annotations[apiv1.LastAppliedConfigAnnotation]
	if !hasManagedFields && !hasLastApplied {
		return pod, nil
	}
	podCopy := *pod
	podCopy.ManagedFields = nil
	if hasLastApplied {
		podCopy.Annotations = cloneAnnotationsWithoutLastApplied(pod.Annotations)
	}
	return &podCopy, nil
}

// TrimObjectMetaForAutoscaler strips ManagedFields and LastAppliedConfigAnnotation from
// controller/PDB objects stored in Cluster Autoscaler informers without mutating the input object.
func TrimObjectMetaForAutoscaler(obj any) (any, error) {
	switch typed := obj.(type) {
	case *appsv1.DaemonSet:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	case *appsv1.ReplicaSet:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	case *appsv1.StatefulSet:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	case *batchv1.Job:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	case *apiv1.ReplicationController:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	case *policyv1.PodDisruptionBudget:
		if typed == nil {
			return obj, nil
		}
		cp := *typed
		if !trimObjectMetaCopy(&cp.ObjectMeta) {
			return typed, nil
		}
		return &cp, nil
	default:
		return obj, nil
	}
}

// ListerRegistry is a registry providing various listers to list pods or nodes matching conditions
type ListerRegistry interface {
	AllNodeLister() NodeLister
	ReadyNodeLister() NodeLister
	AllPodLister() PodLister
	PodDisruptionBudgetLister() PodDisruptionBudgetLister
	DaemonSetLister() v1appslister.DaemonSetLister
	ReplicationControllerLister() v1lister.ReplicationControllerLister
	JobLister() v1batchlister.JobLister
	ReplicaSetLister() v1appslister.ReplicaSetLister
	StatefulSetLister() v1appslister.StatefulSetLister
}

type listerRegistryImpl struct {
	allNodeLister               NodeLister
	readyNodeLister             NodeLister
	allPodLister                PodLister
	podDisruptionBudgetLister   PodDisruptionBudgetLister
	daemonSetLister             v1appslister.DaemonSetLister
	replicationControllerLister v1lister.ReplicationControllerLister
	jobLister                   v1batchlister.JobLister
	replicaSetLister            v1appslister.ReplicaSetLister
	statefulSetLister           v1appslister.StatefulSetLister
}

// PodsBySchedulability arranges pods by their schedulability
type PodsBySchedulability struct {
	Scheduled     []*apiv1.Pod
	Unschedulable []*apiv1.Pod
	Unprocessed   []*apiv1.Pod
	NominatedNode []*apiv1.Pod
}

// NewListerRegistry returns a registry providing various listers to list pods or nodes matching conditions
func NewListerRegistry(allNode NodeLister, readyNode NodeLister, allPodLister PodLister, podDisruptionBudgetLister PodDisruptionBudgetLister,
	daemonSetLister v1appslister.DaemonSetLister, replicationControllerLister v1lister.ReplicationControllerLister,
	jobLister v1batchlister.JobLister, replicaSetLister v1appslister.ReplicaSetLister,
	statefulSetLister v1appslister.StatefulSetLister) ListerRegistry {
	return listerRegistryImpl{
		allNodeLister:               allNode,
		readyNodeLister:             readyNode,
		allPodLister:                allPodLister,
		podDisruptionBudgetLister:   podDisruptionBudgetLister,
		daemonSetLister:             daemonSetLister,
		replicationControllerLister: replicationControllerLister,
		jobLister:                   jobLister,
		replicaSetLister:            replicaSetLister,
		statefulSetLister:           statefulSetLister,
	}
}

type cachedListSnap[T any] struct {
	ver      uint64
	hasRaw   bool
	firstKey string
	items    []T
}

// cachedListTracker caches immutable Lister.List snapshots keyed by informer
// indexer mutations. Add/Update/Delete and non-empty Replace invoke the
// registered indexer function and bump ver; empty Replace(nil) is detected via
// GetByKey(firstKey) followed by a post-GetByKey ver re-check to prevent ABA
// stale reads across Replace(nil)+Add(firstKey).
type cachedListTracker[T any] struct {
	indexer cache.Indexer
	ver     *atomic.Uint64
	snap    atomic.Pointer[cachedListSnap[T]]
}

func registerCachedListTrackers[T any](indexer cache.Indexer, indexName string, trackers ...*cachedListTracker[T]) bool {
	if indexer == nil || len(trackers) == 0 {
		return false
	}
	ver := new(atomic.Uint64)
	for _, t := range trackers {
		t.indexer = indexer
		t.ver = ver
	}
	err := indexer.AddIndexers(cache.Indexers{
		indexName: func(_ any) ([]string, error) {
			ver.Add(1)
			for _, t := range trackers {
				t.snap.Store(nil)
			}
			return nil, nil
		},
	})
	if err != nil {
		for _, t := range trackers {
			t.indexer = nil
			t.ver = nil
		}
		return false
	}
	return true
}

func (t *cachedListTracker[T]) version() uint64 {
	if t == nil || t.ver == nil {
		return 0
	}
	return t.ver.Load()
}

func (t *cachedListTracker[T]) load() ([]T, bool) {
	if t == nil || t.indexer == nil {
		return nil, false
	}
	s := t.snap.Load()
	if s == nil {
		return nil, false
	}
	if s.ver != t.ver.Load() {
		t.snap.CompareAndSwap(s, nil)
		return nil, false
	}
	if !s.hasRaw {
		return nil, true
	}
	if _, exists, err := t.indexer.GetByKey(s.firstKey); err != nil || !exists {
		t.snap.CompareAndSwap(s, nil)
		return nil, false
	}
	// Re-check version after GetByKey to close the Replace(nil)+Add(firstKey) ABA window.
	if t.ver.Load() != s.ver {
		t.snap.CompareAndSwap(s, nil)
		return nil, false
	}
	if len(s.items) == 0 {
		return nil, true
	}
	return slices.Clone(s.items), true
}

func (t *cachedListTracker[T]) store(verBefore uint64, hasRaw bool, firstKey string, items []T) {
	if t == nil || t.indexer == nil {
		return
	}
	if t.ver.Load() != verBefore {
		return
	}
	s := &cachedListSnap[T]{
		ver:      verBefore,
		hasRaw:   hasRaw,
		firstKey: firstKey,
		items:    items,
	}
	t.snap.Store(s)
	if t.ver.Load() != verBefore {
		t.snap.CompareAndSwap(s, nil)
	}
}

// NewListerRegistryWithDefaultListers returns a registry filled with listers of the default implementations
func NewListerRegistryWithDefaultListers(informerFactory informers.SharedInformerFactory) ListerRegistry {
	podsInformer := informerFactory.Core().V1().Pods()
	_ = podsInformer.Informer().SetTransform(TrimPodForAutoscaler)
	nodesInformer := informerFactory.Core().V1().Nodes()
	_ = nodesInformer.Informer().SetTransform(TrimNodeForAutoscaler)
	pdbInformer := informerFactory.Policy().V1().PodDisruptionBudgets()
	_ = pdbInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)
	dsInformer := informerFactory.Apps().V1().DaemonSets()
	_ = dsInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)
	rcInformer := informerFactory.Core().V1().ReplicationControllers()
	_ = rcInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)
	jobInformer := informerFactory.Batch().V1().Jobs()
	_ = jobInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)
	rsInformer := informerFactory.Apps().V1().ReplicaSets()
	_ = rsInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)
	stsInformer := informerFactory.Apps().V1().StatefulSets()
	_ = stsInformer.Informer().SetTransform(TrimObjectMetaForAutoscaler)

	allPodLister := newCachedAllPodLister(podsInformer.Lister(), podsInformer.Informer().GetIndexer())
	allNodeLister, readyNodeLister := newCachedNodeListers(nodesInformer.Lister(), nodesInformer.Informer().GetIndexer())
	podDisruptionBudgetLister := newCachedPodDisruptionBudgetLister(pdbInformer.Lister(), pdbInformer.Informer().GetIndexer())
	daemonSetLister := dsInformer.Lister()
	replicationControllerLister := rcInformer.Lister()
	jobLister := jobInformer.Lister()
	replicaSetLister := rsInformer.Lister()
	statefulSetLister := stsInformer.Lister()
	return NewListerRegistry(allNodeLister, readyNodeLister, allPodLister,
		podDisruptionBudgetLister, daemonSetLister, replicationControllerLister,
		jobLister, replicaSetLister, statefulSetLister)
}

// AllPodLister returns the AllPodLister registered to this registry
func (r listerRegistryImpl) AllPodLister() PodLister {
	return r.allPodLister
}

// AllNodeLister returns the AllNodeLister registered to this registry
func (r listerRegistryImpl) AllNodeLister() NodeLister {
	return r.allNodeLister
}

// ReadyNodeLister returns the ReadyNodeLister registered to this registry
func (r listerRegistryImpl) ReadyNodeLister() NodeLister {
	return r.readyNodeLister
}

// PodDisruptionBudgetLister returns the podDisruptionBudgetLister registered to this registry
func (r listerRegistryImpl) PodDisruptionBudgetLister() PodDisruptionBudgetLister {
	return r.podDisruptionBudgetLister
}

// DaemonSetLister returns the daemonSetLister registered to this registry
func (r listerRegistryImpl) DaemonSetLister() v1appslister.DaemonSetLister {
	return r.daemonSetLister
}

// ReplicationControllerLister returns the replicationControllerLister registered to this registry
func (r listerRegistryImpl) ReplicationControllerLister() v1lister.ReplicationControllerLister {
	return r.replicationControllerLister
}

// JobLister returns the jobLister registered to this registry
func (r listerRegistryImpl) JobLister() v1batchlister.JobLister {
	return r.jobLister
}

// ReplicaSetLister returns the replicaSetLister registered to this registry
func (r listerRegistryImpl) ReplicaSetLister() v1appslister.ReplicaSetLister {
	return r.replicaSetLister
}

// StatefulSetLister returns the statefulSetLister registered to this registry
func (r listerRegistryImpl) StatefulSetLister() v1appslister.StatefulSetLister {
	return r.statefulSetLister
}

// PodLister lists all pods.
// To filter out scheduled, unschedulable, or unprocessed pods the helper method ArrangePodsBySchedulability should be used.
type PodLister interface {
	List() ([]*apiv1.Pod, error)
}

// isScheduled checks whether a pod is scheduled on a node or not
// This method doesn't check for nil ptr, it's the responsibility of the caller
func isScheduled(pod *apiv1.Pod) bool {
	return pod.Spec.NodeName != ""
}

// isDeleted checks whether a pod is deleted not
// This method doesn't check for nil ptr, it's the responsibility of the caller
func isDeleted(pod *apiv1.Pod) bool {
	return pod.GetDeletionTimestamp() != nil
}

// ScheduledPods is a helper method that returns all scheduled pods from given pod list.
func ScheduledPods(allPods []*apiv1.Pod) []*apiv1.Pod {
	count := 0
	for _, pod := range allPods {
		if isScheduled(pod) {
			count++
		}
	}
	if count == 0 {
		return nil
	}
	scheduledPods := make([]*apiv1.Pod, 0, count)
	for _, pod := range allPods {
		if isScheduled(pod) {
			scheduledPods = append(scheduledPods, pod)
		}
	}
	return scheduledPods
}

// ArrangePodsBySchedulability is a helper method that arranges pods by schedulability:
// scheduled, with nominated node, unschedulable, and unprocessed by any bypassed schedulers.
func ArrangePodsBySchedulability(allPods []*apiv1.Pod, bypassedSchedulers map[string]bool) (podsBySchedulability PodsBySchedulability) {
	if len(allPods) == 0 {
		return
	}
	scheduledCount := 0
	nominatedCount := 0
	unschedCount := 0
	unprocessedCount := 0
	for _, pod := range allPods {
		if isScheduled(pod) {
			scheduledCount++
		} else if isDeleted(pod) {
			continue
		} else if pod.Status.NominatedNodeName != "" {
			nominatedCount++
		} else {
			_, condition := podv1.GetPodCondition(&pod.Status, apiv1.PodScheduled)
			if condition != nil && condition.Status == apiv1.ConditionFalse && condition.Reason == apiv1.PodReasonUnschedulable {
				unschedCount++
			} else if bypassedSchedulers[pod.Spec.SchedulerName] {
				if condition == nil || (condition.Status == apiv1.ConditionFalse && condition.Reason == "") {
					unprocessedCount++
				}
			}
		}
	}
	if scheduledCount > 0 {
		podsBySchedulability.Scheduled = make([]*apiv1.Pod, 0, scheduledCount)
	}
	if nominatedCount > 0 {
		podsBySchedulability.NominatedNode = make([]*apiv1.Pod, 0, nominatedCount)
	}
	if unschedCount > 0 {
		podsBySchedulability.Unschedulable = make([]*apiv1.Pod, 0, unschedCount)
	}
	if unprocessedCount > 0 {
		podsBySchedulability.Unprocessed = make([]*apiv1.Pod, 0, unprocessedCount)
	}
	for _, pod := range allPods {
		if isScheduled(pod) {
			podsBySchedulability.Scheduled = append(podsBySchedulability.Scheduled, pod)
		} else if isDeleted(pod) {
			continue
		} else if pod.Status.NominatedNodeName != "" {
			podsBySchedulability.NominatedNode = append(podsBySchedulability.NominatedNode, pod)
		} else {
			_, condition := podv1.GetPodCondition(&pod.Status, apiv1.PodScheduled)
			if condition != nil && condition.Status == apiv1.ConditionFalse && condition.Reason == apiv1.PodReasonUnschedulable {
				podsBySchedulability.Unschedulable = append(podsBySchedulability.Unschedulable, pod)
			} else if bypassedSchedulers[pod.Spec.SchedulerName] {
				if condition == nil || (condition.Status == apiv1.ConditionFalse && condition.Reason == "") {
					podsBySchedulability.Unprocessed = append(podsBySchedulability.Unprocessed, pod)
				}
			}
		}
	}
	return
}

// FilterOutPodsByScheduler is a helper method that filters out pods not in the given set of allowed schedulers.
func FilterOutPodsByScheduler(allPods []*apiv1.Pod, allowedSchedulers map[string]bool) []*apiv1.Pod {
	count := 0
	for _, pod := range allPods {
		if allowedSchedulers[pod.Spec.SchedulerName] {
			count++
		}
	}
	if count == 0 {
		return nil
	}
	if count == len(allPods) {
		return slices.Clone(allPods)
	}
	remainingPods := make([]*apiv1.Pod, 0, count)
	for _, pod := range allPods {
		if allowedSchedulers[pod.Spec.SchedulerName] {
			remainingPods = append(remainingPods, pod)
		}
	}
	return remainingPods
}

// SchedulingGatedPods is a helper method that returns all pods which has scheduling gate
// SchedulingGated pods are not scheduled nor deleted by the implementation and are not unschedulable nor unprocessed by definition
func SchedulingGatedPods(allPods []*apiv1.Pod) []*apiv1.Pod {
	var schedulingGatedPods []*apiv1.Pod
	for _, pod := range allPods {
		if pod != nil && isSchedulingGated(pod) {
			schedulingGatedPods = append(schedulingGatedPods, pod)
		}
	}
	return schedulingGatedPods
}

// isSchedulingGated returns true in case PodScheduled is false with reason PodReasonSchedulingGated
func isSchedulingGated(pod *apiv1.Pod) bool {
	if isScheduled(pod) || isDeleted(pod) {
		return false
	}
	_, condition := podv1.GetPodCondition(&pod.Status, apiv1.PodScheduled)
	if condition != nil && condition.Status == apiv1.ConditionFalse && condition.Reason == apiv1.PodReasonSchedulingGated {
		return true
	}
	return false
}

// AllPodLister lists all pods.
type AllPodLister struct {
	podLister v1lister.PodLister
	cache     *cachedListTracker[*apiv1.Pod]
}

// List returns all scheduled pods.
func (lister *AllPodLister) List() ([]*apiv1.Pod, error) {
	if cached, ok := lister.cache.load(); ok {
		return cached, nil
	}
	verBefore := lister.cache.version()
	allPods, err := lister.podLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	if len(allPods) == 0 {
		lister.cache.store(verBefore, false, "", nil)
		return nil, nil
	}
	var firstKey string
	var keyErr error
	if lister.cache != nil && allPods[0] != nil {
		firstKey, keyErr = cache.MetaNamespaceKeyFunc(allPods[0])
	}
	activeCount := 0
	for _, p := range allPods {
		if p.Status.Phase != apiv1.PodSucceeded && p.Status.Phase != apiv1.PodFailed {
			activeCount++
		}
	}
	var pods []*apiv1.Pod
	if activeCount == len(allPods) {
		pods = allPods
	} else if activeCount > 0 {
		pods = make([]*apiv1.Pod, 0, activeCount)
		for _, p := range allPods {
			if p.Status.Phase != apiv1.PodSucceeded && p.Status.Phase != apiv1.PodFailed {
				pods = append(pods, p)
			}
		}
	}
	if lister.cache != nil && allPods[0] != nil && keyErr == nil {
		lister.cache.store(verBefore, true, firstKey, slices.Clone(pods))
	}
	return pods, nil
}

// NewAllPodLister builds AllPodLister
func NewAllPodLister(pl v1lister.PodLister) PodLister {
	return &AllPodLister{
		podLister: pl,
	}
}

func newCachedAllPodLister(pl v1lister.PodLister, indexer cache.Indexer) PodLister {
	tracker := &cachedListTracker[*apiv1.Pod]{}
	if !registerCachedListTrackers(indexer, "ca_all_pods_list_cache", tracker) {
		return NewAllPodLister(pl)
	}
	return &AllPodLister{
		podLister: pl,
		cache:     tracker,
	}
}

// NodeLister lists nodes.
type NodeLister interface {
	List() ([]*apiv1.Node, error)
	Get(name string) (*apiv1.Node, error)
}

// nodeLister implementation.
type nodeListerImpl struct {
	nodeLister v1lister.NodeLister
	filter     func(*apiv1.Node) bool
	cache      *cachedListTracker[*apiv1.Node]
}

// NewAllNodeLister builds a node lister that returns all nodes (ready and unready).
func NewAllNodeLister(nl v1lister.NodeLister) NodeLister {
	return NewNodeLister(nl, nil)
}

// NewReadyNodeLister builds a node lister that returns only ready nodes.
func NewReadyNodeLister(nl v1lister.NodeLister) NodeLister {
	return NewNodeLister(nl, IsNodeReadyAndSchedulable)
}

// NewNodeLister builds a node lister.
func NewNodeLister(nl v1lister.NodeLister, filter func(*apiv1.Node) bool) NodeLister {
	return &nodeListerImpl{
		nodeLister: nl,
		filter:     filter,
	}
}

func newCachedNodeListers(nl v1lister.NodeLister, indexer cache.Indexer) (allLister, readyLister NodeLister) {
	allTracker := &cachedListTracker[*apiv1.Node]{}
	readyTracker := &cachedListTracker[*apiv1.Node]{}
	if !registerCachedListTrackers(indexer, "ca_nodes_list_cache", allTracker, readyTracker) {
		return NewAllNodeLister(nl), NewReadyNodeLister(nl)
	}
	allLister = &nodeListerImpl{
		nodeLister: nl,
		cache:      allTracker,
	}
	readyLister = &nodeListerImpl{
		nodeLister: nl,
		filter:     IsNodeReadyAndSchedulable,
		cache:      readyTracker,
	}
	return allLister, readyLister
}

// List returns list of nodes.
func (l *nodeListerImpl) List() ([]*apiv1.Node, error) {
	if cached, ok := l.cache.load(); ok {
		return cached, nil
	}
	verBefore := l.cache.version()
	nodes, err := l.nodeLister.List(labels.Everything())
	if err != nil {
		return []*apiv1.Node{}, err
	}
	if len(nodes) == 0 {
		l.cache.store(verBefore, false, "", nil)
		return nodes, nil
	}
	var firstKey string
	var keyErr error
	if l.cache != nil && nodes[0] != nil {
		firstKey, keyErr = cache.MetaNamespaceKeyFunc(nodes[0])
	}
	if l.filter != nil {
		nodes = filterNodes(nodes, l.filter)
	}
	if l.cache != nil && keyErr == nil {
		if nodes != nil {
			l.cache.store(verBefore, true, firstKey, slices.Clone(nodes))
		} else {
			l.cache.store(verBefore, true, firstKey, nil)
		}
	}
	return nodes, nil
}

// Get returns the node with the given name.
func (l *nodeListerImpl) Get(name string) (*apiv1.Node, error) {
	node, err := l.nodeLister.Get(name)
	if err != nil {
		return nil, err
	}
	return node, nil
}

func filterNodes(nodes []*apiv1.Node, predicate func(*apiv1.Node) bool) []*apiv1.Node {
	if len(nodes) == 0 {
		return nil
	}
	keepCount := 0
	for _, node := range nodes {
		if predicate(node) {
			keepCount++
		}
	}
	if keepCount == 0 {
		return nil
	}
	if keepCount == len(nodes) {
		return nodes
	}
	filtered := make([]*apiv1.Node, 0, keepCount)
	for _, node := range nodes {
		if predicate(node) {
			filtered = append(filtered, node)
		}
	}
	return filtered
}

// PodDisruptionBudgetLister lists pod disruption budgets.
type PodDisruptionBudgetLister interface {
	List() ([]*policyv1.PodDisruptionBudget, error)
}

// PodDisruptionBudgetListerImpl lists pod disruption budgets
type PodDisruptionBudgetListerImpl struct {
	pdbLister v1policylister.PodDisruptionBudgetLister
	cache     *cachedListTracker[*policyv1.PodDisruptionBudget]
}

// List returns all pdbs
func (lister *PodDisruptionBudgetListerImpl) List() ([]*policyv1.PodDisruptionBudget, error) {
	if cached, ok := lister.cache.load(); ok {
		return cached, nil
	}
	verBefore := lister.cache.version()
	pdbs, err := lister.pdbLister.List(labels.Everything())
	if err != nil {
		return nil, err
	}
	if len(pdbs) == 0 {
		lister.cache.store(verBefore, false, "", nil)
		return pdbs, nil
	}
	if lister.cache != nil && pdbs[0] != nil {
		if firstKey, keyErr := cache.MetaNamespaceKeyFunc(pdbs[0]); keyErr == nil {
			lister.cache.store(verBefore, true, firstKey, slices.Clone(pdbs))
		}
	}
	return pdbs, nil
}

// NewPodDisruptionBudgetLister builds a pod disruption budget lister.
func NewPodDisruptionBudgetLister(pdbLister v1policylister.PodDisruptionBudgetLister) PodDisruptionBudgetLister {
	return &PodDisruptionBudgetListerImpl{
		pdbLister: pdbLister,
	}
}

func newCachedPodDisruptionBudgetLister(pdbLister v1policylister.PodDisruptionBudgetLister, indexer cache.Indexer) PodDisruptionBudgetLister {
	tracker := &cachedListTracker[*policyv1.PodDisruptionBudget]{}
	if !registerCachedListTrackers(indexer, "ca_pdb_list_cache", tracker) {
		return NewPodDisruptionBudgetLister(pdbLister)
	}
	return &PodDisruptionBudgetListerImpl{
		pdbLister: pdbLister,
		cache:     tracker,
	}
}

// NewConfigMapListerForNamespace builds a configmap lister for the passed namespace (including all).
func NewConfigMapListerForNamespace(kubeClient client.Interface, stopchannel <-chan struct{},
	namespace string) v1lister.ConfigMapLister {
	listWatcher := cache.NewListWatchFromClient(kubeClient.CoreV1().RESTClient(), "configmaps", namespace, fields.Everything())
	store, reflector := cache.NewNamespaceKeyedIndexerAndReflector(listWatcher, &apiv1.ConfigMap{}, time.Hour)
	lister := v1lister.NewConfigMapLister(store)
	go reflector.Run(stopchannel)
	return lister
}
