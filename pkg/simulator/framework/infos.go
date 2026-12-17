/*
Copyright 2024 The Kubernetes Authors.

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

package framework

import (
	"fmt"
	"maps"
	"math"
	"sync/atomic"

	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/klog/v2"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/features"
	schedulerimpl "k8s.io/kubernetes/pkg/scheduler/framework"
	schedutil "k8s.io/kubernetes/pkg/scheduler/util"
	podutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
)

var (
	defaultMilliCPUQty = *resource.NewMilliQuantity(schedutil.DefaultMilliCPURequest, resource.DecimalSI)
	defaultMemoryQty   = *resource.NewQuantity(schedutil.DefaultMemoryRequest, resource.DecimalSI)
)

type cachedPodResource struct {
	res         schedulerimpl.Resource
	non0CPU     int64
	non0Mem     int64
	exactCPUMem bool
	nilRes      bool
}

func (c *cachedPodResource) podResource() schedulerinterface.PodResource {
	var res schedulerinterface.Resource
	if !c.nilRes {
		res = &c.res
	}
	return schedulerinterface.PodResource{
		Resource: res,
		Non0CPU:  c.non0CPU,
		Non0Mem:  c.non0Mem,
	}
}

func cachedPodResourceFromFallback(pr schedulerinterface.PodResource) *cachedPodResource {
	cpr := &cachedPodResource{
		non0CPU: pr.Non0CPU,
		non0Mem: pr.Non0Mem,
		nilRes:  pr.Resource == nil,
	}
	if pr.Resource != nil {
		if r, ok := pr.Resource.(*schedulerimpl.Resource); ok {
			cloneResourceInto(&cpr.res, r)
		} else {
			cpr.res.MilliCPU = pr.Resource.GetMilliCPU()
			cpr.res.Memory = pr.Resource.GetMemory()
			cpr.res.EphemeralStorage = pr.Resource.GetEphemeralStorage()
			cpr.res.AllowedPodNumber = pr.Resource.GetAllowedPodNumber()
			if sr := pr.Resource.GetScalarResources(); len(sr) > 0 {
				cpr.res.ScalarResources = make(map[apiv1.ResourceName]int64, len(sr))
				for k, v := range sr {
					cpr.res.ScalarResources[k] = v
				}
			}
		}
	}
	return cpr
}

// PodInfo contains all necessary information about a Pod that Cluster Autoscaler needs to track.
// Use NewPodInfo to create new objects. The fields are exported for convenience, but should be treated as read-only.
// Manual initialization may result in errors.
type PodInfo struct {
	// This type embeds *apiv1.Pod to make the accesses easier - most of the code just needs to access the Pod.
	*apiv1.Pod
	// Embed *schedulerimpl.PodInfo to implement the interface.
	*schedulerimpl.PodInfo
	// NeededResourceClaims contains ResourceClaim objects needed by the Pod that were tracked
	// in the DRA snapshot when the PodInfo was created. Claims absent from the snapshot (for
	// example, already deleted while a scheduled pod is still terminating) may be omitted.
	//
	// TODO(DRA): Beware that when modifying the DRA Snapshot (e.g., scheduling a pod), it uses a
	// copy-on-write mechanism for ResourceClaims. Existing PodInfos/NodeInfos are not updated with
	// the new pointers. Consequently, the ResourceClaims in this field may contain stale data,
	// specifically in the `Status.ReservedFor` field, lacking recent modifications.
	// Currently, this is not an issue as CA logic outside the ClusterSnapshot does not depend on
	// the `ReservedFor` field, but it should be addressed if this dependency changes in the future.
	NeededResourceClaims []*resourceapi.ResourceClaim

	cachedResource atomic.Pointer[cachedPodResource]
	stateStamp     podStateStamp
}

type podStateStamp struct {
	namespace             string
	resourceVersion       string
	generation            int64
	firstCPU              int64
	firstMem              int64
	firstEph              int64
	firstPods             int64
	affinityDigest        uint64
	firstReqsLen          int
	simpleSingleContainer bool
	hasPodAffinity        bool
	valid                 bool
}

func fnvAddStr(h uint64, s string) uint64 {
	const prime64 = 1099511628211
	h ^= uint64(len(s))
	h *= prime64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func hashLabelSelector(h uint64, sel *metav1.LabelSelector) uint64 {
	const prime64 = 1099511628211
	if sel == nil {
		return h * prime64
	}
	h ^= 1
	h *= prime64
	var sum, xor uint64
	for k, v := range sel.MatchLabels {
		eh := fnvAddStr(14695981039346656037, k)
		eh = fnvAddStr(eh, v)
		eh = mix64(eh)
		sum += eh
		xor ^= eh
	}
	h ^= uint64(len(sel.MatchLabels))
	h *= prime64
	h ^= sum
	h *= prime64
	h ^= xor
	h *= prime64
	h ^= uint64(len(sel.MatchExpressions))
	h *= prime64
	for i := range sel.MatchExpressions {
		me := &sel.MatchExpressions[i]
		h = fnvAddStr(h, me.Key)
		h = fnvAddStr(h, string(me.Operator))
		h ^= uint64(len(me.Values))
		h *= prime64
		for _, v := range me.Values {
			h = fnvAddStr(h, v)
		}
	}
	return h
}

func hashPodAffinityTerm(h uint64, t *apiv1.PodAffinityTerm) uint64 {
	const prime64 = 1099511628211
	h = fnvAddStr(h, t.TopologyKey)
	h = hashLabelSelector(h, t.LabelSelector)
	h = hashLabelSelector(h, t.NamespaceSelector)
	h ^= uint64(len(t.Namespaces))
	h *= prime64
	for _, ns := range t.Namespaces {
		h = fnvAddStr(h, ns)
	}
	h ^= uint64(len(t.MatchLabelKeys))
	h *= prime64
	for _, k := range t.MatchLabelKeys {
		h = fnvAddStr(h, k)
	}
	h ^= uint64(len(t.MismatchLabelKeys))
	h *= prime64
	for _, k := range t.MismatchLabelKeys {
		h = fnvAddStr(h, k)
	}
	return h
}

func hashPodInterPodAffinity(ns string, aff *apiv1.Affinity) uint64 {
	const prime64 = 1099511628211
	h := fnvAddStr(14695981039346656037, ns)
	if aff == nil {
		return h
	}
	if pa := aff.PodAffinity; pa != nil {
		h ^= 0x11
		h *= prime64
		for i := range pa.RequiredDuringSchedulingIgnoredDuringExecution {
			h = hashPodAffinityTerm(h, &pa.RequiredDuringSchedulingIgnoredDuringExecution[i])
		}
		h ^= 0x12
		h *= prime64
		for i := range pa.PreferredDuringSchedulingIgnoredDuringExecution {
			w := &pa.PreferredDuringSchedulingIgnoredDuringExecution[i]
			h ^= uint64(uint32(w.Weight))
			h *= prime64
			h = hashPodAffinityTerm(h, &w.PodAffinityTerm)
		}
	}
	if paa := aff.PodAntiAffinity; paa != nil {
		h ^= 0x21
		h *= prime64
		for i := range paa.RequiredDuringSchedulingIgnoredDuringExecution {
			h = hashPodAffinityTerm(h, &paa.RequiredDuringSchedulingIgnoredDuringExecution[i])
		}
		h ^= 0x22
		h *= prime64
		for i := range paa.PreferredDuringSchedulingIgnoredDuringExecution {
			w := &paa.PreferredDuringSchedulingIgnoredDuringExecution[i]
			h ^= uint64(uint32(w.Weight))
			h *= prime64
			h = hashPodAffinityTerm(h, &w.PodAffinityTerm)
		}
	}
	return h
}

func extractSimpleSingleContainerReqs(pod *apiv1.Pod) (cpu, mem, eph, pods int64, reqsLen int, ok bool) {
	if len(pod.Spec.Containers) != 1 ||
		len(pod.Spec.InitContainers) != 0 ||
		len(pod.Spec.Overhead) != 0 ||
		(pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0) ||
		len(pod.Status.ContainerStatuses) != 0 ||
		len(pod.Status.InitContainerStatuses) != 0 ||
		pod.Status.AllocatedResources != nil ||
		pod.Status.Resources != nil ||
		len(pod.Status.NodeAllocatableResourceClaimStatuses) != 0 {
		return 0, 0, 0, 0, 0, false
	}
	reqs := pod.Spec.Containers[0].Resources.Requests
	cpu = -1
	mem = -1
	eph = -1
	pods = -1
	for rName, rQuant := range reqs {
		if rQuant.Sign() < 0 {
			return 0, 0, 0, 0, 0, false
		}
		switch rName {
		case apiv1.ResourceCPU:
			cpu = rQuant.MilliValue()
		case apiv1.ResourceMemory:
			mem = rQuant.Value()
		case apiv1.ResourceEphemeralStorage:
			eph = rQuant.Value()
		case apiv1.ResourcePods:
			pods = rQuant.Value()
		default:
			if schedutil.IsScalarResourceName(rName) {
				return 0, 0, 0, 0, 0, false
			}
		}
	}
	return cpu, mem, eph, pods, len(reqs), true
}

func computePodStateStamp(pod *apiv1.Pod) podStateStamp {
	if pod == nil {
		return podStateStamp{}
	}
	s := podStateStamp{
		namespace:       pod.Namespace,
		resourceVersion: pod.ResourceVersion,
		generation:      pod.Generation,
		valid:           true,
	}
	if aff := pod.Spec.Affinity; aff != nil && (aff.PodAffinity != nil || aff.PodAntiAffinity != nil) {
		s.hasPodAffinity = true
		s.affinityDigest = hashPodInterPodAffinity(pod.Namespace, aff)
	}
	if cpu, mem, eph, pods, reqsLen, ok := extractSimpleSingleContainerReqs(pod); ok {
		s.simpleSingleContainer = true
		s.firstCPU = cpu
		s.firstMem = mem
		s.firstEph = eph
		s.firstPods = pods
		s.firstReqsLen = reqsLen
	}
	return s
}

func cachedPodResourceEquals(a, b *cachedPodResource) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.nilRes == b.nilRes &&
		a.exactCPUMem == b.exactCPUMem &&
		a.non0CPU == b.non0CPU &&
		a.non0Mem == b.non0Mem &&
		a.res.MilliCPU == b.res.MilliCPU &&
		a.res.Memory == b.res.Memory &&
		a.res.EphemeralStorage == b.res.EphemeralStorage &&
		a.res.AllowedPodNumber == b.res.AllowedPodNumber &&
		maps.Equal(a.res.ScalarResources, b.res.ScalarResources)
}

// MatchesPodState reports whether p can safely be reused for pod across SetClusterState
// cycles, detecting in-place caller mutations to pod metadata, affinity, or resources.
func (p *PodInfo) MatchesPodState(pod *apiv1.Pod) bool {
	if p == nil || pod == nil || p.Pod != pod || p.PodInfo == nil || p.PodInfo.Pod != pod || !p.stateStamp.valid {
		return false
	}
	s := &p.stateStamp
	if s.namespace != pod.Namespace || s.resourceVersion != pod.ResourceVersion || s.generation != pod.Generation {
		return false
	}
	hasAff := pod.Spec.Affinity != nil && (pod.Spec.Affinity.PodAffinity != nil || pod.Spec.Affinity.PodAntiAffinity != nil)
	if s.hasPodAffinity != hasAff {
		return false
	}
	if hasAff && s.affinityDigest != hashPodInterPodAffinity(pod.Namespace, pod.Spec.Affinity) {
		return false
	}
	if s.simpleSingleContainer {
		cpu, mem, eph, pods, reqsLen, ok := extractSimpleSingleContainerReqs(pod)
		return ok && cpu == s.firstCPU && mem == s.firstMem && eph == s.firstEph && pods == s.firstPods && reqsLen == s.firstReqsLen
	}
	if _, _, _, _, _, ok := extractSimpleSingleContainerReqs(pod); ok {
		return false
	}
	cached := p.cachedResource.Load()
	if cached == nil {
		// Upstream p.PodInfo may have cached resources internally without populating p.cachedResource;
		// rebuild cleanly on complex pods when p.cachedResource has not been populated.
		return false
	}
	fresh := computeCachedPodResource(&PodInfo{
		Pod:     pod,
		PodInfo: &schedulerimpl.PodInfo{Pod: pod},
	})
	return cachedPodResourceEquals(cached, fresh)
}

type bundledPodInfo struct {
	ca    PodInfo
	sched schedulerimpl.PodInfo
}

// NewPodInfo returns a new internal PodInfo from the provided data.
func NewPodInfo(pod *apiv1.Pod, claims []*resourceapi.ResourceClaim) *PodInfo {
	if pod != nil && (pod.Spec.Affinity == nil || (pod.Spec.Affinity.PodAffinity == nil && pod.Spec.Affinity.PodAntiAffinity == nil)) {
		b := &bundledPodInfo{
			sched: schedulerimpl.PodInfo{Pod: pod},
		}
		b.ca.Pod = pod
		b.ca.PodInfo = &b.sched
		b.ca.NeededResourceClaims = claims
		b.ca.stateStamp = computePodStateStamp(pod)
		return &b.ca
	}
	pi, _ := schedulerimpl.NewPodInfo(pod)
	return &PodInfo{Pod: pod, PodInfo: pi, NeededResourceClaims: claims, stateStamp: computePodStateStamp(pod)}
}

// NewPodInfoFromExisting returns a new internal PodInfo reusing the precomputed
// scheduler PodInfo and cached resources from an existing PodInfo for the same Pod,
// paired with the provided claims.
func NewPodInfoFromExisting(existing *PodInfo, claims []*resourceapi.ResourceClaim) *PodInfo {
	result := &PodInfo{
		Pod:                  existing.Pod,
		PodInfo:              existing.PodInfo,
		NeededResourceClaims: claims,
		stateStamp:           existing.stateStamp,
	}
	if cached := existing.cachedResource.Load(); cached != nil {
		result.cachedResource.Store(cached)
	}
	return result
}

// NewPodInfoWithPod returns a new internal PodInfo for pod reusing precomputed
// scheduler affinity terms and cached resources from existing. Callers must only
// use this when pod has the same namespace, affinity terms, and resource requests
// as existing.Pod (for example, sanitized template pod copies).
func NewPodInfoWithPod(existing *PodInfo, pod *apiv1.Pod, claims []*resourceapi.ResourceClaim) *PodInfo {
	if existing == nil || existing.PodInfo == nil {
		return NewPodInfo(pod, claims)
	}
	b := &bundledPodInfo{
		sched: *existing.PodInfo,
	}
	b.sched.Pod = pod
	b.ca.Pod = pod
	b.ca.PodInfo = &b.sched
	b.ca.NeededResourceClaims = claims
	b.ca.stateStamp = computePodStateStamp(pod)
	if cached := existing.cachedResource.Load(); cached != nil {
		b.ca.cachedResource.Store(cached)
	}
	return &b.ca
}

// SanitizedPodInfoBundle co-allocates a PodInfo with its embedded schedulerimpl.PodInfo
// so callers can allocate a slice slab instead of one heap object per pod.
type SanitizedPodInfoBundle struct {
	ca    PodInfo
	sched schedulerimpl.PodInfo
}

// InitSanitizedPodInfoBundle initializes b for pod reusing precomputed scheduler
// affinity terms and cached resources from existing. Callers must only use this
// when pod has the same namespace, affinity terms, and resource requests as existing.Pod.
func InitSanitizedPodInfoBundle(b *SanitizedPodInfoBundle, existing *PodInfo, pod *apiv1.Pod, claims []*resourceapi.ResourceClaim) *PodInfo {
	if existing == nil || existing.PodInfo == nil {
		return NewPodInfo(pod, claims)
	}
	b.sched = *existing.PodInfo
	b.sched.Pod = pod
	b.ca.Pod = pod
	b.ca.PodInfo = &b.sched
	b.ca.NeededResourceClaims = claims
	b.ca.stateStamp = computePodStateStamp(pod)
	if cached := existing.cachedResource.Load(); cached != nil {
		b.ca.cachedResource.Store(cached)
	}
	return &b.ca
}

// CalculateResource computes and caches the pod's scheduling resource footprint without
// allocating temporary v1.ResourceList maps on the common path, matching upstream
// schedulerimpl.PodInfo.CalculateResource semantics exactly.
func (p *PodInfo) CalculateResource() schedulerinterface.PodResource {
	if cached := p.cachedResource.Load(); cached != nil {
		return cached.podResource()
	}
	computed := computeCachedPodResource(p)
	p.cachedResource.Store(computed)
	return computed.podResource()
}

// CachedCPUMemoryRequests returns the pod's cached (milliCPU, memBytes, true) when
// the cached calculation matches podutils.PodCPUMemoryRequests with exact whole-byte
// memory semantics.
func (p *PodInfo) CachedCPUMemoryRequests() (milliCPU int64, memBytes int64, ok bool) {
	cached := p.cachedResource.Load()
	if cached == nil {
		cached = computeCachedPodResource(p)
		p.cachedResource.Store(cached)
	}
	if !cached.exactCPUMem {
		return 0, 0, false
	}
	return cached.res.MilliCPU, cached.res.Memory, true
}

func computeCachedPodResource(p *PodInfo) *cachedPodResource {
	pod := p.Pod
	if pod == nil {
		return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
	}

	if len(pod.Spec.Overhead) > 0 ||
		(pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0 && utilfeature.DefaultFeatureGate.Enabled(features.PodLevelResources)) ||
		(len(pod.Status.NodeAllocatableResourceClaimStatuses) > 0 && utilfeature.DefaultFeatureGate.Enabled(features.DRANodeAllocatableResources)) {
		return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
	}
	if podutils.HasEffectiveStatusResources(pod, false) {
		return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
	}
	if pod.Status.AllocatedResources != nil && pod.Status.Resources != nil && pod.Status.Resources.Requests != nil &&
		utilfeature.DefaultMutableFeatureGate.Enabled(features.InPlacePodLevelResourcesVerticalScaling) {
		return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
	}

	cpr := &cachedPodResource{}
	if len(pod.Spec.Containers) == 1 && len(pod.Spec.InitContainers) == 0 {
		reqs := pod.Spec.Containers[0].Resources.Requests
		var hasCPU, hasMem bool
		exactCPUMem := true
		for rName, rQuant := range reqs {
			if rQuant.Sign() < 0 {
				exactCPUMem = false
			}
			switch rName {
			case apiv1.ResourceCPU:
				hasCPU = true
				m := rQuant.MilliValue()
				if m < 0 || m > math.MaxInt64/1_000_000 || rQuant.ScaledValue(resource.Nano) != m*1_000_000 {
					exactCPUMem = false
				}
				cpr.res.MilliCPU = m
				cpr.non0CPU = m
			case apiv1.ResourceMemory:
				hasMem = true
				v := rQuant.Value()
				if v < 0 || v > math.MaxInt64/1000 || v*1000 != rQuant.MilliValue() {
					exactCPUMem = false
				}
				cpr.res.Memory = v
				cpr.non0Mem = v
			case apiv1.ResourcePods:
				cpr.res.AllowedPodNumber = int(rQuant.Value())
			case apiv1.ResourceEphemeralStorage:
				cpr.res.EphemeralStorage = rQuant.Value()
			default:
				if schedutil.IsScalarResourceName(rName) {
					cpr.res.AddScalar(rName, rQuant.Value())
				}
			}
		}
		if !hasCPU {
			cpr.non0CPU = schedutil.DefaultMilliCPURequest
		}
		if !hasMem {
			cpr.non0Mem = schedutil.DefaultMemoryRequest
		}
		cpr.exactCPUMem = exactCPUMem
		return cpr
	}

	var sumCPU, sumMem, sumEph, sumPods resource.Quantity
	var sumNon0CPU, sumNon0Mem resource.Quantity
	var scalarQuantities map[apiv1.ResourceName]resource.Quantity

	for i := range pod.Spec.Containers {
		reqs := pod.Spec.Containers[i].Resources.Requests
		var hasCPU, hasMem bool
		for rName, rQuant := range reqs {
			if rQuant.Sign() < 0 {
				return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
			}
			switch rName {
			case apiv1.ResourceCPU:
				hasCPU = true
				sumCPU.Add(rQuant)
				sumNon0CPU.Add(rQuant)
			case apiv1.ResourceMemory:
				hasMem = true
				sumMem.Add(rQuant)
				sumNon0Mem.Add(rQuant)
			case apiv1.ResourcePods:
				sumPods.Add(rQuant)
			case apiv1.ResourceEphemeralStorage:
				sumEph.Add(rQuant)
			default:
				if schedutil.IsScalarResourceName(rName) {
					if scalarQuantities == nil {
						scalarQuantities = make(map[apiv1.ResourceName]resource.Quantity, 1)
					}
					q := scalarQuantities[rName]
					q.Add(rQuant)
					scalarQuantities[rName] = q
				}
			}
		}
		if !hasCPU {
			sumNon0CPU.Add(defaultMilliCPUQty)
		}
		if !hasMem {
			sumNon0Mem.Add(defaultMemoryQty)
		}
	}

	if len(pod.Spec.InitContainers) > 0 {
		var restartableCPU, restartableMem, restartableEph, restartablePods resource.Quantity
		var restartableNon0CPU, restartableNon0Mem resource.Quantity
		var maxInitCPU, maxInitMem, maxInitEph, maxInitPods resource.Quantity
		var maxInitNon0CPU, maxInitNon0Mem resource.Quantity

		for i := range pod.Spec.InitContainers {
			c := &pod.Spec.InitContainers[i]
			reqs := c.Resources.Requests
			var cCPU, cMem, cEph, cPods resource.Quantity
			var hasCPU, hasMem, hasEph, hasPods bool
			for rName, rQuant := range reqs {
				if rQuant.Sign() < 0 {
					return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
				}
				switch rName {
				case apiv1.ResourceCPU:
					hasCPU = true
					cCPU = rQuant
				case apiv1.ResourceMemory:
					hasMem = true
					cMem = rQuant
				case apiv1.ResourcePods:
					hasPods = true
					cPods = rQuant
				case apiv1.ResourceEphemeralStorage:
					hasEph = true
					cEph = rQuant
				default:
					if schedutil.IsScalarResourceName(rName) {
						return cachedPodResourceFromFallback(p.PodInfo.CalculateResource())
					}
				}
			}
			cNon0CPU := cCPU
			if !hasCPU {
				cNon0CPU = defaultMilliCPUQty
			}
			cNon0Mem := cMem
			if !hasMem {
				cNon0Mem = defaultMemoryQty
			}

			if c.RestartPolicy != nil && *c.RestartPolicy == apiv1.ContainerRestartPolicyAlways {
				if hasCPU {
					sumCPU.Add(cCPU)
					restartableCPU.Add(cCPU)
					if restartableCPU.Cmp(maxInitCPU) > 0 {
						maxInitCPU = restartableCPU.DeepCopy()
					}
				}
				if hasMem {
					sumMem.Add(cMem)
					restartableMem.Add(cMem)
					if restartableMem.Cmp(maxInitMem) > 0 {
						maxInitMem = restartableMem.DeepCopy()
					}
				}
				if hasEph {
					sumEph.Add(cEph)
					restartableEph.Add(cEph)
					if restartableEph.Cmp(maxInitEph) > 0 {
						maxInitEph = restartableEph.DeepCopy()
					}
				}
				if hasPods {
					sumPods.Add(cPods)
					restartablePods.Add(cPods)
					if restartablePods.Cmp(maxInitPods) > 0 {
						maxInitPods = restartablePods.DeepCopy()
					}
				}
				sumNon0CPU.Add(cNon0CPU)
				restartableNon0CPU.Add(cNon0CPU)
				if restartableNon0CPU.Cmp(maxInitNon0CPU) > 0 {
					maxInitNon0CPU = restartableNon0CPU.DeepCopy()
				}
				sumNon0Mem.Add(cNon0Mem)
				restartableNon0Mem.Add(cNon0Mem)
				if restartableNon0Mem.Cmp(maxInitNon0Mem) > 0 {
					maxInitNon0Mem = restartableNon0Mem.DeepCopy()
				}
			} else {
				if hasCPU || !restartableCPU.IsZero() {
					var combined resource.Quantity
					combined.Add(restartableCPU)
					if hasCPU {
						combined.Add(cCPU)
					}
					if combined.Cmp(maxInitCPU) > 0 {
						maxInitCPU = combined
					}
				}
				if hasMem || !restartableMem.IsZero() {
					var combined resource.Quantity
					combined.Add(restartableMem)
					if hasMem {
						combined.Add(cMem)
					}
					if combined.Cmp(maxInitMem) > 0 {
						maxInitMem = combined
					}
				}
				if hasEph || !restartableEph.IsZero() {
					var combined resource.Quantity
					combined.Add(restartableEph)
					if hasEph {
						combined.Add(cEph)
					}
					if combined.Cmp(maxInitEph) > 0 {
						maxInitEph = combined
					}
				}
				if hasPods || !restartablePods.IsZero() {
					var combined resource.Quantity
					combined.Add(restartablePods)
					if hasPods {
						combined.Add(cPods)
					}
					if combined.Cmp(maxInitPods) > 0 {
						maxInitPods = combined
					}
				}
				var combinedNon0CPU resource.Quantity
				combinedNon0CPU.Add(restartableNon0CPU)
				combinedNon0CPU.Add(cNon0CPU)
				if combinedNon0CPU.Cmp(maxInitNon0CPU) > 0 {
					maxInitNon0CPU = combinedNon0CPU
				}
				var combinedNon0Mem resource.Quantity
				combinedNon0Mem.Add(restartableNon0Mem)
				combinedNon0Mem.Add(cNon0Mem)
				if combinedNon0Mem.Cmp(maxInitNon0Mem) > 0 {
					maxInitNon0Mem = combinedNon0Mem
				}
			}
		}

		if maxInitCPU.Cmp(sumCPU) > 0 {
			sumCPU = maxInitCPU
		}
		if maxInitMem.Cmp(sumMem) > 0 {
			sumMem = maxInitMem
		}
		if maxInitEph.Cmp(sumEph) > 0 {
			sumEph = maxInitEph
		}
		if maxInitPods.Cmp(sumPods) > 0 {
			sumPods = maxInitPods
		}
		if maxInitNon0CPU.Cmp(sumNon0CPU) > 0 {
			sumNon0CPU = maxInitNon0CPU
		}
		if maxInitNon0Mem.Cmp(sumNon0Mem) > 0 {
			sumNon0Mem = maxInitNon0Mem
		}
	}

	cpr.res.MilliCPU = sumCPU.MilliValue()
	cpr.res.Memory = sumMem.Value()
	cpr.res.EphemeralStorage = sumEph.Value()
	cpr.res.AllowedPodNumber = int(sumPods.Value())
	for rName, rQuant := range scalarQuantities {
		cpr.res.AddScalar(rName, rQuant.Value())
	}
	cpr.exactCPUMem = cpr.res.MilliCPU >= 0 &&
		cpr.res.MilliCPU <= math.MaxInt64/1_000_000 &&
		sumCPU.ScaledValue(resource.Nano) == cpr.res.MilliCPU*1_000_000 &&
		cpr.res.Memory >= 0 &&
		cpr.res.Memory <= math.MaxInt64/1000 &&
		cpr.res.Memory*1000 == sumMem.MilliValue()
	cpr.non0CPU = sumNon0CPU.MilliValue()
	cpr.non0Mem = sumNon0Mem.Value()
	return cpr
}

// NodeInfo contains all necessary information about a Node that Cluster Autoscaler needs to track.
// It's essentially a wrapper around schedulerimpl.NodeInfo, with extra data on top.
type NodeInfo struct {
	// Embed NodeInfo to implement the interface.
	*schedulerimpl.NodeInfo

	// Extra node-level data needed only by CA below.

	// LocalResourceSlices contains all node-local ResourceSlices exposed by this Node.
	LocalResourceSlices []*resourceapi.ResourceSlice

	// CSINode contains the CSI node exposed by this Node. It can possibly be nil as the
	// result of autoscaler loop kicking in before CSI information gets populated in the etcd
	CSINode *storagev1.CSINode
}

// Pods returns the Pods scheduled on this NodeInfo, along with all their associated data.
func (n *NodeInfo) Pods() []*PodInfo {
	if n == nil {
		return nil
	}
	pods := n.GetPods()
	if len(pods) == 0 {
		return nil
	}
	result := make([]*PodInfo, 0, len(pods))
	for _, pod := range pods {
		switch v := pod.(type) {
		case *PodInfo:
			result = append(result, v)
		default:
			panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", pod))
		}
	}
	return result
}

var bundleGeneration atomic.Int64

func nextBundleGeneration() int64 {
	return (1 << 50) + bundleGeneration.Add(1)
}

// NodeInfoBundle co-allocates a NodeInfo with its embedded schedulerimpl.NodeInfo,
// Resource accumulators, and reusable Pods slice buffer so callers can pool or
// arena-allocate NodeInfos without per-call heap allocations.
type NodeInfoBundle struct {
	ca                  NodeInfo
	sched               schedulerimpl.NodeInfo
	req                 schedulerimpl.Resource
	nonZeroReq          schedulerimpl.Resource
	alloc               schedulerimpl.Resource
	podsBuf             []schedulerinterface.PodInfo
	hadDeclaredFeatures bool
}

func samePodSliceBacking(a, b []schedulerinterface.PodInfo) bool {
	return cap(a) > 0 && cap(b) > 0 && &a[:1][0] == &b[:1][0]
}

func roundedPodsBufCap(need int) int {
	c := 32
	for c < need {
		c <<= 1
	}
	return c
}

func (b *NodeInfoBundle) clearAndKeepPodsBuf(maxPodsCap int) []schedulerinterface.PodInfo {
	schedPods := b.sched.Pods
	bufPods := b.podsBuf
	if len(schedPods) > 0 {
		clear(schedPods)
	}
	if len(bufPods) > 0 {
		if !samePodSliceBacking(bufPods, schedPods) {
			clear(bufPods)
		} else if len(bufPods) > len(schedPods) {
			clear(bufPods[len(schedPods):])
		}
	}
	if maxPodsCap <= 0 {
		return nil
	}
	if cap(schedPods) > 0 && cap(schedPods) <= maxPodsCap {
		return schedPods[:0]
	}
	if cap(bufPods) > 0 && cap(bufPods) <= maxPodsCap {
		return bufPods[:0]
	}
	return nil
}

// Reset clears all NodeInfo fields and pointers in b so it can be pooled safely,
// optionally retaining a cleared Pods slice backing array up to maxPodsCap.
func (b *NodeInfoBundle) Reset(maxPodsCap int) {
	kept := b.clearAndKeepPodsBuf(maxPodsCap)
	b.sched = schedulerimpl.NodeInfo{}
	b.ca = NodeInfo{}
	b.req = schedulerimpl.Resource{}
	b.nonZeroReq = schedulerimpl.Resource{}
	b.alloc = schedulerimpl.Resource{}
	b.podsBuf = kept
	b.hadDeclaredFeatures = false
}

// DetachPods detaches and returns the bundle's current Pods slice without clearing it
// so callers (such as SetClusterState) can inspect previous PodInfos before clearing
// and returning the buffer via PutPodsBuf.
func (b *NodeInfoBundle) DetachPods() []schedulerinterface.PodInfo {
	pods := b.sched.Pods
	b.sched.Pods = nil
	if samePodSliceBacking(b.podsBuf, pods) {
		if len(b.podsBuf) > len(pods) {
			clear(b.podsBuf[len(pods):])
		}
		b.podsBuf = nil
	} else if len(b.podsBuf) > 0 {
		clear(b.podsBuf)
		b.podsBuf = b.podsBuf[:0]
	}
	return pods
}

// TakePodsBuf returns a cleared Pods slice with at least minCap capacity from b's
// detached buffer if available, or allocates a new slice.
func (b *NodeInfoBundle) TakePodsBuf(minCap int) []schedulerinterface.PodInfo {
	if cap(b.podsBuf) >= minCap {
		buf := b.podsBuf[:0]
		b.podsBuf = nil
		return buf
	}
	if minCap <= 0 {
		return nil
	}
	return make([]schedulerinterface.PodInfo, 0, roundedPodsBufCap(minCap))
}

// PutPodsBuf clears buf's live elements and retains it in b.podsBuf for reuse on the
// next cycle when its capacity is within maxCap and disjoint from b.sched.Pods.
func (b *NodeInfoBundle) PutPodsBuf(buf []schedulerinterface.PodInfo, maxCap int) {
	if len(buf) > 0 {
		clear(buf)
	}
	if maxCap <= 0 || cap(buf) == 0 || cap(buf) > maxCap {
		return
	}
	if samePodSliceBacking(buf, b.sched.Pods) {
		return
	}
	if cap(buf) > cap(b.podsBuf) {
		b.podsBuf = buf[:0]
	}
}

func allocatableMatches(r *schedulerimpl.Resource, alloc apiv1.ResourceList) bool {
	if r == nil {
		return false
	}
	var milliCPU, memory, eph int64
	var allowedPods int
	scalarMatches := 0
	for rName, rQuant := range alloc {
		switch rName {
		case apiv1.ResourceCPU:
			milliCPU += rQuant.MilliValue()
		case apiv1.ResourceMemory:
			memory += rQuant.Value()
		case apiv1.ResourcePods:
			allowedPods += int(rQuant.Value())
		case apiv1.ResourceEphemeralStorage:
			eph += rQuant.Value()
		default:
			if schedutil.IsScalarResourceName(rName) {
				v := rQuant.Value()
				if r.ScalarResources == nil {
					if v != 0 {
						return false
					}
					continue
				}
				cur, ok := r.ScalarResources[rName]
				if !ok || cur != v {
					return false
				}
				scalarMatches++
			}
		}
	}
	return r.MilliCPU == milliCPU &&
		r.Memory == memory &&
		r.AllowedPodNumber == allowedPods &&
		r.EphemeralStorage == eph &&
		scalarMatches == len(r.ScalarResources)
}

// InitFromNode initializes b for node, slices, and csiNode, skipping SetNode when b
// is already bound to the same *apiv1.Node with unchanged Allocatable and empty
// DeclaredFeatures. Callers reusing b across cycles must call DetachPods first.
func (b *NodeInfoBundle) InitFromNode(node *apiv1.Node, slices []*resourceapi.ResourceSlice, csiNode *storagev1.CSINode) *NodeInfo {
	if node == nil {
		ni := NewNodeInfo(nil, slices)
		if csiNode != nil {
			ni.SetCSINode(csiNode)
		}
		return ni
	}
	b.req = schedulerimpl.Resource{}
	b.nonZeroReq = schedulerimpl.Resource{}
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.Pods = nil
	b.sched.PodsWithAffinity = nil
	b.sched.PodsWithRequiredAntiAffinity = nil
	b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
	b.sched.UsedPorts = nil
	b.sched.ImageStates = nil
	b.sched.PVCRefCounts = nil
	if b.sched.Node() == node &&
		b.sched.Allocatable != nil &&
		!b.hadDeclaredFeatures &&
		len(node.Status.DeclaredFeatures) == 0 &&
		allocatableMatches(b.sched.Allocatable, node.Status.Allocatable) {
		b.sched.Generation = nextBundleGeneration()
	} else {
		b.sched.SetNode(node)
		b.hadDeclaredFeatures = len(node.Status.DeclaredFeatures) > 0
	}
	b.ca = NodeInfo{
		NodeInfo:            &b.sched,
		LocalResourceSlices: slices,
		CSINode:             csiNode,
	}
	return &b.ca
}

// ResetPreservingNode clears all exported NodeInfo state and external references
// while keeping the unexported schedulerimpl.NodeInfo node pointer bound to its
// co-located *apiv1.Node. It returns a cleared reusable Pods slice up to maxPodsCap.
func (b *NodeInfoBundle) ResetPreservingNode(maxPodsCap int) []schedulerinterface.PodInfo {
	kept := b.clearAndKeepPodsBuf(maxPodsCap)
	b.sched.Pods = nil
	b.sched.PodsWithAffinity = nil
	b.sched.PodsWithRequiredAntiAffinity = nil
	b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
	b.sched.UsedPorts = nil
	b.sched.Requested = nil
	b.sched.NonZeroRequested = nil
	b.sched.Allocatable = nil
	b.sched.ImageStates = nil
	b.sched.PVCRefCounts = nil
	b.sched.Generation = 0
	b.sched.DeclaredFeatures = schedulerimpl.NodeInfo{}.DeclaredFeatures
	b.ca = NodeInfo{}
	b.req = schedulerimpl.Resource{}
	b.nonZeroReq = schedulerimpl.Resource{}
	b.alloc = schedulerimpl.Resource{}
	b.podsBuf = nil
	b.hadDeclaredFeatures = false
	return kept
}

func (b *NodeInfoBundle) bindOrRefreshNode(source *NodeInfo, node *apiv1.Node) {
	if b.sched.Node() == node && source != nil && source.NodeInfo != nil && source.Allocatable != nil {
		cloneResourceInto(&b.alloc, source.Allocatable)
		b.sched.Allocatable = &b.alloc
		b.sched.DeclaredFeatures = source.DeclaredFeatures
		b.sched.Generation = nextBundleGeneration()
		return
	}
	b.sched.SetNode(node)
	if node != nil {
		b.hadDeclaredFeatures = len(node.Status.DeclaredFeatures) > 0
	}
}

// InitFromTemplate initializes b for a sanitized copy of template using node and pods.
// When b was previously bound to node via ResetPreservingNode, SetNode is skipped by
// refreshing Allocatable, DeclaredFeatures, and Generation from template.
func (b *NodeInfoBundle) InitFromTemplate(template *NodeInfo, node *apiv1.Node, slices []*resourceapi.ResourceSlice, pods []schedulerinterface.PodInfo) *NodeInfo {
	if node == nil {
		ni := NewNodeInfo(nil, slices)
		for _, p := range pods {
			ni.AddPodInfo(p)
		}
		return ni
	}
	if template != nil && template.NodeInfo != nil &&
		len(pods) == len(template.NodeInfo.Pods) &&
		template.Requested != nil &&
		template.NonZeroRequested != nil &&
		len(template.UsedPorts) == 0 &&
		len(template.PVCRefCounts) == 0 &&
		len(template.PodsWithAffinity) == 0 &&
		len(template.PodsWithRequiredAntiAffinity) == 0 &&
		len(template.PodsWithRequiredNonHostScopedAntiAffinity) == 0 {
		for _, p := range pods {
			if _, ok := p.(*PodInfo); !ok {
				panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", p))
			}
		}
		cloneResourceInto(&b.req, template.Requested)
		cloneResourceInto(&b.nonZeroReq, template.NonZeroRequested)
		b.sched.Requested = &b.req
		b.sched.NonZeroRequested = &b.nonZeroReq
		if len(pods) > 0 {
			b.sched.Pods = pods
		} else {
			b.sched.Pods = nil
		}
		b.podsBuf = pods
		b.sched.PodsWithAffinity = nil
		b.sched.PodsWithRequiredAntiAffinity = nil
		b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
		b.sched.UsedPorts = nil
		b.sched.ImageStates = nil
		b.sched.PVCRefCounts = nil
		b.bindOrRefreshNode(template, node)
		b.ca = NodeInfo{
			NodeInfo:            &b.sched,
			LocalResourceSlices: slices,
		}
		return &b.ca
	}
	b.req = schedulerimpl.Resource{}
	b.nonZeroReq = schedulerimpl.Resource{}
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.Pods = nil
	b.sched.PodsWithAffinity = nil
	b.sched.PodsWithRequiredAntiAffinity = nil
	b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
	b.sched.UsedPorts = nil
	b.sched.ImageStates = nil
	b.sched.PVCRefCounts = nil
	b.podsBuf = nil
	b.bindOrRefreshNode(template, node)
	b.ca = NodeInfo{
		NodeInfo:            &b.sched,
		LocalResourceSlices: slices,
	}
	if len(pods) > 0 {
		b.sched.Pods = make([]schedulerinterface.PodInfo, 0, len(pods))
		for _, p := range pods {
			b.ca.AddPodInfo(p)
		}
	}
	return &b.ca
}

// InitGhost initializes b as a pod-less ghost copy of origNodeInfo bound to taintedNode.
// When b is already bound to taintedNode, SetNode is skipped by refreshing Allocatable,
// DeclaredFeatures, and Generation from origNodeInfo.
func (b *NodeInfoBundle) InitGhost(origNodeInfo *NodeInfo, taintedNode *apiv1.Node, slices []*resourceapi.ResourceSlice, csiNode *storagev1.CSINode) *NodeInfo {
	if taintedNode == nil {
		ni := NewNodeInfo(nil, slices)
		if csiNode != nil {
			ni.SetCSINode(csiNode)
		}
		return ni
	}
	b.req = schedulerimpl.Resource{}
	b.nonZeroReq = schedulerimpl.Resource{}
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.Pods = nil
	b.sched.PodsWithAffinity = nil
	b.sched.PodsWithRequiredAntiAffinity = nil
	b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
	b.sched.UsedPorts = nil
	b.sched.ImageStates = nil
	b.sched.PVCRefCounts = nil
	b.podsBuf = nil
	b.bindOrRefreshNode(origNodeInfo, taintedNode)
	b.ca = NodeInfo{
		NodeInfo:            &b.sched,
		LocalResourceSlices: slices,
		CSINode:             csiNode,
	}
	return &b.ca
}

func cloneResourceInto(dst, src *schedulerimpl.Resource) {
	if src == nil {
		*dst = schedulerimpl.Resource{}
		return
	}
	*dst = *src
	if len(src.ScalarResources) > 0 {
		m := make(map[apiv1.ResourceName]int64, len(src.ScalarResources))
		for k, v := range src.ScalarResources {
			m[k] = v
		}
		dst.ScalarResources = m
	} else {
		dst.ScalarResources = nil
	}
}

func (n *NodeInfo) ensureMutableNodeMaps(pod *apiv1.Pod) {
	if n.NodeInfo == nil || pod == nil {
		return
	}
	if n.UsedPorts == nil && podHasHostPorts(pod) {
		n.UsedPorts = make(schedulerinterface.HostPortInfo)
	}
	if n.PVCRefCounts == nil && podHasPVC(pod) {
		n.PVCRefCounts = make(map[string]int)
	}
}

// BumpGeneration advances the NodeInfo's generation counter once after a batch of
// AddPodInfoDirect calls.
func (n *NodeInfo) BumpGeneration() {
	if n != nil && n.NodeInfo != nil {
		n.Generation = nextBundleGeneration()
	}
}

func (n *NodeInfo) addPodInfoFallback(fpi *PodInfo) {
	if fpi != nil {
		n.ensureMutableNodeMaps(fpi.Pod)
	}
	n.NodeInfo.AddPodInfo(fpi)
}

// AddPodInfoDirect adds fpi to n without interface dispatch or per-pod generation
// counter contention when fpi has no host ports or PVCs. It returns true if the
// direct path ran (in which case callers must call BumpGeneration after finishing
// their batch), or false if it fell back to schedulerimpl.NodeInfo.AddPodInfo
// (which already bumped Generation).
func (n *NodeInfo) AddPodInfoDirect(fpi *PodInfo, hostnameFastPath bool) bool {
	if fpi == nil || fpi.Pod == nil || n.NodeInfo == nil ||
		n.Requested == nil || n.NonZeroRequested == nil ||
		podHasHostPorts(fpi.Pod) || podHasPVC(fpi.Pod) {
		n.addPodInfoFallback(fpi)
		return false
	}
	cached := fpi.cachedResource.Load()
	if cached == nil {
		cached = computeCachedPodResource(fpi)
		fpi.cachedResource.Store(cached)
	}
	if cached.nilRes {
		n.addPodInfoFallback(fpi)
		return false
	}

	ni := n.NodeInfo
	ni.Pods = append(ni.Pods, fpi)
	if affinity := fpi.Spec.Affinity; affinity != nil {
		if affinity.PodAffinity != nil || affinity.PodAntiAffinity != nil {
			ni.PodsWithAffinity = append(ni.PodsWithAffinity, fpi)
		}
		if affinity.PodAntiAffinity != nil && len(affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
			ni.PodsWithRequiredAntiAffinity = append(ni.PodsWithRequiredAntiAffinity, fpi)
			if hostnameFastPath {
				for _, term := range affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
					if term.TopologyKey != apiv1.LabelHostname {
						ni.PodsWithRequiredNonHostScopedAntiAffinity = append(ni.PodsWithRequiredNonHostScopedAntiAffinity, fpi)
						break
					}
				}
			}
		}
	}

	req := ni.Requested
	req.MilliCPU += cached.res.MilliCPU
	req.Memory += cached.res.Memory
	req.EphemeralStorage += cached.res.EphemeralStorage
	if len(cached.res.ScalarResources) > 0 {
		if req.ScalarResources == nil {
			req.ScalarResources = make(map[apiv1.ResourceName]int64, len(cached.res.ScalarResources))
		}
		for rName, rQuant := range cached.res.ScalarResources {
			req.ScalarResources[rName] += rQuant
		}
	}
	ni.NonZeroRequested.MilliCPU += cached.non0CPU
	ni.NonZeroRequested.Memory += cached.non0Mem
	return true
}

// AddPod adds the given Pod and associated data to the NodeInfo.
func (n *NodeInfo) AddPod(pod *PodInfo) {
	if n.AddPodInfoDirect(pod, utilfeature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath)) {
		n.BumpGeneration()
	}
}

// AddPodInfo adds the given PodInfo to the NodeInfo.
// The underlying type must be *PodInfo.
func (n *NodeInfo) AddPodInfo(pod schedulerinterface.PodInfo) {
	// Allow only internal PodInfo.
	// It's better to panic rather than progress without DRA info and make wrong decision.
	fpi, ok := pod.(*PodInfo)
	if !ok {
		panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", pod))
	}

	if n.AddPodInfoDirect(fpi, utilfeature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath)) {
		n.BumpGeneration()
	}
}

// RemovePod subtracts pod information from this NodeInfo, lazily initializing
// mutable tracking maps if needed before delegating to schedulerimpl.NodeInfo.
func (n *NodeInfo) RemovePod(logger klog.Logger, pod *apiv1.Pod) error {
	n.ensureMutableNodeMaps(pod)
	return n.NodeInfo.RemovePod(logger, pod)
}

// DeepCopy clones the NodeInfo.
func (n *NodeInfo) DeepCopy() *NodeInfo {
	var newPods []*PodInfo
	for _, podInfo := range n.Pods() {
		var newClaims []*resourceapi.ResourceClaim
		for _, claim := range podInfo.NeededResourceClaims {
			newClaims = append(newClaims, claim.DeepCopy())
		}
		newPods = append(newPods, NewPodInfo(podInfo.Pod.DeepCopy(), newClaims))
	}
	var newSlices []*resourceapi.ResourceSlice
	for _, slice := range n.LocalResourceSlices {
		newSlices = append(newSlices, slice.DeepCopy())
	}
	// Node() can be nil, but DeepCopy() handles nil receivers gracefully.
	ni := NewNodeInfo(n.Node().DeepCopy(), newSlices, newPods...)
	if n.CSINode != nil {
		ni.SetCSINode(n.CSINode.DeepCopy())
	}
	return ni
}

// Snapshot returns a shallow copy of NodeInfo that is efficient to create.
func (n *NodeInfo) Snapshot() schedulerinterface.NodeInfo {
	return n.SnapshotWithPodSlack(4)
}

// SnapshotWithPodSlack returns a bundled shallow copy of NodeInfo with optional
// extra capacity on the Pods slice to avoid reallocation on subsequent pod additions,
// leaving empty UsedPorts, ImageStates, and PVCRefCounts maps nil.
func (n *NodeInfo) SnapshotWithPodSlack(slack int) *NodeInfo {
	if n == nil {
		return nil
	}
	return SnapshotInto(&NodeInfoBundle{}, n, slack)
}

// SnapshotInto populates b as a shallow copy of src with optional extra capacity
// on the Pods slice, reusing b's embedded structs and pooled Pods slice buffer when
// sufficient, and leaving empty UsedPorts, ImageStates, and PVCRefCounts maps nil.
func SnapshotInto(b *NodeInfoBundle, src *NodeInfo, slack int) *NodeInfo {
	if src == nil {
		return nil
	}
	orig := src.NodeInfo
	podsBuf := b.podsBuf
	b.sched = *orig
	cloneResourceInto(&b.req, orig.Requested)
	cloneResourceInto(&b.nonZeroReq, orig.NonZeroRequested)
	cloneResourceInto(&b.alloc, orig.Allocatable)
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.Allocatable = &b.alloc
	b.sched.DeclaredFeatures = orig.DeclaredFeatures

	if len(orig.Pods) > 0 {
		if slack < 0 {
			slack = 0
		}
		need := len(orig.Pods) + slack
		var pods []schedulerinterface.PodInfo
		if cap(podsBuf) >= need {
			pods = podsBuf[:len(orig.Pods)]
		} else {
			pods = make([]schedulerinterface.PodInfo, len(orig.Pods), roundedPodsBufCap(need))
		}
		copy(pods, orig.Pods)
		b.sched.Pods = pods
		b.podsBuf = pods
	} else {
		b.sched.Pods = nil
		b.podsBuf = podsBuf
	}

	if len(orig.UsedPorts) > 0 {
		usedPorts := make(schedulerinterface.HostPortInfo, len(orig.UsedPorts))
		for ip, portMap := range orig.UsedPorts {
			pm := make(map[schedulerinterface.ProtocolPort]struct{}, len(portMap))
			for protocolPort, v := range portMap {
				pm[protocolPort] = v
			}
			usedPorts[ip] = pm
		}
		b.sched.UsedPorts = usedPorts
	} else {
		b.sched.UsedPorts = nil
	}

	if len(orig.PodsWithAffinity) > 0 {
		b.sched.PodsWithAffinity = append([]schedulerinterface.PodInfo(nil), orig.PodsWithAffinity...)
	} else {
		b.sched.PodsWithAffinity = nil
	}
	if len(orig.PodsWithRequiredAntiAffinity) > 0 {
		b.sched.PodsWithRequiredAntiAffinity = append([]schedulerinterface.PodInfo(nil), orig.PodsWithRequiredAntiAffinity...)
	} else {
		b.sched.PodsWithRequiredAntiAffinity = nil
	}
	if len(orig.PodsWithRequiredNonHostScopedAntiAffinity) > 0 {
		b.sched.PodsWithRequiredNonHostScopedAntiAffinity = append([]schedulerinterface.PodInfo(nil), orig.PodsWithRequiredNonHostScopedAntiAffinity...)
	} else {
		b.sched.PodsWithRequiredNonHostScopedAntiAffinity = nil
	}

	if len(orig.ImageStates) > 0 {
		state := make(map[string]*schedulerinterface.ImageStateSummary, len(orig.ImageStates))
		for imageName, imageState := range orig.ImageStates {
			state[imageName] = imageState.Snapshot()
		}
		b.sched.ImageStates = state
	} else {
		b.sched.ImageStates = nil
	}

	if len(orig.PVCRefCounts) > 0 {
		pvc := make(map[string]int, len(orig.PVCRefCounts))
		for key, value := range orig.PVCRefCounts {
			pvc[key] = value
		}
		b.sched.PVCRefCounts = pvc
	} else {
		b.sched.PVCRefCounts = nil
	}

	b.ca.NodeInfo = &b.sched
	if len(src.LocalResourceSlices) > 0 {
		b.ca.LocalResourceSlices = append([]*resourceapi.ResourceSlice(nil), src.LocalResourceSlices...)
	} else {
		b.ca.LocalResourceSlices = nil
	}
	b.ca.CSINode = src.CSINode
	return &b.ca
}

// CompactNodeInfoBundle co-allocates a NodeInfo with its schedulerimpl.NodeInfo and
// Resource accumulators so callers can slab-allocate multiple NodeInfos in one slice.
type CompactNodeInfoBundle struct {
	ca         NodeInfo
	sched      schedulerimpl.NodeInfo
	req        schedulerimpl.Resource
	nonZeroReq schedulerimpl.Resource
}

// InitFromTemplate initializes b for a sanitized copy of template using node and pods,
// avoiding per-pod AddPodInfo recalculation when template has no host-port, PVC, or
// inter-pod affinity tracking state.
func (b *CompactNodeInfoBundle) InitFromTemplate(template *NodeInfo, node *apiv1.Node, slices []*resourceapi.ResourceSlice, pods []schedulerinterface.PodInfo) *NodeInfo {
	if node == nil {
		ni := NewNodeInfo(nil, slices)
		for _, p := range pods {
			ni.AddPodInfo(p)
		}
		return ni
	}
	if template != nil && template.NodeInfo != nil &&
		len(pods) == len(template.NodeInfo.Pods) &&
		template.Requested != nil &&
		template.NonZeroRequested != nil &&
		len(template.UsedPorts) == 0 &&
		len(template.PVCRefCounts) == 0 &&
		len(template.PodsWithAffinity) == 0 &&
		len(template.PodsWithRequiredAntiAffinity) == 0 &&
		len(template.PodsWithRequiredNonHostScopedAntiAffinity) == 0 {
		for _, p := range pods {
			if _, ok := p.(*PodInfo); !ok {
				panic(fmt.Errorf("unexpected type %T in internal NodeInfo - this must not happen", p))
			}
		}
		cloneResourceInto(&b.req, template.Requested)
		cloneResourceInto(&b.nonZeroReq, template.NonZeroRequested)
		b.sched.Requested = &b.req
		b.sched.NonZeroRequested = &b.nonZeroReq
		if len(pods) > 0 {
			b.sched.Pods = pods
		}
		b.sched.SetNode(node)
		b.ca = NodeInfo{
			NodeInfo:            &b.sched,
			LocalResourceSlices: slices,
		}
		return &b.ca
	}
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.SetNode(node)
	b.ca = NodeInfo{
		NodeInfo:            &b.sched,
		LocalResourceSlices: slices,
	}
	if len(pods) > 0 {
		b.sched.Pods = make([]schedulerinterface.PodInfo, 0, len(pods))
		for _, p := range pods {
			b.ca.AddPodInfo(p)
		}
	}
	return &b.ca
}

// NewNodeInfoBundled creates a NodeInfo co-allocated with its schedulerimpl.NodeInfo
// and Resource accumulators, leaving UsedPorts, ImageStates, and PVCRefCounts nil
// until lazily needed.
func NewNodeInfoBundled(node *apiv1.Node, slices []*resourceapi.ResourceSlice) *NodeInfo {
	if node == nil {
		return NewNodeInfo(nil, slices)
	}
	b := &CompactNodeInfoBundle{}
	b.sched.Requested = &b.req
	b.sched.NonZeroRequested = &b.nonZeroReq
	b.sched.SetNode(node)
	b.ca = NodeInfo{
		NodeInfo:            &b.sched,
		LocalResourceSlices: slices,
	}
	return &b.ca
}

// NewNodeInfoFromTemplate creates a bundled NodeInfo for a sanitized copy of template
// with the same pod resource footprint, avoiding per-pod AddPodInfo recalculation when
// template has no host-port, PVC, or inter-pod affinity tracking state.
func NewNodeInfoFromTemplate(template *NodeInfo, node *apiv1.Node, slices []*resourceapi.ResourceSlice, pods []schedulerinterface.PodInfo) *NodeInfo {
	return (&CompactNodeInfoBundle{}).InitFromTemplate(template, node, slices, pods)
}

// ResourceClaims returns all ResourceClaims contained in the PodInfos in this NodeInfo. Shared claims
// are taken into account, each claim should only be returned once.
//
// TODO(DRA): Beware that it may return stale ResourceClaim data.
// See PodInfo.NeededResourceClaims comment.
func (n *NodeInfo) ResourceClaims() []*resourceapi.ResourceClaim {
	var processedClaims map[types.UID]bool
	var result []*resourceapi.ResourceClaim
	for _, p := range n.GetPods() {
		pod := p.(*PodInfo)
		for _, claim := range pod.NeededResourceClaims {
			if processedClaims[claim.UID] {
				// Shared claim, already grouped.
				continue
			}
			if processedClaims == nil {
				processedClaims = make(map[types.UID]bool)
			}
			result = append(result, claim)
			processedClaims[claim.UID] = true
		}
	}
	return result
}

// SetCSINode adds a CSINode to the NodeInfo.
func (n *NodeInfo) SetCSINode(csiNode *storagev1.CSINode) *NodeInfo {
	n.CSINode = csiNode
	return n
}

// NewNodeInfo returns a new internal NodeInfo from the provided data.
func NewNodeInfo(node *apiv1.Node, slices []*resourceapi.ResourceSlice, pods ...*PodInfo) *NodeInfo {
	result := &NodeInfo{
		NodeInfo:            schedulerimpl.NewNodeInfo(),
		LocalResourceSlices: slices,
	}
	if node != nil {
		result.SetNode(node)
	}
	for _, pod := range pods {
		result.AddPod(pod)
	}
	return result
}
