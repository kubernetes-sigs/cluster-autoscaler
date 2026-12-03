/*
Copyright 2023 The Kubernetes Authors.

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

package pdb

import (
	"strings"

	apiv1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/drain"
)

type labelKV struct {
	key string
	val string
}

type pdbInfo struct {
	pdb         *policyv1.PodDisruptionBudget
	selector    labels.Selector
	matchLabels []labelKV
	idx         int
	matchAll    bool
	matchNone   bool
}

func (p *pdbInfo) matches(podLabels map[string]string) bool {
	if p.matchNone {
		return false
	}
	if p.matchAll {
		return true
	}
	if p.selector == nil {
		for i := range p.matchLabels {
			if v, ok := podLabels[p.matchLabels[i].key]; !ok || v != p.matchLabels[i].val {
				return false
			}
		}
		return true
	}
	return p.selector.Matches(labels.Set(podLabels))
}

// matchesRemaining checks matchLabels[1:] after matchLabels[0] has already been
// matched via the per-namespace label inverted index.
func (p *pdbInfo) matchesRemaining(podLabels map[string]string) bool {
	for i := 1; i < len(p.matchLabels); i++ {
		if v, ok := podLabels[p.matchLabels[i].key]; !ok || v != p.matchLabels[i].val {
			return false
		}
	}
	return true
}

type labelKeyBucket struct {
	key   string
	byVal map[string][]*pdbInfo
}

type nsPdbIndex struct {
	all      []*pdbInfo
	byLabel  map[string]map[string][]*pdbInfo
	buckets  []labelKeyBucket
	fallback []*pdbInfo
}

// basicRemainingPdbTracker is the basic implementation of RemainingPdbTracker
type basicRemainingPdbTracker struct {
	pdbInfos    []*pdbInfo
	byNamespace map[string]*nsPdbIndex
}

// NewBasicRemainingPdbTracker returns a new instance of basicRemainingPdbTracker
func NewBasicRemainingPdbTracker() *basicRemainingPdbTracker {
	return &basicRemainingPdbTracker{}
}

func isFastAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

func isFastLowerAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

func isFastLabelSegment(s string) bool {
	n := len(s)
	if n == 0 || n > 63 {
		return false
	}
	if !isFastAlnum(s[0]) || !isFastAlnum(s[n-1]) {
		return false
	}
	for i := 1; i < n-1; i++ {
		c := s[i]
		if !isFastAlnum(c) && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

func isFastValidLabelValue(v string) bool {
	return len(v) == 0 || isFastLabelSegment(v)
}

func isFastDNSSubdomain(s string) bool {
	n := len(s)
	if n == 0 || n > 253 {
		return false
	}
	start := 0
	for start <= n {
		end := start
		for end < n && s[end] != '.' {
			end++
		}
		segLen := end - start
		if segLen == 0 || segLen > 63 {
			return false
		}
		if !isFastLowerAlnum(s[start]) || !isFastLowerAlnum(s[end-1]) {
			return false
		}
		for i := start + 1; i < end-1; i++ {
			c := s[i]
			if !isFastLowerAlnum(c) && c != '-' {
				return false
			}
		}
		if end == n {
			return true
		}
		start = end + 1
	}
	return false
}

func isFastQualifiedName(k string) bool {
	if len(k) == 0 {
		return false
	}
	slash := strings.IndexByte(k, '/')
	if slash < 0 {
		return isFastLabelSegment(k)
	}
	if strings.IndexByte(k[slash+1:], '/') >= 0 {
		return false
	}
	return isFastDNSSubdomain(k[:slash]) && isFastLabelSegment(k[slash+1:])
}

func (t *basicRemainingPdbTracker) SetPdbs(pdbs []*policyv1.PodDisruptionBudget) error {
	t.Clear()
	if len(pdbs) == 0 {
		return nil
	}

	totalKVs := 0
	for _, pdb := range pdbs {
		if pdb.Spec.Selector != nil && len(pdb.Spec.Selector.MatchExpressions) == 0 {
			totalKVs += len(pdb.Spec.Selector.MatchLabels)
		}
	}

	pdbCopies := make([]policyv1.PodDisruptionBudget, len(pdbs))
	infoSlab := make([]pdbInfo, len(pdbs))
	var kvSlab []labelKV
	if totalKVs > 0 {
		kvSlab = make([]labelKV, 0, totalKVs)
	}
	t.pdbInfos = make([]*pdbInfo, 0, len(pdbs))
	t.byNamespace = make(map[string]*nsPdbIndex)

	for i, pdb := range pdbs {
		pdbCopies[i] = *pdb
		pdbCopy := &pdbCopies[i]
		info := &infoSlab[i]
		info.pdb = pdbCopy
		info.idx = i

		sel := pdbCopy.Spec.Selector
		if sel == nil {
			info.matchNone = true
		} else if len(sel.MatchLabels) == 0 && len(sel.MatchExpressions) == 0 {
			info.matchAll = true
		} else if len(sel.MatchExpressions) == 0 {
			validFast := true
			start := len(kvSlab)
			for k, v := range sel.MatchLabels {
				if !isFastQualifiedName(k) || !isFastValidLabelValue(v) {
					validFast = false
					break
				}
				kvSlab = append(kvSlab, labelKV{key: k, val: v})
			}
			if validFast {
				info.matchLabels = kvSlab[start:]
			} else {
				kvSlab = kvSlab[:start]
				selector, err := metav1.LabelSelectorAsSelector(sel)
				if err != nil {
					t.Clear()
					return err
				}
				info.selector = selector
			}
		} else {
			selector, err := metav1.LabelSelectorAsSelector(sel)
			if err != nil {
				t.Clear()
				return err
			}
			info.selector = selector
		}

		t.pdbInfos = append(t.pdbInfos, info)
		ns := pdbCopy.Namespace
		nsIdx := t.byNamespace[ns]
		if nsIdx == nil {
			nsIdx = &nsPdbIndex{}
			t.byNamespace[ns] = nsIdx
		}
		nsIdx.all = append(nsIdx.all, info)

		if info.matchNone {
			continue
		}
		if info.selector == nil && !info.matchAll && len(info.matchLabels) > 0 {
			if nsIdx.byLabel == nil {
				nsIdx.byLabel = make(map[string]map[string][]*pdbInfo)
			}
			// Pick the primary index key deterministically with smallest existing bucket size
			// so multi-label PDBs avoid clustering on a shared low-cardinality key.
			bestIdx := 0
			if len(info.matchLabels) > 1 {
				bestCount := -1
				for j := range info.matchLabels {
					kv := info.matchLabels[j]
					cnt := 0
					if byVal := nsIdx.byLabel[kv.key]; byVal != nil {
						cnt = len(byVal[kv.val])
					}
					if bestCount < 0 || cnt < bestCount || (cnt == bestCount && kv.key < info.matchLabels[bestIdx].key) {
						bestCount = cnt
						bestIdx = j
					}
				}
				if bestIdx != 0 {
					info.matchLabels[0], info.matchLabels[bestIdx] = info.matchLabels[bestIdx], info.matchLabels[0]
				}
			}
			primary := info.matchLabels[0]
			byVal := nsIdx.byLabel[primary.key]
			if byVal == nil {
				byVal = make(map[string][]*pdbInfo)
				nsIdx.byLabel[primary.key] = byVal
			}
			byVal[primary.val] = append(byVal[primary.val], info)
		} else {
			nsIdx.fallback = append(nsIdx.fallback, info)
		}
	}

	for _, nsIdx := range t.byNamespace {
		if len(nsIdx.byLabel) > 0 {
			nsIdx.buckets = make([]labelKeyBucket, 0, len(nsIdx.byLabel))
			for k, byVal := range nsIdx.byLabel {
				nsIdx.buckets = append(nsIdx.buckets, labelKeyBucket{key: k, byVal: byVal})
			}
		}
	}
	return nil
}

func (t *basicRemainingPdbTracker) GetPdbs() []*policyv1.PodDisruptionBudget {
	if len(t.pdbInfos) == 0 {
		return nil
	}
	pdbs := make([]*policyv1.PodDisruptionBudget, len(t.pdbInfos))
	for i, info := range t.pdbInfos {
		pdbs[i] = info.pdb
	}
	return pdbs
}

// HasBlockingPdb reports whether any PDB matching pod has DisruptionsAllowed < 1.
func (t *basicRemainingPdbTracker) HasBlockingPdb(pod *apiv1.Pod) bool {
	nsIdx := t.byNamespace[pod.Namespace]
	if nsIdx == nil {
		return false
	}
	podLabels := pod.Labels
	if len(nsIdx.all) <= 4 {
		for _, info := range nsIdx.all {
			if info.pdb.Status.DisruptionsAllowed < 1 && info.matches(podLabels) {
				return true
			}
		}
		return false
	}
	for _, info := range nsIdx.fallback {
		if info.pdb.Status.DisruptionsAllowed < 1 && info.matches(podLabels) {
			return true
		}
	}
	if len(podLabels) == 0 || len(nsIdx.buckets) == 0 {
		return false
	}
	if len(nsIdx.buckets) <= len(podLabels) {
		for i := range nsIdx.buckets {
			b := &nsIdx.buckets[i]
			if val, ok := podLabels[b.key]; ok {
				for _, info := range b.byVal[val] {
					if info.pdb.Status.DisruptionsAllowed < 1 && info.matchesRemaining(podLabels) {
						return true
					}
				}
			}
		}
	} else {
		for k, v := range podLabels {
			if byVal := nsIdx.byLabel[k]; byVal != nil {
				for _, info := range byVal[v] {
					if info.pdb.Status.DisruptionsAllowed < 1 && info.matchesRemaining(podLabels) {
						return true
					}
				}
			}
		}
	}
	return false
}

// HasMatchingPdb reports whether at least one PDB matches pod.
func (t *basicRemainingPdbTracker) HasMatchingPdb(pod *apiv1.Pod) bool {
	nsIdx := t.byNamespace[pod.Namespace]
	if nsIdx == nil {
		return false
	}
	podLabels := pod.Labels
	if len(nsIdx.all) <= 4 {
		for _, info := range nsIdx.all {
			if info.matches(podLabels) {
				return true
			}
		}
		return false
	}
	for _, info := range nsIdx.fallback {
		if info.matches(podLabels) {
			return true
		}
	}
	if len(podLabels) == 0 || len(nsIdx.buckets) == 0 {
		return false
	}
	if len(nsIdx.buckets) <= len(podLabels) {
		for i := range nsIdx.buckets {
			b := &nsIdx.buckets[i]
			if val, ok := podLabels[b.key]; ok {
				for _, info := range b.byVal[val] {
					if info.matchesRemaining(podLabels) {
						return true
					}
				}
			}
		}
	} else {
		for k, v := range podLabels {
			if byVal := nsIdx.byLabel[k]; byVal != nil {
				for _, info := range byVal[v] {
					if info.matchesRemaining(podLabels) {
						return true
					}
				}
			}
		}
	}
	return false
}

func (t *basicRemainingPdbTracker) MatchingPdbs(pod *apiv1.Pod) []*policyv1.PodDisruptionBudget {
	nsIdx := t.byNamespace[pod.Namespace]
	if nsIdx == nil {
		return nil
	}
	podLabels := pod.Labels
	var pdbs []*policyv1.PodDisruptionBudget
	if len(nsIdx.all) <= 4 {
		for _, info := range nsIdx.all {
			if info.matches(podLabels) {
				pdbs = append(pdbs, info.pdb)
			}
		}
		return pdbs
	}
	for _, info := range nsIdx.fallback {
		if info.matches(podLabels) {
			pdbs = append(pdbs, info.pdb)
		}
	}
	if len(podLabels) == 0 || len(nsIdx.buckets) == 0 {
		return pdbs
	}
	if len(nsIdx.buckets) <= len(podLabels) {
		for i := range nsIdx.buckets {
			b := &nsIdx.buckets[i]
			if val, ok := podLabels[b.key]; ok {
				for _, info := range b.byVal[val] {
					if info.matchesRemaining(podLabels) {
						pdbs = append(pdbs, info.pdb)
					}
				}
			}
		}
	} else {
		for k, v := range podLabels {
			if byVal := nsIdx.byLabel[k]; byVal != nil {
				for _, info := range byVal[v] {
					if info.matchesRemaining(podLabels) {
						pdbs = append(pdbs, info.pdb)
					}
				}
			}
		}
	}
	return pdbs
}

func (t *basicRemainingPdbTracker) CanRemovePods(pods []*apiv1.Pod) (canRemove, inParallel bool, blockingPod *drain.BlockingPod) {
	inParallel = true
	if len(t.pdbInfos) == 0 || len(pods) == 0 {
		return true, true, nil
	}
	if len(pods) == 1 {
		if t.HasBlockingPdb(pods[0]) {
			return false, false, &drain.BlockingPod{Pod: pods[0], Reason: drain.NotEnoughPdb}
		}
		return true, true, nil
	}

	var stackCounts [64]int32
	var counts []int32
	if len(t.pdbInfos) <= len(stackCounts) {
		counts = stackCounts[:len(t.pdbInfos)]
	} else {
		counts = make([]int32, len(t.pdbInfos))
	}

	checkInfo := func(info *pdbInfo, pod *apiv1.Pod) bool {
		if info.pdb.Status.DisruptionsAllowed < 1 {
			return false
		}
		c := counts[info.idx] + 1
		counts[info.idx] = c
		if info.pdb.Status.DisruptionsAllowed < c {
			inParallel = false
			blockingPod = &drain.BlockingPod{Pod: pod, Reason: drain.NotEnoughPdb}
		}
		return true
	}

	for _, pod := range pods {
		nsIdx := t.byNamespace[pod.Namespace]
		if nsIdx == nil {
			continue
		}
		podLabels := pod.Labels
		if len(nsIdx.all) <= 4 {
			for _, info := range nsIdx.all {
				if info.matches(podLabels) {
					if !checkInfo(info, pod) {
						return false, false, &drain.BlockingPod{Pod: pod, Reason: drain.NotEnoughPdb}
					}
				}
			}
			continue
		}
		for _, info := range nsIdx.fallback {
			if info.matches(podLabels) {
				if !checkInfo(info, pod) {
					return false, false, &drain.BlockingPod{Pod: pod, Reason: drain.NotEnoughPdb}
				}
			}
		}
		if len(podLabels) == 0 || len(nsIdx.buckets) == 0 {
			continue
		}
		if len(nsIdx.buckets) <= len(podLabels) {
			for i := range nsIdx.buckets {
				b := &nsIdx.buckets[i]
				if val, ok := podLabels[b.key]; ok {
					for _, info := range b.byVal[val] {
						if info.matchesRemaining(podLabels) {
							if !checkInfo(info, pod) {
								return false, false, &drain.BlockingPod{Pod: pod, Reason: drain.NotEnoughPdb}
							}
						}
					}
				}
			}
		} else {
			for k, v := range podLabels {
				if byVal := nsIdx.byLabel[k]; byVal != nil {
					for _, info := range byVal[v] {
						if info.matchesRemaining(podLabels) {
							if !checkInfo(info, pod) {
								return false, false, &drain.BlockingPod{Pod: pod, Reason: drain.NotEnoughPdb}
							}
						}
					}
				}
			}
		}
	}
	return true, inParallel, blockingPod
}

func (t *basicRemainingPdbTracker) RemovePods(pods []*apiv1.Pod) {
	if len(t.pdbInfos) == 0 || len(pods) == 0 {
		return
	}
	for _, pod := range pods {
		nsIdx := t.byNamespace[pod.Namespace]
		if nsIdx == nil {
			continue
		}
		podLabels := pod.Labels
		if len(nsIdx.all) <= 4 {
			for _, info := range nsIdx.all {
				if info.matches(podLabels) {
					info.pdb.Status.DisruptionsAllowed--
				}
			}
			continue
		}
		for _, info := range nsIdx.fallback {
			if info.matches(podLabels) {
				info.pdb.Status.DisruptionsAllowed--
			}
		}
		if len(podLabels) == 0 || len(nsIdx.buckets) == 0 {
			continue
		}
		if len(nsIdx.buckets) <= len(podLabels) {
			for i := range nsIdx.buckets {
				b := &nsIdx.buckets[i]
				if val, ok := podLabels[b.key]; ok {
					for _, info := range b.byVal[val] {
						if info.matchesRemaining(podLabels) {
							info.pdb.Status.DisruptionsAllowed--
						}
					}
				}
			}
		} else {
			for k, v := range podLabels {
				if byVal := nsIdx.byLabel[k]; byVal != nil {
					for _, info := range byVal[v] {
						if info.matchesRemaining(podLabels) {
							info.pdb.Status.DisruptionsAllowed--
						}
					}
				}
			}
		}
	}
}

func (t *basicRemainingPdbTracker) Clear() {
	t.pdbInfos = nil
	t.byNamespace = nil
}
