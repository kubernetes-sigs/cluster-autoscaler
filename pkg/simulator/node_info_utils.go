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

package simulator

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"unsafe"

	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	"k8s.io/utils/set"
	drautils "sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources/utils"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/daemonset"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/labels"
	podutils "sigs.k8s.io/cluster-autoscaler/pkg/utils/pod"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/taints"
)

var (
	sanitizedUIDPrefix  = string(uuid.NewUUID())[:24]
	sanitizedUIDCounter atomic.Uint64
)

func newSanitizedUID() types.UID {
	n := sanitizedUIDCounter.Add(1)
	var buf [36]byte
	copy(buf[:24], sanitizedUIDPrefix)
	const hexDigits = "0123456789abcdef"
	for i := 35; i >= 24; i-- {
		buf[i] = hexDigits[n&0xf]
		n >>= 4
	}
	return types.UID(buf[:])
}

const (
	sanitizeArenaNodeSlotChunkSize   = 16
	sanitizeArenaMaxRetainChunks     = 2
	sanitizeArenaWaveMaxRetainChunks = 16
	sanitizeArenaMaxRetainPodsCap    = 128
	sanitizeArenaMaxRetainLabels     = 128
	sanitizeArenaMaxRetainTaints     = 32
	sanitizeArenaPodChunkSize        = 64
	sanitizeArenaPodInfoChunkSize    = 64

	sanitizedBatchMaxSlabBytes  = 32 * 1024
	sanitizedBatchMaxChunkNodes = 16
)

type sanitizeNodeSlot struct {
	node   apiv1.Node
	bundle framework.NodeInfoBundle
	labels map[string]string
	taints []apiv1.Taint
	pods   []schedulerinterface.PodInfo
}

// SanitizeArena is a caller-owned chunked arena for temporary sanitized Node, NodeInfo,
// Pod, and PodInfo bundles created during reverted scheduling simulations. Chunked
// allocation guarantees handed-out pointers stay valid across growth. Callers must
// bracket usage with TryAcquire/Release and invoke Release strictly after
// ClusterSnapshot.Revert(). Callers may bracket a multi-estimation wave (such as ScaleUp)
// with BeginWave/EndWave to retain chunks across estimates and trim to zero on wave end.
type SanitizeArena struct {
	inUse         atomic.Bool
	waveDepth     atomic.Int32
	slotChunks    [][]sanitizeNodeSlot
	slotChunk     int
	slotOff       int
	podChunks     [][]apiv1.Pod
	podChunk      int
	podOff        int
	podInfoChunks [][]framework.SanitizedPodInfoBundle
	podInfoChunk  int
	podInfoOff    int
}

// BeginWave raises temporary chunk retention for an active ScaleUp wave.
func (a *SanitizeArena) BeginWave() {
	if a == nil {
		return
	}
	a.waveDepth.Add(1)
}

// EndWave ends an active ScaleUp wave and trims all retained chunks to zero when
// no nested wave remains active.
func (a *SanitizeArena) EndWave() {
	if a == nil {
		return
	}
	if a.waveDepth.Add(-1) <= 0 {
		a.waveDepth.Store(0)
		a.Trim()
	}
}

// Trim drops all retained arena chunks so idle arenas retain zero heap memory.
func (a *SanitizeArena) Trim() {
	if a == nil || !a.TryAcquire() {
		return
	}
	if len(a.slotChunks) > 0 {
		clear(a.slotChunks)
		a.slotChunks = nil
	}
	a.slotChunk = 0
	a.slotOff = 0
	if len(a.podChunks) > 0 {
		clear(a.podChunks)
		a.podChunks = nil
	}
	a.podChunk = 0
	a.podOff = 0
	if len(a.podInfoChunks) > 0 {
		clear(a.podInfoChunks)
		a.podInfoChunks = nil
	}
	a.podInfoChunk = 0
	a.podInfoOff = 0
	a.inUse.Store(false)
}

// TryAcquire attempts to acquire exclusive use of the arena.
func (a *SanitizeArena) TryAcquire() bool {
	return a.inUse.CompareAndSwap(false, true)
}

func resetSanitizeNodeSlot(slot *sanitizeNodeSlot) {
	slot.node = apiv1.Node{}
	oldPods := slot.pods
	kept := slot.bundle.ResetPreservingNode(sanitizeArenaMaxRetainPodsCap)
	if len(oldPods) > 0 && (cap(kept) == 0 || &oldPods[:1][0] != &kept[:1][0]) {
		clear(oldPods)
	}
	slot.pods = kept
	if slot.labels != nil {
		dropLabels := len(slot.labels) > sanitizeArenaMaxRetainLabels
		clear(slot.labels)
		if dropLabels {
			slot.labels = nil
		}
	}
	if len(slot.taints) > 0 {
		clear(slot.taints)
	}
	if cap(slot.taints) <= sanitizeArenaMaxRetainTaints {
		slot.taints = slot.taints[:0]
	} else {
		slot.taints = nil
	}
}

// Release clears all allocated slots, trims excess chunks, and releases exclusive use.
// Must only be called after any snapshot referencing arena objects has been reverted.
func (a *SanitizeArena) Release() {
	if len(a.slotChunks) > 0 {
		for i := 0; i < a.slotChunk; i++ {
			chunk := a.slotChunks[i]
			for j := range chunk {
				resetSanitizeNodeSlot(&chunk[j])
			}
		}
		if a.slotChunk < len(a.slotChunks) && a.slotOff > 0 {
			chunk := a.slotChunks[a.slotChunk][:a.slotOff]
			for j := range chunk {
				resetSanitizeNodeSlot(&chunk[j])
			}
		}
		maxRetain := sanitizeArenaMaxRetainChunks
		if a.waveDepth.Load() > 0 {
			maxRetain = sanitizeArenaWaveMaxRetainChunks
		}
		if len(a.slotChunks) > maxRetain {
			clear(a.slotChunks[maxRetain:])
			a.slotChunks = a.slotChunks[:maxRetain]
		}
		a.slotChunk = 0
		a.slotOff = 0
	}
	if len(a.podChunks) > 0 {
		for i := 0; i < a.podChunk; i++ {
			clear(a.podChunks[i])
		}
		if a.podChunk < len(a.podChunks) && a.podOff > 0 {
			clear(a.podChunks[a.podChunk][:a.podOff])
		}
		a.podChunks = nil
		a.podChunk = 0
		a.podOff = 0
	}
	if len(a.podInfoChunks) > 0 {
		for i := 0; i < a.podInfoChunk; i++ {
			clear(a.podInfoChunks[i])
		}
		if a.podInfoChunk < len(a.podInfoChunks) && a.podInfoOff > 0 {
			clear(a.podInfoChunks[a.podInfoChunk][:a.podInfoOff])
		}
		a.podInfoChunks = nil
		a.podInfoChunk = 0
		a.podInfoOff = 0
	}
	a.inUse.Store(false)
}

func (a *SanitizeArena) allocNodeSlot() *sanitizeNodeSlot {
	if len(a.slotChunks) == 0 {
		a.slotChunks = append(a.slotChunks, make([]sanitizeNodeSlot, sanitizeArenaNodeSlotChunkSize))
	} else if a.slotOff >= len(a.slotChunks[a.slotChunk]) {
		a.slotChunk++
		a.slotOff = 0
		if a.slotChunk == len(a.slotChunks) {
			a.slotChunks = append(a.slotChunks, make([]sanitizeNodeSlot, sanitizeArenaNodeSlotChunkSize))
		}
	}
	slot := &a.slotChunks[a.slotChunk][a.slotOff]
	a.slotOff++
	return slot
}

func (a *SanitizeArena) allocPods(n int) []apiv1.Pod {
	if n <= 0 {
		return nil
	}
	if n > sanitizeArenaPodChunkSize {
		return make([]apiv1.Pod, n)
	}
	if len(a.podChunks) == 0 {
		a.podChunks = append(a.podChunks, make([]apiv1.Pod, sanitizeArenaPodChunkSize))
	} else if a.podOff+n > len(a.podChunks[a.podChunk]) {
		a.podChunk++
		a.podOff = 0
		if a.podChunk == len(a.podChunks) {
			a.podChunks = append(a.podChunks, make([]apiv1.Pod, sanitizeArenaPodChunkSize))
		}
	}
	off := a.podOff
	a.podOff = off + n
	return a.podChunks[a.podChunk][off : off+n : off+n]
}

func (a *SanitizeArena) allocPodInfoBundles(n int) []framework.SanitizedPodInfoBundle {
	if n <= 0 {
		return nil
	}
	if n > sanitizeArenaPodInfoChunkSize {
		return make([]framework.SanitizedPodInfoBundle, n)
	}
	if len(a.podInfoChunks) == 0 {
		a.podInfoChunks = append(a.podInfoChunks, make([]framework.SanitizedPodInfoBundle, sanitizeArenaPodInfoChunkSize))
	} else if a.podInfoOff+n > len(a.podInfoChunks[a.podInfoChunk]) {
		a.podInfoChunk++
		a.podInfoOff = 0
		if a.podInfoChunk == len(a.podInfoChunks) {
			a.podInfoChunks = append(a.podInfoChunks, make([]framework.SanitizedPodInfoBundle, sanitizeArenaPodInfoChunkSize))
		}
	}
	off := a.podInfoOff
	a.podInfoOff = off + n
	return a.podInfoChunks[a.podInfoChunk][off : off+n : off+n]
}

type nodeGroupTemplateNodeInfoGetter interface {
	Id() string
	TemplateNodeInfo(context.Context) (*framework.NodeInfo, error)
}

// SanitizedTemplateNodeInfoFromNodeGroup returns a template NodeInfo object based on NodeGroup.TemplateNodeInfo(). The template is sanitized, and only
// contains the pods that should appear on a new Node from the same node group (e.g. DaemonSet pods).
func SanitizedTemplateNodeInfoFromNodeGroup(ctx context.Context, nodeGroup nodeGroupTemplateNodeInfoGetter, daemonsets []*appsv1.DaemonSet, taintConfig taints.TaintConfig) (*framework.NodeInfo, errors.AutoscalerError) {
	// TODO(DRA): Figure out how to handle TemplateNodeInfo() returning DaemonSet Pods using DRA. Currently, things only work correctly if such pods are
	// already allocated by TemplateNodeInfo(). It might be better for TemplateNodeInfo() to return unallocated claims, and to run scheduler predicates and
	// compute the allocations here.
	baseNodeInfo, err := nodeGroup.TemplateNodeInfo(ctx)
	if err != nil {
		return nil, errors.ToAutoscalerError(errors.CloudProviderError, err).AddPrefix("failed to obtain template NodeInfo from node group %q: ", nodeGroup.Id())
	}
	sanitizedNodeInfo, aErr := SanitizedTemplateNodeInfoFromNodeInfo(ctx, baseNodeInfo, nodeGroup.Id(), daemonsets, true, taintConfig)
	if aErr != nil {
		return nil, aErr
	}
	labels.UpdateDeprecatedLabels(sanitizedNodeInfo.Node().Labels)
	return sanitizedNodeInfo, nil
}

// SanitizedTemplateNodeInfoFromNodeInfo returns a template NodeInfo object based on a real example NodeInfo from the cluster. The template is sanitized, and only
// contains the pods that should appear on a new Node from the same node group (e.g. DaemonSet pods).
func SanitizedTemplateNodeInfoFromNodeInfo(ctx context.Context, example *framework.NodeInfo, nodeGroupId string, daemonsets []*appsv1.DaemonSet, forceDaemonSets bool, taintConfig taints.TaintConfig) (*framework.NodeInfo, errors.AutoscalerError) {
	randSuffix := fmt.Sprintf("%d", rand.Int63())
	newNodeNameBase := fmt.Sprintf("template-node-for-%s", nodeGroupId)

	// We need to sanitize the example before determining the DS pods, since taints are checked there, and
	// we might need to filter some out during sanitization. Only mirror and DaemonSet pods survive on a
	// template node, so filter out non-eligible pods before sanitizing them.
	templateNodeInfo, err := createSanitizedNodeInfoWithPodFilter(ctx, example, newNodeNameBase, randSuffix, &taintConfig, isTemplateEligiblePod)
	if err != nil {
		return nil, errors.ToAutoscalerError(errors.InternalError, err)
	}
	pendingDaemonPods, err := pendingDaemonSetPodsForFreshNode(templateNodeInfo, daemonsets, forceDaemonSets, randSuffix)
	if err != nil {
		return nil, errors.ToAutoscalerError(errors.InternalError, err)
	}
	for _, pod := range pendingDaemonPods {
		templateNodeInfo.AddPod(pod)
	}

	// Allow this node to be recognized as a template node, so scale up issues like https://github.com/kubernetes/autoscaler/issues/9700 can be mitigated.
	templateNodeInfo.Node().Labels["cluster-autoscaler.kubernetes.io/template-node"] = "true"

	// No need to sanitize the expected pods again - they either come from sanitizedExample and were sanitized above,
	// or were added by pendingDaemonSetPodsForFreshNode and sanitized there.
	return templateNodeInfo, nil
}

func isTemplateEligiblePod(pod *apiv1.Pod) bool {
	return pod.DeletionTimestamp == nil && (podutils.IsMirrorPod(pod) || podutils.IsDaemonSetPod(pod))
}

// SanitizedNodeInfo duplicates the provided template NodeInfo, returning a fresh NodeInfo that can be injected into the cluster snapshot.
// The NodeInfo is sanitized (names, UIDs are changed, etc.), so that it can be injected along other copies created from the same template.
func SanitizedNodeInfo(ctx context.Context, template *framework.NodeInfo, suffix string) (*framework.NodeInfo, error) {
	// Template node infos should already have taints and pods filtered, so not setting these parameters.
	return createSanitizedNodeInfoWithPodFilter(ctx, template, template.Node().Name, suffix, nil, nil)
}

func parseBatchSuffixFmt(suffixFmt string) (prefix, postfix string, ok bool) {
	idx := strings.Index(suffixFmt, "%d")
	if idx < 0 {
		return "", "", false
	}
	prefix = suffixFmt[:idx]
	postfix = suffixFmt[idx+2:]
	if strings.IndexByte(prefix, '%') >= 0 || strings.IndexByte(postfix, '%') >= 0 {
		return "", "", false
	}
	return prefix, postfix, true
}

// SanitizedNodeInfosBatch creates count sanitized copies of template using contiguous
// slab allocations for Node, NodeInfo, taint, pod, and PodInfo storage. Each copy gets
// a suffix formatted from suffixFmt with index i in [0, count), and when annotations is
// non-nil, its Node.Annotations is set to annotations.
func SanitizedNodeInfosBatch(
	ctx context.Context,
	template *framework.NodeInfo,
	count int,
	suffixFmt string,
	annotations map[string]string,
) ([]*framework.NodeInfo, error) {
	if count <= 0 {
		return []*framework.NodeInfo{}, nil
	}
	prefix, postfix, simpleFmt := parseBatchSuffixFmt(suffixFmt)
	formatSuffix := func(i int) string {
		if simpleFmt {
			if postfix == "" {
				return prefix + strconv.Itoa(i)
			}
			return prefix + strconv.Itoa(i) + postfix
		}
		return fmt.Sprintf(suffixFmt, i)
	}
	if count == 1 || template == nil || template.Node() == nil {
		result := make([]*framework.NodeInfo, 0, count)
		for i := 0; i < count; i++ {
			freshNodeInfo, err := SanitizedNodeInfo(ctx, template, formatSuffix(i))
			if err != nil {
				return nil, err
			}
			if annotations != nil {
				freshNodeInfo.Node().Annotations = annotations
			}
			result = append(result, freshNodeInfo)
		}
		return result, nil
	}

	origNode := template.Node()
	baseNamePrefix := origNode.Name + "-"
	labelCapHint := len(origNode.Labels)
	if _, ok := origNode.Labels[apiv1.LabelHostname]; !ok {
		labelCapHint++
	}

	result := make([]*framework.NodeInfo, count)
	nTaints := len(origNode.Spec.Taints)

	srcPods := template.GetPods()
	nPods := len(srcPods)
	noClaimStatusCount := 0
	for _, p := range srcPods {
		podInfo := p.(*framework.PodInfo)
		if len(podInfo.Status.ResourceClaimStatuses) == 0 {
			noClaimStatusCount++
		}
	}

	podSliceStride := nPods + 4
	perNodeMaxSlab := max(
		unsafe.Sizeof(apiv1.Node{}),
		unsafe.Sizeof(framework.CompactNodeInfoBundle{}),
		uintptr(nTaints)*unsafe.Sizeof(apiv1.Taint{}),
		uintptr(noClaimStatusCount)*unsafe.Sizeof(apiv1.Pod{}),
		uintptr(nPods)*unsafe.Sizeof(framework.SanitizedPodInfoBundle{}),
		uintptr(podSliceStride)*unsafe.Sizeof(schedulerinterface.PodInfo(nil)),
	)
	chunkSize := min(max(int(sanitizedBatchMaxSlabBytes/perNodeMaxSlab), 1), sanitizedBatchMaxChunkNodes)

	for chunkStart := 0; chunkStart < count; chunkStart += chunkSize {
		cLen := min(chunkSize, count-chunkStart)
		nodesSlab := make([]apiv1.Node, cLen)
		bundlesSlab := make([]framework.CompactNodeInfoBundle, cLen)

		var taintsSlab []apiv1.Taint
		if nTaints > 0 {
			taintsSlab = make([]apiv1.Taint, cLen*nTaints)
		}

		var podBufSlab []apiv1.Pod
		var podInfoBundlesSlab []framework.SanitizedPodInfoBundle
		var podSliceSlab []schedulerinterface.PodInfo
		if nPods > 0 {
			if noClaimStatusCount > 0 {
				podBufSlab = make([]apiv1.Pod, cLen*noClaimStatusCount)
			}
			podInfoBundlesSlab = make([]framework.SanitizedPodInfoBundle, cLen*nPods)
			podSliceSlab = make([]schedulerinterface.PodInfo, cLen*podSliceStride)
		}

		for cIdx := 0; cIdx < cLen; cIdx++ {
			globalIdx := chunkStart + cIdx
			suffix := formatSuffix(globalIdx)
			freshNodeName := baseNamePrefix + suffix
			freshNode := &nodesSlab[cIdx]
			*freshNode = *origNode
			freshNode.UID = newSanitizedUID()
			freshNode.Name = freshNodeName

			newLabels := make(map[string]string, labelCapHint)
			for k, v := range origNode.Labels {
				newLabels[k] = v
			}
			newLabels[apiv1.LabelHostname] = freshNodeName
			freshNode.Labels = newLabels
			if annotations != nil {
				freshNode.Annotations = annotations
			}

			if nTaints > 0 {
				tOff := cIdx * nTaints
				tSlice := taintsSlab[tOff : tOff+nTaints : tOff+nTaints]
				copy(tSlice, origNode.Spec.Taints)
				freshNode.Spec.Taints = tSlice
			}

			var freshResourceSlices []*resourceapi.ResourceSlice
			var oldPoolNames set.Set[string]
			if len(template.LocalResourceSlices) > 0 {
				var err error
				freshResourceSlices, oldPoolNames, err = drautils.SanitizedNodeResourceSlices(template.LocalResourceSlices, freshNodeName, suffix)
				if err != nil {
					return nil, err
				}
			}

			var freshPods []schedulerinterface.PodInfo
			if nPods > 0 {
				pOff := cIdx * podSliceStride
				freshPods = podSliceSlab[pOff : pOff+nPods : pOff+podSliceStride]
				podBufBase := cIdx * noClaimStatusCount
				podBundleBase := cIdx * nPods
				bufIdx := 0
				for j, p := range srcPods {
					podInfo := p.(*framework.PodInfo)
					var freshPod *apiv1.Pod
					if len(podInfo.Status.ResourceClaimStatuses) > 0 {
						freshPod = createSanitizedPod(podInfo.Pod, freshNodeName, suffix)
					} else {
						freshPod = &podBufSlab[podBufBase+bufIdx]
						bufIdx++
						*freshPod = *podInfo.Pod
						freshPod.Status.ResourceClaimStatuses = nil
						freshPod.UID = newSanitizedUID()
						freshPod.Name = podInfo.Name + "-" + suffix
						freshPod.Spec.NodeName = freshNodeName
					}
					var freshResourceClaims []*resourceapi.ResourceClaim
					if len(podInfo.NeededResourceClaims) > 0 {
						var err error
						freshResourceClaims, err = drautils.SanitizedPodResourceClaims(freshPod, podInfo.Pod, podInfo.NeededResourceClaims, suffix, freshNodeName, origNode.Name, oldPoolNames)
						if err != nil {
							return nil, err
						}
					}
					freshPods[j] = framework.InitSanitizedPodInfoBundle(&podInfoBundlesSlab[podBundleBase+j], podInfo, freshPod, freshResourceClaims)
				}
			}

			ni := bundlesSlab[cIdx].InitFromTemplate(template, freshNode, freshResourceSlices, freshPods)
			if template.CSINode != nil {
				ni.SetCSINode(CreateSanitizedCSINode(template.CSINode, ni))
			}
			result[globalIdx] = ni
		}
	}
	return result, nil
}

// SanitizedNodeInfoWithArena duplicates the provided template NodeInfo using arena for
// co-located temporary Node and NodeInfo storage when arena is non-nil. Callers must
// only pass a non-nil arena when the returned NodeInfo lives strictly inside a reverted
// snapshot fork (with no external pod-inspection callback) and arena.Release() runs
// strictly after ClusterSnapshot.Revert().
func SanitizedNodeInfoWithArena(ctx context.Context, template *framework.NodeInfo, suffix string, arena *SanitizeArena) (*framework.NodeInfo, error) {
	if arena == nil {
		return createSanitizedNodeInfoWithPodFilter(ctx, template, template.Node().Name, suffix, nil, nil)
	}
	return createSanitizedNodeInfoWithArena(ctx, template, template.Node().Name, suffix, arena)
}

func createSanitizedNodeInfoWithArena(ctx context.Context, template *framework.NodeInfo, newNodeNameBase string, namesSuffix string, arena *SanitizeArena) (*framework.NodeInfo, error) {
	freshNodeName := newNodeNameBase + "-" + namesSuffix
	origNode := template.Node()
	slot := arena.allocNodeSlot()
	slot.node = *origNode
	slot.node.UID = newSanitizedUID()
	slot.node.Name = freshNodeName

	capHint := len(origNode.Labels)
	if _, ok := origNode.Labels[apiv1.LabelHostname]; !ok {
		capHint++
	}
	if slot.labels == nil {
		slot.labels = make(map[string]string, capHint)
	}
	for k, v := range origNode.Labels {
		slot.labels[k] = v
	}
	slot.labels[apiv1.LabelHostname] = freshNodeName
	slot.node.Labels = slot.labels

	if len(origNode.Spec.Taints) > 0 {
		if cap(slot.taints) < len(origNode.Spec.Taints) {
			slot.taints = make([]apiv1.Taint, len(origNode.Spec.Taints))
		} else {
			slot.taints = slot.taints[:len(origNode.Spec.Taints)]
		}
		copy(slot.taints, origNode.Spec.Taints)
		slot.node.Spec.Taints = slot.taints
	} else {
		slot.node.Spec.Taints = nil
	}

	var freshResourceSlices []*resourceapi.ResourceSlice
	var oldPoolNames set.Set[string]
	if len(template.LocalResourceSlices) > 0 {
		var err error
		freshResourceSlices, oldPoolNames, err = drautils.SanitizedNodeResourceSlices(template.LocalResourceSlices, slot.node.Name, namesSuffix)
		if err != nil {
			return nil, err
		}
	}

	srcPods := template.GetPods()
	if len(srcPods) == 0 {
		result := slot.bundle.InitFromTemplate(template, &slot.node, freshResourceSlices, nil)
		if template.CSINode != nil {
			result.SetCSINode(CreateSanitizedCSINode(template.CSINode, result))
		}
		return result, nil
	}

	hasDRA := false
	noClaimStatusCount := 0
	for _, p := range srcPods {
		podInfo := p.(*framework.PodInfo)
		if len(podInfo.NeededResourceClaims) > 0 || len(podInfo.Spec.ResourceClaims) > 0 || len(podInfo.Status.ResourceClaimStatuses) > 0 {
			hasDRA = true
		}
		if len(podInfo.Status.ResourceClaimStatuses) == 0 {
			noClaimStatusCount++
		}
	}

	needCap := len(srcPods) + 4
	var freshPods []schedulerinterface.PodInfo
	if cap(slot.pods) >= needCap {
		freshPods = slot.pods[:len(srcPods)]
	} else {
		freshPods = make([]schedulerinterface.PodInfo, len(srcPods), needCap)
	}

	if !hasDRA {
		// Reverted estimation simulations without DRA DS claims do not inspect DS pod
		// Name/UID/Spec.NodeName, so reusing the template's read-only PodInfos directly
		// avoids per-node pod copies and string allocations.
		copy(freshPods, srcPods)
	} else {
		var freshPodBuf []apiv1.Pod
		if noClaimStatusCount > 0 {
			freshPodBuf = arena.allocPods(noClaimStatusCount)
		}
		podInfoBundles := arena.allocPodInfoBundles(len(srcPods))
		bufIdx := 0
		for i, p := range srcPods {
			podInfo := p.(*framework.PodInfo)
			var freshPod *apiv1.Pod
			if len(podInfo.Status.ResourceClaimStatuses) > 0 {
				freshPod = createSanitizedPod(podInfo.Pod, slot.node.Name, namesSuffix)
			} else {
				freshPod = &freshPodBuf[bufIdx]
				bufIdx++
				*freshPod = *podInfo.Pod
				freshPod.Status.ResourceClaimStatuses = nil
				freshPod.UID = newSanitizedUID()
				freshPod.Name = podInfo.Name + "-" + namesSuffix
				freshPod.Spec.NodeName = slot.node.Name
			}
			var freshResourceClaims []*resourceapi.ResourceClaim
			if len(podInfo.NeededResourceClaims) > 0 {
				var err error
				freshResourceClaims, err = drautils.SanitizedPodResourceClaims(freshPod, podInfo.Pod, podInfo.NeededResourceClaims, namesSuffix, freshNodeName, origNode.Name, oldPoolNames)
				if err != nil {
					return nil, err
				}
			}
			freshPods[i] = framework.InitSanitizedPodInfoBundle(&podInfoBundles[i], podInfo, freshPod, freshResourceClaims)
		}
	}

	slot.pods = freshPods
	result := slot.bundle.InitFromTemplate(template, &slot.node, freshResourceSlices, freshPods)
	if template.CSINode != nil {
		result.SetCSINode(CreateSanitizedCSINode(template.CSINode, result))
	}
	return result, nil
}

func createSanitizedNodeInfo(ctx context.Context, nodeInfo *framework.NodeInfo, newNodeNameBase string, namesSuffix string, taintConfig *taints.TaintConfig) (*framework.NodeInfo, error) {
	return createSanitizedNodeInfoWithPodFilter(ctx, nodeInfo, newNodeNameBase, namesSuffix, taintConfig, nil)
}

func createSanitizedNodeInfoWithPodFilter(ctx context.Context, nodeInfo *framework.NodeInfo, newNodeNameBase string, namesSuffix string, taintConfig *taints.TaintConfig, keepPod func(*apiv1.Pod) bool) (*framework.NodeInfo, error) {
	freshNodeName := newNodeNameBase + "-" + namesSuffix
	freshNode := createSanitizedNode(ctx, nodeInfo.Node(), freshNodeName, taintConfig)
	var freshResourceSlices []*resourceapi.ResourceSlice
	var oldPoolNames set.Set[string]
	if len(nodeInfo.LocalResourceSlices) > 0 {
		var err error
		freshResourceSlices, oldPoolNames, err = drautils.SanitizedNodeResourceSlices(nodeInfo.LocalResourceSlices, freshNode.Name, namesSuffix)
		if err != nil {
			return nil, err
		}
	}

	srcPods := nodeInfo.GetPods()
	eligibleCount := 0
	noClaimStatusCount := 0
	for _, p := range srcPods {
		podInfo := p.(*framework.PodInfo)
		if keepPod != nil && !keepPod(podInfo.Pod) {
			continue
		}
		eligibleCount++
		if len(podInfo.Status.ResourceClaimStatuses) == 0 {
			noClaimStatusCount++
		}
	}
	if eligibleCount == 0 {
		result := framework.NewNodeInfoBundled(freshNode, freshResourceSlices)
		if nodeInfo.CSINode != nil {
			result.SetCSINode(CreateSanitizedCSINode(nodeInfo.CSINode, result))
		}
		return result, nil
	}

	var freshPodBuf []apiv1.Pod
	if noClaimStatusCount > 0 {
		freshPodBuf = make([]apiv1.Pod, noClaimStatusCount)
	}
	podInfoBundles := make([]framework.SanitizedPodInfoBundle, eligibleCount)

	bufIdx := 0
	bundleIdx := 0

	if keepPod == nil {
		freshPods := make([]schedulerinterface.PodInfo, 0, eligibleCount+4)
		for _, p := range srcPods {
			podInfo := p.(*framework.PodInfo)
			var freshPod *apiv1.Pod
			if len(podInfo.Status.ResourceClaimStatuses) > 0 {
				freshPod = createSanitizedPod(podInfo.Pod, freshNode.Name, namesSuffix)
			} else {
				freshPod = &freshPodBuf[bufIdx]
				bufIdx++
				*freshPod = *podInfo.Pod
				freshPod.Status.ResourceClaimStatuses = nil
				freshPod.UID = newSanitizedUID()
				freshPod.Name = podInfo.Name + "-" + namesSuffix
				freshPod.Spec.NodeName = freshNode.Name
			}
			var freshResourceClaims []*resourceapi.ResourceClaim
			if len(podInfo.NeededResourceClaims) > 0 {
				var err error
				freshResourceClaims, err = drautils.SanitizedPodResourceClaims(freshPod, podInfo.Pod, podInfo.NeededResourceClaims, namesSuffix, freshNodeName, nodeInfo.Node().Name, oldPoolNames)
				if err != nil {
					return nil, err
				}
			}
			freshPods = append(freshPods, framework.InitSanitizedPodInfoBundle(&podInfoBundles[bundleIdx], podInfo, freshPod, freshResourceClaims))
			bundleIdx++
		}
		result := framework.NewNodeInfoFromTemplate(nodeInfo, freshNode, freshResourceSlices, freshPods)
		if nodeInfo.CSINode != nil {
			result.SetCSINode(CreateSanitizedCSINode(nodeInfo.CSINode, result))
		}
		return result, nil
	}

	result := framework.NewNodeInfoBundled(freshNode, freshResourceSlices)
	if nodeInfo.CSINode != nil {
		result.SetCSINode(CreateSanitizedCSINode(nodeInfo.CSINode, result))
	}
	result.NodeInfo.Pods = make([]schedulerinterface.PodInfo, 0, eligibleCount)
	for _, p := range srcPods {
		podInfo := p.(*framework.PodInfo)
		if !keepPod(podInfo.Pod) {
			continue
		}
		var freshPod *apiv1.Pod
		if len(podInfo.Status.ResourceClaimStatuses) > 0 {
			freshPod = createSanitizedPod(podInfo.Pod, freshNode.Name, namesSuffix)
		} else {
			freshPod = &freshPodBuf[bufIdx]
			bufIdx++
			*freshPod = *podInfo.Pod
			freshPod.Status.ResourceClaimStatuses = nil
			freshPod.UID = newSanitizedUID()
			freshPod.Name = podInfo.Name + "-" + namesSuffix
			freshPod.Spec.NodeName = freshNode.Name
		}
		var freshResourceClaims []*resourceapi.ResourceClaim
		if len(podInfo.NeededResourceClaims) > 0 {
			var err error
			freshResourceClaims, err = drautils.SanitizedPodResourceClaims(freshPod, podInfo.Pod, podInfo.NeededResourceClaims, namesSuffix, freshNodeName, nodeInfo.Node().Name, oldPoolNames)
			if err != nil {
				return nil, err
			}
		}
		result.AddPod(framework.InitSanitizedPodInfoBundle(&podInfoBundles[bundleIdx], podInfo, freshPod, freshResourceClaims))
		bundleIdx++
	}
	return result, nil
}

func createSanitizedNode(ctx context.Context, node *apiv1.Node, newName string, taintConfig *taints.TaintConfig) *apiv1.Node {
	if node == nil {
		return nil
	}
	newNode := new(apiv1.Node)
	*newNode = *node
	newNode.UID = newSanitizedUID()
	newNode.Name = newName

	capHint := len(node.Labels)
	if _, ok := node.Labels[apiv1.LabelHostname]; !ok {
		capHint++
	}
	if taintConfig != nil {
		capHint += 2
	}
	newLabels := make(map[string]string, capHint)
	for k, v := range node.Labels {
		newLabels[k] = v
	}
	newLabels[apiv1.LabelHostname] = newName
	newNode.Labels = newLabels

	if taintConfig != nil {
		if taintConfig.ShouldScaleFromUnschedulable() {
			newNode.Spec.Unschedulable = false
		}
		newNode.Spec.Taints = taints.SanitizeTaints(ctx, node.Spec.Taints, *taintConfig)
	} else if len(node.Spec.Taints) > 0 {
		newNode.Spec.Taints = slices.Clone(node.Spec.Taints)
	}
	return newNode
}

// CreateSanitizedCSINode creates a sanitized CSINode object from a given csinode and template node info.
func CreateSanitizedCSINode(csiNode *storagev1.CSINode, templateNodeInfo *framework.NodeInfo) *storagev1.CSINode {
	newCSINode := *csiNode
	newCSINode.Name = templateNodeInfo.Node().Name
	newCSINode.UID = newSanitizedUID()

	newCSINode.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       templateNodeInfo.Node().Name,
			UID:        templateNodeInfo.Node().UID,
		},
	}
	// TODO: we could add santized nodeID here, but it should not
	// be needed for scheduling decisions
	return &newCSINode
}

func createSanitizedPod(pod *apiv1.Pod, nodeName, nameSuffix string) *apiv1.Pod {
	sanitizedPod := drautils.SanitizedResourceClaimRefs(pod, nameSuffix)
	sanitizedPod.UID = newSanitizedUID()
	sanitizedPod.Name = pod.Name + "-" + nameSuffix
	sanitizedPod.Spec.NodeName = nodeName
	return sanitizedPod
}

func pendingDaemonSetPodsForFreshNode(sanitizedExampleNodeInfo *framework.NodeInfo, daemonsets []*appsv1.DaemonSet, forceDaemonSets bool, nameSuffix string) ([]*framework.PodInfo, error) {
	if len(daemonsets) == 0 {
		return nil, nil
	}
	var runningDS map[types.UID]bool
	for _, p := range sanitizedExampleNodeInfo.GetPods() {
		pod := p.(*framework.PodInfo)
		// Ignore scheduled pods in deletion phase
		if pod.DeletionTimestamp != nil {
			continue
		}
		// Mark DS pods as running
		controllerRef := metav1.GetControllerOfNoCopy(pod)
		if controllerRef != nil && controllerRef.Kind == "DaemonSet" {
			if runningDS == nil {
				runningDS = make(map[types.UID]bool)
			}
			runningDS[controllerRef.UID] = true
		}
	}
	// Add all pending DS pods if force scheduling DS
	// TODO(DRA): Figure out how to make this work for DS pods using DRA. Currently such pods would get force-added to the
	// ClusterSnapshot, but the ResourceClaims reflecting their DRA usage on the Node wouldn't. So CA would be overestimating
	// available DRA resources on the Node.
	var pendingDS []*appsv1.DaemonSet
	for _, ds := range daemonsets {
		if !runningDS[ds.UID] {
			pendingDS = append(pendingDS, ds)
		}
	}
	if len(pendingDS) == 0 {
		return nil, nil
	}
	// The provided nodeInfo has to have taints properly sanitized, or this won't work correctly.
	daemonPods, err := daemonset.GetDaemonSetPodsForNode(sanitizedExampleNodeInfo, pendingDS)
	if err != nil {
		return nil, err
	}
	var result []*framework.PodInfo
	nodeName := sanitizedExampleNodeInfo.Node().Name
	for _, pod := range daemonPods {
		if !forceDaemonSets && !isPreemptingSystemNodeCritical(pod) {
			continue
		}
		// daemon.NewPod creates a fresh pod from scratch, so set sanitized metadata directly without copying again.
		pod.UID = newSanitizedUID()
		pod.Name = pod.Name + "-" + nameSuffix
		pod.Spec.NodeName = nodeName
		result = append(result, pod)
	}
	return result, nil
}

func isPreemptingSystemNodeCritical(pod *framework.PodInfo) bool {
	if pod.Spec.PriorityClassName != labels.SystemNodeCriticalLabel {
		return false
	}
	if pod.Spec.PreemptionPolicy != nil && *pod.Spec.PreemptionPolicy != apiv1.PreemptLowerPriority {
		return false
	}
	return true
}
