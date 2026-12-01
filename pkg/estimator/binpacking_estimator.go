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

package estimator

import (
	gocontext "context"
	"fmt"
	"maps"
	"math"
	"strconv"

	"slices"

	apiv1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"sigs.k8s.io/cluster-autoscaler/pkg/cloudprovider"
	"sigs.k8s.io/cluster-autoscaler/pkg/metrics"
	core_utils "sigs.k8s.io/cluster-autoscaler/pkg/simulator"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils"
)

// BinpackingNodeEstimator estimates the number of needed nodes to handle the given amount of pods.
type BinpackingNodeEstimator struct {
	clusterSnapshot           clustersnapshot.ClusterSnapshot
	limiter                   EstimationLimiter
	podOrderer                EstimationPodOrderer
	context                   EstimationContext
	estimationAnalyserFunc    EstimationAnalyserFunc // optional
	fastpathBinpackingEnabled bool
	sanitizeArena             *core_utils.SanitizeArena
}

// BeginWave raises temporary arena retention across Estimate calls in a ScaleUp wave.
func (e *BinpackingNodeEstimator) BeginWave() {
	if e.sanitizeArena != nil {
		e.sanitizeArena.BeginWave()
	}
}

// EndWave releases temporary arena retention at the end of a ScaleUp wave.
func (e *BinpackingNodeEstimator) EndWave() {
	if e.sanitizeArena != nil {
		e.sanitizeArena.EndWave()
	}
}

var estimatorNodeSuffixes = func() [256]string {
	var suffixes [256]string
	for i := range suffixes {
		suffixes[i] = "e-" + strconv.Itoa(i)
	}
	return suffixes
}()

func estimatorNodeSuffix(index int) string {
	if index >= 0 && index < len(estimatorNodeSuffixes) {
		return estimatorNodeSuffixes[index]
	}
	return "e-" + strconv.Itoa(index)
}

type protoPodInfoScheduler interface {
	SchedulePodWithProtoPodInfo(filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeName string) (*framework.PodInfo, clustersnapshot.SchedulingError)
	SchedulePodWithProtoPodInfoOnAnyNodeMatching(filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, opts clustersnapshot.SchedulingOptions) (string, *framework.PodInfo, clustersnapshot.SchedulingError)
}

type fastBinpackingScheduler interface {
	PrepareFastFilterForPod(pod *apiv1.Pod, dst *framework.FastPodFilterState) bool
	SchedulePodWithFastState(fastState *framework.FastPodFilterState, filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeName string, skipFailureReason bool) (*framework.PodInfo, clustersnapshot.SchedulingError)
	SchedulePodOnAnyOfNodes(fastState *framework.FastPodFilterState, filterPod *apiv1.Pod, protoPodInfo *framework.PodInfo, nodeNames []string, excludeNodeName string, skipFailureReason bool) (string, *framework.PodInfo, clustersnapshot.SchedulingError)
}

// estimationState contains helper variables to avoid coping them independently in each function.
type estimationState struct {
	scheduledPods      []*apiv1.Pod
	newNodeNameIndex   int
	lastNodeName       string
	lastNodeHasPods    bool
	newNodeNamesList   []string
	newNodeHasPods     []bool
	newNodeIndexByName map[string]int
	extraNodesWithPods map[string]bool
	nodesWithPodsCount int
	trackAnalyserMap   bool
	// Populated only when the snapshot does not implement fastBinpackingScheduler.
	newNodeNames map[string]bool
	// map of node name that has at least one pod scheduled on it (populated only when estimationAnalyserFunc != nil)
	newNodesWithPods   map[string]bool
	sanitizeArena      *core_utils.SanitizeArena
	protoSched         protoPodInfoScheduler
	fastSched          fastBinpackingScheduler
	protoPodInfo       *framework.PodInfo
	useProtoPodInfo    bool
	pegFastState       framework.FastPodFilterState
	pegFastStateActive bool
}

func (e *BinpackingNodeEstimator) schedulePod(state *estimationState, pod *apiv1.Pod, nodeName string, skipFailureReason bool) clustersnapshot.SchedulingError {
	if state.fastSched != nil {
		var fs *framework.FastPodFilterState
		if state.pegFastStateActive && pod.Spec.NodeName == "" {
			fs = &state.pegFastState
		}
		var proto *framework.PodInfo
		if state.useProtoPodInfo {
			proto = state.protoPodInfo
		}
		newProto, err := state.fastSched.SchedulePodWithFastState(fs, pod, proto, nodeName, skipFailureReason)
		if err == nil && state.useProtoPodInfo {
			state.protoPodInfo = newProto
		}
		return err
	}
	if state.useProtoPodInfo {
		proto, err := state.protoSched.SchedulePodWithProtoPodInfo(pod, state.protoPodInfo, nodeName)
		if err == nil {
			state.protoPodInfo = proto
		}
		return err
	}
	return e.clusterSnapshot.SchedulePod(pod, nodeName)
}

func (e *BinpackingNodeEstimator) schedulePodOnAnyNodeMatching(state *estimationState, pod *apiv1.Pod, opts clustersnapshot.SchedulingOptions) (string, clustersnapshot.SchedulingError) {
	if state.useProtoPodInfo && state.protoSched != nil {
		nodeName, proto, err := state.protoSched.SchedulePodWithProtoPodInfoOnAnyNodeMatching(pod, state.protoPodInfo, opts)
		if err == nil {
			state.protoPodInfo = proto
		}
		return nodeName, err
	}
	return e.clusterSnapshot.SchedulePodOnAnyNodeMatching(pod, opts)
}

func (s *estimationState) findNewNodeIndex(nodeName string) int {
	if s.newNodeIndexByName != nil {
		if idx, ok := s.newNodeIndexByName[nodeName]; ok {
			return idx
		}
		return -1
	}
	if len(s.newNodeNamesList) <= 8 {
		for i, name := range s.newNodeNamesList {
			if name == nodeName {
				return i
			}
		}
		return -1
	}
	s.newNodeIndexByName = make(map[string]int, len(s.newNodeNamesList))
	for i, name := range s.newNodeNamesList {
		s.newNodeIndexByName[name] = i
	}
	if idx, ok := s.newNodeIndexByName[nodeName]; ok {
		return idx
	}
	return -1
}

func (s *estimationState) trackScheduledPod(pod *apiv1.Pod, nodeName string) {
	if nodeName == s.lastNodeName {
		if !s.lastNodeHasPods {
			s.lastNodeHasPods = true
			if idx := len(s.newNodeHasPods) - 1; idx >= 0 {
				s.newNodeHasPods[idx] = true
			}
			s.nodesWithPodsCount++
		}
	} else if idx := s.findNewNodeIndex(nodeName); idx >= 0 {
		if !s.newNodeHasPods[idx] {
			s.newNodeHasPods[idx] = true
			s.nodesWithPodsCount++
		}
	} else {
		if s.extraNodesWithPods == nil {
			s.extraNodesWithPods = make(map[string]bool, 4)
		}
		if !s.extraNodesWithPods[nodeName] {
			s.extraNodesWithPods[nodeName] = true
			s.nodesWithPodsCount++
		}
	}
	if s.trackAnalyserMap {
		s.newNodesWithPods[nodeName] = true
	}
	s.scheduledPods = append(s.scheduledPods, pod)
}

// NewBinpackingNodeEstimator builds a new BinpackingNodeEstimator.
func NewBinpackingNodeEstimator(
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	limiter EstimationLimiter,
	podOrderer EstimationPodOrderer,
	context EstimationContext,
	estimationAnalyserFunc EstimationAnalyserFunc,
	fastpathBinpackingEnabled bool,
) *BinpackingNodeEstimator {
	return newBinpackingNodeEstimatorWithArena(
		clusterSnapshot,
		limiter,
		podOrderer,
		context,
		estimationAnalyserFunc,
		fastpathBinpackingEnabled,
		nil,
	)
}

func newBinpackingNodeEstimatorWithArena(
	clusterSnapshot clustersnapshot.ClusterSnapshot,
	limiter EstimationLimiter,
	podOrderer EstimationPodOrderer,
	context EstimationContext,
	estimationAnalyserFunc EstimationAnalyserFunc,
	fastpathBinpackingEnabled bool,
	sanitizeArena *core_utils.SanitizeArena,
) *BinpackingNodeEstimator {
	return &BinpackingNodeEstimator{
		clusterSnapshot:           clusterSnapshot,
		limiter:                   limiter,
		podOrderer:                podOrderer,
		context:                   context,
		estimationAnalyserFunc:    estimationAnalyserFunc,
		fastpathBinpackingEnabled: fastpathBinpackingEnabled,
		sanitizeArena:             sanitizeArena,
	}
}

// Estimate implements First-Fit bin-packing approximation algorithm
// The ordering of the pods depend on the EstimatePodOrderer, the default
// order is DecreasingPodOrderer
// First-Fit Decreasing bin-packing approximation algorithm.
// See https://en.wikipedia.org/wiki/Bin_packing_problem for more details.
// While it is a multi-dimensional bin packing (cpu, mem, ports) in most cases the main dimension
// will be cpu thus the estimated overprovisioning of 11/9 * optimal + 6/9 should be
// still be maintained.
// It is assumed that all pods from the given list can fit to nodeTemplate.
// Returns the number of nodes needed to accommodate all pods from the list.
func (e *BinpackingNodeEstimator) Estimate(
	ctx gocontext.Context, podsEquivalenceGroups []PodEquivalenceGroup,
	nodeTemplate *framework.NodeInfo,
	nodeGroup cloudprovider.NodeGroup,
) (int, []*apiv1.Pod) {
	logger := klog.FromContext(ctx)
	observeBinpackingHeterogeneity(podsEquivalenceGroups, nodeTemplate)

	e.limiter.StartEstimation(ctx, podsEquivalenceGroups, nodeGroup, e.context)
	defer e.limiter.EndEstimation()

	podsEquivalenceGroups = e.podOrderer.Order(podsEquivalenceGroups, nodeTemplate, nodeGroup)

	useFastpathOnLastPEG := false
	if e.fastpathBinpackingEnabled {
		bestFastpathPEGindex := determineBestPEGToFastpath(podsEquivalenceGroups, nodeTemplate)
		if bestFastpathPEGindex != -1 {
			bestFastpathPEG := podsEquivalenceGroups[bestFastpathPEGindex]
			pegsWithoutBestForFastpath := append(podsEquivalenceGroups[:bestFastpathPEGindex], podsEquivalenceGroups[bestFastpathPEGindex+1:]...)
			// We'll put at the end the PEG which will benefit the most from fastpath binpacking, since it runs only on the last PEG
			podsEquivalenceGroups = append(pegsWithoutBestForFastpath, bestFastpathPEG)
			useFastpathOnLastPEG = true
		}
	}

	var activeArena *core_utils.SanitizeArena
	if e.estimationAnalyserFunc == nil && e.sanitizeArena != nil && e.sanitizeArena.TryAcquire() {
		activeArena = e.sanitizeArena
	}
	e.clusterSnapshot.Fork()
	defer func() {
		e.clusterSnapshot.Revert()
		if activeArena != nil {
			activeArena.Release()
		}
	}()

	totalPods := 0
	for _, peg := range podsEquivalenceGroups {
		totalPods += len(peg.Pods)
	}
	scheduledPods := []*apiv1.Pod{}
	if totalPods > 0 {
		scheduledPods = make([]*apiv1.Pod, 0, min(totalPods, 1024))
	}
	fastSched, _ := e.clusterSnapshot.(fastBinpackingScheduler)
	protoSched, _ := e.clusterSnapshot.(protoPodInfoScheduler)
	trackAnalyserMap := e.estimationAnalyserFunc != nil
	state := estimationState{
		scheduledPods:    scheduledPods,
		trackAnalyserMap: trackAnalyserMap,
		sanitizeArena:    activeArena,
		protoSched:       protoSched,
		fastSched:        fastSched,
	}
	if fastSched == nil {
		state.newNodeNames = map[string]bool{}
	}
	if trackAnalyserMap {
		state.newNodesWithPods = map[string]bool{}
	}
	estimationState := &state
	defer estimationState.pegFastState.Reset()
	templateHasReqAntiAff := nodeTemplate != nil && len(nodeTemplate.GetPodsWithRequiredAntiAffinity()) > 0
	newNodesAvailable := true
	for i, podsEquivalenceGroup := range podsEquivalenceGroups {
		var err error
		var remainingPods []*apiv1.Pod

		estimationState.protoPodInfo = nil
		estimationState.useProtoPodInfo = false
		estimationState.pegFastStateActive = false
		estimationState.pegFastState.Reset()
		if len(podsEquivalenceGroup.Pods) > 0 {
			p0 := podsEquivalenceGroup.Pods[0]
			homogeneousGroup := pegAllPodsEquivalent(podsEquivalenceGroup.Pods)
			if homogeneousGroup && !trackAnalyserMap && (fastSched != nil || protoSched != nil) && len(podsEquivalenceGroup.Pods) > 1 &&
				len(p0.Spec.ResourceClaims) == 0 && len(p0.Spec.Volumes) == 0 {
				estimationState.useProtoPodInfo = true
			}
			if homogeneousGroup && fastSched != nil && !templateHasReqAntiAff && p0.Spec.NodeName == "" &&
				(len(podsEquivalenceGroup.Pods) > 1 || len(estimationState.newNodeNamesList) > 0) {
				estimationState.pegFastStateActive = fastSched.PrepareFastFilterForPod(p0, &estimationState.pegFastState)
			}
		}

		remainingPods, err = e.tryToScheduleOnExistingNodes(estimationState, podsEquivalenceGroup.Pods)
		if err != nil {
			logger.Error(err, "Failed to schedule pods on existing nodes")
			return 0, nil
		}

		if newNodesAvailable {
			// Since fastpath binpacking adds just one node to the snapshot, it will cause inaccurate simulations on subsequent loops, therefore we only use it on the last group
			if i == len(podsEquivalenceGroups)-1 && useFastpathOnLastPEG {
				newNodesAvailable, err = e.tryFastPath(ctx, estimationState, nodeTemplate, remainingPods)
			} else {
				newNodesAvailable, err = e.tryToScheduleOnNewNodes(ctx, estimationState, nodeTemplate, remainingPods)
			}
			if err != nil {
				logger.Error(err, "Failed to schedule pods on new nodes")
				return 0, nil
			}
		}
	}

	if e.estimationAnalyserFunc != nil {
		e.estimationAnalyserFunc(e.clusterSnapshot, nodeGroup, nodeTemplate, estimationState.newNodesWithPods)
	}
	return estimationState.nodesWithPodsCount, estimationState.scheduledPods
}

func (e *BinpackingNodeEstimator) tryToScheduleOnExistingNodes(
	estimationState *estimationState,
	pods []*apiv1.Pod,
) ([]*apiv1.Pod, error) {
	if len(estimationState.newNodeNamesList) == 0 {
		return pods, nil
	}
	var index int
	for index = 0; index < len(pods); index++ {
		pod := pods[index]

		// Try to schedule the pod on the nodes created during simulation that already have pods.
		nodeName, err := e.scheduleOnExistingNewNodes(estimationState, pod)
		if err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
			// Unexpected error.
			return nil, err
		} else if err != nil {
			// The pod couldn't be scheduled on any Node because of scheduling predicates.
			break
		}
		// The pod was scheduled on nodeName.
		estimationState.trackScheduledPod(pod, nodeName)
	}
	return pods[index:], nil
}

// scheduleOnExistingNewNodes schedules pod on one of the nodes added during this estimation that already
// have pods scheduled on them. It returns the name of the chosen node.
//
// The most recently added node is tried first and directly, because it's the one most likely to
// have room left. The nodes before it were typically filled up before it got added. Without the
// direct check, finding it requires a scan over the node list, which by default starts right after
// the node matched by the previous scan. When that was the last node too and the list order is
// stable, the scan runs filters on (almost) all the other, full nodes before it gets back to it.
//
// An empty last node is skipped. It could have been added for a pod that then failed to schedule on it
// (e.g. because of zonal constraints), and filling it before the partially used nodes would inflate the
// estimate. tryToScheduleOnNewNodes still tries it before adding any more nodes.
func (e *BinpackingNodeEstimator) scheduleOnExistingNewNodes(estimationState *estimationState, pod *apiv1.Pod) (string, clustersnapshot.SchedulingError) {
	if len(estimationState.newNodeNamesList) == 0 {
		return "", clustersnapshot.NewFastNoNodesPassingPredicatesFoundError()
	}
	lastNodeName := estimationState.lastNodeName
	if estimationState.lastNodeHasPods {
		err := e.schedulePod(estimationState, pod, lastNodeName, true)
		if err == nil || err.Type() == clustersnapshot.SchedulingInternalError {
			return lastNodeName, err
		}
		// The pod can't be scheduled on the last node because of scheduling predicates, try the others.
	}
	if len(estimationState.newNodeNamesList) == 1 {
		return "", clustersnapshot.NewFastNoNodesPassingPredicatesFoundError()
	}
	if estimationState.fastSched != nil {
		var fs *framework.FastPodFilterState
		if estimationState.pegFastStateActive && pod.Spec.NodeName == "" {
			fs = &estimationState.pegFastState
		}
		var proto *framework.PodInfo
		if estimationState.useProtoPodInfo {
			proto = estimationState.protoPodInfo
		}
		nodeName, newProto, err := estimationState.fastSched.SchedulePodOnAnyOfNodes(fs, pod, proto, estimationState.newNodeNamesList, lastNodeName, true)
		if err == nil && estimationState.useProtoPodInfo {
			estimationState.protoPodInfo = newProto
		}
		return nodeName, err
	}
	return e.schedulePodOnAnyNodeMatching(estimationState, pod, clustersnapshot.SchedulingOptions{IsNodeAcceptable: func(nodeInfo *framework.NodeInfo) bool {
		nodeName := nodeInfo.Node().Name
		// The last node has already been checked above, or is empty.
		return nodeName != lastNodeName && estimationState.newNodeNames[nodeName]
	}})
}

// Returns whether it is worth retrying adding new nodes and error in unexpected
// situations where whole estimation should be stopped.
func (e *BinpackingNodeEstimator) tryToScheduleOnNewNodes(
	ctx gocontext.Context, estimationState *estimationState,
	nodeTemplate *framework.NodeInfo,
	pods []*apiv1.Pod,
) (bool, error) {
	for _, pod := range pods {
		found := false

		if estimationState.lastNodeName != "" {
			// Try to schedule the pod on only newly created node.
			usesHostnameTopo := isPodUsingHostNameTopologyKey(pod)
			err := e.schedulePod(estimationState, pod, estimationState.lastNodeName, !usesHostnameTopo)
			if err == nil {
				// The pod was scheduled on the newly created node.
				found = true
				estimationState.trackScheduledPod(pod, estimationState.lastNodeName)
			} else if err.Type() == clustersnapshot.SchedulingInternalError {
				// Unexpected error.
				return false, err
			}
			// The pod can't be scheduled on the newly created node because of scheduling predicates.

			// Check if node failed because of topology constraints.
			if usesHostnameTopo && hasTopologyConstraintError(err) {
				// If the pod can't be scheduled on the last node because of topology constraints, we can stop binpacking.
				// The pod can't be scheduled on any new node either, because it has the same topology constraints.
				nodeName, err := e.schedulePodOnAnyNodeMatching(estimationState, pod, clustersnapshot.SchedulingOptions{IsNodeAcceptable: func(nodeInfo *framework.NodeInfo) bool {
					return nodeInfo.Node().Name != estimationState.lastNodeName // only skip the last node that failed scheduling
				}})
				if err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
					// Unexpected error.
					return false, err
				}
				if nodeName != "" {
					// The pod was scheduled on a different node, so we can continue binpacking.
					found = true
					estimationState.trackScheduledPod(pod, nodeName)
				}
			}
		}

		if !found {
			// If the last node we've added is empty and the pod couldn't schedule on it, it wouldn't be able to schedule
			// on a new node either. There is no point adding more nodes to snapshot in such case, especially because of
			// performance cost each extra node adds to future FitsAnyNodeMatching calls.
			if estimationState.lastNodeName != "" && !estimationState.lastNodeHasPods {
				return true, nil
			}

			// Stop binpacking if we reach the limit of nodes we can add.
			// We return the result of the binpacking that we already performed.
			//
			// The thresholdBasedEstimationLimiter implementation assumes that for
			// each call that returns true, one node gets added. Therefore this
			// must be the last check right before really adding a node.
			if !e.limiter.PermissionToAddNode(ctx) {
				return false, nil
			}

			// Add new node
			if err := e.addNewNodeToSnapshot(ctx, estimationState, nodeTemplate); err != nil {
				return false, fmt.Errorf("error while adding new node for template to ClusterSnapshot; %w", err)
			}

			// And try to schedule pod to it.
			// Note that this may still fail (ex. if topology spreading with zonal topologyKey is used);
			// in this case we can't help the pending pod. We keep the node in clusterSnapshot to avoid
			// adding and removing node to snapshot for each such pod.
			if err := e.schedulePod(estimationState, pod, estimationState.lastNodeName, true); err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
				// Unexpected error.
				return false, err
			} else if err != nil {
				// The pod can't be scheduled on the new node because of scheduling predicates.
				break
			}
			// The pod got scheduled on the new node.
			estimationState.trackScheduledPod(pod, estimationState.lastNodeName)
		}
	}
	return true, nil
}

// An optimized version of tryToScheduleOnNewNodes
// It attempts to pack as much pods as possible on a single node, and then estimates the total
// amount of nodes by simple arithmetic: EstimatedNodes = ceil(TotalPods / PodsFittingOnASingleNode)
func (e *BinpackingNodeEstimator) tryFastPath(
	ctx gocontext.Context, estimationState *estimationState,
	nodeTemplate *framework.NodeInfo,
	pods []*apiv1.Pod,
) (bool, error) {
	if len(pods) == 0 {
		return true, nil
	}
	// An empty last node was added for a pod that then failed to schedule on it. It's equivalent to
	// a fresh node from the template, so reuse it, as tryToScheduleOnNewNodes does, rather than
	// adding another one and using up the limiter's permission for an extra node.
	if estimationState.lastNodeName == "" || estimationState.lastNodeHasPods {
		if !e.limiter.PermissionToAddNode(ctx) {
			return false, nil
		}
		// Add test node to snapshot.
		if err := e.addNewNodeToSnapshot(ctx, estimationState, nodeTemplate); err != nil {
			return false, fmt.Errorf("error while adding new node for template to ClusterSnapshot; %w", err)
		}
	}

	i := 0
	for ; i < len(pods); i++ {
		if err := e.schedulePod(estimationState, pods[i], estimationState.lastNodeName, true); err != nil && err.Type() == clustersnapshot.SchedulingInternalError {
			// Unexpected error.
			return false, err
		} else if err != nil {
			// The pod can't be scheduled on the new node because of scheduling predicates.
			break
		}
		estimationState.trackScheduledPod(pods[i], estimationState.lastNodeName)
	}
	podsPerNode := i
	if podsPerNode == 0 {
		return true, nil
	}
	scaleUpSize := len(pods) / podsPerNode
	if podsPerNode*scaleUpSize < len(pods) {
		scaleUpSize++
	}

	// We already added 1 node and scheduled on it, now the rest we can only mark without the simulation
	for j := 1; j < scaleUpSize; j++ {
		if !e.limiter.PermissionToAddNode(ctx) {
			return false, nil
		}
		podsToSchedule := min(podsPerNode, len(pods)-i)
		if podsToSchedule > 0 {
			estimationState.nodesWithPodsCount++
			if estimationState.trackAnalyserMap {
				fakeNodeName := fmt.Sprintf("%s-fake-%d", estimationState.lastNodeName, j)
				estimationState.newNodesWithPods[fakeNodeName] = true
			}
			estimationState.scheduledPods = append(estimationState.scheduledPods, pods[i:i+podsToSchedule]...)
		}
		i += podsToSchedule
	}

	return true, nil
}

func (e *BinpackingNodeEstimator) addNewNodeToSnapshot(
	ctx gocontext.Context, estimationState *estimationState,
	template *framework.NodeInfo,
) error {
	newNodeInfo, err := core_utils.SanitizedNodeInfoWithArena(ctx, template, estimatorNodeSuffix(estimationState.newNodeNameIndex), estimationState.sanitizeArena)
	if err != nil {
		return err
	}

	if err := e.clusterSnapshot.AddNodeInfo(newNodeInfo); err != nil {
		return err
	}
	estimationState.newNodeNameIndex++
	nodeName := newNodeInfo.Node().Name
	estimationState.lastNodeName = nodeName
	estimationState.lastNodeHasPods = false
	idx := len(estimationState.newNodeNamesList)
	estimationState.newNodeNamesList = append(estimationState.newNodeNamesList, nodeName)
	estimationState.newNodeHasPods = append(estimationState.newNodeHasPods, false)
	if estimationState.newNodeIndexByName != nil {
		estimationState.newNodeIndexByName[nodeName] = idx
	}
	if estimationState.newNodeNames != nil {
		estimationState.newNodeNames[nodeName] = true
	}
	return nil
}

// isTopologyConstraintError determines if an error is related to pod topology spread constraints
// by checking the predicate name and reasons
func hasTopologyConstraintError(err clustersnapshot.SchedulingError) bool {
	if err == nil {
		return false
	}

	// Check reasons for mentions of topology or constraints
	return slices.Contains(err.FailingPredicateReasons(), podtopologyspread.ErrReasonConstraintsNotMatch)
}

// isPodUsingHostNameTopoKey returns true if the pod has any topology spread
// constraint that uses the kubernetes.io/hostname topology key
func isPodUsingHostNameTopologyKey(pod *apiv1.Pod) bool {
	if pod == nil || pod.Spec.TopologySpreadConstraints == nil {
		return false
	}

	for _, constraint := range pod.Spec.TopologySpreadConstraints {
		if constraint.TopologyKey == apiv1.LabelHostname {
			return true
		}
	}

	return false
}

func observeBinpackingHeterogeneity(podsEquivalenceGroups []PodEquivalenceGroup, nodeTemplate *framework.NodeInfo) {
	node := nodeTemplate.Node()
	var instanceType, cpuCount string
	if node != nil {
		if node.Labels != nil {
			instanceType = node.Labels[apiv1.LabelInstanceTypeStable]
		}
		cpuCount = node.Status.Capacity.Cpu().String()
	}
	var seen [11]string
	uniqueNS := 0
	for _, peg := range podsEquivalenceGroups {
		e := peg.Exemplar()
		if e == nil {
			continue
		}
		ns := e.Namespace
		dup := false
		for i := 0; i < uniqueNS; i++ {
			if seen[i] == ns {
				dup = true
				break
			}
		}
		if !dup {
			seen[uniqueNS] = ns
			uniqueNS++
			if uniqueNS == len(seen) {
				break
			}
		}
	}
	// Quantize # of namespaces to limit metric cardinality.
	nsCountBucket := ""
	if uniqueNS <= 5 {
		nsCountBucket = strconv.Itoa(uniqueNS)
	} else if uniqueNS <= 10 {
		nsCountBucket = "6-10"
	} else {
		nsCountBucket = "11+"
	}
	metrics.ObserveBinpackingHeterogeneity(instanceType, cpuCount, nsCountBucket, len(podsEquivalenceGroups))
}

func hasNonHostnamePodAntiAffinity(pod *apiv1.Pod) bool {
	if pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAntiAffinity == nil || pod.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, affinityTerm := range pod.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
		if affinityTerm.TopologyKey != apiv1.LabelHostname {
			return true
		}
	}
	return false
}

func podHasNoDynamicStatusResources(pod *apiv1.Pod) bool {
	return len(pod.Status.ContainerStatuses) == 0 &&
		len(pod.Status.InitContainerStatuses) == 0 &&
		pod.Status.AllocatedResources == nil &&
		pod.Status.Resources == nil &&
		len(pod.Status.NodeAllocatableResourceClaimStatuses) == 0 &&
		pod.Status.ExtendedResourceClaimStatus == nil
}

func pegAllPodsEquivalent(pods []*apiv1.Pod) bool {
	if len(pods) <= 1 {
		return true
	}
	p0 := pods[0]
	if p0 == nil || !podHasNoDynamicStatusResources(p0) {
		return false
	}
	for i := 1; i < len(pods); i++ {
		p := pods[i]
		if p == p0 {
			continue
		}
		if p == nil ||
			p.Namespace != p0.Namespace ||
			!podHasNoDynamicStatusResources(p) ||
			!maps.Equal(p.Labels, p0.Labels) ||
			!utils.PodSpecSemanticallyEqualPtr(&p.Spec, &p0.Spec) {
			return false
		}
	}
	return true
}

func shouldUseFastPath(podEquivalenceGroup PodEquivalenceGroup) bool {
	pod := podEquivalenceGroup.Exemplar()
	if pod == nil {
		return false
	}
	if !pegAllPodsEquivalent(podEquivalenceGroup.Pods) {
		return false
	}

	// Fastpath assumes that once a pod failed to schedule on a node, it will never be possible to schedule any more pods on this node.
	// This assumption is not correct in cases of topology spread constraints.
	// Fastpath also assumes that if it was able to schedule pods on a new node, it will be able to then schedule an equal amount of pods on an additional identical new node,
	// which isn't correct in cases of zonal/regional pod anti affinity.
	if pod.Spec.TopologySpreadConstraints != nil || hasNonHostnamePodAntiAffinity(pod) {
		return false
	}

	return true
}

// determineBestPEGToFastpath returns the index of the pod equivalence group that would benefit the most from fastpath binpacking (= largest expected number of (pods - (pods/nodes))
// Simulation complexity is generally O(nodes * pods), and fastpath fully simulates the
// first node, therefore the number of simulations saved would be approximately:
// PodsPerNode * (nodes - 1) = (pods/nodes) * (nodes - 1) = pods - (pods/nodes)
// returns -1 if none of the groups support fastpath binpacking
func determineBestPEGToFastpath(podsEquivalenceGroups []PodEquivalenceGroup, nodeTemplate *framework.NodeInfo) int {
	maxSimulationsSaved := 0
	bestPEGIndex := -1
	for i, peg := range podsEquivalenceGroups {
		if peg.Exemplar() == nil {
			continue
		}
		numNodesByAntiAffinity := 0
		numNodesByCpu := 0
		numNodesByMemory := 0

		if peg.Exemplar().Spec.Affinity != nil && peg.Exemplar().Spec.Affinity.PodAntiAffinity != nil {
			for _, affinityTerm := range peg.Exemplar().Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
				if affinityTerm.TopologyKey == apiv1.LabelHostname && labelSelectorMatches(affinityTerm.LabelSelector, peg.Exemplar().Labels) {
					numNodesByAntiAffinity = len(peg.Pods)
				}
			}
		}
		if len(peg.Exemplar().Spec.Containers) > 0 && peg.Exemplar().Spec.Containers[0].Resources.Requests != nil {
			resourcesRequests := peg.Exemplar().Spec.Containers[0].Resources.Requests
			if resourcesRequests.Cpu() != nil {
				numNodesByCpu = int(math.Ceil(float64(len(peg.Pods)) * resourcesRequests.Cpu().AsApproximateFloat64() / nodeTemplate.Node().Status.Capacity.Cpu().AsApproximateFloat64()))
			}
			if resourcesRequests.Memory() != nil {
				numNodesByMemory = int(math.Ceil(float64(len(peg.Pods)) * resourcesRequests.Memory().AsApproximateFloat64() / nodeTemplate.Node().Status.Capacity.Memory().AsApproximateFloat64()))
			}
		}
		numNodes := max(numNodesByAntiAffinity, numNodesByCpu, numNodesByMemory)

		simulationsSaved := 0
		if numNodes > 0 {
			simulationsSaved = len(peg.Pods) - (len(peg.Pods) / numNodes)
		}
		// In case the score is equal, we still want to take the latest pod group to remain as close to the original pod ordering as possible
		if simulationsSaved >= maxSimulationsSaved && shouldUseFastPath(peg) {
			bestPEGIndex = i
			maxSimulationsSaved = simulationsSaved
		}
	}
	return bestPEGIndex
}

// labelSelectorMatches checks if the given LabelSelector matches the provided podLabels.
func labelSelectorMatches(selector *metav1.LabelSelector, podLabels map[string]string) bool {
	if selector == nil {
		return false
	}
	ls, err := metav1.LabelSelectorAsSelector(selector)
	if err != nil {
		return false
	}
	return ls.Matches(labels.Set(podLabels))
}
