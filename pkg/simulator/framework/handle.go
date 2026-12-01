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
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	apiv1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	ndf "k8s.io/component-helpers/nodedeclaredfeatures"
	resourcehelper "k8s.io/component-helpers/resource"
	v1helper "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/dynamic-resource-allocation/resourceclaim"
	"k8s.io/klog/v2"
	schedulerinterface "k8s.io/kube-scheduler/framework"
	v1apihelper "k8s.io/kubernetes/pkg/apis/core/v1/helper"
	"k8s.io/kubernetes/pkg/features"
	schedulerconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	schedulerconfiglatest "k8s.io/kubernetes/pkg/scheduler/apis/config/latest"
	schedulerconfigvalidation "k8s.io/kubernetes/pkg/scheduler/apis/config/validation"
	schedulerimpl "k8s.io/kubernetes/pkg/scheduler/framework"
	schedulerplugins "k8s.io/kubernetes/pkg/scheduler/framework/plugins"
	schedulerdraplugin "k8s.io/kubernetes/pkg/scheduler/framework/plugins/dynamicresources"
	plfeature "k8s.io/kubernetes/pkg/scheduler/framework/plugins/feature"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/interpodaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/names"
	nodeaffinityplugin "k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeaffinity"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodedeclaredfeatures"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodename"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeports"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/noderesources"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodeunschedulable"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/nodevolumelimits"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/podtopologyspread"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/tainttoleration"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumebinding"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumerestrictions"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/volumezone"
	schedulerframeworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	schedulermetrics "k8s.io/kubernetes/pkg/scheduler/metrics"
	schedutil "k8s.io/kubernetes/pkg/scheduler/util"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/dynamicresources"
)

var (
	initMetricsOnce     sync.Once
	defaultNDFFramework = ndf.DefaultFramework

	// skipStatus is safe to share across PreFilter returns because RunPreFilterPlugins
	// never mutates a Skip status. NEVER share any Filter status singleton because
	// RunFilterPlugins mutates status.SetPlugin(...).
	skipStatus = schedulerinterface.NewStatus(schedulerinterface.Skip)

	unschedulableTaint = apiv1.Taint{
		Key:    apiv1.TaintNodeUnschedulable,
		Effect: apiv1.TaintEffectNoSchedule,
	}

	// Preallocated immutable reason slices for common single-reason failures.
	reasonNodeName             = []string{nodename.ErrReason}
	reasonNodeUnschedulable    = []string{nodeunschedulable.ErrReasonUnschedulable}
	reasonTaintToleration      = []string{"node(s) had untolerated taint(s)"}
	reasonNodeAffinityPod      = []string{nodeaffinityplugin.ErrReasonPod}
	reasonNodeAffinityConflict = []string{"pod affinity terms conflict"}
	reasonTooManyPods          = []string{"Too many pods"}
	reasonInsufficientCPU      = []string{"Insufficient cpu"}
	reasonInsufficientMem      = []string{"Insufficient memory"}
	reasonInsufficientEph      = []string{"Insufficient ephemeral-storage"}
	reasonExistingAntiAffinity = []string{interpodaffinity.ErrReasonExistingAntiAffinityRulesNotMatch}
)

// Handle is meant for interacting with the scheduler framework.
type Handle struct {
	Framework              schedulerimpl.Framework
	NoDRAFramework         schedulerimpl.Framework
	DelegatingLister       *DelegatingSchedulerSharedLister
	NamespaceLister        corelisters.NamespaceLister
	DefaultProfileFastPath bool
	ndfEnabled             bool
	isDefaultNDFRegistry   bool
}

// NewHandle builds a framework Handle based on the provided informers and scheduler config.
func NewHandle(ctx context.Context, informerFactory informers.SharedInformerFactory, schedConfig *schedulerconfig.KubeSchedulerConfiguration, draEnabled bool, csiEnabled bool) (*Handle, error) {
	if schedConfig == nil {
		var err error
		schedConfig, err = schedulerconfiglatest.Default()
		if err != nil {
			return nil, fmt.Errorf("couldn't create scheduler config: %v", err)
		}
	}
	if len(schedConfig.Profiles) != 1 {
		return nil, fmt.Errorf("unexpected scheduler config: expected one scheduler profile only (found %d profiles)", len(schedConfig.Profiles))
	}

	sharedLister := NewDelegatingSchedulerSharedLister()
	nsLister := informerFactory.Core().V1().Namespaces().Lister()
	// Share a single async metrics recorder across Framework and NoDRAFramework so
	// constructing both frameworks does not spawn two independent recorder buffers/goroutines.
	metricsRecorder := schedulermetrics.NewMetricsAsyncRecorder(1000, time.Second, ctx.Done())

	baseOpts := []schedulerframeworkruntime.Option{
		schedulerframeworkruntime.WithInformerFactory(informerFactory),
		schedulerframeworkruntime.WithSnapshotSharedLister(sharedLister),
		schedulerframeworkruntime.WithMetricsRecorder(metricsRecorder),
	}

	// TODO: We should always use sharedLister once this CSINode aware changes in CAS are
	// enabled by default.
	if csiEnabled {
		baseOpts = append(baseOpts, schedulerframeworkruntime.WithSharedCSIManager(sharedLister))
	} else {
		sharedCSIManager := nodevolumelimits.NewCSIManager(informerFactory.Storage().V1().CSINodes().Lister())
		baseOpts = append(baseOpts, schedulerframeworkruntime.WithSharedCSIManager(sharedCSIManager))
	}

	initMetricsOnce.Do(func() {
		schedulermetrics.InitMetrics()
	})

	registry := newFastInTreeRegistry(nsLister, draEnabled)

	var dramgr schedulerinterface.SharedDRAManager
	if draEnabled {
		dramgr = sharedLister
	} else {
		dramgr = dynamicresources.NewNoOpDRAManager()
	}

	opts := append(append([]schedulerframeworkruntime.Option(nil), baseOpts...), schedulerframeworkruntime.WithSharedDRAManager(dramgr))
	fw, err := schedulerframeworkruntime.NewFramework(
		ctx,
		registry,
		&schedConfig.Profiles[0],
		opts...,
	)
	if err != nil {
		return nil, fmt.Errorf("couldn't create scheduler framework; %v", err)
	}

	var noDRAFW schedulerimpl.Framework
	if !draEnabled {
		// When DRA is disabled, fw already uses fastNoDRADynamicResources with NoOpDRAManager,
		// so reusing fw avoids constructing a second full scheduler framework.
		noDRAFW = fw
	} else {
		noDRAOpts := append(append([]schedulerframeworkruntime.Option(nil), baseOpts...), schedulerframeworkruntime.WithSharedDRAManager(dynamicresources.NewNoOpDRAManager()))
		noDRAProfile := profileWithoutDynamicResources(&schedConfig.Profiles[0])
		noDRAFW, err = schedulerframeworkruntime.NewFramework(
			ctx,
			registry,
			noDRAProfile,
			noDRAOpts...,
		)
		if err != nil {
			noDRAFW = fw
		}
	}

	fastPath := isDefaultFastFilterProfile(noDRAFW, &schedConfig.Profiles[0])

	return &Handle{
		Framework:              fw,
		NoDRAFramework:         noDRAFW,
		DelegatingLister:       sharedLister,
		NamespaceLister:        nsLister,
		DefaultProfileFastPath: fastPath,
		ndfEnabled:             utilfeature.DefaultFeatureGate.Enabled(features.NodeDeclaredFeatures),
		isDefaultNDFRegistry:   ndf.DefaultFramework == defaultNDFFramework,
	}, nil
}

const dynamicResourcesPluginName = "DynamicResources"

func profileWithoutDynamicResources(profile *schedulerconfig.KubeSchedulerProfile) *schedulerconfig.KubeSchedulerProfile {
	cloned := profile.DeepCopy()
	removePlugin := func(list []schedulerconfig.Plugin) []schedulerconfig.Plugin {
		if len(list) == 0 {
			return list
		}
		out := list[:0]
		for _, p := range list {
			if p.Name != dynamicResourcesPluginName {
				out = append(out, p)
			}
		}
		return out
	}
	cloned.Plugins.MultiPoint.Enabled = removePlugin(cloned.Plugins.MultiPoint.Enabled)
	cloned.Plugins.PreEnqueue.Enabled = removePlugin(cloned.Plugins.PreEnqueue.Enabled)
	cloned.Plugins.PreFilter.Enabled = removePlugin(cloned.Plugins.PreFilter.Enabled)
	cloned.Plugins.Filter.Enabled = removePlugin(cloned.Plugins.Filter.Enabled)
	cloned.Plugins.PostFilter.Enabled = removePlugin(cloned.Plugins.PostFilter.Enabled)
	cloned.Plugins.PreScore.Enabled = removePlugin(cloned.Plugins.PreScore.Enabled)
	cloned.Plugins.Score.Enabled = removePlugin(cloned.Plugins.Score.Enabled)
	cloned.Plugins.Reserve.Enabled = removePlugin(cloned.Plugins.Reserve.Enabled)
	cloned.Plugins.PreBind.Enabled = removePlugin(cloned.Plugins.PreBind.Enabled)
	for _, p := range cloned.Plugins.MultiPoint.Disabled {
		if p.Name == dynamicResourcesPluginName || p.Name == "*" {
			return cloned
		}
	}
	cloned.Plugins.MultiPoint.Disabled = append(cloned.Plugins.MultiPoint.Disabled, schedulerconfig.Plugin{Name: dynamicResourcesPluginName})
	return cloned
}

var (
	expectedDefaultFilterOrder = []string{
		names.NodeName,
		names.NodeUnschedulable,
		names.TaintToleration,
		names.NodeAffinity,
		names.NodePorts,
		names.NodeResourcesFit,
		names.VolumeRestrictions,
		names.NodeVolumeLimits,
		names.VolumeBinding,
		names.VolumeZone,
		names.PodTopologySpread,
		names.InterPodAffinity,
	}

	knownDefaultPreFilterPlugins = sets.New(
		names.NodeName,
		names.NodeUnschedulable,
		names.TaintToleration,
		names.NodeAffinity,
		names.NodePorts,
		names.NodeResourcesFit,
		names.VolumeRestrictions,
		names.NodeVolumeLimits,
		names.VolumeBinding,
		names.VolumeZone,
		names.PodTopologySpread,
		names.InterPodAffinity,
		names.DynamicResources,
		names.NodeDeclaredFeatures,
	)
)

func isDefaultFastFilterProfile(fw schedulerimpl.Framework, profile *schedulerconfig.KubeSchedulerProfile) bool {
	if fw == nil || profile == nil {
		return false
	}
	listed := fw.ListPlugins()
	if listed == nil {
		return false
	}

	for _, p := range listed.PreFilter.Enabled {
		if !knownDefaultPreFilterPlugins.Has(p.Name) {
			return false
		}
	}

	idx := 0
	for _, p := range listed.Filter.Enabled {
		if p.Name == names.DynamicResources || p.Name == names.NodeDeclaredFeatures {
			if idx != len(expectedDefaultFilterOrder) {
				return false
			}
			continue
		}
		if idx >= len(expectedDefaultFilterOrder) || p.Name != expectedDefaultFilterOrder[idx] {
			return false
		}
		idx++
	}
	if idx != len(expectedDefaultFilterOrder) {
		return false
	}

	for _, pc := range profile.PluginConfig {
		switch pc.Name {
		case names.NodeResourcesFit:
			if pc.Args == nil {
				continue
			}
			args, ok := pc.Args.(*schedulerconfig.NodeResourcesFitArgs)
			if !ok || len(args.IgnoredResources) > 0 || len(args.IgnoredResourceGroups) > 0 {
				return false
			}
		case names.NodeAffinity:
			if pc.Args == nil {
				continue
			}
			args, ok := pc.Args.(*schedulerconfig.NodeAffinityArgs)
			if !ok {
				return false
			}
			if args.AddedAffinity != nil && args.AddedAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
				return false
			}
		case names.PodTopologySpread:
			if pc.Args == nil {
				continue
			}
			args, ok := pc.Args.(*schedulerconfig.PodTopologySpreadArgs)
			if !ok {
				return false
			}
			if args.DefaultingType != schedulerconfig.SystemDefaulting {
				for i := range args.DefaultConstraints {
					if args.DefaultConstraints[i].WhenUnsatisfiable == apiv1.DoNotSchedule {
						return false
					}
				}
			}
		}
	}
	return true
}

// --- Shared Zero-Alloc Pod/Node Inspection Helpers ---

// podHasHostPorts reports whether pod declares any host port on regular containers or
// restartable (sidecar) init containers, mirroring the ports considered by NodePorts.
func podHasHostPorts(pod *apiv1.Pod) bool {
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.RestartPolicy == nil || *c.RestartPolicy != apiv1.ContainerRestartPolicyAlways {
			continue
		}
		for j := range c.Ports {
			if c.Ports[j].HostPort > 0 {
				return true
			}
		}
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		for j := range c.Ports {
			if c.Ports[j].HostPort > 0 {
				return true
			}
		}
	}
	return false
}

func podHasPVC(pod *apiv1.Pod) bool {
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].PersistentVolumeClaim != nil {
			return true
		}
	}
	return false
}

func podNeedsVolumeFilterPlugins(pod *apiv1.Pod) bool {
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.PersistentVolumeClaim != nil ||
			v.Ephemeral != nil ||
			v.GCEPersistentDisk != nil ||
			v.AWSElasticBlockStore != nil ||
			v.RBD != nil ||
			v.ISCSI != nil ||
			v.AzureDisk != nil ||
			v.AzureFile != nil ||
			v.Cinder != nil ||
			v.PortworxVolume != nil ||
			v.VsphereVolume != nil {
			return true
		}
	}
	return false
}

func podHasPVCOrEphemeral(pod *apiv1.Pod) bool {
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.PersistentVolumeClaim != nil || v.Ephemeral != nil {
			return true
		}
	}
	return false
}

func podNeedsVolumeRestrictions(pod *apiv1.Pod) bool {
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.PersistentVolumeClaim != nil ||
			v.GCEPersistentDisk != nil ||
			v.AWSElasticBlockStore != nil ||
			v.RBD != nil ||
			v.ISCSI != nil {
			return true
		}
	}
	return false
}

func podHasDoNotScheduleTopologySpread(pod *apiv1.Pod) bool {
	for i := range pod.Spec.TopologySpreadConstraints {
		if pod.Spec.TopologySpreadConstraints[i].WhenUnsatisfiable == apiv1.DoNotSchedule {
			return true
		}
	}
	return false
}

func podHasRequiredInterPodAffinity(pod *apiv1.Pod) bool {
	aff := pod.Spec.Affinity
	if aff == nil {
		return false
	}
	if aff.PodAffinity != nil && len(aff.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
		return true
	}
	if aff.PodAntiAffinity != nil && len(aff.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution) > 0 {
		return true
	}
	return false
}

func preferredSelectorValid(sel *metav1.LabelSelector) bool {
	if sel == nil {
		return true
	}
	if len(sel.MatchExpressions) > 0 {
		_, err := metav1.LabelSelectorAsSelector(sel)
		return err == nil
	}
	for k, v := range sel.MatchLabels {
		if len(validation.IsQualifiedName(k)) != 0 || len(validation.IsValidLabelValue(v)) != 0 {
			return false
		}
	}
	return true
}

func preferredTermsHaveValidSelectors(terms []apiv1.WeightedPodAffinityTerm) bool {
	for i := range terms {
		t := &terms[i].PodAffinityTerm
		if !preferredSelectorValid(t.LabelSelector) || !preferredSelectorValid(t.NamespaceSelector) {
			return false
		}
	}
	return true
}

// podNeedsInterPodAffinityPreFilter returns true when pod has required inter-pod
// (anti-)affinity terms OR malformed preferred (anti-)affinity selectors that
// upstream schedulerimpl.NewPodInfo rejects during InterPodAffinity.PreFilter.
func podNeedsInterPodAffinityPreFilter(pod *apiv1.Pod) bool {
	if podHasRequiredInterPodAffinity(pod) {
		return true
	}
	aff := pod.Spec.Affinity
	if aff == nil {
		return false
	}
	if aff.PodAffinity != nil && !preferredTermsHaveValidSelectors(aff.PodAffinity.PreferredDuringSchedulingIgnoredDuringExecution) {
		return true
	}
	if aff.PodAntiAffinity != nil && !preferredTermsHaveValidSelectors(aff.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution) {
		return true
	}
	return false
}

// podNeedsNodeDeclaredFeatures checks all features registered in k8s v1.37.1 whose
// InferForScheduling can return true (restartallcontainers, usernamespaceshostnetwork,
// volumebindmountoptions across Containers, InitContainers, and EphemeralContainers).
func podNeedsNodeDeclaredFeatures(pod *apiv1.Pod) bool {
	if pod.Spec.HostNetwork && pod.Spec.HostUsers != nil && !*pod.Spec.HostUsers {
		return true
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		for j := range c.RestartPolicyRules {
			if c.RestartPolicyRules[j].Action == apiv1.ContainerRestartRuleActionRestartAllContainers {
				return true
			}
		}
		for j := range c.VolumeMounts {
			if len(c.VolumeMounts[j].BindMountOptions) > 0 {
				return true
			}
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		for j := range c.RestartPolicyRules {
			if c.RestartPolicyRules[j].Action == apiv1.ContainerRestartRuleActionRestartAllContainers {
				return true
			}
		}
		for j := range c.VolumeMounts {
			if len(c.VolumeMounts[j].BindMountOptions) > 0 {
				return true
			}
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		c := &pod.Spec.EphemeralContainers[i]
		for j := range c.VolumeMounts {
			if len(c.VolumeMounts[j].BindMountOptions) > 0 {
				return true
			}
		}
	}
	return false
}

func hasUntoleratedDoNotScheduleTaint(logger klog.Logger, taints []apiv1.Taint, tolerations []apiv1.Toleration, enableComparisonOperators bool) bool {
	for i := range taints {
		t := &taints[i]
		if t.Effect != apiv1.TaintEffectNoSchedule && t.Effect != apiv1.TaintEffectNoExecute {
			continue
		}
		if !v1helper.TolerationsTolerateTaint(logger, tolerations, t, enableComparisonOperators) {
			return true
		}
	}
	return false
}

func getNamespaceLabels(ctx context.Context, ns string, nsLister corelisters.NamespaceLister) labels.Set {
	if nsLister == nil {
		return nil
	}
	nsObj, err := nsLister.Get(ns)
	if err != nil {
		klog.FromContext(ctx).V(5).Info("getting namespace, assuming empty set of namespace labels", "namespace", ns, "err", err)
		return nil
	}
	return labels.Set(nsObj.Labels)
}

func canUseFastNodeAffinityTerms(req *apiv1.NodeSelector) bool {
	for i := range req.NodeSelectorTerms {
		t := &req.NodeSelectorTerms[i]
		if len(t.MatchFields) > 0 {
			return false
		}
		for j := range t.MatchExpressions {
			e := &t.MatchExpressions[j]
			if len(validation.IsQualifiedName(e.Key)) != 0 {
				return false
			}
			switch e.Operator {
			case apiv1.NodeSelectorOpIn, apiv1.NodeSelectorOpNotIn:
				if len(e.Values) == 0 {
					return false
				}
				for _, v := range e.Values {
					if len(validation.IsValidLabelValue(v)) != 0 {
						return false
					}
				}
			case apiv1.NodeSelectorOpExists, apiv1.NodeSelectorOpDoesNotExist:
				if len(e.Values) != 0 {
					return false
				}
			default:
				return false
			}
		}
	}
	return true
}

func matchFastNodeSelectorTerms(terms []apiv1.NodeSelectorTerm, nodeLabels map[string]string) bool {
	for i := range terms {
		exprs := terms[i].MatchExpressions
		if len(exprs) == 0 {
			continue
		}
		matched := true
		for j := range exprs {
			e := &exprs[j]
			switch e.Operator {
			case apiv1.NodeSelectorOpIn:
				val, ok := nodeLabels[e.Key]
				if !ok || !slices.Contains(e.Values, val) {
					matched = false
				}
			case apiv1.NodeSelectorOpNotIn:
				if val, ok := nodeLabels[e.Key]; ok && slices.Contains(e.Values, val) {
					matched = false
				}
			case apiv1.NodeSelectorOpExists:
				if _, ok := nodeLabels[e.Key]; !ok {
					matched = false
				}
			case apiv1.NodeSelectorOpDoesNotExist:
				if _, ok := nodeLabels[e.Key]; ok {
					matched = false
				}
			}
			if !matched {
				break
			}
		}
		if matched {
			return true
		}
	}
	return false
}

// computeFastPodResourceReqs computes pod scheduling resource requests matching
// noderesources.computePodResourceRequest without allocating v1.ResourceList maps.
// Returns ok=false if the pod uses Overhead, PodLevelResources, DRA node allocatable
// claims, negative quantities, or initContainer scalar resources.
func computeFastPodResourceReqs(pod *apiv1.Pod) (milliCPU, mem, eph int64, scalars map[apiv1.ResourceName]int64, ok bool) {
	if len(pod.Spec.Overhead) > 0 ||
		(pod.Spec.Resources != nil && len(pod.Spec.Resources.Requests) > 0) ||
		len(pod.Status.NodeAllocatableResourceClaimStatuses) > 0 {
		return 0, 0, 0, nil, false
	}

	if len(pod.Spec.Containers) == 1 && len(pod.Spec.InitContainers) == 0 {
		reqs := pod.Spec.Containers[0].Resources.Requests
		n := len(reqs)
		if n == 0 {
			return 0, 0, 0, nil, true
		}
		matched := 0
		if q, exists := reqs[apiv1.ResourceCPU]; exists {
			if q.Sign() < 0 {
				return 0, 0, 0, nil, false
			}
			milliCPU = q.MilliValue()
			matched++
		}
		if q, exists := reqs[apiv1.ResourceMemory]; exists {
			if q.Sign() < 0 {
				return 0, 0, 0, nil, false
			}
			mem = q.Value()
			matched++
		}
		if matched < n {
			if q, exists := reqs[apiv1.ResourceEphemeralStorage]; exists {
				if q.Sign() < 0 {
					return 0, 0, 0, nil, false
				}
				eph = q.Value()
				matched++
			}
		}
		if matched < n {
			for rName, rQuant := range reqs {
				if rName == apiv1.ResourceCPU || rName == apiv1.ResourceMemory || rName == apiv1.ResourceEphemeralStorage {
					continue
				}
				if rQuant.Sign() < 0 {
					return 0, 0, 0, nil, false
				}
				if schedutil.IsScalarResourceName(rName) {
					if v := rQuant.Value(); v > 0 {
						if scalars == nil {
							scalars = make(map[apiv1.ResourceName]int64, 1)
						}
						scalars[rName] += v
					}
				}
			}
		}
		return milliCPU, mem, eph, scalars, true
	}

	var sumCPU, sumMem, sumEph resource.Quantity
	var scalarQuantities map[apiv1.ResourceName]resource.Quantity

	for i := range pod.Spec.Containers {
		reqs := pod.Spec.Containers[i].Resources.Requests
		n := len(reqs)
		if n == 0 {
			continue
		}
		matched := 0
		if q, exists := reqs[apiv1.ResourceCPU]; exists {
			if q.Sign() < 0 {
				return 0, 0, 0, nil, false
			}
			sumCPU.Add(q)
			matched++
		}
		if q, exists := reqs[apiv1.ResourceMemory]; exists {
			if q.Sign() < 0 {
				return 0, 0, 0, nil, false
			}
			sumMem.Add(q)
			matched++
		}
		if matched < n {
			if q, exists := reqs[apiv1.ResourceEphemeralStorage]; exists {
				if q.Sign() < 0 {
					return 0, 0, 0, nil, false
				}
				sumEph.Add(q)
				matched++
			}
		}
		if matched < n {
			for rName, rQuant := range reqs {
				if rName == apiv1.ResourceCPU || rName == apiv1.ResourceMemory || rName == apiv1.ResourceEphemeralStorage {
					continue
				}
				if rQuant.Sign() < 0 {
					return 0, 0, 0, nil, false
				}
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
	}

	if len(pod.Spec.InitContainers) > 0 {
		var restartableCPU, restartableMem, restartableEph resource.Quantity
		var maxInitCPU, maxInitMem, maxInitEph resource.Quantity

		for i := range pod.Spec.InitContainers {
			c := &pod.Spec.InitContainers[i]
			var cCPU, cMem, cEph resource.Quantity
			var hasCPU, hasMem, hasEph bool
			reqs := c.Resources.Requests
			n := len(reqs)
			if n > 0 {
				matched := 0
				if q, exists := reqs[apiv1.ResourceCPU]; exists {
					if q.Sign() < 0 {
						return 0, 0, 0, nil, false
					}
					hasCPU = true
					cCPU = q
					matched++
				}
				if q, exists := reqs[apiv1.ResourceMemory]; exists {
					if q.Sign() < 0 {
						return 0, 0, 0, nil, false
					}
					hasMem = true
					cMem = q
					matched++
				}
				if matched < n {
					if q, exists := reqs[apiv1.ResourceEphemeralStorage]; exists {
						if q.Sign() < 0 {
							return 0, 0, 0, nil, false
						}
						hasEph = true
						cEph = q
						matched++
					}
				}
				if matched < n {
					for rName, rQuant := range reqs {
						if rName == apiv1.ResourceCPU || rName == apiv1.ResourceMemory || rName == apiv1.ResourceEphemeralStorage {
							continue
						}
						if rQuant.Sign() < 0 {
							return 0, 0, 0, nil, false
						}
						if schedutil.IsScalarResourceName(rName) {
							return 0, 0, 0, nil, false
						}
					}
				}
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
	}

	if len(scalarQuantities) > 0 {
		scalars = make(map[apiv1.ResourceName]int64, len(scalarQuantities))
		for rName, rQuant := range scalarQuantities {
			if v := rQuant.Value(); v > 0 {
				scalars[rName] = v
			}
		}
	}
	return sumCPU.MilliValue(), sumMem.Value(), sumEph.Value(), scalars, true
}

// --- Tier-2 Direct Fast Filter Path for Default Scheduler Profile ---

type fastTopologyPair struct {
	key   string
	value string
}

type fastLabelKV struct {
	key string
	val string
}

// FastPodFilterState holds pod-level PreFilter state for the direct default-profile fast path.
type FastPodFilterState struct {
	pod                       *apiv1.Pod
	hasNodeNameRestrict       bool
	singleNodeName            string
	allowedNodeNames          sets.Set[string]
	preFilterNodeFilterPlugin string
	preFilterErrPlugin        string
	preFilterErrReasons       []string

	toleratesUnschedulable   bool
	enableTaintComparisonOps bool

	hasNodeSelector      bool
	nodeSelectorLen      int
	nodeSelectorInline   [2]fastLabelKV
	nodeSelectorOverflow []fastLabelKV
	hasNodeAffinity      bool
	fastNodeAffTerms     []apiv1.NodeSelectorTerm
	lazyNodeAffinity     *nodeaffinity.LazyErrorNodeSelector

	reqCPU     int64
	reqMem     int64
	reqEph     int64
	reqScalars map[apiv1.ResourceName]int64
	hasAnyReq  bool

	existingAntiAffinityBlocked map[fastTopologyPair]struct{}
	blockedHostNodeNames        map[string]struct{}
}

// Reset clears all populated fields and drops references to pods, slices, and maps so
// reused instances never retain garbage or leak state across scheduling cycles, while
// avoiding full-struct write-barrier zeroing when optional fields were untouched.
func (s *FastPodFilterState) Reset() {
	if s.pod == nil && !s.hasNodeNameRestrict && s.preFilterErrPlugin == "" && !s.hasNodeSelector && !s.hasNodeAffinity && !s.hasAnyReq && s.reqScalars == nil && s.existingAntiAffinityBlocked == nil && s.blockedHostNodeNames == nil {
		return
	}
	s.pod = nil
	if s.hasNodeNameRestrict {
		s.hasNodeNameRestrict = false
		s.singleNodeName = ""
		s.allowedNodeNames = nil
		s.preFilterNodeFilterPlugin = ""
	}
	if s.preFilterErrPlugin != "" {
		s.preFilterErrPlugin = ""
		s.preFilterErrReasons = nil
	}
	s.toleratesUnschedulable = false
	s.enableTaintComparisonOps = false
	if s.hasNodeSelector {
		s.hasNodeSelector = false
		if s.nodeSelectorLen <= len(s.nodeSelectorInline) {
			for i := 0; i < s.nodeSelectorLen; i++ {
				s.nodeSelectorInline[i] = fastLabelKV{}
			}
		} else {
			s.nodeSelectorOverflow = nil
		}
		s.nodeSelectorLen = 0
	}
	if s.nodeSelectorOverflow != nil {
		s.nodeSelectorOverflow = nil
	}
	if s.hasNodeAffinity {
		s.hasNodeAffinity = false
		s.fastNodeAffTerms = nil
		s.lazyNodeAffinity = nil
	}
	if s.hasAnyReq {
		s.reqCPU = 0
		s.reqMem = 0
		s.reqEph = 0
		s.hasAnyReq = false
	}
	if s.reqScalars != nil {
		s.reqScalars = nil
	}
	if s.existingAntiAffinityBlocked != nil {
		s.existingAntiAffinityBlocked = nil
	}
	if s.blockedHostNodeNames != nil {
		s.blockedHostNodeNames = nil
	}
}

// PreFilterError returns non-empty plugin name and reasons if PreFilter itself failed.
func (s *FastPodFilterState) PreFilterError() (string, []string) {
	return s.preFilterErrPlugin, s.preFilterErrReasons
}

// AllNodes reports whether PreFilter left all nodes eligible.
func (s *FastPodFilterState) AllNodes() bool {
	return !s.hasNodeNameRestrict
}

// IsEmptyNodeNames reports whether PreFilter restricted candidate nodes to an empty set.
func (s *FastPodFilterState) IsEmptyNodeNames() bool {
	return s.hasNodeNameRestrict && s.singleNodeName == "" && len(s.allowedNodeNames) == 0
}

// NodeNameAllowed reports whether nodeName passed PreFilter's NodeNames restriction.
func (s *FastPodFilterState) NodeNameAllowed(nodeName string) bool {
	if !s.hasNodeNameRestrict {
		return true
	}
	if s.singleNodeName != "" {
		return nodeName == s.singleNodeName
	}
	return s.allowedNodeNames.Has(nodeName)
}

// SmallNodeNamesCount returns the number of restricted node names, or -1 if unrestricted.
func (s *FastPodFilterState) SmallNodeNamesCount() int {
	if !s.hasNodeNameRestrict {
		return -1
	}
	if s.singleNodeName != "" {
		return 1
	}
	return len(s.allowedNodeNames)
}

// SingleNodeName returns the single restricted node name when SmallNodeNamesCount() == 1.
func (s *FastPodFilterState) SingleNodeName() string {
	return s.singleNodeName
}

// AllowedNodeNames returns the set of allowed node names when SmallNodeNamesCount() > 1.
func (s *FastPodFilterState) AllowedNodeNames() sets.Set[string] {
	return s.allowedNodeNames
}

// PreFilterNodeFilterPlugin returns the plugin name(s) that filtered out nodes in PreFilter.
func (s *FastPodFilterState) PreFilterNodeFilterPlugin() string {
	return s.preFilterNodeFilterPlugin
}

func isPodResizeDeferred(pod *apiv1.Pod) bool {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == apiv1.PodResizePending {
			return pod.Status.Conditions[i].Reason == apiv1.PodReasonDeferred
		}
	}
	return false
}

func podHasComparisonToleration(tolerations []apiv1.Toleration) bool {
	for i := range tolerations {
		op := tolerations[i].Operator
		if op == apiv1.TolerationOpLt || op == apiv1.TolerationOpGt {
			return true
		}
	}
	return false
}

// PrepareFastFilter attempts to build a direct zero-framework PreFilter state for pod.
// Returns (state, true) when the pod is eligible for the direct default-profile fast path,
// or (_, false) when callers should execute the full scheduler framework instead.
func (h *Handle) PrepareFastFilter(ctx context.Context, pod *apiv1.Pod, sharedLister schedulerinterface.SharedLister, draEnabled bool, hasDeviceClasses bool) (FastPodFilterState, bool) {
	var st FastPodFilterState
	ok := h.PrepareFastFilterInto(ctx, pod, sharedLister, draEnabled, hasDeviceClasses, &st)
	return st, ok
}

// PrepareFastFilterInto populates dst in place with a direct zero-framework PreFilter state for pod.
// Using a caller-owned destination struct avoids per-pod heap escape when worker goroutines read it.
func (h *Handle) PrepareFastFilterInto(ctx context.Context, pod *apiv1.Pod, sharedLister schedulerinterface.SharedLister, draEnabled bool, hasDeviceClasses bool, dst *FastPodFilterState) bool {
	dst.Reset()
	if !h.DefaultProfileFastPath {
		return false
	}
	if (pod.Spec.NodeName != "" || isPodResizeDeferred(pod)) && utilfeature.DefaultFeatureGate.Enabled(features.InPlacePodVerticalScalingSchedulerPreemption) {
		return false
	}
	if len(pod.Spec.ResourceClaims) > 0 ||
		len(pod.Status.NodeAllocatableResourceClaimStatuses) > 0 ||
		pod.Status.ExtendedResourceClaimStatus != nil {
		return false
	}
	if podHasDoNotScheduleTopologySpread(pod) ||
		podNeedsInterPodAffinityPreFilter(pod) ||
		podHasHostPorts(pod) ||
		podNeedsVolumeFilterPlugins(pod) ||
		(h.ndfEnabled && (!h.isDefaultNDFRegistry || podNeedsNodeDeclaredFeatures(pod))) {
		return false
	}

	reqCPU, reqMem, reqEph, reqScalars, ok := computeFastPodResourceReqs(pod)
	if !ok {
		return false
	}
	if len(reqScalars) > 0 && draEnabled && hasDeviceClasses {
		return false
	}

	dst.pod = pod
	dst.reqCPU = reqCPU
	dst.reqMem = reqMem
	dst.reqEph = reqEph
	dst.reqScalars = reqScalars
	dst.hasAnyReq = reqCPU > 0 || reqMem > 0 || reqEph > 0 || len(reqScalars) > 0

	// NodeName + NodeAffinity PreFilter semantics (exact parity with upstream order).
	nodeNameRestricted := pod.Spec.NodeName != ""
	var affNodeNames sets.Set[string]
	nodeAffRestricted := false

	if n := len(pod.Spec.NodeSelector); n > 0 {
		dst.hasNodeSelector = true
		dst.nodeSelectorLen = n
		if n <= len(dst.nodeSelectorInline) {
			idx := 0
			for k, v := range pod.Spec.NodeSelector {
				dst.nodeSelectorInline[idx] = fastLabelKV{key: k, val: v}
				idx++
			}
		} else {
			dst.nodeSelectorOverflow = make([]fastLabelKV, 0, n)
			for k, v := range pod.Spec.NodeSelector {
				dst.nodeSelectorOverflow = append(dst.nodeSelectorOverflow, fastLabelKV{key: k, val: v})
			}
		}
	}
	if pod.Spec.Affinity != nil &&
		pod.Spec.Affinity.NodeAffinity != nil &&
		pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		req := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		dst.hasNodeAffinity = true

		if len(req.NodeSelectorTerms) > 0 {
			var nodeNames sets.Set[string]
			allTermsHaveNameField := true
			for _, t := range req.NodeSelectorTerms {
				var termNodeNames sets.Set[string]
				for _, r := range t.MatchFields {
					if r.Key == metav1.ObjectNameField && r.Operator == apiv1.NodeSelectorOpIn {
						s := sets.New(r.Values...)
						if termNodeNames == nil {
							termNodeNames = s
						} else {
							termNodeNames = termNodeNames.Intersection(s)
						}
					}
				}
				if termNodeNames == nil {
					allTermsHaveNameField = false
					break
				}
				nodeNames = nodeNames.Union(termNodeNames)
			}
			if allTermsHaveNameField {
				if nodeNames != nil && len(nodeNames) == 0 {
					dst.preFilterErrPlugin = names.NodeAffinity
					dst.preFilterErrReasons = reasonNodeAffinityConflict
					return true
				}
				if len(nodeNames) > 0 {
					affNodeNames = nodeNames
					nodeAffRestricted = true
				}
			}
		}

		if canUseFastNodeAffinityTerms(req) {
			dst.fastNodeAffTerms = req.NodeSelectorTerms
		} else {
			dst.lazyNodeAffinity = nodeaffinity.NewLazyErrorNodeSelector(req)
		}
	}

	switch {
	case nodeNameRestricted && nodeAffRestricted:
		dst.hasNodeNameRestrict = true
		dst.preFilterNodeFilterPlugin = names.NodeName + ", " + names.NodeAffinity
		if affNodeNames.Has(pod.Spec.NodeName) {
			dst.singleNodeName = pod.Spec.NodeName
		}
	case nodeNameRestricted:
		dst.hasNodeNameRestrict = true
		dst.singleNodeName = pod.Spec.NodeName
		dst.preFilterNodeFilterPlugin = names.NodeName
	case nodeAffRestricted:
		dst.hasNodeNameRestrict = true
		dst.preFilterNodeFilterPlugin = names.NodeAffinity
		if len(affNodeNames) == 1 {
			for name := range affNodeNames {
				dst.singleNodeName = name
			}
		} else {
			dst.allowedNodeNames = affNodeNames
		}
	}

	dst.enableTaintComparisonOps = podHasComparisonToleration(pod.Spec.Tolerations) && utilfeature.DefaultFeatureGate.Enabled(features.TaintTolerationComparisonOperators)
	if len(pod.Spec.Tolerations) > 0 {
		dst.toleratesUnschedulable = v1helper.TolerationsTolerateTaint(klog.FromContext(ctx), pod.Spec.Tolerations, &unschedulableTaint, dst.enableTaintComparisonOps)
	}

	// InterPodAffinity PreFilter for existing pods' required anti-affinity rules.
	nodesWithReqAnti, err := sharedLister.NodeInfos().HavePodsWithRequiredAntiAffinityList()
	if err != nil {
		dst.Reset()
		return false
	}
	if len(nodesWithReqAnti) > 0 {
		hostnameFastPath := utilfeature.DefaultFeatureGate.Enabled(features.InterPodAffinityHostnameFastPath)
		var nsLabels labels.Set
		nsLabelsLoaded := false
		for _, ni := range nodesWithReqAnti {
			node := ni.Node()
			for _, existingPodInfo := range ni.GetPodsWithRequiredAntiAffinity() {
				for _, term := range existingPodInfo.GetRequiredAntiAffinityTerms() {
					if !nsLabelsLoaded && term.NamespaceSelector != labels.Nothing() && !term.NamespaceSelector.Empty() {
						nsLabels = getNamespaceLabels(ctx, pod.Namespace, h.NamespaceLister)
						nsLabelsLoaded = true
					}
					if term.Matches(pod, nsLabels) {
						if hostnameFastPath && term.TopologyKey == apiv1.LabelHostname {
							if _, ok := node.Labels[apiv1.LabelHostname]; ok {
								if dst.blockedHostNodeNames == nil {
									dst.blockedHostNodeNames = make(map[string]struct{}, 4)
								}
								dst.blockedHostNodeNames[node.Name] = struct{}{}
							}
						} else if val, ok := node.Labels[term.TopologyKey]; ok {
							if dst.existingAntiAffinityBlocked == nil {
								dst.existingAntiAffinityBlocked = make(map[fastTopologyPair]struct{}, 4)
							}
							dst.existingAntiAffinityBlocked[fastTopologyPair{key: term.TopologyKey, value: val}] = struct{}{}
						}
					}
				}
			}
		}
	}

	return true
}

func (s *FastPodFilterState) matchNodeAffinity(node *apiv1.Node) bool {
	if s.hasNodeSelector {
		nodeLabels := node.Labels
		if s.nodeSelectorLen <= len(s.nodeSelectorInline) {
			for i := 0; i < s.nodeSelectorLen; i++ {
				kv := s.nodeSelectorInline[i]
				if nv, ok := nodeLabels[kv.key]; !ok || nv != kv.val {
					return false
				}
			}
		} else {
			for i := range s.nodeSelectorOverflow {
				kv := s.nodeSelectorOverflow[i]
				if nv, ok := nodeLabels[kv.key]; !ok || nv != kv.val {
					return false
				}
			}
		}
	}
	if s.hasNodeAffinity {
		if s.lazyNodeAffinity != nil {
			if ok, _ := s.lazyNodeAffinity.Match(node); !ok {
				return false
			}
		} else if !matchFastNodeSelectorTerms(s.fastNodeAffTerms, node.Labels) {
			return false
		}
	}
	return true
}

func (s *FastPodFilterState) matchExistingAntiAffinity(node *apiv1.Node) bool {
	if len(s.existingAntiAffinityBlocked) > 0 {
		for k, v := range node.Labels {
			if _, blocked := s.existingAntiAffinityBlocked[fastTopologyPair{key: k, value: v}]; blocked {
				return false
			}
		}
	}
	if len(s.blockedHostNodeNames) > 0 {
		if _, blocked := s.blockedHostNodeNames[node.Name]; blocked {
			return false
		}
	}
	return true
}

// EvalFastFilterNode evaluates all active default Filter plugins for nodeInfo with
// zero heap allocations, short-circuiting on the first failing predicate.
func (s *FastPodFilterState) EvalFastFilterNode(logger klog.Logger, nodeInfo *NodeInfo) bool {
	node := nodeInfo.Node()
	if s.pod.Spec.NodeName != "" && s.pod.Spec.NodeName != node.Name {
		return false
	}
	if node.Spec.Unschedulable && !s.toleratesUnschedulable {
		return false
	}
	if len(node.Spec.Taints) > 0 && hasUntoleratedDoNotScheduleTaint(logger, node.Spec.Taints, s.pod.Spec.Tolerations, s.enableTaintComparisonOps) {
		return false
	}
	if (s.hasNodeSelector || s.hasNodeAffinity) && !s.matchNodeAffinity(node) {
		return false
	}
	alloc := nodeInfo.Allocatable
	if len(nodeInfo.NodeInfo.Pods)+1 > alloc.AllowedPodNumber {
		return false
	}
	if s.hasAnyReq {
		req := nodeInfo.Requested
		if s.reqCPU > 0 && s.reqCPU > alloc.MilliCPU-req.MilliCPU {
			return false
		}
		if s.reqMem > 0 && s.reqMem > alloc.Memory-req.Memory {
			return false
		}
		if s.reqEph > 0 && s.reqEph > alloc.EphemeralStorage-req.EphemeralStorage {
			return false
		}
		if len(s.reqScalars) > 0 {
			for rName, rQuant := range s.reqScalars {
				if rQuant > alloc.ScalarResources[rName]-req.ScalarResources[rName] {
					return false
				}
			}
		}
	}
	if !s.matchExistingAntiAffinity(node) {
		return false
	}
	return true
}

// EvalFastFilterNodeStatus evaluates all active default Filter plugins in exact default order,
// returning the first failing plugin name and complete reason list matching upstream k8s.
func (s *FastPodFilterState) EvalFastFilterNodeStatus(logger klog.Logger, nodeInfo *NodeInfo) (string, []string, bool) {
	node := nodeInfo.Node()
	if s.pod.Spec.NodeName != "" && s.pod.Spec.NodeName != node.Name {
		return names.NodeName, reasonNodeName, false
	}
	if node.Spec.Unschedulable && !s.toleratesUnschedulable {
		return names.NodeUnschedulable, reasonNodeUnschedulable, false
	}
	if len(node.Spec.Taints) > 0 && hasUntoleratedDoNotScheduleTaint(logger, node.Spec.Taints, s.pod.Spec.Tolerations, s.enableTaintComparisonOps) {
		return names.TaintToleration, reasonTaintToleration, false
	}
	if (s.hasNodeSelector || s.hasNodeAffinity) && !s.matchNodeAffinity(node) {
		return names.NodeAffinity, reasonNodeAffinityPod, false
	}

	// NodeResourcesFit collects all insufficient resource reasons in exact upstream order.
	alloc := nodeInfo.Allocatable
	tooManyPods := len(nodeInfo.NodeInfo.Pods)+1 > alloc.AllowedPodNumber
	var failCPU, failMem, failEph bool
	var scalarReasons []string
	if s.hasAnyReq {
		req := nodeInfo.Requested
		failCPU = s.reqCPU > 0 && s.reqCPU > alloc.MilliCPU-req.MilliCPU
		failMem = s.reqMem > 0 && s.reqMem > alloc.Memory-req.Memory
		failEph = s.reqEph > 0 && s.reqEph > alloc.EphemeralStorage-req.EphemeralStorage
		for rName, rQuant := range s.reqScalars {
			if rQuant > alloc.ScalarResources[rName]-req.ScalarResources[rName] {
				scalarReasons = append(scalarReasons, fmt.Sprintf("Insufficient %v", rName))
			}
		}
	}
	if tooManyPods || failCPU || failMem || failEph || len(scalarReasons) > 0 {
		failCount := len(scalarReasons)
		if tooManyPods {
			failCount++
		}
		if failCPU {
			failCount++
		}
		if failMem {
			failCount++
		}
		if failEph {
			failCount++
		}
		if failCount == 1 {
			switch {
			case tooManyPods:
				return names.NodeResourcesFit, reasonTooManyPods, false
			case failCPU:
				return names.NodeResourcesFit, reasonInsufficientCPU, false
			case failMem:
				return names.NodeResourcesFit, reasonInsufficientMem, false
			case failEph:
				return names.NodeResourcesFit, reasonInsufficientEph, false
			default:
				return names.NodeResourcesFit, scalarReasons, false
			}
		}
		reasons := make([]string, 0, failCount)
		if tooManyPods {
			reasons = append(reasons, "Too many pods")
		}
		if failCPU {
			reasons = append(reasons, "Insufficient cpu")
		}
		if failMem {
			reasons = append(reasons, "Insufficient memory")
		}
		if failEph {
			reasons = append(reasons, "Insufficient ephemeral-storage")
		}
		reasons = append(reasons, scalarReasons...)
		return names.NodeResourcesFit, reasons, false
	}

	if !s.matchExistingAntiAffinity(node) {
		return names.InterPodAffinity, reasonExistingAntiAffinity, false
	}
	return "", nil, true
}

// --- Tier-1 Zero-Alloc Plugin Wrappers for Fallback / Custom Scheduler Profiles ---

const fastNodeResourcesFitStateKey schedulerinterface.StateKey = "FastPreFilter" + names.NodeResourcesFit

type fastNodeResourcesFitState struct {
	milliCPU  int64
	memory    int64
	ephemeral int64
	scalars   map[apiv1.ResourceName]int64
	hasAnyReq bool
}

func (s *fastNodeResourcesFitState) Clone() schedulerinterface.StateData {
	return s
}

type fastNodeResourcesFit struct {
	*noderesources.Fit
	handle                   schedulerinterface.Handle
	ignoredResources         sets.Set[string]
	ignoredResourceGroups    sets.Set[string]
	enableDRAExtended        bool
	enableIPVSPreemption     bool
	enablePodLevelResources  bool
	enableDRANodeAllocatable bool
}

func (f *fastNodeResourcesFit) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !f.enableIPVSPreemption && !f.enableDRANodeAllocatable {
		if reqCPU, reqMem, reqEph, reqScalars, ok := computeFastPodResourceReqs(pod); ok {
			cycleState.Write(fastNodeResourcesFitStateKey, &fastNodeResourcesFitState{
				milliCPU:  reqCPU,
				memory:    reqMem,
				ephemeral: reqEph,
				scalars:   reqScalars,
				hasAnyReq: reqCPU > 0 || reqMem > 0 || reqEph > 0 || len(reqScalars) > 0,
			})
			return nil, nil
		}
	}
	return f.Fit.PreFilter(ctx, cycleState, pod, nodes)
}

func (f *fastNodeResourcesFit) Filter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodeInfo schedulerinterface.NodeInfo) *schedulerinterface.Status {
	raw, err := cycleState.Read(fastNodeResourcesFitStateKey)
	if err != nil {
		return f.Fit.Filter(ctx, cycleState, pod, nodeInfo)
	}
	s, ok := raw.(*fastNodeResourcesFitState)
	if !ok {
		return f.Fit.Filter(ctx, cycleState, pod, nodeInfo)
	}

	alloc := nodeInfo.GetAllocatable()
	tooManyPods := len(nodeInfo.GetPods())+1 > alloc.GetAllowedPodNumber()
	if !s.hasAnyReq {
		if tooManyPods {
			return schedulerinterface.NewStatus(schedulerinterface.Unschedulable, "Too many pods")
		}
		return nil
	}

	req := nodeInfo.GetRequested()
	failCPU := s.milliCPU > 0 && s.milliCPU > alloc.GetMilliCPU()-req.GetMilliCPU()
	failMem := s.memory > 0 && s.memory > alloc.GetMemory()-req.GetMemory()
	failEph := s.ephemeral > 0 && s.ephemeral > alloc.GetEphemeralStorage()-req.GetEphemeralStorage()

	unresolvable := (failCPU && s.milliCPU > alloc.GetMilliCPU()) ||
		(failMem && s.memory > alloc.GetMemory()) ||
		(failEph && s.ephemeral > alloc.GetEphemeralStorage())

	var scalarReasons []string
	if len(s.scalars) > 0 {
		allocScalars := alloc.GetScalarResources()
		reqScalars := req.GetScalarResources()
		var draManager schedulerinterface.SharedDRAManager
		if f.enableDRAExtended && f.handle != nil {
			draManager = f.handle.SharedDRAManager()
		}
		for rName, rQuant := range s.scalars {
			if rQuant == 0 {
				continue
			}
			if v1apihelper.IsExtendedResourceName(rName) {
				var rNamePrefix string
				if len(f.ignoredResourceGroups) > 0 {
					if idx := strings.IndexByte(string(rName), '/'); idx >= 0 {
						rNamePrefix = string(rName)[:idx]
					}
				}
				if f.ignoredResources.Has(string(rName)) || f.ignoredResourceGroups.Has(rNamePrefix) {
					continue
				}
			}
			allocVal := allocScalars[rName]
			if f.enableDRAExtended && allocVal == 0 && draManager != nil {
				if draManager.DeviceClassResolver().GetDeviceClass(rName) != nil {
					continue
				}
			}
			if rQuant > allocVal-reqScalars[rName] {
				scalarReasons = append(scalarReasons, fmt.Sprintf("Insufficient %v", rName))
				if rQuant > allocVal {
					unresolvable = true
				}
			}
		}
	}

	if !tooManyPods && !failCPU && !failMem && !failEph && len(scalarReasons) == 0 {
		return nil
	}

	statusCode := schedulerinterface.Unschedulable
	if unresolvable {
		statusCode = schedulerinterface.UnschedulableAndUnresolvable
	}
	reasons := make([]string, 0, 4+len(scalarReasons))
	if tooManyPods {
		reasons = append(reasons, "Too many pods")
	}
	if failCPU {
		reasons = append(reasons, "Insufficient cpu")
	}
	if failMem {
		reasons = append(reasons, "Insufficient memory")
	}
	if failEph {
		reasons = append(reasons, "Insufficient ephemeral-storage")
	}
	reasons = append(reasons, scalarReasons...)
	return schedulerinterface.NewStatus(statusCode, reasons...)
}

type fastTaintToleration struct {
	*tainttoleration.TaintToleration
	enableComparisonOps  bool
	enableIPVSPreemption bool
}

func (f *fastTaintToleration) Filter(ctx context.Context, state schedulerinterface.CycleState, pod *apiv1.Pod, nodeInfo schedulerinterface.NodeInfo) *schedulerinterface.Status {
	if f.enableIPVSPreemption {
		return f.TaintToleration.Filter(ctx, state, pod, nodeInfo)
	}
	node := nodeInfo.Node()
	if len(node.Spec.Taints) == 0 {
		return nil
	}
	if !hasUntoleratedDoNotScheduleTaint(klog.FromContext(ctx), node.Spec.Taints, pod.Spec.Tolerations, f.enableComparisonOps) {
		return nil
	}
	return schedulerinterface.NewStatus(schedulerinterface.UnschedulableAndUnresolvable, "node(s) had untolerated taint(s)")
}

type fastInterPodAffinity struct {
	*interpodaffinity.InterPodAffinity
	sharedLister         schedulerinterface.SharedLister
	nsLister             corelisters.NamespaceLister
	enableIPVSPreemption bool
}

func (f *fastInterPodAffinity) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, allNodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !f.enableIPVSPreemption && !podNeedsInterPodAffinityPreFilter(pod) {
		nodesWithReqAnti, err := f.sharedLister.NodeInfos().HavePodsWithRequiredAntiAffinityList()
		if err == nil {
			if len(nodesWithReqAnti) == 0 {
				return nil, skipStatus
			}
			var nsLabels labels.Set
			nsLabelsLoaded := false
			anyMatch := false
		outer:
			for _, ni := range nodesWithReqAnti {
				for _, existingPodInfo := range ni.GetPodsWithRequiredAntiAffinity() {
					for _, term := range existingPodInfo.GetRequiredAntiAffinityTerms() {
						if !nsLabelsLoaded && term.NamespaceSelector != labels.Nothing() && !term.NamespaceSelector.Empty() {
							nsLabels = getNamespaceLabels(ctx, pod.Namespace, f.nsLister)
							nsLabelsLoaded = true
						}
						if term.Matches(pod, nsLabels) {
							anyMatch = true
							break outer
						}
					}
				}
			}
			if !anyMatch {
				return nil, skipStatus
			}
		}
	}
	return f.InterPodAffinity.PreFilter(ctx, cycleState, pod, allNodes)
}

type fastVolumeBinding struct {
	*volumebinding.VolumeBinding
}

func (f *fastVolumeBinding) PreFilter(ctx context.Context, state schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !podHasPVCOrEphemeral(pod) {
		return nil, skipStatus
	}
	return f.VolumeBinding.PreFilter(ctx, state, pod, nodes)
}

func (f *fastVolumeBinding) Reserve(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodeName string) *schedulerinterface.Status {
	if !podHasPVCOrEphemeral(pod) {
		return nil
	}
	return f.VolumeBinding.Reserve(ctx, cs, pod, nodeName)
}

func (f *fastVolumeBinding) Unreserve(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodeName string) {
	if !podHasPVCOrEphemeral(pod) {
		return
	}
	f.VolumeBinding.Unreserve(ctx, cs, pod, nodeName)
}

func (f *fastVolumeBinding) PreBindPreFlight(ctx context.Context, state schedulerinterface.CycleState, pod *apiv1.Pod, nodeName string) (*schedulerinterface.PreBindPreFlightResult, *schedulerinterface.Status) {
	if !podHasPVCOrEphemeral(pod) {
		return &schedulerinterface.PreBindPreFlightResult{AllowParallel: true}, skipStatus
	}
	return f.VolumeBinding.PreBindPreFlight(ctx, state, pod, nodeName)
}

func (f *fastVolumeBinding) PreBind(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodeName string) *schedulerinterface.Status {
	if !podHasPVCOrEphemeral(pod) {
		return nil
	}
	return f.VolumeBinding.PreBind(ctx, cs, pod, nodeName)
}

func (f *fastVolumeBinding) PreScore(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) *schedulerinterface.Status {
	if !podHasPVCOrEphemeral(pod) {
		return skipStatus
	}
	return f.VolumeBinding.PreScore(ctx, cs, pod, nodes)
}

func (f *fastVolumeBinding) Score(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodeInfo schedulerinterface.NodeInfo) (int64, *schedulerinterface.Status) {
	if !podHasPVCOrEphemeral(pod) {
		return 0, nil
	}
	return f.VolumeBinding.Score(ctx, cs, pod, nodeInfo)
}

type fastVolumeRestrictions struct {
	*volumerestrictions.VolumeRestrictions
}

func (f *fastVolumeRestrictions) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !podNeedsVolumeRestrictions(pod) {
		return nil, skipStatus
	}
	return f.VolumeRestrictions.PreFilter(ctx, cycleState, pod, nodes)
}

type fastVolumeZone struct {
	*volumezone.VolumeZone
}

func (f *fastVolumeZone) PreFilter(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !podHasPVC(pod) {
		return nil, skipStatus
	}
	return f.VolumeZone.PreFilter(ctx, cs, pod, nodes)
}

type fastNodeVolumeLimits struct {
	*nodevolumelimits.CSILimits
}

func (f *fastNodeVolumeLimits) PreFilter(ctx context.Context, cs schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !podNeedsVolumeFilterPlugins(pod) {
		return nil, skipStatus
	}
	return f.CSILimits.PreFilter(ctx, cs, pod, nodes)
}

type fastNodePorts struct {
	*nodeports.NodePorts
}

func (f *fastNodePorts) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !podHasHostPorts(pod) {
		return nil, skipStatus
	}
	return f.NodePorts.PreFilter(ctx, cycleState, pod, nodes)
}

type fastNodeAffinity struct {
	*nodeaffinityplugin.NodeAffinity
	hasAddedRequiredAffinity bool
}

func (f *fastNodeAffinity) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !f.hasAddedRequiredAffinity &&
		len(pod.Spec.NodeSelector) == 0 &&
		(pod.Spec.Affinity == nil ||
			pod.Spec.Affinity.NodeAffinity == nil ||
			pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil) {
		return nil, skipStatus
	}
	return f.NodeAffinity.PreFilter(ctx, cycleState, pod, nodes)
}

type fastPodTopologySpread struct {
	*podtopologyspread.PodTopologySpread
	hasHardDefaultConstraints bool
}

func (f *fastPodTopologySpread) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if !f.hasHardDefaultConstraints && !podHasDoNotScheduleTopologySpread(pod) {
		return nil, skipStatus
	}
	return f.PodTopologySpread.PreFilter(ctx, cycleState, pod, nodes)
}

type fastNodeDeclaredFeatures struct {
	*nodedeclaredfeatures.NodeDeclaredFeatures
	isDefaultRegistry bool
}

func (f *fastNodeDeclaredFeatures) PreFilter(ctx context.Context, cycleState schedulerinterface.CycleState, pod *apiv1.Pod, nodes []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if f.isDefaultRegistry && !podNeedsNodeDeclaredFeatures(pod) {
		return nil, skipStatus
	}
	return f.NodeDeclaredFeatures.PreFilter(ctx, cycleState, pod, nodes)
}

type fastNoDRADynamicResources struct {
	enabled    bool
	fts        plfeature.Features
	draManager schedulerinterface.SharedDRAManager
}

var (
	_ schedulerinterface.PreEnqueuePlugin         = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.PreFilterPlugin          = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.FilterPlugin             = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.PostFilterPlugin         = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.PodGroupPostFilterPlugin = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.ScorePlugin              = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.ScoreExtensions          = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.ReservePlugin            = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.PreBindPlugin            = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.SignPlugin               = (*fastNoDRADynamicResources)(nil)
	_ schedulerinterface.EnqueueExtensions        = (*fastNoDRADynamicResources)(nil)
)

func (f *fastNoDRADynamicResources) Name() string {
	return names.DynamicResources
}

func (f *fastNoDRADynamicResources) checkPodResourceClaims(pod *apiv1.Pod) error {
	for i := range pod.Spec.ResourceClaims {
		claimName, _, err := resourceclaim.Name(pod, &pod.Spec.ResourceClaims[i])
		if err != nil {
			return err
		}
		if claimName == nil {
			continue
		}
		if _, err := f.draManager.ResourceClaims().Get(pod.Namespace, *claimName); err != nil {
			return err
		}
	}
	return nil
}

func (f *fastNoDRADynamicResources) PreEnqueue(_ context.Context, pod *apiv1.Pod) *schedulerinterface.Status {
	if !f.enabled {
		return nil
	}
	if err := f.checkPodResourceClaims(pod); err != nil {
		return schedulerinterface.NewStatus(schedulerinterface.UnschedulableAndUnresolvable, err.Error())
	}
	return nil
}

func (f *fastNoDRADynamicResources) PreFilter(_ context.Context, _ schedulerinterface.CycleState, pod *apiv1.Pod, _ []schedulerinterface.NodeInfo) (*schedulerinterface.PreFilterResult, *schedulerinterface.Status) {
	if f.fts.EnableInPlacePodVerticalScalingSchedulerPreemption && resourcehelper.IsPodResizeDeferred(pod) {
		return nil, skipStatus
	}
	if !f.enabled {
		return nil, skipStatus
	}
	if err := f.checkPodResourceClaims(pod); err != nil {
		return nil, schedulerinterface.NewStatus(schedulerinterface.UnschedulableAndUnresolvable, err.Error())
	}
	return nil, skipStatus
}

func (f *fastNoDRADynamicResources) PreFilterExtensions() schedulerinterface.PreFilterExtensions {
	return nil
}

func (f *fastNoDRADynamicResources) Filter(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ schedulerinterface.NodeInfo) *schedulerinterface.Status {
	return nil
}

func (f *fastNoDRADynamicResources) PostFilter(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ schedulerinterface.NodeToStatusReader) (*schedulerinterface.PostFilterResult, *schedulerinterface.Status) {
	return nil, schedulerinterface.NewStatus(schedulerinterface.Unschedulable)
}

func (f *fastNoDRADynamicResources) PodGroupPostFilter(_ context.Context, _ schedulerinterface.PodGroupCycleState, _ schedulerinterface.PodGroupInfo, _ schedulerinterface.PodGroupSchedulingFunc) (*schedulerinterface.PodGroupPostFilterResult, *schedulerinterface.Status) {
	return nil, schedulerinterface.NewStatus(schedulerinterface.Unschedulable)
}

func (f *fastNoDRADynamicResources) Score(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ schedulerinterface.NodeInfo) (int64, *schedulerinterface.Status) {
	return 0, nil
}

func (f *fastNoDRADynamicResources) ScoreExtensions() schedulerinterface.ScoreExtensions {
	return f
}

func (f *fastNoDRADynamicResources) NormalizeScore(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ schedulerinterface.NodeScoreList) *schedulerinterface.Status {
	return nil
}

func (f *fastNoDRADynamicResources) Reserve(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ string) *schedulerinterface.Status {
	return nil
}

func (f *fastNoDRADynamicResources) Unreserve(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ string) {
}

func (f *fastNoDRADynamicResources) PreBindPreFlight(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ string) (*schedulerinterface.PreBindPreFlightResult, *schedulerinterface.Status) {
	return &schedulerinterface.PreBindPreFlightResult{AllowParallel: true}, skipStatus
}

func (f *fastNoDRADynamicResources) PreBind(_ context.Context, _ schedulerinterface.CycleState, _ *apiv1.Pod, _ string) *schedulerinterface.Status {
	return nil
}

func (f *fastNoDRADynamicResources) SignPod(_ context.Context, pod *apiv1.Pod) ([]schedulerinterface.SignFragment, *schedulerinterface.Status) {
	if len(pod.Spec.ResourceClaims) > 0 {
		return nil, schedulerinterface.NewStatus(schedulerinterface.Unschedulable, "pods with dra resource claims are not signable")
	}
	return nil, nil
}

func (f *fastNoDRADynamicResources) EventsToRegister(_ context.Context) ([]schedulerinterface.ClusterEventWithHint, error) {
	if !f.enabled {
		return nil, nil
	}
	return []schedulerinterface.ClusterEventWithHint{
		{Event: schedulerinterface.ClusterEvent{Resource: schedulerinterface.Node, ActionType: schedulerinterface.Add | schedulerinterface.UpdateNodeLabel | schedulerinterface.UpdateNodeAllocatable}},
		{Event: schedulerinterface.ClusterEvent{Resource: schedulerinterface.ResourceClaim, ActionType: schedulerinterface.Add | schedulerinterface.Update | schedulerinterface.Delete}},
		{Event: schedulerinterface.ClusterEvent{Resource: schedulerinterface.TargetPod, ActionType: schedulerinterface.UpdatePodGeneratedResourceClaim}},
		{Event: schedulerinterface.ClusterEvent{Resource: schedulerinterface.DeviceClass, ActionType: schedulerinterface.Add | schedulerinterface.Update}},
		{Event: schedulerinterface.ClusterEvent{Resource: schedulerinterface.ResourceSlice, ActionType: schedulerinterface.Add | schedulerinterface.Update}},
	}, nil
}

func newFastInTreeRegistry(nsLister corelisters.NamespaceLister, draEnabled bool) schedulerframeworkruntime.Registry {
	registry := schedulerplugins.NewInTreeRegistry()
	fts := plfeature.NewSchedulerFeaturesFromGates(utilfeature.DefaultFeatureGate)

	registry[noderesources.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		fitFts := fts
		if !draEnabled {
			fitFts.EnableDRAExtendedResource = false
		}
		pl, err := noderesources.NewFit(ctx, plArgs, fh, fitFts)
		if err != nil {
			return nil, err
		}
		fit, ok := pl.(*noderesources.Fit)
		if !ok {
			return pl, nil
		}
		args, _ := plArgs.(*schedulerconfig.NodeResourcesFitArgs)
		var ignoredRes, ignoredGroups sets.Set[string]
		if args != nil {
			ignoredRes = sets.New(args.IgnoredResources...)
			ignoredGroups = sets.New(args.IgnoredResourceGroups...)
		}
		return &fastNodeResourcesFit{
			Fit:                      fit,
			handle:                   fh,
			ignoredResources:         ignoredRes,
			ignoredResourceGroups:    ignoredGroups,
			enableDRAExtended:        fitFts.EnableDRAExtendedResource,
			enableIPVSPreemption:     fitFts.EnableInPlacePodVerticalScalingSchedulerPreemption,
			enablePodLevelResources:  fitFts.EnablePodLevelResources,
			enableDRANodeAllocatable: fitFts.EnableDRANodeAllocatableResources,
		}, nil
	}

	if !draEnabled {
		registry[schedulerdraplugin.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
			if !fts.EnableDynamicResourceAllocation {
				return schedulerdraplugin.New(ctx, plArgs, fh, fts)
			}
			args, ok := plArgs.(*schedulerconfig.DynamicResourcesArgs)
			if !ok {
				return nil, fmt.Errorf("got args of type %T, want *DynamicResourcesArgs", plArgs)
			}
			if err := schedulerconfigvalidation.ValidateDynamicResourcesArgs(nil, args, fts); err != nil {
				return nil, err
			}
			// Eagerly register the pods informer just like upstream dynamicresources.New,
			// while skipping its unused CEL compiler cache and pod claim indexer.
			_ = fh.SharedInformerFactory().Core().V1().Pods().Informer()
			return &fastNoDRADynamicResources{
				enabled:    true,
				fts:        fts,
				draManager: fh.SharedDRAManager(),
			}, nil
		}
	}

	registry[tainttoleration.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := tainttoleration.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		tt, ok := pl.(*tainttoleration.TaintToleration)
		if !ok {
			return pl, nil
		}
		return &fastTaintToleration{
			TaintToleration:      tt,
			enableComparisonOps:  fts.EnableTaintTolerationComparisonOperators,
			enableIPVSPreemption: fts.EnableInPlacePodVerticalScalingSchedulerPreemption,
		}, nil
	}

	registry[interpodaffinity.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := interpodaffinity.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		ipa, ok := pl.(*interpodaffinity.InterPodAffinity)
		if !ok {
			return pl, nil
		}
		return &fastInterPodAffinity{
			InterPodAffinity:     ipa,
			sharedLister:         fh.SnapshotSharedLister(),
			nsLister:             nsLister,
			enableIPVSPreemption: fts.EnableInPlacePodVerticalScalingSchedulerPreemption,
		}, nil
	}

	registry[volumebinding.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := volumebinding.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		vb, ok := pl.(*volumebinding.VolumeBinding)
		if !ok {
			return pl, nil
		}
		return &fastVolumeBinding{VolumeBinding: vb}, nil
	}

	registry[volumerestrictions.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := volumerestrictions.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		vr, ok := pl.(*volumerestrictions.VolumeRestrictions)
		if !ok {
			return pl, nil
		}
		return &fastVolumeRestrictions{VolumeRestrictions: vr}, nil
	}

	registry[volumezone.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := volumezone.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		vz, ok := pl.(*volumezone.VolumeZone)
		if !ok {
			return pl, nil
		}
		return &fastVolumeZone{VolumeZone: vz}, nil
	}

	registry[nodevolumelimits.CSIName] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := nodevolumelimits.NewCSI(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		csi, ok := pl.(*nodevolumelimits.CSILimits)
		if !ok {
			return pl, nil
		}
		return &fastNodeVolumeLimits{CSILimits: csi}, nil
	}

	registry[nodeports.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := nodeports.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		np, ok := pl.(*nodeports.NodePorts)
		if !ok {
			return pl, nil
		}
		return &fastNodePorts{NodePorts: np}, nil
	}

	registry[nodeaffinityplugin.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := nodeaffinityplugin.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		na, ok := pl.(*nodeaffinityplugin.NodeAffinity)
		if !ok {
			return pl, nil
		}
		hasAdded := false
		if args, ok := plArgs.(*schedulerconfig.NodeAffinityArgs); ok && args != nil && args.AddedAffinity != nil && args.AddedAffinity.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			hasAdded = true
		}
		return &fastNodeAffinity{
			NodeAffinity:             na,
			hasAddedRequiredAffinity: hasAdded,
		}, nil
	}

	registry[podtopologyspread.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := podtopologyspread.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		pts, ok := pl.(*podtopologyspread.PodTopologySpread)
		if !ok {
			return pl, nil
		}
		hasHardDefaults := false
		if args, ok := plArgs.(*schedulerconfig.PodTopologySpreadArgs); ok && args != nil && args.DefaultingType != schedulerconfig.SystemDefaulting {
			for i := range args.DefaultConstraints {
				if args.DefaultConstraints[i].WhenUnsatisfiable == apiv1.DoNotSchedule {
					hasHardDefaults = true
					break
				}
			}
		}
		return &fastPodTopologySpread{
			PodTopologySpread:         pts,
			hasHardDefaultConstraints: hasHardDefaults,
		}, nil
	}

	registry[nodedeclaredfeatures.Name] = func(ctx context.Context, plArgs runtime.Object, fh schedulerinterface.Handle) (schedulerinterface.Plugin, error) {
		pl, err := nodedeclaredfeatures.New(ctx, plArgs, fh, fts)
		if err != nil {
			return nil, err
		}
		ndfPlugin, ok := pl.(*nodedeclaredfeatures.NodeDeclaredFeatures)
		if !ok {
			return pl, nil
		}
		return &fastNodeDeclaredFeatures{
			NodeDeclaredFeatures: ndfPlugin,
			isDefaultRegistry:    ndf.DefaultFramework == defaultNDFFramework,
		}, nil
	}

	return registry
}
