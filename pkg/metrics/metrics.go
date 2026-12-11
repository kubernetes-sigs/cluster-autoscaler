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

package metrics

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/simulator"

	"k8s.io/component-base/metrics/legacyregistry"
	_ "k8s.io/component-base/metrics/prometheus/restclient" // for client-go metrics registration
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/gpu"

	k8smetrics "k8s.io/component-base/metrics"
	klog "k8s.io/klog/v2"
)

// NodeScaleDownReason describes reason for removing node
type NodeScaleDownReason string

// FailedScaleUpReason describes reason of failed scale-up
type FailedScaleUpReason string

// FunctionLabel is a name of Cluster Autoscaler operation for which
// we measure duration
type FunctionLabel string

// NodeGroupType describes node group relation to CA
type NodeGroupType string

// PodEvictionResult describes result of the pod eviction attempt
type PodEvictionResult string

// NodeDeletionReason describes why Cluster Autoscaler attempted to delete a node
type NodeDeletionReason string

// NodeDeletionResult describes result of the node deletion attempt
type NodeDeletionResult string

const (
	caNamespace           = "cluster_autoscaler"
	readyLabel            = "ready"
	unreadyLabel          = "unready"
	startingLabel         = "notStarted"
	suspendedLabel        = "suspended"
	unregisteredLabel     = "unregistered"
	longUnregisteredLabel = "longUnregistered"

	// Underutilized node was removed because of low utilization
	Underutilized NodeScaleDownReason = "underutilized"
	// Empty node was removed
	Empty NodeScaleDownReason = "empty"
	// Unready node was removed
	Unready NodeScaleDownReason = "unready"

	// CloudProviderError caused scale-up to fail
	CloudProviderError FailedScaleUpReason = "cloudProviderError"
	// APIError caused scale-up to fail
	APIError FailedScaleUpReason = "apiCallError"
	// Timeout was encountered when trying to scale-up
	Timeout FailedScaleUpReason = "timeout"

	// DirectionScaleDown is the direction of skipped scaling event when scaling in (shrinking)
	DirectionScaleDown string = "down"
	// DirectionScaleUp is the direction of skipped scaling event when scaling out (growing)
	DirectionScaleUp string = "up"

	// CpuResourceLimit minimum or maximum reached, check the direction label to determine min or max
	CpuResourceLimit string = "CpuResourceLimit"
	// MemoryResourceLimit minimum or maximum reached, check the direction label to determine min or max
	MemoryResourceLimit string = "MemoryResourceLimit"

	// autoscaledGroup is managed by CA
	autoscaledGroup NodeGroupType = "autoscaled"
	// autoprovisionedGroup have been created by CA (Node Autoprovisioning),
	// is currently autoscaled and can be removed by CA if it's no longer needed
	autoprovisionedGroup NodeGroupType = "autoprovisioned"

	// LogLongDurationThreshold defines the duration after which long function
	// duration will be logged (in addition to being counted in metric).
	// This is meant to help find unexpectedly long function execution times for
	// debugging purposes.
	LogLongDurationThreshold = 5 * time.Second
	// PodEvictionSucceed means creation of the pod eviction object succeed
	PodEvictionSucceed PodEvictionResult = "succeeded"
	// PodEvictionFailed means creation of the pod eviction object failed
	PodEvictionFailed PodEvictionResult = "failed"

	// NodeDeletionReasonScaleDown means the node was deleted by the scale-down pipeline
	NodeDeletionReasonScaleDown NodeDeletionReason = "scale_down"
	// NodeDeletionReasonCreateErrors means the node was deleted because it failed to be created
	NodeDeletionReasonCreateErrors NodeDeletionReason = "create_errors"
	// NodeDeletionReasonOldUnregistered means the node was deleted because it did not register in time
	NodeDeletionReasonOldUnregistered NodeDeletionReason = "old_unregistered"

	// NodeDeletionSucceeded means the node deletion request succeeded
	NodeDeletionSucceeded NodeDeletionResult = "succeeded"
	// NodeDeletionFailed means the node deletion request failed
	NodeDeletionFailed NodeDeletionResult = "failed"

	gpuNodeMetricsDeprecatedVersion = "1.36.0"
	// nodeDeletionMetricsDeprecatedVersion is the version in which metrics superseded
	// by nodes_deleted_total were deprecated. They are scheduled for removal in 1.38.
	nodeDeletionMetricsDeprecatedVersion = "1.37.0"
)

// Names of Cluster Autoscaler operations
const (
	ScaleDown                  FunctionLabel = "scaleDown"
	ScaleDownNodeDeletion      FunctionLabel = "scaleDown:nodeDeletion"
	ScaleDownSoftTaintUnneeded FunctionLabel = "scaleDown:softTaintUnneeded"
	ScaleUp                    FunctionLabel = "scaleUp"
	BuildPodEquivalenceGroups  FunctionLabel = "scaleUp:buildPodEquivalenceGroups"
	SkipNodeGroupSimulation    FunctionLabel = "scaleUp:skippedNodeGroupsSimulation"
	UnevaluatedNodeGroupsSim   FunctionLabel = "scaleUp:unevaluatedNodeGroupsSimulation"
	Estimate                   FunctionLabel = "scaleUp:estimate"
	FindUnneeded               FunctionLabel = "findUnneeded"
	UpdateState                FunctionLabel = "updateClusterState"
	FilterOutSchedulable       FunctionLabel = "filterOutSchedulable"
	CloudProviderRefresh       FunctionLabel = "cloudProviderRefresh"
	Main                       FunctionLabel = "main"
	MainSuccessful             FunctionLabel = "mainSuccessful"
	Poll                       FunctionLabel = "poll"
	Reconfigure                FunctionLabel = "reconfigure"
	Autoscaling                FunctionLabel = "autoscaling"
	LoopWait                   FunctionLabel = "loopWait"
	BulkListAllGceInstances    FunctionLabel = "bulkListInstances:listAllInstances"
	BulkListMigInstances       FunctionLabel = "bulkListInstances:listMigInstances"
)

// TimeoutType identifies a timeout which made Cluster Autoscaler degrade gracefully.
type TimeoutType string

const (
	// BinpackingTimeout means that binpacking was cut short because it exceeded the maximum binpacking time.
	BinpackingTimeout TimeoutType = "binpacking"
	// ScaleUpReportingSimulationTimeout means that the simulations run only to report the scale-up
	// status (e.g. for node groups not evaluated during binpacking or for skipped node groups) were
	// cut short because they exceeded their maximum duration.
	ScaleUpReportingSimulationTimeout TimeoutType = "scale_up_reporting_simulation"
	// SchedulablePodGroupsTimeout means that computing schedulable pod groups for a node group
	// exceeded its maximum duration, so only the pod equivalence groups evaluated before were used:
	// in the binpacking phase for the scale-up, in the reporting phase for reporting.
	SchedulablePodGroupsTimeout TimeoutType = "schedulable_pod_groups"
)

// OperationPhase identifies a phase of an operation, e.g. of a scale-up.
type OperationPhase string

const (
	// BinpackingPhase is the scale-up phase of binpacking, including computing schedulable pod groups for the node groups it
	// reaches and their similar node groups, or for all node groups upfront if lazy computation is
	// disabled.
	BinpackingPhase OperationPhase = "binpacking"
	// ReportingPhase is the scale-up phase of simulations after binpacking which only serve reporting
	// the scale-up status, for node groups not evaluated during binpacking and for skipped node groups.
	ReportingPhase OperationPhase = "reporting"
)

// ResourceMismatchType mismatch type discovered when comparing DRA resources
type ResourceMismatchType string

const (
	// ResourceMismatchTypeMissing mismatch type reported when resource pool is
	// present on the template node, but missing on the real node
	ResourceMismatchTypeMissing ResourceMismatchType = "missing"
	// ResourceMismatchTypeExtra mismatch type reported when resource pool is
	// present on the real node, but missing on the template one
	ResourceMismatchTypeExtra ResourceMismatchType = "extra"
	// ResourceMismatchTypeMismatch mismatch type reported when matching resource
	// pool was found, but they have certain differences
	ResourceMismatchTypeMismatch ResourceMismatchType = "mismatch"
	// ResourceMismatchTypeUnknown mismatch type which we are not able to categorize,
	// usually would indicate metric implementation level errors
	ResourceMismatchTypeUnknown ResourceMismatchType = "unknown"
)

type caMetrics struct {
	registry k8smetrics.KubeRegistry

	clusterSafeToAutoscale *k8smetrics.Gauge
	nodesCount             *k8smetrics.GaugeVec
	nodeGroupsCount        *k8smetrics.GaugeVec
	unschedulablePodsCount *k8smetrics.GaugeVec
	maxNodesCount          *k8smetrics.Gauge
	cpuCurrentCores        *k8smetrics.Gauge
	cpuLimitsCores         *k8smetrics.GaugeVec
	memoryCurrentBytes     *k8smetrics.Gauge
	memoryLimitsBytes      *k8smetrics.GaugeVec
	nodesGroupMinNodes     *k8smetrics.GaugeVec
	nodesGroupMaxNodes     *k8smetrics.GaugeVec
	nodesGroupTargetSize   *k8smetrics.GaugeVec
	nodesGroupHealthiness  *k8smetrics.GaugeVec
	nodeGroupBackOffStatus *k8smetrics.GaugeVec
	skippedPodsCounts      *k8smetrics.GaugeVec
	nodesCountPerNodeGroup *k8smetrics.GaugeVec

	// Metrics related to autoscaler execution
	lastActivity            *k8smetrics.GaugeVec
	functionDuration        *k8smetrics.HistogramVec
	functionDurationSummary *k8smetrics.SummaryVec //nolint:staticcheck // SA1019: function_duration_quantile_seconds is exported as a summary.
	pendingNodeDeletions    *k8smetrics.Gauge

	// Metrics related to autoscaler operations
	errorsCount                      *k8smetrics.CounterVec
	scaleUpCount                     *k8smetrics.CounterVec
	gpuScaleUpCount                  *k8smetrics.CounterVec
	failedScaleUpCount               *k8smetrics.CounterVec
	failedNodeCreationCount          *k8smetrics.CounterVec
	failedGPUScaleUpCount            *k8smetrics.CounterVec
	scaleDownCount                   *k8smetrics.CounterVec
	gpuScaleDownCount                *k8smetrics.CounterVec
	evictionsCount                   *k8smetrics.CounterVec
	unneededNodesCount               *k8smetrics.Gauge
	unremovableNodesCount            *k8smetrics.GaugeVec
	scaleDownInCooldown              *k8smetrics.Gauge
	oldUnregisteredNodesRemovedCount *k8smetrics.Counter
	nodeDeletionCount                *k8smetrics.CounterVec
	overflowingControllersCount      *k8smetrics.Gauge
	skippedScaleEventsCount          *k8smetrics.CounterVec
	nodeGroupCreationCount           *k8smetrics.CounterVec
	nodeGroupDeletionCount           *k8smetrics.CounterVec
	nodeTaintsCount                  *k8smetrics.GaugeVec
	inconsistentInstancesMigsCount   *k8smetrics.Gauge
	binpackingHeterogeneity          *k8smetrics.HistogramVec
	timeoutsCount                    *k8smetrics.CounterVec
	schedulablePodGroupsEvaluations  *k8smetrics.HistogramVec
	maxNodeSkipEvalDurationSeconds   *k8smetrics.Gauge
	scaleDownNodeRemovalLatency      *k8smetrics.HistogramVec

	// Metrics related to autoscaler prediction correctness
	nodeTemplateResourcesMismatch *k8smetrics.GaugeVec
}

func newCaMetrics() *caMetrics {
	return &caMetrics{
		/**** Metrics related to cluster state ****/
		clusterSafeToAutoscale: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "cluster_safe_to_autoscale",
				Help:      "Whether or not cluster is healthy enough for autoscaling. 1 if it is, 0 otherwise.",
			},
		),

		nodesCount: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "nodes_count",
				Help:      "Number of nodes in cluster.",
			}, []string{"state"},
		),

		nodeGroupsCount: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_groups_count",
				Help:      "Number of node groups managed by CA.",
			}, []string{"node_group_type"},
		),

		// Unschedulable pod count can be from scheduler-marked-unschedulable pods or not-yet-processed pods (unknown)
		unschedulablePodsCount: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "unschedulable_pods_count",
				Help:      "Number of unschedulable pods in the cluster.",
			}, []string{"type"},
		),

		maxNodesCount: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "max_nodes_count",
				Help:      "Maximum number of nodes in all node groups",
			},
		),

		cpuCurrentCores: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "cluster_cpu_current_cores",
				Help:      "Current number of cores in the cluster, minus deleting nodes.",
			},
		),

		cpuLimitsCores: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "cpu_limits_cores",
				Help:      "Minimum and maximum number of cores in the cluster.",
			}, []string{"direction"},
		),

		memoryCurrentBytes: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "cluster_memory_current_bytes",
				Help:      "Current number of bytes of memory in the cluster, minus deleting nodes.",
			},
		),

		memoryLimitsBytes: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "memory_limits_bytes",
				Help:      "Minimum and maximum number of bytes of memory in cluster.",
			}, []string{"direction"},
		),

		nodesGroupMinNodes: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_group_min_count",
				Help:      "Minimum number of nodes in the node group",
			}, []string{"node_group"},
		),

		nodesGroupMaxNodes: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_group_max_count",
				Help:      "Maximum number of nodes in the node group",
			}, []string{"node_group"},
		),

		nodesGroupTargetSize: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_group_target_count",
				Help:      "Target number of nodes in the node group by CA.",
			}, []string{"node_group"},
		),

		nodesGroupHealthiness: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_group_healthiness",
				Help:      "Whether or not node group is healthy enough for autoscaling. 1 if it is, 0 otherwise.",
			}, []string{"node_group"},
		),

		nodeGroupBackOffStatus: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_group_backoff_status",
				Help:      "Whether or not node group is backoff for not autoscaling. 1 if it is, 0 otherwise.",
			}, []string{"node_group", "reason"},
		),

		nodesCountPerNodeGroup: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "nodes_count_per_node_group",
				Help:      "Number of nodes per node groups in cluster.",
			}, []string{"state", "node_group"},
		),

		/**** Metrics related to autoscaler execution ****/
		lastActivity: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "last_activity",
				Help:      "Last time certain part of CA logic executed.",
			}, []string{"activity"},
		),

		functionDuration: k8smetrics.NewHistogramVec(
			&k8smetrics.HistogramOpts{
				Namespace: caNamespace,
				Name:      "function_duration_seconds",
				Help:      "Time taken by various parts of CA main loop.",
				Buckets:   k8smetrics.ExponentialBucketsRange(0.1, 1800.0, 150),
			}, []string{"function"},
		),

		//nolint:staticcheck // SA1019: function_duration_quantile_seconds is exported as a summary.
		functionDurationSummary: k8smetrics.NewSummaryVec(
			&k8smetrics.SummaryOpts{
				Namespace: caNamespace,
				Name:      "function_duration_quantile_seconds",
				Help:      "Quantiles of time taken by various parts of CA main loop.",
				MaxAge:    time.Hour,
			}, []string{"function"},
		),

		pendingNodeDeletions: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "pending_node_deletions",
				Help:      "Number of nodes that haven't been removed or aborted after finished scale-down phase.",
			},
		),

		/**** Metrics related to autoscaler operations ****/
		errorsCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "errors_total",
				Help:      "The number of CA loops failed due to an error.",
			}, []string{"type"},
		),

		scaleUpCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "scaled_up_nodes_total",
				Help:      "Number of nodes added by CA.",
			}, []string{"gpu_resource_name", "gpu_name", "dra_drivers"},
		),

		gpuScaleUpCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace:         caNamespace,
				Name:              "scaled_up_gpu_nodes_total",
				Help:              "Number of GPU nodes added by CA, by GPU name.",
				DeprecatedVersion: gpuNodeMetricsDeprecatedVersion,
			}, []string{"gpu_resource_name", "gpu_name"},
		),

		failedScaleUpCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "failed_scale_ups_total",
				Help:      "Number of times scale-up operation has failed.",
			}, []string{"reason", "gpu_resource_name", "gpu_name", "dra_drivers"},
		),

		failedNodeCreationCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "failed_node_creations_total",
				Help:      "Number of nodes which failed to be added by CA.",
			}, []string{"reason"},
		),

		failedGPUScaleUpCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace:         caNamespace,
				Name:              "failed_gpu_scale_ups_total",
				Help:              "Number of times scale-up operation has failed.",
				DeprecatedVersion: gpuNodeMetricsDeprecatedVersion,
			}, []string{"reason", "gpu_resource_name", "gpu_name"},
		),

		scaleDownCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "scaled_down_nodes_total",
				Help:      "Number of nodes removed by CA.",
			}, []string{"reason", "gpu_resource_name", "gpu_name", "dra_drivers"},
		),

		gpuScaleDownCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace:         caNamespace,
				Name:              "scaled_down_gpu_nodes_total",
				Help:              "Number of GPU nodes removed by CA, by reason and GPU name.",
				DeprecatedVersion: gpuNodeMetricsDeprecatedVersion,
			}, []string{"reason", "gpu_resource_name", "gpu_name"},
		),

		evictionsCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "evicted_pods_total",
				Help:      "Number of pods evicted by CA",
			}, []string{"eviction_result"},
		),

		unneededNodesCount: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "unneeded_nodes_count",
				Help:      "Number of nodes currently considered unneeded by CA.",
			},
		),

		unremovableNodesCount: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "unremovable_nodes_count",
				Help:      "Number of nodes currently considered unremovable by CA.",
			},
			[]string{"reason"},
		),

		scaleDownInCooldown: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "scale_down_in_cooldown",
				Help:      "Whether or not the scale down is in cooldown. 1 if its, 0 otherwise.",
			},
		),

		oldUnregisteredNodesRemovedCount: k8smetrics.NewCounter(
			&k8smetrics.CounterOpts{
				Namespace:         caNamespace,
				Name:              "old_unregistered_nodes_removed_count",
				Help:              "Number of unregistered nodes removed by CA. Superseded by nodes_deleted_total with reason=old_unregistered.",
				DeprecatedVersion: nodeDeletionMetricsDeprecatedVersion,
			},
		),

		nodeDeletionCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "nodes_deleted_total",
				Help:      "Number of nodes CA attempted to delete, by reason and result.",
			}, []string{"reason", "result"},
		),

		overflowingControllersCount: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "overflowing_controllers_count",
				Help:      "Number of controllers that own a large set of heterogenous pods, preventing CA from treating these pods as equivalent.",
			},
		),

		skippedScaleEventsCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "skipped_scale_events_count",
				Help:      "Count of scaling events that the CA has chosen to skip.",
			},
			[]string{"direction", "reason"},
		),

		nodeGroupCreationCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "created_node_groups_total",
				Help:      "Number of node groups created by Node Autoprovisioning.",
			},
			[]string{"group_type"},
		),

		nodeGroupDeletionCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "deleted_node_groups_total",
				Help:      "Number of node groups deleted by Node Autoprovisioning.",
			},
			[]string{"group_type"},
		),

		nodeTaintsCount: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "node_taints_count",
				Help:      "Number of taints per type used in the cluster.",
			},
			[]string{"type"},
		),

		inconsistentInstancesMigsCount: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "inconsistent_instances_migs_count",
				Help:      "Number of migs where instance count according to InstanceGroupManagers.List() differs from the results of Instances.List(). This can happen when some instances are abandoned or a user edits instance 'created-by' metadata.",
			},
		),

		binpackingHeterogeneity: k8smetrics.NewHistogramVec(
			&k8smetrics.HistogramOpts{
				Namespace: caNamespace,
				Name:      "binpacking_heterogeneity",
				Help:      "Number of groups of equivalent pods being processed as a part of the same binpacking simulation.",
				Buckets: []float64{
					1, 2, 3, 4, 6, 8,
					10, 12, 16, 20, 25, 30, 40, 60, 80,
					100, 120, 160, 200, 250, 300, 400, 600, 800,
					1000, 1200, 1600, 2000, 2500, 3000, 4000, 6000, 8000,
					10000, 12000, 16000, 20000, 25000, 30000, 40000,
				},
			}, []string{"instance_type", "cpu_count", "namespace_count"},
		),

		timeoutsCount: k8smetrics.NewCounterVec(
			&k8smetrics.CounterOpts{
				Namespace: caNamespace,
				Name:      "timeouts_total",
				Help:      "Number of times Cluster Autoscaler degraded gracefully because an operation exceeded its maximum duration, per timeout type and phase.",
			}, []string{"type", "phase"},
		),

		schedulablePodGroupsEvaluations: k8smetrics.NewHistogramVec(
			&k8smetrics.HistogramOpts{
				Namespace: caNamespace,
				Name:      "scale_up_schedulable_pod_groups_node_group_evaluations",
				Help:      "Number of node groups for which schedulable pod groups were fully computed in a single scale-up, per phase. In the reporting phase node groups are only evaluated for the pod groups which binpacking did not evaluate them for.",
				Buckets:   []float64{0, 1, 2, 5, 10, 20, 40, 60, 80, 100, 150, 200, 300, 400, 600, 800, 1000, 1500, 2000, 3000, 5000, 7500, 10000, 15000, 20000},
			}, []string{"phase"},
		),

		maxNodeSkipEvalDurationSeconds: k8smetrics.NewGauge(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "max_node_skip_eval_duration_seconds",
				Help:      "Maximum evaluation time of a node being skipped during ScaleDown.",
			},
		),

		scaleDownNodeRemovalLatency: k8smetrics.NewHistogramVec(
			&k8smetrics.HistogramOpts{
				Namespace: caNamespace,
				Name:      "node_removal_latency_seconds",
				Help:      "Latency from when an unneeded node is eligible for scale down until it is removed (deleted=true) or it became needed again (deleted=false). The 'delay_reason' label indicates the technical bottleneck that delayed the scale-down ('none' if not delayed). The 'scaledown_reason' label indicates whether the node was 'empty' or 'underutilized'.",
				Buckets:   []float64{5, 10, 20, 30, 60, 90, 120, 180, 240, 300, 420, 600, 900, 1200, 1800, 2700, 3600}, // 5s → 60min
			}, []string{"deleted", "delay_reason", "scaledown_reason"},
		),

		nodeTemplateResourcesMismatch: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "dra_node_template_resources_mismatch",
				Help:      "Count of resource mismatches between ready nodes and node templates",
			}, []string{"driver", "mismatch_type"},
		),

		skippedPodsCounts: k8smetrics.NewGaugeVec(
			&k8smetrics.GaugeOpts{
				Namespace: caNamespace,
				Name:      "skipped_pods_count",
				Help:      "Number of pods where scheduling simulation was skipped.",
			}, []string{"requestor"},
		),
	}
}

func (m *caMetrics) mustRegister(cs ...k8smetrics.Registerable) {
	if m.registry != nil {
		m.registry.MustRegister(cs...)
		return
	}
	legacyregistry.MustRegister(cs...)
}

// RegisterAll registers all metrics.
func (m *caMetrics) RegisterAll(emitPerNodeGroupMetrics bool) {
	m.mustRegister(m.clusterSafeToAutoscale)
	m.mustRegister(m.nodesCount)
	m.mustRegister(m.nodeGroupsCount)
	m.mustRegister(m.unschedulablePodsCount)
	m.mustRegister(m.skippedPodsCounts)
	m.mustRegister(m.maxNodesCount)
	m.mustRegister(m.cpuCurrentCores)
	m.mustRegister(m.cpuLimitsCores)
	m.mustRegister(m.memoryCurrentBytes)
	m.mustRegister(m.memoryLimitsBytes)
	m.mustRegister(m.lastActivity)
	m.mustRegister(m.functionDuration)
	m.mustRegister(m.functionDurationSummary)
	m.mustRegister(m.errorsCount)
	m.mustRegister(m.scaleUpCount)
	m.mustRegister(m.gpuScaleUpCount)
	m.mustRegister(m.failedScaleUpCount)
	m.mustRegister(m.failedNodeCreationCount)
	m.mustRegister(m.failedGPUScaleUpCount)
	m.mustRegister(m.scaleDownCount)
	m.mustRegister(m.gpuScaleDownCount)
	m.mustRegister(m.evictionsCount)
	m.mustRegister(m.unneededNodesCount)
	m.mustRegister(m.unremovableNodesCount)
	m.mustRegister(m.scaleDownInCooldown)
	m.mustRegister(m.oldUnregisteredNodesRemovedCount)
	m.mustRegister(m.nodeDeletionCount)
	m.mustRegister(m.overflowingControllersCount)
	m.mustRegister(m.skippedScaleEventsCount)
	m.mustRegister(m.nodeGroupCreationCount)
	m.mustRegister(m.nodeGroupDeletionCount)
	m.mustRegister(m.pendingNodeDeletions)
	m.mustRegister(m.nodeTaintsCount)
	m.mustRegister(m.inconsistentInstancesMigsCount)
	m.mustRegister(m.binpackingHeterogeneity)
	m.mustRegister(m.timeoutsCount)
	m.mustRegister(m.schedulablePodGroupsEvaluations)
	m.mustRegister(m.maxNodeSkipEvalDurationSeconds)
	m.mustRegister(m.scaleDownNodeRemovalLatency)
	m.mustRegister(m.nodeTemplateResourcesMismatch)

	if emitPerNodeGroupMetrics {
		m.mustRegister(m.nodesGroupMinNodes)
		m.mustRegister(m.nodesGroupMaxNodes)
		m.mustRegister(m.nodesGroupTargetSize)
		m.mustRegister(m.nodesGroupHealthiness)
		m.mustRegister(m.nodeGroupBackOffStatus)
		m.mustRegister(m.nodesCountPerNodeGroup)
	}
}

// InitMetrics initializes all metrics
func (m *caMetrics) InitMetrics() {
	for _, errorType := range []errors.AutoscalerErrorType{errors.CloudProviderError, errors.ApiCallError, errors.InternalError, errors.TransientError, errors.ConfigurationError, errors.NodeGroupDoesNotExistError, errors.UnexpectedScaleDownStateError} {
		m.errorsCount.WithLabelValues(string(errorType)).Add(0)
	}

	for _, reason := range []FailedScaleUpReason{CloudProviderError, APIError, Timeout} {
		m.failedScaleUpCount.WithLabelValues(string(reason), "", "", "").Add(0)
		m.failedNodeCreationCount.WithLabelValues(string(reason)).Add(0)
	}

	for _, reason := range []NodeScaleDownReason{Underutilized, Empty, Unready} {
		m.scaleDownCount.WithLabelValues(string(reason), "", "", "").Add(0)
	}

	for _, result := range []PodEvictionResult{PodEvictionSucceed, PodEvictionFailed} {
		m.evictionsCount.WithLabelValues(string(result)).Add(0)
	}

	for _, reason := range []NodeDeletionReason{NodeDeletionReasonScaleDown, NodeDeletionReasonCreateErrors, NodeDeletionReasonOldUnregistered} {
		for _, result := range []NodeDeletionResult{NodeDeletionSucceeded, NodeDeletionFailed} {
			m.nodeDeletionCount.WithLabelValues(string(reason), string(result)).Add(0)
		}
	}

	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleDown, CpuResourceLimit).Add(0)
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleDown, MemoryResourceLimit).Add(0)
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleUp, CpuResourceLimit).Add(0)
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleUp, MemoryResourceLimit).Add(0)

	for _, timeout := range []struct {
		timeoutType TimeoutType
		phase       OperationPhase
	}{
		{BinpackingTimeout, BinpackingPhase},
		{ScaleUpReportingSimulationTimeout, ReportingPhase},
		{SchedulablePodGroupsTimeout, BinpackingPhase},
		{SchedulablePodGroupsTimeout, ReportingPhase},
	} {
		m.timeoutsCount.WithLabelValues(string(timeout.timeoutType), string(timeout.phase)).Add(0)
	}
}

// UpdateDurationFromStart records the duration of the step identified by the
// label using start time
func (m *caMetrics) UpdateDurationFromStart(ctx context.Context, label FunctionLabel, start time.Time) {
	duration := time.Since(start)
	m.UpdateDuration(ctx, label, duration)
}

// UpdateDuration records the duration of the step identified by the label
func (m *caMetrics) UpdateDuration(ctx context.Context, label FunctionLabel, duration time.Duration) {
	logger := klog.FromContext(ctx)
	if duration > LogLongDurationThreshold {
		logger.V(4).Info("Function completed", "functionLabel", label, "duration", duration)
	}
	m.functionDuration.WithLabelValues(string(label)).Observe(duration.Seconds())
	m.functionDurationSummary.WithLabelValues(string(label)).Observe(duration.Seconds())
}

// UpdateLastTime records the time the step identified by the label was started
func (m *caMetrics) UpdateLastTime(label FunctionLabel, now time.Time) {
	m.lastActivity.WithLabelValues(string(label)).Set(float64(now.Unix()))
}

// UpdateClusterSafeToAutoscale records if cluster is safe to autoscale
func (m *caMetrics) UpdateClusterSafeToAutoscale(safe bool) {
	if safe {
		m.clusterSafeToAutoscale.Set(1)
	} else {
		m.clusterSafeToAutoscale.Set(0)
	}
}

// UpdateNodesCount records the number of nodes in cluster
func (m *caMetrics) UpdateNodesCount(ready, unready, starting, suspended, longUnregistered, unregistered int) {
	m.nodesCount.WithLabelValues(readyLabel).Set(float64(ready))
	m.nodesCount.WithLabelValues(unreadyLabel).Set(float64(unready))
	m.nodesCount.WithLabelValues(startingLabel).Set(float64(starting))
	m.nodesCount.WithLabelValues(suspendedLabel).Set(float64(suspended))
	m.nodesCount.WithLabelValues(longUnregisteredLabel).Set(float64(longUnregistered))
	m.nodesCount.WithLabelValues(unregisteredLabel).Set(float64(unregistered))
}

// UpdateNodeGroupsCount records the number of node groups managed by CA
func (m *caMetrics) UpdateNodeGroupsCount(autoscaled, autoprovisioned int) {
	m.nodeGroupsCount.WithLabelValues(string(autoscaledGroup)).Set(float64(autoscaled))
	m.nodeGroupsCount.WithLabelValues(string(autoprovisionedGroup)).Set(float64(autoprovisioned))
}

// UpdateUnschedulablePodsCount records number of currently unschedulable pods
func (m *caMetrics) UpdateUnschedulablePodsCount(uschedulablePodsCount, schedulerUnprocessedCount int) {
	m.UpdateUnschedulablePodsCountWithLabel(uschedulablePodsCount, "unschedulable")
	m.UpdateUnschedulablePodsCountWithLabel(schedulerUnprocessedCount, "scheduler_unprocessed")
}

// UpdateUnschedulablePodsCountWithLabel records number of currently unschedulable pods wil label "type" value "label"
func (m *caMetrics) UpdateUnschedulablePodsCountWithLabel(uschedulablePodsCount int, label string) {
	m.unschedulablePodsCount.WithLabelValues(label).Set(float64(uschedulablePodsCount))
}

// UpdateMaxNodesCount records the current maximum number of nodes being set for all node groups
func (m *caMetrics) UpdateMaxNodesCount(nodesCount int) {
	m.maxNodesCount.Set(float64(nodesCount))
}

// UpdateClusterCPUCurrentCores records the number of cores in the cluster, minus deleting nodes
func (m *caMetrics) UpdateClusterCPUCurrentCores(coresCount int64) {
	m.cpuCurrentCores.Set(float64(coresCount))
}

// UpdateCPULimitsCores records the minimum and maximum number of cores in the cluster
func (m *caMetrics) UpdateCPULimitsCores(minCoresCount int64, maxCoresCount int64) {
	m.cpuLimitsCores.WithLabelValues("minimum").Set(float64(minCoresCount))
	m.cpuLimitsCores.WithLabelValues("maximum").Set(float64(maxCoresCount))
}

// UpdateClusterMemoryCurrentBytes records the number of bytes of memory in the cluster, minus deleting nodes
func (m *caMetrics) UpdateClusterMemoryCurrentBytes(memoryCount int64) {
	m.memoryCurrentBytes.Set(float64(memoryCount))
}

// UpdateMemoryLimitsBytes records the minimum and maximum bytes of memory in the cluster
func (m *caMetrics) UpdateMemoryLimitsBytes(minMemoryCount int64, maxMemoryCount int64) {
	m.memoryLimitsBytes.WithLabelValues("minimum").Set(float64(minMemoryCount))
	m.memoryLimitsBytes.WithLabelValues("maximum").Set(float64(maxMemoryCount))
}

// UpdateNodeGroupMin records the node group minimum allowed number of nodes
func (m *caMetrics) UpdateNodeGroupMin(nodeGroup string, minNodes int) {
	m.nodesGroupMinNodes.WithLabelValues(nodeGroup).Set(float64(minNodes))
}

// UpdateNodeGroupMax records the node group maximum allowed number of nodes
func (m *caMetrics) UpdateNodeGroupMax(nodeGroup string, maxNodes int) {
	m.nodesGroupMaxNodes.WithLabelValues(nodeGroup).Set(float64(maxNodes))
}

// UpdateNodeGroupTargetSize records the node group target size
func (m *caMetrics) UpdateNodeGroupTargetSize(targetSizes map[string]int) {
	for nodeGroup, targetSize := range targetSizes {
		m.nodesGroupTargetSize.WithLabelValues(nodeGroup).Set(float64(targetSize))
	}
}

// SetNodeTemplateResourcesMismatch records the number of resource mismatches between
// predicted and real nodes in DRA-enabled node groups.
func (m *caMetrics) SetNodeTemplateResourcesMismatch(driver string, mismatchType ResourceMismatchType, value uint32) {
	m.nodeTemplateResourcesMismatch.With(map[string]string{
		"driver":        driver,
		"mismatch_type": string(mismatchType),
	}).Set(float64(value))
}

// UpdateNodeGroupHealthStatus records if node group is healthy to autoscaling
func (m *caMetrics) UpdateNodeGroupHealthStatus(nodeGroup string, healthy bool) {
	if healthy {
		m.nodesGroupHealthiness.WithLabelValues(nodeGroup).Set(1)
	} else {
		m.nodesGroupHealthiness.WithLabelValues(nodeGroup).Set(0)
	}
}

// UpdateNodeGroupBackOffStatus records if node group is backoff for not autoscaling
func (m *caMetrics) UpdateNodeGroupBackOffStatus(nodeGroup string, backoffReasonStatus map[string]bool) {
	if len(backoffReasonStatus) == 0 {
		m.nodeGroupBackOffStatus.WithLabelValues(nodeGroup, "").Set(0)
	} else {
		for reason, backoff := range backoffReasonStatus {
			if backoff {
				m.nodeGroupBackOffStatus.WithLabelValues(nodeGroup, reason).Set(1)
			} else {
				m.nodeGroupBackOffStatus.WithLabelValues(nodeGroup, reason).Set(0)
			}
		}
	}
}

// RegisterError records any errors preventing Cluster Autoscaler from working.
// No more than one error should be recorded per loop.
func (m *caMetrics) RegisterError(err errors.AutoscalerError) {
	m.errorsCount.WithLabelValues(string(err.Type())).Add(1.0)
}

// RegisterScaleUp records number of nodes added by scale up
func (m *caMetrics) RegisterScaleUp(nodesCount int, gpuResourceName, gpuType, draDrivers string) {
	m.scaleUpCount.With(map[string]string{
		"gpu_resource_name": gpuResourceName,
		"gpu_name":          gpuType,
		"dra_drivers":       draDrivers,
	}).Add(float64(nodesCount))

	if gpuType != gpu.MetricsNoGPU {
		m.gpuScaleUpCount.WithLabelValues(gpuResourceName, gpuType).Add(float64(nodesCount))
	}
}

// RegisterFailedScaleUp records a failed scale-up operation
func (m *caMetrics) RegisterFailedScaleUp(reason FailedScaleUpReason, gpuResourceName, gpuType, draDrivers string) {
	m.failedScaleUpCount.With(map[string]string{
		"reason":            string(reason),
		"gpu_resource_name": gpuResourceName,
		"gpu_name":          gpuType,
		"dra_drivers":       draDrivers,
	}).Inc()

	if gpuType != gpu.MetricsNoGPU {
		m.failedGPUScaleUpCount.WithLabelValues(string(reason), gpuResourceName, gpuType).Inc()
	}
}

// RegisterFailedNodeCreations records a failed scale-up operation
func (m *caMetrics) RegisterFailedNodeCreations(reason FailedScaleUpReason, nodesCount int) {
	m.failedNodeCreationCount.WithLabelValues(string(reason)).Add(float64(nodesCount))
}

// RegisterScaleDown records number of nodes removed by scale down
func (m *caMetrics) RegisterScaleDown(nodesCount int, gpuResourceName, gpuType string, reason NodeScaleDownReason, draDrivers string) {
	m.scaleDownCount.With(map[string]string{
		"reason":            string(reason),
		"gpu_resource_name": gpuResourceName,
		"gpu_name":          gpuType,
		"dra_drivers":       draDrivers,
	}).Add(float64(nodesCount))

	if gpuType != gpu.MetricsNoGPU {
		m.gpuScaleDownCount.WithLabelValues(string(reason), gpuResourceName, gpuType).Add(float64(nodesCount))
	}
}

// RegisterEvictions records number of evicted pods succeed or failed
func (m *caMetrics) RegisterEvictions(podsCount int, result PodEvictionResult) {
	m.evictionsCount.WithLabelValues(string(result)).Add(float64(podsCount))
}

// UpdateUnneededNodesCount records number of currently unneeded nodes
func (m *caMetrics) UpdateUnneededNodesCount(nodesCount int) {
	m.unneededNodesCount.Set(float64(nodesCount))
}

// UpdateUnremovableNodesCount records number of currently unremovable nodes.
// Every reason is reported, so a reason with no unremovable nodes left drops to 0
// instead of keeping a stale value.
func (m *caMetrics) UpdateUnremovableNodesCount(unremovableReasonCounts map[simulator.UnremovableReason]int) {
	for reason := range simulator.UnremovableReasons() {
		m.unremovableNodesCount.WithLabelValues(fmt.Sprintf("%v", reason)).Set(float64(unremovableReasonCounts[reason]))
	}
}

// RegisterNodeGroupCreation registers node group creation
func (m *caMetrics) RegisterNodeGroupCreation() {
	m.RegisterNodeGroupCreationWithLabelValues("")
}

// RegisterNodeGroupCreationWithLabelValues registers node group creation with the provided labels
func (m *caMetrics) RegisterNodeGroupCreationWithLabelValues(groupType string) {
	m.nodeGroupCreationCount.WithLabelValues(groupType).Add(1.0)
}

// RegisterNodeGroupDeletion registers node group deletion
func (m *caMetrics) RegisterNodeGroupDeletion() {
	m.RegisterNodeGroupDeletionWithLabelValues("")
}

// RegisterNodeGroupDeletionWithLabelValues registers node group deletion with the provided labels
func (m *caMetrics) RegisterNodeGroupDeletionWithLabelValues(groupType string) {
	m.nodeGroupDeletionCount.WithLabelValues(groupType).Add(1.0)
}

// UpdateScaleDownInCooldown registers if the cluster autoscaler
// scaledown is in cooldown
func (m *caMetrics) UpdateScaleDownInCooldown(inCooldown bool) {
	if inCooldown {
		m.scaleDownInCooldown.Set(1.0)
	} else {
		m.scaleDownInCooldown.Set(0.0)
	}
}

// RegisterOldUnregisteredNodesRemoved records number of old unregistered
// nodes that have been removed by the cluster autoscaler
//
// Deprecated: superseded by RegisterNodesDeleted with NodeDeletionReasonOldUnregistered.
// Scheduled for removal in 1.38.
func (m *caMetrics) RegisterOldUnregisteredNodesRemoved(nodesCount int) {
	m.oldUnregisteredNodesRemovedCount.Add(float64(nodesCount))
}

// RegisterNodesDeleted records number of nodes the cluster autoscaler attempted
// to delete, broken down by the reason for the deletion and its result
func (m *caMetrics) RegisterNodesDeleted(nodesCount int, reason NodeDeletionReason, result NodeDeletionResult) {
	m.nodeDeletionCount.WithLabelValues(string(reason), string(result)).Add(float64(nodesCount))
}

// UpdateOverflowingControllers sets the number of controllers that could not
// have their pods cached.
func (m *caMetrics) UpdateOverflowingControllers(count int) {
	m.overflowingControllersCount.Set(float64(count))
}

// RegisterSkippedScaleDownCPU increases the count of skipped scale outs because of CPU resource limits
func (m *caMetrics) RegisterSkippedScaleDownCPU() {
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleDown, CpuResourceLimit).Add(1.0)
}

// RegisterSkippedScaleDownMemory increases the count of skipped scale outs because of Memory resource limits
func (m *caMetrics) RegisterSkippedScaleDownMemory() {
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleDown, MemoryResourceLimit).Add(1.0)
}

// RegisterSkippedScaleUpCPU increases the count of skipped scale outs because of CPU resource limits
func (m *caMetrics) RegisterSkippedScaleUpCPU() {
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleUp, CpuResourceLimit).Add(1.0)
}

// RegisterSkippedScaleUpMemory increases the count of skipped scale outs because of Memory resource limits
func (m *caMetrics) RegisterSkippedScaleUpMemory() {
	m.skippedScaleEventsCount.WithLabelValues(DirectionScaleUp, MemoryResourceLimit).Add(1.0)
}

// ObservePendingNodeDeletions records the current value of nodes_pending_deletion metric
func (m *caMetrics) ObservePendingNodeDeletions(value int) {
	m.pendingNodeDeletions.Set(float64(value))
}

// ObserveNodeTaintsCount records the node taints count of given type.
func (m *caMetrics) ObserveNodeTaintsCount(taintType string, count float64) {
	m.nodeTaintsCount.WithLabelValues(taintType).Set(count)
}

// UpdateInconsistentInstancesMigsCount records the observed number of migs where instance count
// according to InstanceGroupManagers.List() differs from the results of Instances.List().
// This can happen when some instances are abandoned or a user edits instance 'created-by' metadata.
func (m *caMetrics) UpdateInconsistentInstancesMigsCount(migCount int) {
	m.inconsistentInstancesMigsCount.Set(float64(migCount))
}

// ObserveBinpackingHeterogeneity records the number of pod equivalence groups
// considered in a single binpacking estimation.
func (m *caMetrics) ObserveBinpackingHeterogeneity(instanceType, cpuCount, namespaceCount string, pegCount int) {
	m.binpackingHeterogeneity.WithLabelValues(instanceType, cpuCount, namespaceCount).Observe(float64(pegCount))
}

// RegisterTimeout records that an operation exceeded its maximum duration and Cluster Autoscaler
// degraded gracefully, in the given phase.
func (m *caMetrics) RegisterTimeout(timeoutType TimeoutType, phase OperationPhase) {
	m.timeoutsCount.WithLabelValues(string(timeoutType), string(phase)).Inc()
}

// ObserveSchedulablePodGroupsEvaluations records the number of node groups for which schedulable
// pod groups were computed in a single scale-up phase.
func (m *caMetrics) ObserveSchedulablePodGroupsEvaluations(phase OperationPhase, nodeGroupCount int) {
	m.schedulablePodGroupsEvaluations.WithLabelValues(string(phase)).Observe(float64(nodeGroupCount))
}

// UpdateScaleDownNodeRemovalLatency records the time after which node was deleted/needed
// again after being marked unneeded
func (m *caMetrics) UpdateScaleDownNodeRemovalLatency(deleted bool, delayReason string, scaleDownReason NodeScaleDownReason, duration time.Duration) {
	m.scaleDownNodeRemovalLatency.WithLabelValues(strconv.FormatBool(deleted), delayReason, string(scaleDownReason)).Observe(duration.Seconds())
}

// ObserveMaxNodeSkipEvalDurationSeconds records the longest time during which node was skipped during ScaleDown.
// If a node is skipped multiple times consecutively, we store only the earliest timestamp.
func (m *caMetrics) ObserveMaxNodeSkipEvalDurationSeconds(duration time.Duration) {
	m.maxNodeSkipEvalDurationSeconds.Set(duration.Seconds())
}

// UpdateSkippedPodsCount records the number of pods skipped when doing scheduling simulations.
func (m *caMetrics) UpdateSkippedPodsCount(podsCount int, label string) {
	m.skippedPodsCounts.WithLabelValues(label).Set(float64(podsCount))
}

// UpdateNodesPerNodeGroupCount records the number of nodes per node group in cluster
func (m *caMetrics) UpdateNodesCountPerNodeGroup(ready, unready, starting, suspended, longUnregistered, unregistered int, nodeGroupID string) {
	m.nodesCountPerNodeGroup.WithLabelValues(readyLabel, nodeGroupID).Set(float64(ready))
	m.nodesCountPerNodeGroup.WithLabelValues(unreadyLabel, nodeGroupID).Set(float64(unready))
	m.nodesCountPerNodeGroup.WithLabelValues(startingLabel, nodeGroupID).Set(float64(starting))
	m.nodesCountPerNodeGroup.WithLabelValues(suspendedLabel, nodeGroupID).Set(float64(suspended))
	m.nodesCountPerNodeGroup.WithLabelValues(longUnregisteredLabel, nodeGroupID).Set(float64(longUnregistered))
	m.nodesCountPerNodeGroup.WithLabelValues(unregisteredLabel, nodeGroupID).Set(float64(unregistered))
}
