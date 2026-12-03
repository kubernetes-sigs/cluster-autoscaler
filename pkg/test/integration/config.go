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

package integration

import (
	"time"

	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/units"
)

// defaultAutoscalingOptions provides the baseline configuration for all tests.
func defaultAutoscalingOptions() config.AutoscalingOptions {
	opts := config.DefaultAutoscalingOptions()
	opts.NodeGroupDefaults.ScaleDownUnneededTime = time.Second
	opts.NodeGroupDefaults.ScaleDownUnreadyTime = time.Minute
	opts.NodeGroupDefaults.MaxNodeProvisionTime = 10 * time.Second
	opts.MaxTotalUnreadyPercentage = 1
	opts.OkTotalUnreadyCount = 100000
	opts.EnforceNodeGroupMinSize = true
	opts.ScaleDownSimulationTimeout = 24 * time.Hour
	opts.ScaleDownDelayAfterAdd = 0
	opts.ScaleDownDelayAfterDelete = 0
	opts.ScaleDownDelayAfterFailure = 0
	opts.ScaleDownDelayTypeLocal = true
	opts.NodeDeleteDelayAfterTaint = 0
	opts.MaxNodesTotal = 10000
	opts.MaxCoresTotal = 100000              // WARN: This setting isn't actually used by the fake CloudProvider.GetResourceLimiter(), there's a separate config there.
	opts.MaxMemoryTotal = 100000 * units.GiB // WARN: This setting isn't actually used by the fake CloudProvider.GetResourceLimiter(), there's a separate config there.
	opts.ClusterName = "cluster-test"
	opts.MaxBinpackingTime = 10 * time.Second
	opts.PredicateParallelism = 1
	return opts
}

// TestConfig is the "blueprint" for a test. It defines the entire
// initial state of the world before the test runs.
type TestConfig struct {
	// BaseOptions can be set to defaultAutoscalingOptions or a custom base.
	BaseOptions *config.AutoscalingOptions
	// OptionsOverrides allows adding options overrides.
	OptionsOverrides []AutoscalingOptionOverride
}

// NewTestConfig creates a test config pre-populated with defaultAutoscalingOptions.
func NewTestConfig() *TestConfig {
	opts := defaultAutoscalingOptions()
	return &TestConfig{
		BaseOptions:      &opts,
		OptionsOverrides: []AutoscalingOptionOverride{},
	}
}

// AutoscalingOptionOverride is a function that modifies an AutoscalingOptions object.
type AutoscalingOptionOverride func(*config.AutoscalingOptions)

// WithOverrides allows adding options overrides to the config.
func (c *TestConfig) WithOverrides(overrides ...AutoscalingOptionOverride) *TestConfig {
	c.OptionsOverrides = append(c.OptionsOverrides, overrides...)
	return c
}

// ResolveOptions merges the base options with all registered overrides.
func (c *TestConfig) ResolveOptions() config.AutoscalingOptions {
	var opts config.AutoscalingOptions
	if c.BaseOptions != nil {
		opts = *c.BaseOptions
	} else {
		opts = defaultAutoscalingOptions()
	}

	for _, override := range c.OptionsOverrides {
		override(&opts)
	}
	return opts
}

// WithCloudProviderName sets the cloud provider name.
func WithCloudProviderName(name string) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.CloudProviderName = name
	}
}

// WithScaleDownUnneededTime sets the scale down unneeded time option.
func WithScaleDownUnneededTime(d time.Duration) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.NodeGroupDefaults.ScaleDownUnneededTime = d
	}
}

// WithEnforceNodeGroupMinSize enables node group minimum size enforcement.
func WithEnforceNodeGroupMinSize() AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.EnforceNodeGroupMinSize = true
	}
}

// WithMaxNodesTotal sets the maximum number of nodes in the cluster.
func WithMaxNodesTotal(n int) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.MaxNodesTotal = n
	}
}

// WithProvisioningRequestEnabled enables ProvisioningRequest support.
func WithProvisioningRequestEnabled() AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.ProvisioningRequestEnabled = true
	}
}

// WithCSINodeAwareScheduling enables CSI node aware scheduling (CSINode snapshotting, the CSI custom
// resources processor and the NodeVolumeLimits scheduler plugin backed by the snapshot).
func WithCSINodeAwareScheduling() AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.CSINodeAwareSchedulingEnabled = true
	}
}

// WithPodGroupSupport enables or disables PodGroup support (nodes hosting pods of gang-scheduled
// PodGroups are not scaled down).
func WithPodGroupSupport(enabled bool) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.PodGroupSupportEnabled = enabled
	}
}

// WithMaxNodeStartupTime sets how long a registered but unready Node is still treated as starting up before it's considered unready.
func WithMaxNodeStartupTime(d time.Duration) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.NodeGroupDefaults.MaxNodeStartupTime = d
	}
}

// WithMaxNodeProvisionTime sets how long a scale-up request stays active before it times out. A timed-out request
// backs the NodeGroup off and reverts the scale-up.
func WithMaxNodeProvisionTime(d time.Duration) AutoscalingOptionOverride {
	return func(o *config.AutoscalingOptions) {
		o.NodeGroupDefaults.MaxNodeProvisionTime = d
	}
}
