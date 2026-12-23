/*
Copyright The Kubernetes Authors.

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

package dimensions

import (
	"time"

	apiv1 "k8s.io/api/core/v1"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaledown/strategy"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/utilization"
)

// RegisterDefaults registers all built-in scoring dimensions with the strategy registry.
// Once there are multiple dimensions, possible to move to shared dimensions.go in dimensions package.
func RegisterDefaults() {
	strategy.RegisterDimension(NewUtilizationDimension())
}

// UtilizationDimension is a Strategy Dimension that scores nodes based on their CPU resource utilization.
type UtilizationDimension struct{}

// NewUtilizationDimension returns a new UtilizationDimension.
func NewUtilizationDimension() *UtilizationDimension {
	return &UtilizationDimension{}
}

// Name returns the name of the utilization dimension.
func (d *UtilizationDimension) Name() string {
	return "Utilization"
}

// Score inverts the utilization value to interpret higher utilization as lower preference score
// High raw util (85) -> low score (15); low raw util (05)  -> high score (95)
// utilization.CalculateUtilizationOfResource returns the raw util as Node CPU utilization percentage (float in range <0,1>).
// TODO: This utilization covers only CPU utilization. Other resources should be added in the future.
func (d *UtilizationDimension) Score(nodeInfo *framework.NodeInfo) (float64, error) {
	// TODO: skipDaemonSetPods and skipMirrorPods hardcoded values should be changed in the future.
	rawUtil, err := utilization.CalculateUtilizationOfResource(nodeInfo, apiv1.ResourceCPU, true, true, time.Now())
	if err != nil {
		return 0, err
	}
	util := rawUtil * 100
	if util < strategy.MinDimensionScore {
		util = strategy.MinDimensionScore
	}
	if util > strategy.MaxDimensionScore {
		util = strategy.MaxDimensionScore
	}
	return strategy.MaxDimensionScore - util, nil
}
