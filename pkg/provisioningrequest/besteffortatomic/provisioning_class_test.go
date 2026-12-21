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

package besteffortatomic

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	v1 "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/autoscaling.x-k8s.io/v1"

	ca_context "sigs.k8s.io/cluster-autoscaler/pkg/context"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/scaleup"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/nodegroupset"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/status"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqwrapper"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/clustersnapshot/testsnapshot"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/framework"
	"sigs.k8s.io/cluster-autoscaler/pkg/simulator/scheduling"
	"sigs.k8s.io/cluster-autoscaler/pkg/utils/errors"
)

type scaleUpOrchestratorStub struct {
	scaleup.Orchestrator
	status *status.ScaleUpStatus
	err    errors.AutoscalerError
}

func (s *scaleUpOrchestratorStub) ScaleUp(context.Context, []*apiv1.Pod, []*apiv1.Node, []*appsv1.DaemonSet, map[string]*framework.NodeInfo, bool) (*status.ScaleUpStatus, errors.AutoscalerError) {
	return s.status, s.err
}

func TestProvisionKeepsExecutedScaleUpsOnError(t *testing.T) {
	ctx := context.Background()
	pr := provreqwrapper.BuildValidTestProvisioningRequestFromOptions(provreqwrapper.TestProvReqOptions{
		Name:     "pr",
		CPU:      "1",
		Memory:   "1",
		PodCount: int32(2),
		Class:    v1.ProvisioningClassBestEffortAtomicScaleUp,
	})
	prPods, err := pods.PodsForProvisioningRequest(pr)
	assert.NoError(t, err)

	// The inner scale-up resized one group before another resize failed.
	executed := []nodegroupset.ScaleUpInfo{{CurrentSize: 1, NewSize: 2, MaxSize: 10}}
	class := &bestEffortAtomicProvClass{
		autoscalingCtx: &ca_context.AutoscalingContext{ClusterSnapshot: testsnapshot.NewTestSnapshotOrDie(t)},
		client:         provreqclient.NewFakeProvisioningRequestClient(ctx, t, pr),
		injector:       scheduling.NewHintingSimulator(),
		scaleUpOrchestrator: &scaleUpOrchestratorStub{
			status: &status.ScaleUpStatus{Result: status.ScaleUpError, ScaleUpInfos: executed},
			err:    errors.NewAutoscalerError(errors.CloudProviderError, "resize failed"),
		},
	}

	st, aErr := class.Provision(ctx, prPods, nil, nil, nil)
	assert.Error(t, aErr)
	assert.Equal(t, status.ScaleUpError, st.Result)
	assert.Equal(t, executed, st.ScaleUpInfos)
}
