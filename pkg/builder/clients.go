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

package builder

import (
	"context"
	"fmt"
	"time"

	provreqclientset "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/clientset/versioned"
	provreqinformers "k8s.io/autoscaler/cluster-autoscaler/apis/provisioningrequest/client/informers/externalversions"
	resourcelisters "k8s.io/client-go/listers/resource/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/cluster-autoscaler/pkg/config"
	coreoptions "sigs.k8s.io/cluster-autoscaler/pkg/core/options"
	"sigs.k8s.io/cluster-autoscaler/pkg/observers/loopstart"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/processors/provreq"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/besteffortatomic"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/checkcapacity"
	provreqorchestrator "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/orchestrator"
	provreqpods "sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/pods"
	"sigs.k8s.io/cluster-autoscaler/pkg/provisioningrequest/provreqclient"
	kube_util "sigs.k8s.io/cluster-autoscaler/pkg/utils/kubernetes"
)

// buildProvisioningRequest instantiates and configures all components required for
// Provisioning Request support (clients, informers, orchestrators, and processors)
// and wires them into the main Autoscaler options and pod list processors.
func (b *AutoscalerBuilder) buildProvisioningRequest(
	ctx context.Context,
	autoscalingOptions config.AutoscalingOptions,
	opts *coreoptions.AutoscalerOptions,
	podListProcessor *pods.CombinedPodListProcessor,
) (*provreq.ProvisioningRequestPodsInjector, loopstart.Observer, error) {
	podListProcessor.AddProcessor(provreq.NewProvisioningRequestPodsFilter(provreq.NewDefautlEventManager()))

	var prClient provreqclientset.Interface
	if b.prClient != nil {
		prClient = b.prClient
	} else {
		var err error
		restConfig := kube_util.GetKubeConfig(autoscalingOptions.KubeClientOpts)
		// Use a static JSON content type config for ProvisioningRequest CRD data exchange
		// to adhere to CRD requirements.
		restConfig.ContentType = "application/json"
		prClient, err = provreqclientset.NewForConfig(restConfig)
		if err != nil {
			return nil, nil, err
		}
	}

	prFactory := provreqinformers.NewSharedInformerFactory(prClient, 1*time.Hour)
	provReqLister := prFactory.Autoscaling().V1().ProvisioningRequests().Lister()

	podTemplLister := b.informerFactory.Core().V1().PodTemplates().Lister()
	var resourceClaimTemplateLister resourcelisters.ResourceClaimTemplateLister
	if autoscalingOptions.DynamicResourceAllocationEnabled {
		resourceClaimTemplateLister = b.informerFactory.Resource().V1().ResourceClaimTemplates().Lister()
	}
	simulationWorkloadBuilder := provreqpods.NewSimulationWorkloadBuilder(resourceClaimTemplateLister)

	client := provreqclient.NewProvisioningRequestClient(prClient, provReqLister, podTemplLister)

	prFactory.Start(ctx.Done())
	klog.InfoS("Waiting for Provisioning Request cache to sync...")
	synced := prFactory.WaitForCacheSync(ctx.Done())
	for _, ok := range synced {
		if !ok {
			return nil, nil, fmt.Errorf("failed to sync Provisioning Request informers")
		}
	}
	klog.V(2).InfoS("Successful initial Provisioning Request sync")

	injector := provreq.NewProvisioningRequestPodsInjector(client, opts.ProvisioningRequestInitialBackoffTime, opts.ProvisioningRequestMaxBackoffTime, opts.ProvisioningRequestMaxBackoffCacheSize, opts.CheckCapacityBatchProcessing, opts.CheckCapacityProcessorInstance, simulationWorkloadBuilder)
	podListProcessor.AddProcessor(injector)

	var provisioningRequestPodsInjector *provreq.ProvisioningRequestPodsInjector
	if autoscalingOptions.CheckCapacityBatchProcessing {
		klog.InfoS("Batch processing for check capacity requests is enabled. Passing provisioning request injector to check capacity processor.")
		provisioningRequestPodsInjector = injector
	}

	provreqOrchestrator := provreqorchestrator.New(client, []provreqorchestrator.ProvisioningClass{
		checkcapacity.New(client, provisioningRequestPodsInjector, simulationWorkloadBuilder),
		besteffortatomic.New(client),
	})

	scaleUpOrchestrator := provreqorchestrator.NewWrapperOrchestrator(provreqOrchestrator)
	opts.ScaleUpOrchestrator = scaleUpOrchestrator
	provreqProcesor := provreq.NewProvReqProcessor(client, opts.CheckCapacityProcessorInstance, simulationWorkloadBuilder)

	podListProcessor.AddProcessor(provreqProcesor)

	opts.Processors.ScaleUpEnforcer = provreq.NewProvisioningRequestScaleUpEnforcer()

	return injector, provreqProcesor, nil
}
