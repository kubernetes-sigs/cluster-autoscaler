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

package controllers

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/autoscaler/cluster-autoscaler/apis"
	capacitybuffer "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	clockutil "k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	sigsyaml "sigs.k8s.io/yaml"

	"sigs.k8s.io/cluster-autoscaler/pkg/builder"
	cbapi "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
	cbctrl "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/controller"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	cbmetrics "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/core/utils"
	cqctrl "sigs.k8s.io/cluster-autoscaler/pkg/resourcequotas/capacityquota"
)

func TestControllers(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping controller tests in short mode.")
	}
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controllers Suite")
}

var cfg *rest.Config
var testEnv *envtest.Environment
var k8sClient *kubernetes.Clientset
var buffersClient *capacitybuffer.Clientset
var crClient client.Client
var ctx context.Context
var cancel context.CancelFunc
var reconciliationCache *cbmetrics.ReconciliationCache
var readyReplicasController *cbctrl.ReadyReplicasController
var clock = clockutil.RealClock{}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	ctx, cancel = context.WithCancel(context.Background())

	By("bootstrapping test environment")
	crds, err := decodeEmbeddedCRDs(apis.AllCRDs)
	Expect(err).NotTo(HaveOccurred())

	testEnv = &envtest.Environment{
		CRDs: crds,
		CRDDirectoryPaths: []string{
			// Test only kinds, e.g. a custom scalable resource for dynamic watches.
			filepath.Join("testdata", "crd"),
		},
		ErrorIfCRDPathMissing: true,
	}

	if binaryDir := getFirstFoundEnvTestBinaryDir(); binaryDir != "" {
		testEnv.BinaryAssetsDirectory = binaryDir
	}

	cfg, err = testEnv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(cfg).NotTo(BeNil())

	scheme := builder.NewScheme()

	k8sClient, err = kubernetes.NewForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())
	Expect(k8sClient).NotTo(BeNil())

	buffersClient, err = capacitybuffer.NewForConfig(cfg)
	Expect(err).NotTo(HaveOccurred())
	Expect(buffersClient).NotTo(BeNil())

	crClient, err = client.New(cfg, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())
	Expect(crClient).NotTo(BeNil())

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme: scheme,
		// Disable the metrics server so the suite doesn't depend on :8080 being free.
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	Expect(err).ToNot(HaveOccurred())

	err = cqctrl.NewCapacityQuotaReconciler(mgr.GetClient(), cqctrl.ReconcilerOptions{NodeFilter: utils.VirtualKubeletNodeFilter{}}).SetupWithManager(mgr)
	Expect(err).ToNot(HaveOccurred())

	client, err := cbclient.NewCapacityBufferClientFromManager(mgr)
	Expect(err).NotTo(HaveOccurred())

	resolver := fakepods.NewDryRunResolver(k8sClient)
	reconciliationCache = cbmetrics.NewReconciliationCache()
	controller := cbctrl.NewDefaultBufferController(
		client,
		resolver,
		[]string{cbapi.ActiveProvisioningStrategy, ""},
		reconciliationCache,
		clock,
	)
	// Registers the buffer controller and the dynamic scalable ref watcher it owns.
	err = controller.SetupWithManager(ctx, mgr)
	Expect(err).ToNot(HaveOccurred())

	readyReplicasController = cbctrl.NewReadyReplicasController(mgr.GetClient())
	err = readyReplicasController.SetupWithManager(mgr)
	Expect(err).ToNot(HaveOccurred())

	go func() {
		defer GinkgoRecover()
		err = mgr.Start(ctx)
		Expect(err).ToNot(HaveOccurred(), "failed to run manager")
	}()
})

var _ = AfterSuite(func() {
	cancel()
	By("tearing down the test environment")
	Eventually(func() error {
		return testEnv.Stop()
	}, time.Minute, time.Second).Should(Succeed())
})

// getFirstFoundEnvTestBinaryDir locates the first binary in the specified path.
// ENVTEST-based tests depend on specific binaries, usually located in paths set by
// controller-runtime. When running tests directly (e.g., via an IDE) without using
// Makefile targets, the 'BinaryAssetsDirectory' must be explicitly configured.
//
// This function streamlines the process by finding the required binaries, similar to
// setting the 'KUBEBUILDER_ASSETS' environment variable. To ensure the binaries are
// properly set up, run 'make setup-envtest' beforehand.
func getFirstFoundEnvTestBinaryDir() string {
	basePath := filepath.Join("..", "..", "..", "..", "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		logf.Log.Error(err, "Failed to read directory", "path", basePath)
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}

func decodeEmbeddedCRDs(rawCRDs [][]byte) ([]*apiextensionsv1.CustomResourceDefinition, error) {
	var crds []*apiextensionsv1.CustomResourceDefinition
	for i, raw := range rawCRDs {
		reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
		for {
			doc, err := reader.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, fmt.Errorf("reading embedded CRD manifest %d: %w", i, err)
			}

			var rawObj any
			if err := sigsyaml.Unmarshal(doc, &rawObj); err != nil {
				return nil, fmt.Errorf("parsing embedded CRD manifest %d: %w", i, err)
			}
			if rawObj == nil {
				// Skip empty or comment-only YAML documents (e.g., leading "---" separators).
				continue
			}

			crd := &apiextensionsv1.CustomResourceDefinition{}
			if err := sigsyaml.Unmarshal(doc, crd); err != nil {
				return nil, fmt.Errorf("unmarshaling embedded CRD manifest %d: %w", i, err)
			}
			if crd.APIVersion != apiextensionsv1.SchemeGroupVersion.String() || crd.Kind != "CustomResourceDefinition" || crd.Name == "" || crd.Spec.Group == "" || crd.Spec.Names.Kind == "" {
				return nil, fmt.Errorf("embedded YAML document in manifest %d is not a valid CustomResourceDefinition (apiVersion=%q, kind=%q, name=%q, group=%q, spec.names.kind=%q)",
					i, crd.APIVersion, crd.Kind, crd.Name, crd.Spec.Group, crd.Spec.Names.Kind)
			}
			crds = append(crds, crd)
		}
	}
	if len(crds) == 0 {
		return nil, errors.New("no CRDs decoded from embedded manifests")
	}
	return crds, nil
}
