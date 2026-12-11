//go:build e2e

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

package e2e

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/autoscaler/cluster-autoscaler/apis"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/klient/wait"
	"sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/envfuncs"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

var (
	testEnv env.Environment
	testCfg = KwokTestConfig()
)

func TestMain(m *testing.M) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	klog.StartFlushDaemon(500 * time.Millisecond)

	cfg, err := envconf.NewFromFlags()
	if err != nil {
		log.Fatalf("error loading config: %v", err)
	}

	testEnv, err = env.NewWithContext(ctx, cfg)
	if err != nil {
		log.Fatalf("error creating test environment: %v", err)
	}

	namespace := envconf.RandomName("testns", 12)

	// Provider-specific setup (cluster provisioning and CA deployment) is handled
	// externally (e.g. by the Makefile), while provider-agnostic prerequisites
	// (CA CRDs, test namespaces) are bootstrapped here by the E2E framework.
	testEnv.Setup(
		installCRDs(apis.CRDs()),
		envfuncs.CreateNamespace(namespace),
	)

	testEnv.BeforeEachFeature(func(ctx context.Context, cfg *envconf.Config, t *testing.T, f features.Feature) (context.Context, error) {
		client, err := cfg.NewClient()
		if err != nil {
			return ctx, err
		}
		if err := CleanUpNodeGroup(ctx, client, testCfg.NodeGroup); err != nil {
			return ctx, err
		}
		if testCfg.DRANodeGroup != "" {
			if err := CleanUpNodeGroup(ctx, client, testCfg.DRANodeGroup); err != nil {
				return ctx, err
			}
		}
		return ctx, nil
	})

	testEnv.Finish(
		func(ctx context.Context, config *envconf.Config) (context.Context, error) {
			return context.WithoutCancel(ctx), nil
		},
	)

	os.Exit(testEnv.Run(m))
}

func installCRDs(crds []*apiextensionsv1.CustomResourceDefinition) env.Func {
	return func(ctx context.Context, cfg *envconf.Config) (context.Context, error) {
		client, err := cfg.NewClient()
		if err != nil {
			return ctx, fmt.Errorf("creating k8s client: %w", err)
		}
		r := client.Resources()
		if err := apiextensionsv1.AddToScheme(r.GetScheme()); err != nil {
			return ctx, fmt.Errorf("registering apiextensions scheme: %w", err)
		}

		for _, crd := range crds {
			if err := applyCRD(ctx, r, crd); err != nil {
				return ctx, err
			}
		}

		if err := waitForCRDsEstablished(ctx, r, crds, 30*time.Second); err != nil {
			return ctx, err
		}
		return ctx, nil
	}
}

func applyCRD(ctx context.Context, r *resources.Resources, crd *apiextensionsv1.CustomResourceDefinition) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		err := r.Create(ctx, crd.DeepCopy())
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("creating CRD %s: %w", crd.Name, err)
		}
		existing := &apiextensionsv1.CustomResourceDefinition{}
		if err := r.Get(ctx, crd.Name, "", existing); err != nil {
			return fmt.Errorf("getting existing CRD %s: %w", crd.Name, err)
		}
		existing.Spec = *crd.Spec.DeepCopy()
		if err := r.Update(ctx, existing); err != nil {
			return fmt.Errorf("updating CRD %s: %w", crd.Name, err)
		}
		return nil
	})
}

func waitForCRDsEstablished(ctx context.Context, r *resources.Resources, crds []*apiextensionsv1.CustomResourceDefinition, timeout time.Duration) error {
	return wait.For(func(ctx context.Context) (done bool, err error) {
		for _, crd := range crds {
			current := &apiextensionsv1.CustomResourceDefinition{}
			if err := r.Get(ctx, crd.Name, "", current); err != nil {
				return false, err
			}
			if !isCRDEstablished(current) {
				return false, nil
			}
		}
		return true, nil
	}, wait.WithTimeout(timeout), wait.WithInterval(500*time.Millisecond), wait.WithImmediate(), wait.WithContext(ctx))
}

func isCRDEstablished(crd *apiextensionsv1.CustomResourceDefinition) bool {
	for _, cond := range crd.Status.Conditions {
		if cond.Type == apiextensionsv1.Established && cond.Status == apiextensionsv1.ConditionTrue {
			return true
		}
	}
	return false
}
