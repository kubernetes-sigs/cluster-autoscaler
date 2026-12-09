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
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	cbapi "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	cbctrl "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/controller"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/fakepods"
	cbmetrics "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/metrics"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/reconciler"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

var _ = Describe("CapacityBuffer Controller", func() {
	var namespace string

	BeforeEach(func() {
		By("creating a test namespace")
		testNS := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "test-ns-",
			},
		}
		testNS, err := k8sClient.CoreV1().Namespaces().Create(ctx, testNS, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		namespace = testNS.Name
	})

	AfterEach(func() {
		By("cleaning up the test namespace")
		_ = k8sClient.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	})

	expectedDryRunPodName := func(ns string) string {
		sum := sha256.Sum256([]byte(ns))
		return fmt.Sprintf("capacity-buffer-fake-pod-%x", sum[:4])
	}

	createReconcileTrigger := func() *v1beta1.CapacityBuffer {
		GinkgoHelper()
		// An unmatched provisioning strategy still enqueues the namespace via informer
		// Add/Delete handlers while keeping the dummy buffer out of Reconciler.Reconcile.
		trigger := &v1beta1.CapacityBuffer{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "reconcile-trigger-",
				Namespace:    namespace,
			},
			Spec: v1beta1.CapacityBufferSpec{
				ProvisioningStrategy: new("test.autoscaling.x-k8s.io/reconcile-trigger"),
				PodTemplateRef:       &v1beta1.LocalObjectRef{Name: "unused"},
				Replicas:             new(int32(0)),
			},
		}
		created, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, trigger, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		return created
	}

	waitForNextSecond := func(t metav1.Time) {
		GinkgoHelper()
		Eventually(func() bool {
			return time.Now().Truncate(time.Second).After(t.Time)
		}, 3*time.Second, 50*time.Millisecond).Should(BeTrue())
	}

	Context("ResourceQuotas Integration", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		BeforeEach(func() {
			By("creating a pod template")
			podTemp := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pod-temp"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(corev1.ResourceList{"cpu": resource.MustParse("1")}, nil),
			)
			_, err := k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, podTemp, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("creating a resource quota")
			rq := testutil.NewResourceQuota(
				testutil.WithResourceQuotaName("quota"),
				testutil.WithResourceQuotaHard(corev1.ResourceList{"cpu": resource.MustParse("5")}),
				testutil.WithNamespace[*corev1.ResourceQuota](namespace),
			)
			rq, err = k8sClient.CoreV1().ResourceQuotas(namespace).Create(ctx, rq, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("setting resource quota's status")
			rq.Status.Hard = rq.Spec.Hard
			rq.Status.Used = corev1.ResourceList{"cpu": resource.MustParse("0")}
			_, err = k8sClient.CoreV1().ResourceQuotas(namespace).UpdateStatus(ctx, rq, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())
		})

		AfterEach(func() {
			By("cleaning up test resources")
			_ = k8sClient.CoreV1().PodTemplates(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().ResourceQuotas(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		It("should respect k8s ResourceQuotas", func() {
			By("creating a buffer that does not exceed remaining quota")
			b1 := testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(2),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, b1, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("checking that the buffer's replicas were not limited")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(2))))
				g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.LimitedByQuotasCondition)).To(BeTrue())
			}).Should(Succeed())

			By("creating a buffer that exceeds remaining quota")
			b2 := testutil.NewBuffer(
				testutil.WithName("b2"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(4),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, b2, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("checking that the new buffer's replicas were limited")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b2", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(3))))
				g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.LimitedByQuotasCondition)).To(BeTrue())
			}).Should(Succeed())

			By("increasing b1's replicas from 2 to 4")
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			b.Spec.Replicas = new(int32(4))
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Update(ctx, b, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("checking that b1's replicas are still not limited")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.LimitedByQuotasCondition)).To(BeTrue())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(4))))
			}).Should(Succeed())

			// buffers are ordered in the order of creation
			By("checking that b2's replicas dropped from 3 to 1")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b2", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.LimitedByQuotasCondition)).To(BeTrue())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(1))))
			}).Should(Succeed())

			By("increasing quota from 5 to 10")
			rq, err := k8sClient.CoreV1().ResourceQuotas(namespace).Get(ctx, "quota", metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			rq.Status.Hard["cpu"] = resource.MustParse("10")
			Expect(k8sClient.CoreV1().ResourceQuotas(namespace).UpdateStatus(ctx, rq, metav1.UpdateOptions{})).Error().NotTo(HaveOccurred())

			By("checking that b1's replicas are still not limited")
			Consistently(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(4))))
			}, 1*time.Second, 100*time.Millisecond).Should(Succeed())

			By("checking that b2 used the newly available quota")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b2", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(4))))
				g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.LimitedByQuotasCondition)).To(BeTrue())
			}).Should(Succeed())
		})

		It("should keep LimitedByQuotas status stable across reconciles when multiple quotas limit a buffer", func() {
			By("creating additional limiting ResourceQuotas in unsorted order")
			for _, name := range []string{"quota-d", "quota-b", "quota-e", "quota-a"} {
				rq := testutil.NewResourceQuota(
					testutil.WithResourceQuotaName(name),
					testutil.WithResourceQuotaHard(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("5")}),
					testutil.WithNamespace[*corev1.ResourceQuota](namespace),
				)
				created, err := k8sClient.CoreV1().ResourceQuotas(namespace).Create(ctx, rq, metav1.CreateOptions{})
				Expect(err).NotTo(HaveOccurred())
				created.Status.Hard = created.Spec.Hard
				created.Status.Used = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}
				_, err = k8sClient.CoreV1().ResourceQuotas(namespace).UpdateStatus(ctx, created, metav1.UpdateOptions{})
				Expect(err).NotTo(HaveOccurred())
			}

			By("creating a buffer limited by all five quotas")
			buf := testutil.NewBuffer(
				testutil.WithName("b-multi-quota"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(6),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			const wantMsg = "Buffer replicas limited from 6 to 2 due to quotas: quota, quota-a, quota-b, quota-d, quota-e"
			var initialBuf *v1beta1.CapacityBuffer
			var initialCond *metav1.Condition
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b-multi-quota", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(2))))
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.LimitedByQuotasCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Message).To(Equal(wantMsg))
				initialBuf = b
				initialCond = cond.DeepCopy()
			}).Should(Succeed())

			By("forcing repeated reconciliations and verifying LimitedByQuotas status stays unchanged")
			waitForNextSecond(initialCond.LastTransitionTime)
			for range 3 {
				trigger := createReconcileTrigger()
				Eventually(func(g Gomega) {
					snap := reconciliationCache.Snapshot()
					triggerTS, ok := snap[trigger.UID]
					g.Expect(ok).To(BeTrue())
					g.Expect(snap[initialBuf.UID]).To(BeTemporally(">=", triggerTS))
				}).Should(Succeed())
				Expect(buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Delete(ctx, trigger.Name, metav1.DeleteOptions{})).To(Succeed())
			}

			Consistently(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b-multi-quota", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.LimitedByQuotasCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.LastTransitionTime).To(Equal(initialCond.LastTransitionTime))
				g.Expect(cond.Message).To(Equal(wantMsg))
				g.Expect(b.ResourceVersion).To(Equal(initialBuf.ResourceVersion))
			}, 1*time.Second, 100*time.Millisecond).Should(Succeed())
		})
	})

	Context("ScalableRef buffers", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		AfterEach(func() {
			By("cleaning up test resources")
			_ = k8sClient.AppsV1().Deployments(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		It("should scale buffer replicas based on referenced deployment", func() {
			By("creating a deployment")
			dep := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "my-dep",
					Namespace: namespace,
				},
				Spec: appsv1.DeploymentSpec{
					Replicas: new(int32(10)),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "my-dep"},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{"app": "my-dep"},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "c", Image: "i"}},
						},
					},
				},
			}
			_, err := k8sClient.AppsV1().Deployments(namespace).Create(ctx, dep, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("creating a buffer referencing the deployment with 20%")
			b1 := testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithScalableRef("apps", "Deployment", "my-dep"),
				testutil.WithPercentage(20),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, b1, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("checking that the buffer replicas is 20% of 10 (2)")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(2))))
			}).Should(Succeed())

			By("updating deployment replicas to 20")
			Eventually(func(g Gomega) {
				d, err := k8sClient.AppsV1().Deployments(namespace).Get(ctx, "my-dep", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				d.Spec.Replicas = new(int32(20))
				_, err = k8sClient.AppsV1().Deployments(namespace).Update(ctx, d, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
			}).Should(Succeed())

			By("checking that the buffer replicas is 20% of 20 (4)")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.Replicas).To(Equal(new(int32(4))))
			}).Should(Succeed())
		})
	})

	Context("Cache Updates", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		AfterEach(func() {
			By("cleaning up test resources")
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		It("should update reconciliation cache on reconcile", func() {
			By("creating a supported capacity buffer")
			bSupported := testutil.NewBuffer(
				testutil.WithName("supported"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithActiveProvisioningStrategy(),
				// Required by CapacityBuffer CRD validation; the referenced PodTemplate does not need to exist for this test.
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(2),
			)
			bSupported, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, bSupported, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("creating an unsupported capacity buffer")
			bUnsupported := testutil.NewBuffer(
				testutil.WithName("unsupported"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				func(buffer *v1beta1.CapacityBuffer) {
					buffer.Spec.ProvisioningStrategy = new("unsupported-strategy")
				},
				// Required by CapacityBuffer CRD validation; the referenced PodTemplate does not need to exist for this test.
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(2),
			)
			bUnsupported, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, bUnsupported, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("checking that both buffers are in the reconciliation cache")
			toleranceRange := 5 * time.Second
			Eventually(func(g Gomega) {
				snapshot := reconciliationCache.Snapshot()
				g.Expect(snapshot[bSupported.UID]).To(BeTemporally("~", clock.Now(), toleranceRange))
				g.Expect(snapshot[bUnsupported.UID]).To(BeTemporally("~", clock.Now(), toleranceRange))
			}).Should(Succeed())
		})
	})

	Context("Managed PodTemplate Reconciliation", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		AfterEach(func() {
			By("cleaning up test resources")
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.AppsV1().Deployments(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().PodTemplates(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		It("should immediately revert modifications and deletions of managed PodTemplate for podTemplateRef buffer", func() {
			By("creating a source PodTemplate and CapacityBuffer")
			podTemp := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("source-pt"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, nil),
			)
			_, err := k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, podTemp, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("source-pt"),
				testutil.WithReplicas(2),
				testutil.WithActiveProvisioningStrategy(),
			)
			createdBuf, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			var managedPTName string
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
				g.Expect(b.Status.PodTemplateRef).NotTo(BeNil())
				g.Expect(b.Status.PodTemplateRef.Name).To(Equal(fmt.Sprintf("capacitybuffer-%s-managed-pod-template", createdBuf.UID)))
				g.Expect(b.Status.PodTemplateGeneration).To(Equal(new(int64(1))))
				managedPTName = b.Status.PodTemplateRef.Name
			}).Should(Succeed())

			By("stripping ownerReferences alone on managed PodTemplate and verifying immediate restoration")
			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				pt.OwnerReferences = nil
				_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
			}).Should(Succeed())

			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				ownerRef := metav1.GetControllerOf(pt)
				g.Expect(ownerRef).NotTo(BeNil())
				g.Expect(ownerRef.UID).To(Equal(createdBuf.UID))
				g.Expect(pt.Generation).To(Equal(int64(1)))
			}).Should(Succeed())

			By("modifying managed PodTemplate spec outside the controller")
			var modifiedGen int64
			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				pt.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("999m")
				updated, err := k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				modifiedGen = updated.Generation
			}).Should(Succeed())

			By("verifying managed PodTemplate and buffer status reconcile immediately without waiting for resync")
			var revertedGen int64
			var revertedRV string
			var originalUID types.UID
			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pt.Generation).To(BeNumerically(">", modifiedGen))
				g.Expect(pt.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]).To(Equal(resource.MustParse("1")))
				ownerRef := metav1.GetControllerOf(pt)
				g.Expect(ownerRef).NotTo(BeNil())
				g.Expect(ownerRef.UID).To(Equal(createdBuf.UID))
				revertedGen = pt.Generation
				revertedRV = pt.ResourceVersion
				originalUID = pt.UID

				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.PodTemplateGeneration).To(Equal(&revertedGen))
			}).Should(Succeed())

			By("verifying controller does not enter a reconciliation write loop after reverting")
			Consistently(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pt.Generation).To(Equal(revertedGen))
				g.Expect(pt.ResourceVersion).To(Equal(revertedRV))
			}, 500*time.Millisecond, 100*time.Millisecond).Should(Succeed())

			By("deleting managed PodTemplate outside the controller and verifying immediate recreation")
			Expect(k8sClient.CoreV1().PodTemplates(namespace).Delete(ctx, managedPTName, metav1.DeleteOptions{})).To(Succeed())

			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pt.UID).NotTo(Equal(originalUID))
				g.Expect(pt.Generation).To(Equal(int64(1)))
				g.Expect(pt.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]).To(Equal(resource.MustParse("1")))

				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.PodTemplateGeneration).To(Equal(new(int64(1))))
			}).Should(Succeed())
		})

		It("should immediately revert modifications of managed PodTemplate for scalableRef buffer", func() {
			By("creating a Deployment and scalableRef CapacityBuffer")
			dep := &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "my-dep",
					Namespace: namespace,
				},
				Spec: appsv1.DeploymentSpec{
					Replicas: new(int32(2)),
					Selector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "my-dep"},
					},
					Template: corev1.PodTemplateSpec{
						ObjectMeta: metav1.ObjectMeta{
							Labels: map[string]string{"app": "my-dep"},
						},
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{Name: "c", Image: "original-image"}},
						},
					},
				},
			}
			_, err := k8sClient.AppsV1().Deployments(namespace).Create(ctx, dep, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("b-scalable"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithScalableRef("apps", "Deployment", "my-dep"),
				testutil.WithPercentage(100),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			var managedPTName string
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b-scalable", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
				g.Expect(b.Status.PodTemplateRef).NotTo(BeNil())
				g.Expect(b.Status.PodTemplateRef.Name).NotTo(BeEmpty())
				managedPTName = b.Status.PodTemplateRef.Name
			}).Should(Succeed())

			By("modifying managed PodTemplate image outside the controller")
			var modifiedGen int64
			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				pt.Template.Spec.Containers[0].Image = "tampered-image"
				updated, err := k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				modifiedGen = updated.Generation
			}).Should(Succeed())

			By("verifying managed PodTemplate reverts image immediately")
			Eventually(func(g Gomega) {
				pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(pt.Generation).To(BeNumerically(">", modifiedGen))
				g.Expect(pt.Template.Spec.Containers[0].Image).To(Equal("original-image"))

				revertedGen := pt.Generation
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b-scalable", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.PodTemplateGeneration).To(Equal(&revertedGen))
			}).Should(Succeed())
		})
	})

	Context("ReadyReplicas Updates", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		AfterEach(func() {
			By("cleaning up test resources")
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		It("should reconcile buffer readyReplicas when updated", func() {
			By("creating a capacity buffer")
			buffer := testutil.NewBuffer(
				testutil.WithName("b1"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithActiveProvisioningStrategy(),
				// Required by CapacityBuffer CRD validation; the referenced PodTemplate does not need to exist for this test.
				testutil.WithPodTemplateRef("pod-temp"),
				testutil.WithReplicas(2),
			)
			buffer, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buffer, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("updating readyReplicas via the controller")
			readyReplicasController.Update(buffer, 3)

			By("waiting until the buffer's readyReplicas get reconciled")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(b.Status.ReadyReplicas).To(Equal(new(int32(3))))
			}).Should(Succeed())
		})
	})

	Context("Status Stability on Reconciliation Errors", func() {
		SetDefaultEventuallyTimeout(5 * time.Second)
		SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

		AfterEach(func() {
			By("cleaning up test resources")
			_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().PodTemplates(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().LimitRanges(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().ResourceQuotas(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
			_ = k8sClient.CoreV1().Pods(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		})

		triggerNamespaceReconcile := func() {
			GinkgoHelper()
			created := createReconcileTrigger()
			Expect(buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Delete(ctx, created.Name, metav1.DeleteOptions{})).To(Succeed())
		}

		createMaxCPULimitRange := func(name, maxCPU string) {
			GinkgoHelper()
			lr := &corev1.LimitRange{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: namespace,
				},
				Spec: corev1.LimitRangeSpec{
					Limits: []corev1.LimitRangeItem{
						{
							Type: corev1.LimitTypeContainer,
							Max: corev1.ResourceList{
								corev1.ResourceCPU: resource.MustParse(maxCPU),
							},
						},
					},
				},
			}
			_, err := k8sClient.CoreV1().LimitRanges(namespace).Create(ctx, lr, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
		}

		expectStatusStableAfterReconcile := func(cache *cbmetrics.ReconciliationCache, want *v1beta1.CapacityBuffer) {
			GinkgoHelper()
			wantCond := meta.FindStatusCondition(want.Status.Conditions, cbapi.ReadyForProvisioningCondition)
			Expect(wantCond).NotTo(BeNil())

			waitForNextSecond(wantCond.LastTransitionTime)
			trigger := createReconcileTrigger()
			defer func() {
				_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Delete(ctx, trigger.Name, metav1.DeleteOptions{})
			}()

			// Wait for a reconcile pass that observed trigger (filtered out first, then
			// want updated in the same reconcileNamespace call) to prove re-reconciliation
			// ran strictly after waitForNextSecond returned.
			Eventually(func(g Gomega) {
				snap := cache.Snapshot()
				triggerTS, ok := snap[trigger.UID]
				g.Expect(ok).To(BeTrue())
				g.Expect(snap[want.UID]).To(BeTemporally(">=", triggerTS))
			}).Should(Succeed())

			Consistently(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, want.Name, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(wantCond.Status))
				g.Expect(cond.LastTransitionTime).To(Equal(wantCond.LastTransitionTime))
				g.Expect(cond.Message).To(Equal(wantCond.Message))
				g.Expect(b.ResourceVersion).To(Equal(want.ResourceVersion))
			}, 1*time.Second, 100*time.Millisecond).Should(Succeed())
		}

		It("should keep ReadyForProvisioning=False status stable across retries on LimitRange rejection and recover when fixed", func() {
			By("creating a LimitRange restricting max container cpu to 1")
			createMaxCPULimitRange("lr-strict", "1")

			By("creating a PodTemplate exceeding the LimitRange and a CapacityBuffer referencing it")
			pt := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-exceed"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				),
			)
			_, err := k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, pt, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("cb-lr-exceed"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-exceed"),
				testutil.WithReplicas(2),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			var initialBuf *v1beta1.CapacityBuffer
			By("waiting for ReadyForProvisioning=False with deterministic dry-run pod name")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-lr-exceed", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring(fmt.Sprintf("%q", expectedDryRunPodName(namespace))))
				g.Expect(cond.Message).To(ContainSubstring("maximum cpu usage per Container"))
				initialBuf = b
			}).Should(Succeed())

			By("forcing re-reconciliation after the wall-clock second advances and verifying status stays unchanged")
			expectStatusStableAfterReconcile(reconciliationCache, initialBuf)
			initialCond := meta.FindStatusCondition(initialBuf.Status.Conditions, cbapi.ReadyForProvisioningCondition)

			By("fixing the PodTemplate and verifying ReadyForProvisioning transitions to True with a new LastTransitionTime")
			Eventually(func(g Gomega) {
				curPT, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, "pt-exceed", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				curPT.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("500m")
				curPT.Template.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("500m")
				_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, curPT, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
			}).Should(Succeed())
			triggerNamespaceReconcile()

			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-lr-exceed", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.LastTransitionTime.Time).To(BeTemporally(">", initialCond.LastTransitionTime.Time))
			}).Should(Succeed())
		})

		It("should update Message once while preserving LastTransitionTime when error changes while still False", func() {
			createMaxCPULimitRange("lr-strict", "1")

			pt := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-change"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				),
			)
			_, err := k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, pt, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("cb-msg-change"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-change"),
				testutil.WithReplicas(1),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			var initialT0 metav1.Time
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-msg-change", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring("limit is 2"))
				initialT0 = cond.LastTransitionTime
			}).Should(Succeed())

			waitForNextSecond(initialT0)

			By("changing violating cpu limit and request from 2 to 3")
			Eventually(func(g Gomega) {
				curPT, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, "pt-change", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				curPT.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("3")
				curPT.Template.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("3")
				_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, curPT, metav1.UpdateOptions{})
				g.Expect(err).NotTo(HaveOccurred())
			}).Should(Succeed())
			triggerNamespaceReconcile()

			var updatedBuf *v1beta1.CapacityBuffer
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-msg-change", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring("limit is 3"))
				g.Expect(cond.LastTransitionTime).To(Equal(initialT0))
				updatedBuf = b
			}).Should(Succeed())

			By("verifying no further status updates occur after the new error message is persisted")
			expectStatusStableAfterReconcile(reconciliationCache, updatedBuf)
		})

		It("should keep ReadyForProvisioning=False status stable across retries on ResourceQuota rejection", func() {
			rq := testutil.NewResourceQuota(
				testutil.WithResourceQuotaName("rq-limits"),
				testutil.WithResourceQuotaHard(corev1.ResourceList{corev1.ResourceLimitsCPU: resource.MustParse("1")}),
				testutil.WithNamespace[*corev1.ResourceQuota](namespace),
			)
			rq, err := k8sClient.CoreV1().ResourceQuotas(namespace).Create(ctx, rq, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			rq.Status.Hard = rq.Spec.Hard
			rq.Status.Used = corev1.ResourceList{corev1.ResourceLimitsCPU: resource.MustParse("0")}
			_, err = k8sClient.CoreV1().ResourceQuotas(namespace).UpdateStatus(ctx, rq, metav1.UpdateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("waiting for kube-apiserver ResourceQuota admission informer to enforce rq-limits")
			probePod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "rq-admission-probe",
					Namespace: namespace,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "probe",
							Image: "nginx",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")},
							},
						},
					},
				},
			}
			Eventually(func(g Gomega) {
				_, probeErr := k8sClient.CoreV1().Pods(namespace).Create(ctx, probePod, metav1.CreateOptions{
					DryRun: []string{metav1.DryRunAll},
				})
				g.Expect(apierrors.IsForbidden(probeErr)).To(BeTrue(), "expected ResourceQuota admission rejection, got: %v", probeErr)
				g.Expect(probeErr.Error()).To(ContainSubstring("must specify limits.cpu"))
			}).Should(Succeed())

			pt := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-no-limits"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}, nil),
			)
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, pt, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("cb-rq-reject"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-no-limits"),
				testutil.WithReplicas(1),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			var initialBuf *v1beta1.CapacityBuffer
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-rq-reject", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring(fmt.Sprintf("%q", expectedDryRunPodName(namespace))))
				g.Expect(cond.Message).To(ContainSubstring("must specify limits.cpu"))
				initialBuf = b
			}).Should(Succeed())

			expectStatusStableAfterReconcile(reconciliationCache, initialBuf)
		})

		It("should resolve valid buffers via fallback and keep invalid buffers deterministic when a colliding pod exists", func() {
			createMaxCPULimitRange("lr-collision", "1")

			By("creating a real pod with the deterministic dry-run pod name in the namespace")
			collidingPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      expectedDryRunPodName(namespace),
					Namespace: namespace,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "pause",
							Image: "nginx",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU: resource.MustParse("100m"),
								},
							},
						},
					},
				},
			}
			_, err := k8sClient.CoreV1().Pods(namespace).Create(ctx, collidingPod, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			ptValid := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-valid"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("200m")}, nil),
			)
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, ptValid, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			ptInvalid := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-invalid"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
					corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
				),
			)
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, ptInvalid, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			cbValid := testutil.NewBuffer(
				testutil.WithName("cb-valid"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-valid"),
				testutil.WithReplicas(1),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, cbValid, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			cbInvalid := testutil.NewBuffer(
				testutil.WithName("cb-invalid"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-invalid"),
				testutil.WithReplicas(1),
				testutil.WithActiveProvisioningStrategy(),
			)
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, cbInvalid, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			By("verifying valid buffer becomes ReadyForProvisioning=True via fallback")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-valid", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			}).Should(Succeed())

			By("verifying invalid buffer fails deterministically without AlreadyExists and stays stable")
			var initialBuf *v1beta1.CapacityBuffer
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-invalid", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring(fmt.Sprintf("%q", expectedDryRunPodName(namespace))))
				g.Expect(cond.Message).To(ContainSubstring("maximum cpu usage per Container"))
				g.Expect(cond.Message).NotTo(ContainSubstring("already exists"))
				initialBuf = b
			}).Should(Succeed())

			expectStatusStableAfterReconcile(reconciliationCache, initialBuf)
		})

		It("should keep ReadyForProvisioning=False status stable when a validator rejects a buffer and recover when allowed", func() {
			const (
				customStrategy    = "test.autoscaling.x-k8s.io/validator-rejection"
				validatorRejectOp = "policy rejected buffer"
			)

			rejector := &toggleValidator{err: errors.New(validatorRejectOp)}
			rejector.rejectActive.Store(true)

			localCache := cbmetrics.NewReconciliationCache()
			localCtrl := cbctrl.NewDefaultBufferController(
				capacityBufferClient,
				reconciler.Options{
					FakePodResolver:     fakepods.NewDryRunResolver(k8sClient),
					Strategies:          []string{customStrategy},
					Validators:          []reconciler.Validator{rejector},
					ReconciliationCache: localCache,
					Clock:               clock,
				},
			)
			ctrlCtx, ctrlCancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			wg.Go(func() {
				defer GinkgoRecover()
				Expect(localCtrl.Start(ctrlCtx)).To(Succeed())
			})
			DeferCleanup(func() {
				ctrlCancel()
				wg.Wait()
			})

			pt := testutil.NewPodTemplate(
				testutil.WithPodTemplateName("pt-validator"),
				testutil.WithNamespace[*corev1.PodTemplate](namespace),
				testutil.WithPodTemplateResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}, nil),
			)
			_, err := k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, pt, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			buf := testutil.NewBuffer(
				testutil.WithName("cb-validator"),
				testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
				testutil.WithPodTemplateRef("pt-validator"),
				testutil.WithReplicas(1),
			)
			buf.Spec.ProvisioningStrategy = new(customStrategy)
			createdBuf, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, buf, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			managedPTName := fmt.Sprintf("capacitybuffer-%s-managed-pod-template", createdBuf.UID)

			var initialBuf *v1beta1.CapacityBuffer
			By("waiting for ReadyForProvisioning=False without creating a managed PodTemplate")
			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-validator", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Message).To(ContainSubstring(validatorRejectOp))
				g.Expect(b.Status.PodTemplateRef).To(BeNil())
				g.Expect(b.Status.ProvisioningStrategy).To(Equal(new(customStrategy)))
				initialBuf = b
			}).Should(Succeed())

			_, err = k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no managed PodTemplate while rejected, got err: %v", err)

			By("forcing re-reconciliation after the wall-clock second advances and verifying status stays unchanged")
			expectStatusStableAfterReconcile(localCache, initialBuf)
			initialCond := meta.FindStatusCondition(initialBuf.Status.Conditions, cbapi.ReadyForProvisioningCondition)

			_, err = k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "expected no managed PodTemplate after retry, got err: %v", err)

			By("allowing the validator and verifying ReadyForProvisioning transitions to True and creates the managed PodTemplate")
			rejector.rejectActive.Store(false)
			triggerNamespaceReconcile()

			Eventually(func(g Gomega) {
				b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "cb-validator", metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				cond := meta.FindStatusCondition(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.LastTransitionTime.Time).To(BeTemporally(">", initialCond.LastTransitionTime.Time))
				g.Expect(b.Status.PodTemplateRef).NotTo(BeNil())
				g.Expect(b.Status.PodTemplateRef.Name).To(Equal(managedPTName))
			}).Should(Succeed())

			_, err = k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, managedPTName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
		})
	})
})

type toggleValidator struct {
	rejectActive atomic.Bool
	err          error
}

func (v *toggleValidator) Validate(_ context.Context, _ *v1beta1.CapacityBuffer, podSpec *corev1.PodTemplateSpec) error {
	if podSpec == nil {
		return errors.New("expected resolved podSpec")
	}
	if v.rejectActive.Load() {
		return v.err
	}
	return nil
}
