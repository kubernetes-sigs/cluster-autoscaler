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
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/autoscaling.x-k8s.io/v1beta1"
	cbapi "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer"
	"sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/testutil"
)

var _ = Describe("CapacityBuffer Managed PodTemplates", func() {
	SetDefaultEventuallyTimeout(5 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var namespace string

	BeforeEach(func() {
		By("creating a test namespace and source PodTemplate")
		testNS := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "test-pt-",
			},
		}
		testNS, err := k8sClient.CoreV1().Namespaces().Create(ctx, testNS, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		namespace = testNS.Name

		sourcePT := testutil.NewPodTemplate(
			testutil.WithPodTemplateName("source-pt"),
			testutil.WithNamespace[*corev1.PodTemplate](namespace),
			testutil.WithPodTemplateResources(corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}, nil),
		)
		_, err = k8sClient.CoreV1().PodTemplates(namespace).Create(ctx, sourcePT, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
	})

	AfterEach(func() {
		By("cleaning up test resources")
		_ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		_ = k8sClient.CoreV1().PodTemplates(namespace).DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
		_ = k8sClient.CoreV1().Namespaces().Delete(ctx, namespace, metav1.DeleteOptions{})
	})

	It("should support 253-character CapacityBuffer names without truncation", func() {
		longName := strings.Repeat("x", 253)
		longBuf, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName(longName),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, longName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{
				Name: fmt.Sprintf("capacitybuffer-%s-managed-pod-template", longBuf.UID),
			}))
		}).Should(Succeed())
	})

	It("should isolate managed PodTemplates across same-name buffer recreation", func() {
		firstBuf, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("recreate-buf"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "recreate-buf", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{
				Name: fmt.Sprintf("capacitybuffer-%s-managed-pod-template", firstBuf.UID),
			}))
		}).Should(Succeed())

		By("deleting recreate-buf and recreating it with the same name while the first managed PodTemplate remains in the namespace")
		Expect(buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Delete(ctx, "recreate-buf", metav1.DeleteOptions{})).To(Succeed())

		secondBuf, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("recreate-buf"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(2),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		Expect(secondBuf.UID).NotTo(Equal(firstBuf.UID))

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "recreate-buf", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{
				Name: fmt.Sprintf("capacitybuffer-%s-managed-pod-template", secondBuf.UID),
			}))
		}).Should(Succeed())
	})

	It("should reject spec.podTemplateRef pointing to a managed PodTemplate", func() {
		b1, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("b1"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		b1ManagedName := fmt.Sprintf("capacitybuffer-%s-managed-pod-template", b1.UID)

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{Name: b1ManagedName}))
		}).Should(Succeed())

		By("creating b2 pointing spec.podTemplateRef at b1's managed PodTemplate")
		b2, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("b2"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef(b1ManagedName),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		b2ManagedName := fmt.Sprintf("capacitybuffer-%s-managed-pod-template", b2.UID)

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b2", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(BeNil())
		}).Should(Succeed())
		_, err = k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b2ManagedName, metav1.GetOptions{})
		Expect(k8serrors.IsNotFound(err)).To(BeTrue())

		By("updating b1 to self-reference its own managed PodTemplate")
		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			b.Spec.PodTemplateRef = &v1beta1.LocalObjectRef{Name: b1ManagedName}
			_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Update(ctx, b, metav1.UpdateOptions{})
			g.Expect(err).NotTo(HaveOccurred())
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(BeNil())
		}).Should(Succeed())
	})

	It("should stay ready during finalizer-held managed PodTemplate deletion and recreate it once cleared", func() {
		b1, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("b1"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		b1ManagedName := fmt.Sprintf("capacitybuffer-%s-managed-pod-template", b1.UID)

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{Name: b1ManagedName}))
		}).Should(Succeed())

		By("holding the managed PodTemplate in Terminating with a finalizer and verifying b1 stays Ready")
		var terminatingUID types.UID
		Eventually(func(g Gomega) {
			pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b1ManagedName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			terminatingUID = pt.UID
			pt.Finalizers = []string{"testing.x-k8s.io/hold"}
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
			g.Expect(err).NotTo(HaveOccurred())
		}).Should(Succeed())
		Expect(k8sClient.CoreV1().PodTemplates(namespace).Delete(ctx, b1ManagedName, metav1.DeleteOptions{})).To(Succeed())

		Consistently(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{Name: b1ManagedName}))
		}, 300*time.Millisecond, 100*time.Millisecond).Should(Succeed())

		By("clearing the finalizer so DeleteFunc via PodTemplateRefIndex immediately recreates the managed PodTemplate")
		Eventually(func(g Gomega) {
			pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b1ManagedName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			pt.Finalizers = nil
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
			g.Expect(err).NotTo(HaveOccurred())
		}).Should(Succeed())

		Eventually(func(g Gomega) {
			pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b1ManagedName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pt.UID).NotTo(Equal(terminatingUID))
			g.Expect(pt.DeletionTimestamp).To(BeNil())
		}).Should(Succeed())
	})

	It("should not re-adopt an orphaned managed PodTemplate during --cascade=orphan deletion", func() {
		b1, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("b1"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef("source-pt"),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())
		b1ManagedName := fmt.Sprintf("capacitybuffer-%s-managed-pod-template", b1.UID)

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionTrue(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(Equal(&v1beta1.LocalObjectRef{Name: b1ManagedName}))
		}).Should(Succeed())

		By("deleting b1 with DeletePropagationOrphan and clearing ownerReferences on its managed PodTemplate")
		Expect(buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Delete(ctx, "b1", metav1.DeleteOptions{
			PropagationPolicy: new(metav1.DeletePropagationOrphan),
		})).To(Succeed())
		DeferCleanup(func() {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b1", metav1.GetOptions{})
			if err != nil {
				return
			}
			b.Finalizers = nil
			_, _ = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Update(ctx, b, metav1.UpdateOptions{})
		})

		Eventually(func(g Gomega) {
			pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b1ManagedName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			pt.OwnerReferences = nil
			_, err = k8sClient.CoreV1().PodTemplates(namespace).Update(ctx, pt, metav1.UpdateOptions{})
			g.Expect(err).NotTo(HaveOccurred())
		}).Should(Succeed())

		By("creating b2 referencing the orphaned managed PodTemplate and verifying both non-adoption and rejection")
		_, err = buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Create(ctx, testutil.NewBuffer(
			testutil.WithName("b2"),
			testutil.WithNamespace[*v1beta1.CapacityBuffer](namespace),
			testutil.WithPodTemplateRef(b1ManagedName),
			testutil.WithReplicas(1),
			testutil.WithActiveProvisioningStrategy(),
		), metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			b, err := buffersClient.AutoscalingV1beta1().CapacityBuffers(namespace).Get(ctx, "b2", metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(meta.IsStatusConditionFalse(b.Status.Conditions, cbapi.ReadyForProvisioningCondition)).To(BeTrue())
			g.Expect(b.Status.PodTemplateRef).To(BeNil())
		}).Should(Succeed())

		Consistently(func(g Gomega) {
			pt, err := k8sClient.CoreV1().PodTemplates(namespace).Get(ctx, b1ManagedName, metav1.GetOptions{})
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pt.OwnerReferences).To(BeEmpty())
		}, 300*time.Millisecond, 100*time.Millisecond).Should(Succeed())
	})
})
