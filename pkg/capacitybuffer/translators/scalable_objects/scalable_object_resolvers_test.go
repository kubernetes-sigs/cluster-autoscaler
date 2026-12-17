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

package scalableobject

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	buffersfake "k8s.io/autoscaler/cluster-autoscaler/apis/capacitybuffer/client/clientset/versioned/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	cbclient "sigs.k8s.io/cluster-autoscaler/pkg/capacitybuffer/client"
)

func TestSupportedScalableObjectResolversAreKeyedByReferencedApiGroup(t *testing.T) {
	resolvers := map[string]ScalableObjectTemplateResolver{}
	for _, resolver := range GetSupportedScalableObjectResolvers(nil) {
		resolvers[resolver.GetResolverKey()] = resolver
	}

	tests := []struct {
		name     string
		apiGroup string
		kind     string
	}{
		{name: "deployment", apiGroup: "apps", kind: DeploymentKind},
		{name: "replica set", apiGroup: "apps", kind: ReplicaSetKind},
		{name: "stateful set", apiGroup: "apps", kind: StatefulSetKind},
		{name: "job", apiGroup: "batch", kind: JobKind},
		{name: "replication controller in the core group", apiGroup: "", kind: ReplicationControllerKind},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, found := resolvers[GetResolverKey(test.apiGroup, test.kind)]
			if !found {
				t.Errorf("failed to find resolver for apiGroup: %s, kind: %s", test.apiGroup, test.kind)
			}
		})
	}
}

func TestSupportedScalableObjectResolversSetControllerOwnerReference(t *testing.T) {
	const namespace = "default"
	baseTemplate := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{"app": "test"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "app", Image: "nginx"}},
		},
	}

	kubeClient := kubefake.NewClientset(
		&appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "my-deploy", Namespace: namespace, UID: types.UID("dep-uid")},
			Spec:       appsv1.DeploymentSpec{Replicas: new(int32(3)), Template: *baseTemplate.DeepCopy()},
		},
		&appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{Name: "my-rs", Namespace: namespace, UID: types.UID("rs-uid")},
			Spec:       appsv1.ReplicaSetSpec{Replicas: new(int32(4)), Template: *baseTemplate.DeepCopy()},
		},
		&appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "my-sts", Namespace: namespace, UID: types.UID("sts-uid")},
			Spec:       appsv1.StatefulSetSpec{Replicas: new(int32(5)), Template: *baseTemplate.DeepCopy()},
		},
		&corev1.ReplicationController{
			ObjectMeta: metav1.ObjectMeta{Name: "my-rc", Namespace: namespace, UID: types.UID("rc-uid")},
			Spec:       corev1.ReplicationControllerSpec{Replicas: new(int32(2)), Template: baseTemplate.DeepCopy()},
		},
		&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "my-job", Namespace: namespace, UID: types.UID("job-uid")},
			Spec:       batchv1.JobSpec{Parallelism: new(int32(6)), Template: *baseTemplate.DeepCopy()},
		},
	)
	client, err := cbclient.NewCapacityBufferClientFromClients(buffersfake.NewClientset(), kubeClient, nil, nil)
	if err != nil {
		t.Fatalf("failed to create CapacityBufferClient: %v", err)
	}

	resolvers := map[string]ScalableObjectTemplateResolver{}
	for _, r := range GetSupportedScalableObjectResolvers(client) {
		resolvers[r.GetResolverKey()] = r
	}

	tests := []struct {
		name            string
		apiGroup        string
		ownerRef        metav1.OwnerReference
		wantReplicas    *int32
		cachedOwnerRefs func() ([]metav1.OwnerReference, error)
	}{
		{
			name:         "deployment",
			apiGroup:     ApiGroupApps,
			ownerRef:     metav1.OwnerReference{APIVersion: "apps/v1", Kind: DeploymentKind, Name: "my-deploy", UID: "dep-uid", Controller: new(true)},
			wantReplicas: new(int32(3)),
			cachedOwnerRefs: func() ([]metav1.OwnerReference, error) {
				obj, err := client.GetDeployment(namespace, "my-deploy")
				if err != nil {
					return nil, err
				}
				return obj.Spec.Template.OwnerReferences, nil
			},
		},
		{
			name:         "replica set",
			apiGroup:     ApiGroupApps,
			ownerRef:     metav1.OwnerReference{APIVersion: "apps/v1", Kind: ReplicaSetKind, Name: "my-rs", UID: "rs-uid", Controller: new(true)},
			wantReplicas: new(int32(4)),
			cachedOwnerRefs: func() ([]metav1.OwnerReference, error) {
				obj, err := client.GetReplicaSet(namespace, "my-rs")
				if err != nil {
					return nil, err
				}
				return obj.Spec.Template.OwnerReferences, nil
			},
		},
		{
			name:         "stateful set",
			apiGroup:     ApiGroupApps,
			ownerRef:     metav1.OwnerReference{APIVersion: "apps/v1", Kind: StatefulSetKind, Name: "my-sts", UID: "sts-uid", Controller: new(true)},
			wantReplicas: new(int32(5)),
			cachedOwnerRefs: func() ([]metav1.OwnerReference, error) {
				obj, err := client.GetStatefulSet(namespace, "my-sts")
				if err != nil {
					return nil, err
				}
				return obj.Spec.Template.OwnerReferences, nil
			},
		},
		{
			name:         "replication controller",
			apiGroup:     ApiGroupCore,
			ownerRef:     metav1.OwnerReference{APIVersion: "v1", Kind: ReplicationControllerKind, Name: "my-rc", UID: "rc-uid", Controller: new(true)},
			wantReplicas: new(int32(2)),
			cachedOwnerRefs: func() ([]metav1.OwnerReference, error) {
				obj, err := client.GetReplicationController(namespace, "my-rc")
				if err != nil {
					return nil, err
				}
				return obj.Spec.Template.OwnerReferences, nil
			},
		},
		{
			name:         "job",
			apiGroup:     ApiGroupBatch,
			ownerRef:     metav1.OwnerReference{APIVersion: "batch/v1", Kind: JobKind, Name: "my-job", UID: "job-uid", Controller: new(true)},
			wantReplicas: new(int32(6)),
			cachedOwnerRefs: func() ([]metav1.OwnerReference, error) {
				obj, err := client.GetJob(namespace, "my-job")
				if err != nil {
					return nil, err
				}
				return obj.Spec.Template.OwnerReferences, nil
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolver := resolvers[GetResolverKey(tc.apiGroup, tc.ownerRef.Kind)]
			gotTemplate, gotReplicas, err := resolver.GetTemplateAndReplicas(namespace, tc.ownerRef.Name)
			if err != nil {
				t.Fatalf("GetTemplateAndReplicas() error = %v", err)
			}

			wantTemplate := baseTemplate.DeepCopy()
			wantTemplate.OwnerReferences = []metav1.OwnerReference{tc.ownerRef}
			if diff := cmp.Diff(wantTemplate, gotTemplate); diff != "" {
				t.Errorf("template mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantReplicas, gotReplicas); diff != "" {
				t.Errorf("replicas mismatch (-want +got):\n%s", diff)
			}

			cachedRefs, err := tc.cachedOwnerRefs()
			if err != nil {
				t.Fatalf("failed to read cached object: %v", err)
			}
			if len(cachedRefs) != 0 {
				t.Errorf("cached template OwnerReferences mutated: got %v, want empty", cachedRefs)
			}
		})
	}
}

func TestReplicationControllerNilTemplate(t *testing.T) {
	const namespace = "default"
	rc := &corev1.ReplicationController{
		ObjectMeta: metav1.ObjectMeta{Name: "nil-tpl-rc", Namespace: namespace, UID: types.UID("rc-nil-uid")},
		Spec:       corev1.ReplicationControllerSpec{Replicas: new(int32(1))},
	}
	client, err := cbclient.NewCapacityBufferClientFromClients(buffersfake.NewClientset(), kubefake.NewClientset(rc), nil, nil)
	if err != nil {
		t.Fatalf("failed to create CapacityBufferClient: %v", err)
	}

	var rcResolver ScalableObjectTemplateResolver
	for _, r := range GetSupportedScalableObjectResolvers(client) {
		if r.GetResolverKey() == GetResolverKey(ApiGroupCore, ReplicationControllerKind) {
			rcResolver = r
			break
		}
	}
	if rcResolver == nil {
		t.Fatal("ReplicationController resolver not found")
	}
	if _, _, err := rcResolver.GetTemplateAndReplicas(namespace, rc.Name); err == nil {
		t.Fatal("expected error for ReplicationController with nil template, got nil")
	}
}
