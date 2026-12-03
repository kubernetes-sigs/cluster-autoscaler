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
	"slices"
	"testing"

	"k8s.io/autoscaler/cluster-autoscaler/apis"
)

func TestDecodeEmbeddedCRDs(t *testing.T) {
	const minimalCRD1 = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
  scope: Namespaced
  versions:
    - name: v1
      served: true
      storage: true
`

	const minimalCRD2 = `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: gadgets.example.com
spec:
  group: example.com
  names:
    kind: Gadget
    plural: gadgets
  scope: Namespaced
  versions:
    - name: v1
      served: true
      storage: true
`

	t.Run("embedded apis.AllCRDs", func(t *testing.T) {
		crds, err := decodeEmbeddedCRDs(apis.AllCRDs)
		if err != nil {
			t.Fatalf("decodeEmbeddedCRDs(apis.AllCRDs) returned unexpected error: %v", err)
		}

		names := make([]string, 0, len(crds))
		for _, crd := range crds {
			names = append(names, crd.Name)
		}

		expected := []string{
			"capacitybuffers.autoscaling.x-k8s.io",
			"capacityquotas.autoscaling.x-k8s.io",
			"provisioningrequests.autoscaling.x-k8s.io",
		}
		for _, want := range expected {
			if !slices.Contains(names, want) {
				t.Errorf("expected CRD %q in decoded CRDs %v", want, names)
			}
		}
	})

	t.Run("multi-document YAML with leading separators and comment-only docs", func(t *testing.T) {
		raw := [][]byte{
			[]byte("---\n# leading comment-only document\n---\n" + minimalCRD1 + "\n---\n# middle comment\n---\n" + minimalCRD2 + "\n---\n"),
		}
		crds, err := decodeEmbeddedCRDs(raw)
		if err != nil {
			t.Fatalf("decodeEmbeddedCRDs returned unexpected error: %v", err)
		}
		if len(crds) != 2 {
			t.Fatalf("expected 2 CRDs, got %d", len(crds))
		}
		if crds[0].Name != "widgets.example.com" || crds[1].Name != "gadgets.example.com" {
			t.Errorf("unexpected CRD names: %q, %q", crds[0].Name, crds[1].Name)
		}
	})

	errorCases := []struct {
		name string
		raw  [][]byte
	}{
		{
			name: "nil input",
			raw:  nil,
		},
		{
			name: "empty slice",
			raw:  [][]byte{},
		},
		{
			name: "empty document only",
			raw:  [][]byte{[]byte("")},
		},
		{
			name: "comment-only document",
			raw:  [][]byte{[]byte("---\n# only comments here\n")},
		},
		{
			name: "malformed YAML",
			raw:  [][]byte{[]byte("invalid: [yaml")},
		},
		{
			name: "non-CRD resource",
			raw:  [][]byte{[]byte("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: example\n")},
		},
		{
			name: "empty YAML object",
			raw:  [][]byte{[]byte("{}\n")},
		},
		{
			name: "CRD missing required fields",
			raw:  [][]byte{[]byte("apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata:\n  name: incomplete.example.com\n")},
		},
		{
			name: "CRD with empty apiVersion",
			raw: [][]byte{[]byte(`kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
`)},
		},
		{
			name: "CRD with wrong apiVersion",
			raw: [][]byte{[]byte(`apiVersion: apiextensions.k8s.io/v1beta1
kind: CustomResourceDefinition
metadata:
  name: widgets.example.com
spec:
  group: example.com
  names:
    kind: Widget
    plural: widgets
`)},
		},
		{
			name: "valid CRD followed by non-CRD",
			raw:  [][]byte{[]byte(minimalCRD1), []byte("apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n")},
		},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			crds, err := decodeEmbeddedCRDs(tc.raw)
			if err == nil {
				t.Fatalf("expected error for %s, got %d CRDs", tc.name, len(crds))
			}
		})
	}
}
