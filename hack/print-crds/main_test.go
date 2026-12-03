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

package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/autoscaler/cluster-autoscaler/apis"
	sigsyaml "sigs.k8s.io/yaml"
)

func TestWriteCRDs_AllCRDs(t *testing.T) {
	var buf bytes.Buffer
	if err := writeCRDs(&buf, apis.AllCRDs); err != nil {
		t.Fatalf("writeCRDs(apis.AllCRDs) returned unexpected error: %v", err)
	}

	out := buf.Bytes()
	if len(out) == 0 {
		t.Fatal("writeCRDs produced empty output")
	}
	if out[len(out)-1] != '\n' {
		t.Error("expected output to end with a newline")
	}

	reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(out)))
	var names []string
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("failed to read YAML document from output: %v", err)
		}
		var rawObj any
		if err := sigsyaml.Unmarshal(doc, &rawObj); err != nil {
			t.Fatalf("failed to parse YAML document: %v", err)
		}
		if rawObj == nil {
			continue
		}

		var crd apiextensionsv1.CustomResourceDefinition
		if err := sigsyaml.Unmarshal(doc, &crd); err != nil {
			t.Fatalf("failed to unmarshal CRD YAML: %v", err)
		}
		if crd.Kind != "CustomResourceDefinition" {
			t.Errorf("expected CustomResourceDefinition kind, got %q", crd.Kind)
		}
		names = append(names, crd.Name)
	}

	expected := []string{
		"capacitybuffers.autoscaling.x-k8s.io",
		"capacityquotas.autoscaling.x-k8s.io",
		"provisioningrequests.autoscaling.x-k8s.io",
	}
	for _, want := range expected {
		if !slices.Contains(names, want) {
			t.Errorf("expected CRD %q in output CRDs %v", want, names)
		}
	}
}

func TestWriteCRDs_EdgeCases(t *testing.T) {
	t.Run("no leading separator and missing trailing newline", func(t *testing.T) {
		input := [][]byte{
			[]byte("apiVersion: v1\nkind: First"),
			[]byte("apiVersion: v1\nkind: Second"),
		}
		var buf bytes.Buffer
		if err := writeCRDs(&buf, input); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		want := "---\napiVersion: v1\nkind: First\n---\napiVersion: v1\nkind: Second\n"
		if buf.String() != want {
			t.Errorf("unexpected output:\ngot:\n%q\nwant:\n%q", buf.String(), want)
		}
	})

	t.Run("mixed separators and extraneous whitespace", func(t *testing.T) {
		input := [][]byte{
			[]byte("\n\n---\napiVersion: v1\nkind: First\n\n"),
			[]byte("   \n"),
			[]byte("---\n"),
			[]byte("  \napiVersion: v1\nkind: Second  \n"),
		}
		var buf bytes.Buffer
		if err := writeCRDs(&buf, input); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		want := "---\napiVersion: v1\nkind: First\n---\napiVersion: v1\nkind: Second\n"
		if buf.String() != want {
			t.Errorf("unexpected output:\ngot:\n%q\nwant:\n%q", buf.String(), want)
		}
		if strings.Contains(buf.String(), "---\n---") {
			t.Errorf("output contains duplicate document separators: %q", buf.String())
		}
	})

	t.Run("CRLF document separator", func(t *testing.T) {
		input := [][]byte{
			[]byte("---\r\napiVersion: v1\r\nkind: First\r\n"),
			[]byte("---\r\napiVersion: v1\r\nkind: Second\r\n"),
		}
		var buf bytes.Buffer
		if err := writeCRDs(&buf, input); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		want := "---\r\napiVersion: v1\r\nkind: First\n---\r\napiVersion: v1\r\nkind: Second\n"
		if buf.String() != want {
			t.Errorf("unexpected output:\ngot:\n%q\nwant:\n%q", buf.String(), want)
		}
		if strings.Contains(buf.String(), "---\n---") || strings.Contains(buf.String(), "---\r\n---") {
			t.Errorf("output contains duplicate document separators: %q", buf.String())
		}
	})

	t.Run("comment before document separator", func(t *testing.T) {
		input := [][]byte{
			[]byte("# generated header\n---\napiVersion: v1\nkind: First\n"),
			[]byte("apiVersion: v1\nkind: Second\n"),
		}
		var buf bytes.Buffer
		if err := writeCRDs(&buf, input); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		reader := k8syaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(buf.Bytes())))
		var kinds []string
		for {
			doc, err := reader.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("failed to read YAML document: %v", err)
			}
			var rawObj any
			if err := sigsyaml.Unmarshal(doc, &rawObj); err != nil {
				t.Fatalf("failed to parse YAML document: %v", err)
			}
			if rawObj == nil {
				continue
			}
			var obj struct {
				Kind string `json:"kind"`
			}
			if err := sigsyaml.Unmarshal(doc, &obj); err != nil {
				t.Fatalf("failed to unmarshal document: %v", err)
			}
			kinds = append(kinds, obj.Kind)
		}
		if !slices.Equal(kinds, []string{"First", "Second"}) {
			t.Errorf("expected kinds [First Second], got %v", kinds)
		}
	})

	emptyCases := []struct {
		name  string
		input [][]byte
	}{
		{name: "nil slice", input: nil},
		{name: "empty slice", input: [][]byte{}},
		{name: "whitespace only", input: [][]byte{[]byte("   \n\t\n")}},
		{name: "separator only", input: [][]byte{[]byte("---\n")}},
	}
	for _, tc := range emptyCases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := writeCRDs(&buf, tc.input); err == nil {
				t.Fatalf("expected error for %s, got output %q", tc.name, buf.String())
			}
		})
	}
}
