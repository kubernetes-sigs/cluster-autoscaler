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

// Command print-crds prints all embedded Cluster Autoscaler CRD manifests
// from k8s.io/autoscaler/cluster-autoscaler/apis as a multi-document YAML stream.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"k8s.io/autoscaler/cluster-autoscaler/apis"
)

func main() {
	if err := writeCRDs(os.Stdout, apis.AllCRDs); err != nil {
		fmt.Fprintf(os.Stderr, "error writing CRDs: %v\n", err)
		os.Exit(1)
	}
}

func writeCRDs(w io.Writer, crds [][]byte) error {
	written := 0
	for _, raw := range crds {
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("---")) {
			continue
		}
		if !hasDocumentSeparator(trimmed) {
			if _, err := io.WriteString(w, "---\n"); err != nil {
				return err
			}
		}
		if _, err := w.Write(trimmed); err != nil {
			return err
		}
		if _, err := io.WriteString(w, "\n"); err != nil {
			return err
		}
		written++
	}
	if written == 0 {
		return errors.New("no CRD manifests to write")
	}
	return nil
}

func hasDocumentSeparator(doc []byte) bool {
	return bytes.HasPrefix(doc, []byte("---\n")) || bytes.HasPrefix(doc, []byte("---\r\n"))
}
