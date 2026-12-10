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

package clusterstate

import (
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const clusterAutoscalerModulePrefix = "sigs.k8s.io/cluster-autoscaler/"

// TestSubpackageDependencyDAG mechanically enforces the strict one-way import allowlist
// for every subpackage under pkg/clusterstate/.
func TestSubpackageDependencyDAG(t *testing.T) {
	allowedImportsBySubpkg := map[string]map[string]bool{
		"api": {},
		"scaleupfailures": {
			"pkg/cloudprovider": true,
		},
		"utils": {
			"pkg/cloudprovider":    true,
			"pkg/clusterstate/api": true,
		},
		"observer": {
			"pkg/clusterstate/utils":                    true,
			"pkg/cloudprovider":                         true,
			"pkg/processors/nodegroups/asyncnodegroups": true,
			"pkg/utils/kubernetes":                      true,
			"pkg/utils/taints":                          true,
		},
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("failed to read pkg/clusterstate directory: %v", err)
	}

	seenSubpkgs := make(map[string]bool)
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") || entry.Name() == "testdata" {
			continue
		}
		subpkg := entry.Name()
		seenSubpkgs[subpkg] = true
		allowed, ok := allowedImportsBySubpkg[subpkg]
		if !ok {
			t.Errorf("subpackage %q is not listed in allowedImportsBySubpkg; add its allowed dependency matrix entry", subpkg)
			continue
		}

		t.Run(subpkg, func(t *testing.T) {
			fset := token.NewFileSet()
			checkedFiles := 0
			err := filepath.WalkDir(subpkg, func(fullPath string, d fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if d.IsDir() {
					if fullPath != subpkg && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
						return filepath.SkipDir
					}
					return nil
				}
				if !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
					return nil
				}
				checkedFiles++
				astFile, err := parser.ParseFile(fset, fullPath, nil, parser.ImportsOnly)
				if err != nil {
					t.Fatalf("failed to parse %s: %v", fullPath, err)
				}
				for _, imp := range astFile.Imports {
					impPath, err := strconv.Unquote(imp.Path.Value)
					if err != nil {
						t.Fatalf("failed to unquote import %s in %s: %v", imp.Path.Value, fullPath, err)
					}
					if !strings.HasPrefix(impPath, clusterAutoscalerModulePrefix) {
						continue
					}
					rel := strings.TrimPrefix(impPath, clusterAutoscalerModulePrefix)
					if !allowed[rel] {
						t.Errorf("%s imports disallowed package %q (pkg/clusterstate/%s may only import allowed packages in the DAG)", fullPath, impPath, subpkg)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatalf("failed to walk subpackage %q: %v", subpkg, err)
			}
			if checkedFiles == 0 {
				t.Errorf("subpackage %q contains no non-test .go files", subpkg)
			}
		})
	}

	for subpkg := range allowedImportsBySubpkg {
		if !seenSubpkgs[subpkg] {
			t.Errorf("expected subpackage %q listed in allowedImportsBySubpkg was not found", subpkg)
		}
	}
}
