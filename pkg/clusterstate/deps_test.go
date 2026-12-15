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
	"fmt"
	"go/build"
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

const clusterStatePkgRoot = "pkg/clusterstate"

// importGraph maps each module-relative package path (e.g., "pkg/clusterstate")
// to its sorted, deduplicated direct in-module imports.
type importGraph map[string][]string

// TestNoClusterStateRoundTripCycles verifies that no non-test package under
// pkg/clusterstate/... transitively depends on another package under pkg/
// outside pkg/clusterstate/... that imports back into pkg/clusterstate/...
// (a subsystem-level round-trip cycle).
//
// Why this test exists:
// Go's compiler enforces package-level acyclicity (A -> ... -> A), but permits
// round-trip coupling across distinct packages under the same directory
// (e.g., pkg/clusterstate -> pkg/foo -> pkg/clusterstate/api). In the past,
// transitive dependency cycles like these have crept into the codebase, making
// refactoring harder and blurring package boundaries. As pkg/clusterstate is
// split into focused subpackages, this test is an experiment to see whether
// mechanically enforcing subsystem acyclicity keeps boundaries clean without
// getting in the way of normal changes.
func TestNoClusterStateRoundTripCycles(t *testing.T) {
	repoRoot := filepath.Join("..", "..")
	modulePath, err := readModulePath(repoRoot)
	if err != nil {
		t.Fatalf("failed to read module path from go.mod: %v", err)
	}

	graph, err := collectModuleImports(repoRoot, modulePath)
	if err != nil {
		t.Fatalf("failed to scan pkg/ imports: %v", err)
	}

	csPkgs := clusterStatePackages(graph)
	if len(csPkgs) == 0 {
		t.Fatal("expected at least one package under pkg/clusterstate")
	}
	if !hasAnyImportEdge(graph) {
		t.Fatalf("expected at least one in-module import edge for module %q", modulePath)
	}

	for _, start := range csPkgs {
		for _, cycle := range findRoundTripCycles(start, graph) {
			t.Errorf(
				"pkg/clusterstate subsystem round-trip cycle: %s "+
					"(packages under %s/... must not transitively depend on a package outside %s that imports back into it; "+
					"break the cycle by moving shared code or removing an import edge — see TestNoClusterStateRoundTripCycles)",
				strings.Join(cycle, " -> "), clusterStatePkgRoot, clusterStatePkgRoot,
			)
		}
	}
}

func TestFindRoundTripCycles(t *testing.T) {
	tests := []struct {
		name  string
		start string
		graph importGraph
		want  [][]string
	}{
		{
			name:  "acyclic with internal subpackage imports",
			start: "pkg/clusterstate",
			graph: importGraph{
				"pkg/clusterstate":     {"pkg/clusterstate/api", "pkg/utils"},
				"pkg/clusterstate/api": {},
				"pkg/utils":            {"pkg/other"},
			},
			want: nil,
		},
		{
			name:  "multi-hop round-trip cycle",
			start: "pkg/clusterstate/observer",
			graph: importGraph{
				"pkg/clusterstate/observer": {"pkg/a"},
				"pkg/a":                     {"pkg/b"},
				"pkg/b":                     {"pkg/clusterstate/api"},
			},
			want: [][]string{
				{"pkg/clusterstate/observer", "pkg/a", "pkg/b", "pkg/clusterstate/api"},
			},
		},
		{
			name:  "direct internal import is skipped from caller and caught from subpackage",
			start: "pkg/clusterstate",
			graph: importGraph{
				"pkg/clusterstate":     {"pkg/clusterstate/sub"},
				"pkg/clusterstate/sub": {"pkg/outside"},
				"pkg/outside":          {"pkg/clusterstate/api"},
			},
			want: nil,
		},
		{
			name:  "terminates on cycle among outside packages",
			start: "pkg/clusterstate",
			graph: importGraph{
				"pkg/clusterstate": {"pkg/x"},
				"pkg/x":            {"pkg/y"},
				"pkg/y":            {"pkg/x"},
			},
			want: nil,
		},
		{
			name:  "converging diamond reports one shortest witness path and avoids prefix collision",
			start: "pkg/clusterstate",
			graph: importGraph{
				"pkg/clusterstate":  {"pkg/a", "pkg/b"},
				"pkg/a":             {"pkg/clusterstate2"},
				"pkg/b":             {"pkg/clusterstate2"},
				"pkg/clusterstate2": {"pkg/clusterstate/api"},
			},
			want: [][]string{
				{"pkg/clusterstate", "pkg/a", "pkg/clusterstate2", "pkg/clusterstate/api"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, findRoundTripCycles(tc.start, tc.graph))
		})
	}
}

func readModulePath(repoRoot string) (string, error) {
	goModPath := filepath.Join(repoRoot, "go.mod")
	data, err := os.ReadFile(goModPath)
	if err != nil {
		return "", err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "module" {
			return strings.Trim(fields[1], `"`), nil
		}
	}
	return "", fmt.Errorf("no module directive found in %s", goModPath)
}

// collectModuleImports walks non-test Go files under <repoRoot>/pkg (using the
// host's default build context) and returns each package's sorted direct imports
// within modulePath.
func collectModuleImports(repoRoot, modulePath string) (importGraph, error) {
	pkgDir := filepath.Join(repoRoot, "pkg")
	modulePrefix := modulePath + "/"
	fset := token.NewFileSet()
	importSets := make(map[string]map[string]bool)

	err := filepath.WalkDir(pkgDir, func(fullPath string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if shouldSkipDir(fullPath, pkgDir, d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}

		dir := filepath.Dir(fullPath)
		included, err := isNonTestGoFile(dir, d.Name())
		if err != nil {
			return fmt.Errorf("matching build constraints for %s: %w", fullPath, err)
		}
		if !included {
			return nil
		}

		relDir, err := filepath.Rel(repoRoot, dir)
		if err != nil {
			return err
		}
		relPkg := filepath.ToSlash(relDir)

		imports, err := parseModuleImports(fset, fullPath, modulePrefix)
		if err != nil {
			return err
		}
		if importSets[relPkg] == nil {
			importSets[relPkg] = make(map[string]bool)
		}
		for _, imp := range imports {
			importSets[relPkg][imp] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	graph := make(importGraph, len(importSets))
	for pkg, deps := range importSets {
		graph[pkg] = slices.Sorted(maps.Keys(deps))
	}
	return graph, nil
}

func shouldSkipDir(fullPath, scanRoot, name string) bool {
	if fullPath == scanRoot {
		return false
	}
	if strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" {
		return true
	}
	_, err := os.Stat(filepath.Join(fullPath, "go.mod"))
	return err == nil
}

// isNonTestGoFile reports whether name is a non-test .go source file matched by
// Go's default build context (build.Default.MatchFile).
func isNonTestGoFile(dir, name string) (bool, error) {
	if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
		return false, nil
	}
	return build.Default.MatchFile(dir, name)
}

func parseModuleImports(fset *token.FileSet, filePath, modulePrefix string) ([]string, error) {
	astFile, err := parser.ParseFile(fset, filePath, nil, parser.ImportsOnly)
	if err != nil {
		return nil, err
	}
	var imports []string
	for _, imp := range astFile.Imports {
		impPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			return nil, err
		}
		if rel, ok := strings.CutPrefix(impPath, modulePrefix); ok {
			imports = append(imports, rel)
		}
	}
	return imports, nil
}

func clusterStatePackages(graph importGraph) []string {
	var pkgs []string
	for pkg := range graph {
		if isClusterStatePkg(pkg) {
			pkgs = append(pkgs, pkg)
		}
	}
	slices.Sort(pkgs)
	return pkgs
}

func hasAnyImportEdge(graph importGraph) bool {
	for _, deps := range graph {
		if len(deps) > 0 {
			return true
		}
	}
	return false
}

// findRoundTripCycles runs a BFS from start's direct imports outside
// pkg/clusterstate/... and returns one shortest witness path per reachable
// re-entry edge back into pkg/clusterstate/... (visiting each outside package
// at most once per start). Direct imports between pkg/clusterstate/... packages
// are skipped here because each subpackage is checked as its own start.
func findRoundTripCycles(start string, graph importGraph) [][]string {
	type step struct {
		pkg  string
		path []string
	}

	visited := make(map[string]bool)
	var queue []step
	for _, dep := range graph[start] {
		if isClusterStatePkg(dep) {
			continue
		}
		visited[dep] = true
		queue = append(queue, step{pkg: dep, path: []string{start, dep}})
	}

	var cycles [][]string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]

		for _, next := range graph[cur.pkg] {
			if isClusterStatePkg(next) {
				cycles = append(cycles, append(slices.Clone(cur.path), next))
				continue
			}
			if visited[next] {
				continue
			}
			visited[next] = true
			queue = append(queue, step{pkg: next, path: append(slices.Clone(cur.path), next)})
		}
	}
	return cycles
}

func isClusterStatePkg(relPkg string) bool {
	return relPkg == clusterStatePkgRoot || strings.HasPrefix(relPkg, clusterStatePkgRoot+"/")
}
