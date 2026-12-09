// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package trace

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseTagsReadsBothForms(t *testing.T) {
	tags := ParseTags("x.go", "// spec:Quorum.demote\nfunc a() {}\n// spec:deprecated:Residency.available\nfunc b() {}\n")
	require.Len(t, tags, 2)
	require.Equal(t, Tag{File: "x.go", Line: 1, Module: "Quorum", Decl: "demote"}, tags[0])
	require.Equal(t, Tag{File: "x.go", Line: 3, Module: "Residency", Decl: "available", Deprecated: true}, tags[1])
}

func TestParseDeclsReadsEveryDeclarationKind(t *testing.T) {
	decls := ParseDecls("def leaseEnd (p : Nat) : Nat := p\ntheorem foo : True := trivial\nstructure Holding where\n  x : Nat\nabbrev Piece := Nat\ninductive Actor\n  | builder\n")
	for _, want := range []string{"leaseEnd", "foo", "Holding", "Piece", "Actor"} {
		require.Contains(t, decls, want)
	}
}

// The point of the checker: a tag that names nothing must be reported, and a
// renamed theorem is exactly that case.
func TestDanglingReportsATagNamingNothing(t *testing.T) {
	decls := map[string]map[string]struct{}{"Quorum": {"demote": {}}}
	bad := Dangling([]Tag{
		{File: "a.go", Line: 7, Module: "Quorum", Decl: "demote"},
		{File: "b.go", Line: 9, Module: "Quorum", Decl: "renamed_away"},
		{File: "c.go", Line: 1, Module: "Nonesuch", Decl: "whatever"},
	}, decls)
	require.Len(t, bad, 2)
	require.Contains(t, strings.Join(bad, "\n"), `b.go:9: Quorum declares no "renamed_away"`)
	require.Contains(t, strings.Join(bad, "\n"), `c.go:1: no Lean module "Nonesuch"`)
}

// The repo-wide check. Every spec tag in the tree must name a rule the Lean
// spec declares — the first step of making divergence a build failure rather
// than a stale comment.
//
// This reads every .go file in the tree, so Go will not cache its result
// across any source change. That is the honest cost of a tree-wide claim:
// restricting the walk to make it cacheable would mean a tag outside the
// chosen directories goes unchecked, which is the defect this exists to find.
func TestEverySpecTagNamesARealRule(t *testing.T) {
	root := repoRoot(t)

	decls := map[string]map[string]struct{}{}
	leanDir := filepath.Join(root, "spec", "lean", "Archival")
	entries, err := os.ReadDir(leanDir)
	require.NoError(t, err, "the Lean spec must be readable for the tags to mean anything")
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".lean") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(leanDir, e.Name()))
		require.NoError(t, err)
		decls[strings.TrimSuffix(e.Name(), ".lean")] = ParseDecls(string(body))
	}
	require.NotEmpty(t, decls)

	var tags []Tag
	require.NoError(t, filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "build", ".lake", "node_modules", "tests":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		body, readErr := os.ReadFile(path)
		if readErr != nil {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		tags = append(tags, ParseTags(rel, string(body))...)
		return nil
	}))

	require.NotEmpty(t, tags, "no spec tags found: the walk is broken, not the tree clean")
	require.Empty(t, Dangling(tags, decls))
	t.Logf("%d spec tags, all naming declared rules", len(tags))
}

func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	require.NoError(t, err)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		require.NotEqual(t, dir, parent, "no go.mod above the test's directory")
		dir = parent
	}
}
