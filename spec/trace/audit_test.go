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
	"testing"

	"github.com/stretchr/testify/require"
)

func fixture(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, []byte(body), 0o644))
	}
	return root
}

const leanModule = `namespace Archival
theorem implemented_rule : True := trivial
theorem untouched_rule : True := trivial
end Archival
`

func TestAuditNeedsTheLeanModules(t *testing.T) {
	t.Parallel()

	_, err := Audit(fixture(t, map[string]string{"x.go": "package p\n"}))
	require.Error(t, err)
}

// A rule is a theorem. A structure or abbreviation is vocabulary the rules are
// written in: a row may cite one, but demanding an implementation of a type
// would pad the TODO list with work nobody should do.
func TestOnlyTheoremsCountAsRules(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": `namespace Archival
abbrev Vocabulary := Nat
structure Shape where
  x : Nat
def helper : Nat := 0
theorem the_only_rule : True := trivial
end Archival
`,
	})

	rep, err := Audit(root)
	require.NoError(t, err)
	require.Equal(t, []string{"Demo.the_only_rule"}, rep.Rules)
	require.Contains(t, rep.Declared, "Demo.Shape",
		"a row may cite vocabulary, so it has to resolve")
}

func TestTheCheckedInTodoListIsCurrent(t *testing.T) {
	root := repoRoot(t)

	rep, err := Audit(root)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	claims, _, err := TableClaims(root, nil)
	if err != nil {
		t.Fatalf("table claims: %v", err)
	}
	want := TodoList(rep, claims)

	path := filepath.Join(root, "spec", "lean", "TODO.md")
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(got) != want {
		t.Fatalf("%s is stale; regenerate with\n"+
			"  go run ./spec/trace/cmd/spectrace -root . -retest -todo spec/lean/TODO.md", path)
	}
}

// A library is a directory under spec/lean, and the spec has two of them: the
// archival modules, and the storage coordinate system they rest on. The walk
// has to cover both, or a rule in the newer library resolves to nothing and
// every row naming it is silently unclaimed.
func TestEveryLeanLibraryIsRead(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival.lean":       "import Archival.Demo\n",
		"spec/lean/Archival/Demo.lean":  leanModule,
		"spec/lean/Storage.lean":        "import Storage.Coords\n",
		"spec/lean/Storage/Coords.lean": "namespace Storage\ntheorem a_coordinate_rule : True := trivial\nend Storage\n",
	})

	rep, err := Audit(root)
	require.NoError(t, err)
	require.Contains(t, rep.Rules, "Coords.a_coordinate_rule")
	require.Contains(t, rep.Rules, "Demo.implemented_rule")
}

// A library root beside the directory it names is imports only, so reading it
// as a module would declare an empty one under the library's own name.
func TestALibraryRootIsNotAModule(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival.lean":      "import Archival.Demo\n",
		"spec/lean/Archival/Demo.lean": leanModule,
	})

	decls, err := leanDeclarations(root, ParseDecls)
	require.NoError(t, err)
	require.NotContains(t, decls, "Archival")
	require.Contains(t, decls, "Demo")
}

// Two libraries declaring one module name would make a rule ID ambiguous, and
// the ID is the whole mechanism. Refuse it rather than let one win.
func TestTwoLibrariesCannotShareAModuleName(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"spec/lean/Storage/Demo.lean":  "namespace Storage\ntheorem other : True := trivial\nend Storage\n",
	})

	_, err := leanDeclarations(root, ParseDecls)
	require.ErrorContains(t, err, "Demo")
}

// The repository's own spec, as the check that the two libraries both resolve
// for real rather than only in a fixture.
func TestTheRepositorySpecHasRulesInEveryLibrary(t *testing.T) {
	root := repoRoot(t)

	dirs, err := LeanModuleDirs(root)
	require.NoError(t, err)
	libs := map[string]struct{}{}
	for _, dir := range dirs {
		libs[dir] = struct{}{}
	}
	require.Contains(t, libs, "spec/lean/Archival")
	require.Contains(t, libs, "spec/lean/Storage")
	require.Equal(t, "spec/lean/Storage", dirs["Coordinates"])
}

// The site report is coverage-independent, so the checked-in copy is
// reproducible from the table alone. Keeping it current is what turns the
// duplicate side of the audit into a ratchet: a row that attributes one rule to
// several declarations cannot be added without the group showing up here.
func TestTheCheckedInSiteReportIsCurrent(t *testing.T) {
	root := repoRoot(t)

	rep, err := Audit(root)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	claims, _, err := TableClaims(root, nil)
	if err != nil {
		t.Fatalf("table claims: %v", err)
	}
	want := SiteReport(rep, claims)

	path := filepath.Join(root, "spec", "lean", "SITES.md")
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if string(got) != want {
		t.Fatalf("%s is stale; regenerate with\n"+
			"  go run ./spec/trace/cmd/spectrace -root . -retest -sites spec/lean/SITES.md", path)
	}
}

// A rule the table ties to one declaration is traced; one tied to several is
// not, because nothing says which of them carries it. Grouping by site-set
// recovers the row, so one coarse row reports as one group rather than as one
// finding per rule it names.
func TestUntracedGroupsRulesByTheirSiteSet(t *testing.T) {
	claims := []Claim{
		{File: "a.go", Decl: "One", Rules: []string{"Demo.shared", "Demo.alone"}},
		{File: "b.go", Decl: "Two", Rules: []string{"Demo.shared"}},
		{File: "c.go", Decl: "Three", Rules: []string{"Demo.other"}},
	}

	sites := RuleSites(claims)
	require.Len(t, sites["Demo.alone"], 1, "a rule named by one declaration is traced")
	require.Len(t, sites["Demo.shared"], 2, "a rule named by two is not")

	groups := Untraced(claims)
	require.Len(t, groups, 1, "only the rule with several sites is reported")
	require.Equal(t, []string{"Demo.shared"}, groups[0].Rules)
	require.Equal(t, []string{"`a.go` `One`", "`b.go` `Two`"}, groups[0].Sites)
}
