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

// The four ways the claim breaks are reported apart, because the remedies are
// different: a rename, a misplaced comment, a missing test, work not started.
func TestAuditSeparatesTheWaysTraceabilityBreaks(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"good.go": `package p

// spec:Demo.implemented_rule
func Good() {}
`,
		"renamed.go": `package p

// spec:Demo.gone_rule
func Renamed() {}
`,
		"misplaced.go": `package p

func Misplaced() {
	// spec:Demo.implemented_rule
	_ = 1
}
`,
	})

	rep, err := Audit(root, nil)
	require.NoError(t, err)

	require.Equal(t, []string{"Demo.implemented_rule", "Demo.untouched_rule"}, rep.Rules)
	require.Len(t, rep.Tagged["Demo.implemented_rule"], 1)
	require.Equal(t, "Good", rep.Tagged["Demo.implemented_rule"][0].Decl)

	require.Len(t, rep.Dangling, 1)
	require.Contains(t, rep.Dangling[0], "declares no \"gone_rule\"")

	require.Len(t, rep.Unresolved, 1)
	require.Contains(t, rep.Unresolved[0], "marks no declaration")

	require.Equal(t, []string{"Demo.untouched_rule"}, rep.Untagged,
		"a rule the code has not reached yet is a TODO, not a violation")

	require.Len(t, rep.Violations(), 2, "a TODO must not fail a build")
}

// Without a profile the exercise question is unanswered, which is not the same
// as answered no.
func TestAuditWithoutAProfileSkipsTheExerciseCheck(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"good.go": `package p

// spec:Demo.implemented_rule
func Good() {}
`,
	})

	rep, err := Audit(root, nil)
	require.NoError(t, err)
	require.Empty(t, rep.Unexercised)

	cov, err := ParseCoverage("mode: set\ngood.go:4.14,4.16 1 0\n")
	require.NoError(t, err)
	rep, err = Audit(root, cov)
	require.NoError(t, err)
	require.Len(t, rep.Unexercised, 1, "a covered file with no hits means no test ran it")
}

func TestAuditNeedsTheLeanModules(t *testing.T) {
	t.Parallel()

	_, err := Audit(fixture(t, map[string]string{"x.go": "package p\n"}), nil)
	require.Error(t, err)
}

// A tag belongs on production code. Test files carry tags only as fixture
// text, and scanning them makes a test's own strings read as findings - which
// is how the driver reported four violations against itself on its first run.
func TestAuditSkipsTestFiles(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{
		"spec/lean/Archival/Demo.lean": leanModule,
		"p_test.go": `package p

const fixture = "// spec:Nonexistent.rule"
`,
	})

	rep, err := Audit(root, nil)
	require.NoError(t, err)
	require.Empty(t, rep.Violations())
}

// A rule is a theorem. A structure or abbreviation is vocabulary the rules are
// written in: a tag may name one, but demanding an implementation of a type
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
		"good.go": `package p

// spec:Demo.Shape
func Good() {}
`,
	})

	rep, err := Audit(root, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"Demo.the_only_rule"}, rep.Rules)
	require.Empty(t, rep.Dangling, "a tag naming vocabulary is still a valid tag")
	require.Len(t, rep.Tagged["Demo.Shape"], 1)
	require.Equal(t, []string{"Demo.the_only_rule"}, rep.Untagged)
}

func TestTheCheckedInTodoListIsCurrent(t *testing.T) {
	root := repoRoot(t)

	rep, err := Audit(root, nil)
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

func TestEveryTagInTheTreeResolvesToADeclaration(t *testing.T) {
	root := repoRoot(t)

	rep, err := Audit(root, nil)
	if err != nil {
		t.Fatalf("audit: %v", err)
	}
	for _, v := range rep.Violations() {
		t.Errorf("%s", v)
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

	rep, err := Audit(root, nil)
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
