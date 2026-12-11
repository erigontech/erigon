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
	"fmt"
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

	decls, err := leanDeclarations(root, ParseDecls)
	require.NoError(t, err, "the Lean spec must be readable for the tags to mean anything")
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
		// A tag belongs on production code. In a test file the same text is
		// fixture material, so reading it as a claim turns a driver test's own
		// strings into findings.
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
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

func TestCitationsAndPathsAreParsed(t *testing.T) {
	doc := "| `Quorum.learn` | `AVAILABILITY.md` § Nodes are partial | `db/snapshotsync/canonical_view.go` | **full** |\n"
	require.Equal(t, []Citation{{Doc: "AVAILABILITY.md", Section: "Nodes are partial"}}, Citations(doc))
	require.Equal(t, []string{"AVAILABILITY.md", "db/snapshotsync/canonical_view.go"}, ReferencedPaths(doc))
	require.Equal(t, []string{"The tiers", "Sub"}, Headings("## The tiers\ntext\n### Sub\n"))
}

// These documents structure themselves with a bold lead-in as often as with a
// heading, and a citation names either. Reading only headings made two rows
// cite prose that was there and report it missing.
func TestABoldLeadInIsASection(t *testing.T) {
	require.Equal(t,
		[]string{"The tiers", "A verdict is about a coordinate"},
		Headings("## The tiers\n\n**A verdict is about a coordinate.** This file opens by\nsaying a level answers.\n"))
}

// A bold run inside a sentence is emphasis, not a section anchor.
func TestEmphasisMidParagraphIsNotASection(t *testing.T) {
	require.Empty(t, Headings("A level answers **value**, absent or unreadable.\n"))
}

func TestUnresolvedCitationsReportsARenamedSection(t *testing.T) {
	headings := map[string][]string{"AVAILABILITY.md": {"Nodes are partial, so the catalogue cannot be a union of offers"}}
	require.Empty(t, UnresolvedCitations([]Citation{{Doc: "AVAILABILITY.md", Section: "Nodes are partial"}}, headings))

	bad := UnresolvedCitations([]Citation{
		{Doc: "AVAILABILITY.md", Section: "Renamed away"},
		{Doc: "GONE.md", Section: "Whatever"},
	}, headings)
	require.Len(t, bad, 2)
	require.Contains(t, strings.Join(bad, "\n"), `AVAILABILITY.md has no section containing "Renamed away"`)
	require.Contains(t, strings.Join(bad, "\n"), `no document "GONE.md"`)
}

// A rule's chain starts in prose, so the table's references to the design docs
// and to the code have to resolve. A renamed file or section would otherwise
// leave a citation that reads exactly like a live one.
func TestTheTraceabilityTablesReferencesResolve(t *testing.T) {
	root := repoRoot(t)
	specDir := filepath.Join(root, "spec", "lean")

	body, err := os.ReadFile(filepath.Join(specDir, "TRACEABILITY.md"))
	require.NoError(t, err)
	table := string(body)

	headings := map[string][]string{}
	entries, err := os.ReadDir(specDir)
	require.NoError(t, err)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
			continue
		}
		docBody, readErr := os.ReadFile(filepath.Join(specDir, e.Name()))
		require.NoError(t, readErr)
		headings[e.Name()] = Headings(string(docBody))
	}

	cites := Citations(table)
	require.NotEmpty(t, cites, "the table cites no design section: the parse is broken, not the table empty")
	require.Empty(t, UnresolvedCitations(cites, headings))

	var missing []string
	for _, ref := range ReferencedPaths(table) {
		// A reference is written the way prose wants to read: repo-relative for
		// code, bare for a document or a Lean module beside this one.
		found := false
		for _, candidate := range []string{
			filepath.Join(root, ref),
			filepath.Join(specDir, ref),
			filepath.Join(specDir, "Archival", ref),
		} {
			if _, statErr := os.Stat(candidate); statErr == nil {
				found = true
				break
			}
		}
		if !found {
			missing = append(missing, ref)
		}
	}
	require.Empty(t, missing, "the table names paths that do not exist")
	t.Logf("%d citations and %d paths all resolve", len(cites), len(ReferencedPaths(table)))
}

func TestRuleRefsReadsAQualifiedReference(t *testing.T) {
	refs := RuleRefs("| `Quorum.hasQuorum`, `Residency.leaseEnd` | x |")
	require.Len(t, refs, 2)
	require.Equal(t, "Quorum", refs[0].Module)
	require.Equal(t, "hasQuorum", refs[0].Decl)
	require.Equal(t, "Residency", refs[1].Module)
	require.Equal(t, "leaseEnd", refs[1].Decl)
}

// The table's rule IDs are the Lean declarations, and nothing checked that
// until this test: a row naming a renamed or misspelled rule read as
// documentation while resolving to nothing. The generator this process is
// heading for cannot consume a row it cannot resolve, so an unresolvable one
// is a defect now rather than when the generator arrives.
func TestEveryRuleTheTableNamesExists(t *testing.T) {
	root := repoRoot(t)
	specDir := filepath.Join(root, "spec", "lean")

	table, err := os.ReadFile(filepath.Join(specDir, "TRACEABILITY.md"))
	require.NoError(t, err)

	decls := map[string]map[string]struct{}{}
	modules, err := os.ReadDir(filepath.Join(specDir, "Archival"))
	require.NoError(t, err)
	for _, m := range modules {
		if !strings.HasSuffix(m.Name(), ".lean") {
			continue
		}
		body, readErr := os.ReadFile(filepath.Join(specDir, "Archival", m.Name()))
		require.NoError(t, readErr)
		decls[strings.TrimSuffix(m.Name(), ".lean")] = ParseDecls(string(body))
	}
	require.NotEmpty(t, decls)

	refs := RuleRefs(string(table))
	require.NotEmpty(t, refs, "the table names no rule: the parse is broken, not the table empty")

	var dangling []string
	for _, r := range refs {
		known, ok := decls[r.Module]
		if !ok {
			// A capitalised dotted name that is not a Lean module is Go or
			// prose - `State.AuthorityByFragment`, say - and not this test's
			// business.
			continue
		}
		if _, ok := known[r.Decl]; !ok {
			dangling = append(dangling, fmt.Sprintf("TRACEABILITY.md:%d: %s declares no %q", r.Line, r.Module, r.Decl))
		}
	}
	require.Empty(t, dangling, "the table names rules that do not exist")
}
