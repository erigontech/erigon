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

// Package trace checks that the Go tree's spec tags name rules the Lean spec
// actually declares.
//
// A tag is a claim that some code implements a proven rule. The claim is only
// worth making if it can be falsified, which it cannot be while the rule name
// is prose: a renamed or deleted theorem leaves the tag behind, pointing at
// nothing, and reads exactly like a tag that is still true.
package trace

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Tag is one `// spec:` marker found in the Go tree.
type Tag struct {
	File       string
	Line       int
	Module     string
	Decl       string
	Deprecated bool
}

var (
	tagPattern     = regexp.MustCompile(`//\s*spec:(deprecated:)?([A-Z][A-Za-z0-9_]*)\.([A-Za-z0-9_']+)`)
	ruleRefPattern = regexp.MustCompile("`([A-Z][A-Za-z0-9_]*)\\.([a-zA-Z0-9_']+)`")
	declPattern    = regexp.MustCompile(`(?m)^\s*(?:theorem|def|abbrev|structure|inductive)\s+([A-Za-z0-9_']+)`)
	theoremPattern = regexp.MustCompile(`(?m)^\s*theorem\s+([A-Za-z0-9_']+)`)
	pathPattern    = regexp.MustCompile("`([A-Za-z0-9_./-]+\\.(?:go|lean|md))`")
	citePattern    = regexp.MustCompile("`([A-Za-z0-9_.-]+\\.md)`\\s*§\\s*([^|\n]+)")
	headPattern    = regexp.MustCompile(`(?m)^(?:#+\s+(.+)|\*\*(.+?)\*\*)`)
)

// Citation is a reference from the traceability table to a design document's
// section. A rule's chain starts at prose, so a citation that no longer
// resolves breaks the chain at its first link.
type Citation struct {
	Doc     string
	Section string
}

// ReferencedPaths lists the file paths a document cites in backticks.
func ReferencedPaths(contents string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, m := range pathPattern.FindAllStringSubmatch(contents, -1) {
		if _, dup := seen[m[1]]; dup {
			continue
		}
		seen[m[1]] = struct{}{}
		out = append(out, m[1])
	}
	sort.Strings(out)
	return out
}

// Citations lists the `DOC.md` § Section references a document makes.
func Citations(contents string) []Citation {
	found := citePattern.FindAllStringSubmatch(contents, -1)
	out := make([]Citation, 0, len(found))
	for _, m := range found {
		out = append(out, Citation{Doc: m[1], Section: strings.TrimSpace(m[2])})
	}
	return out
}

// Headings lists a markdown document's headings.
func Headings(contents string) []string {
	found := headPattern.FindAllStringSubmatch(contents, -1)
	out := make([]string, 0, len(found))
	for _, m := range found {
		if m[1] != "" {
			out = append(out, strings.TrimSpace(m[1]))
			continue
		}
		out = append(out, strings.TrimSuffix(strings.TrimSpace(m[2]), "."))
	}
	return out
}

// UnresolvedCitations reports citations whose document has no heading
// containing the cited text. Containment rather than equality: a citation
// names a section in short form on purpose, and the full heading often carries
// a clause the table has no room for.
func UnresolvedCitations(cites []Citation, headings map[string][]string) []string {
	var out []string
	for _, c := range cites {
		hs, ok := headings[c.Doc]
		if !ok {
			out = append(out, fmt.Sprintf("no document %q", c.Doc))
			continue
		}
		found := false
		for _, h := range hs {
			if strings.Contains(h, c.Section) {
				found = true
				break
			}
		}
		if !found {
			out = append(out, fmt.Sprintf("%s has no section containing %q", c.Doc, c.Section))
		}
	}
	sort.Strings(out)
	return out
}

// ParseTags finds every spec tag in one file's contents.
func ParseTags(path, contents string) []Tag {
	var out []Tag
	for i, line := range strings.Split(contents, "\n") {
		m := tagPattern.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		out = append(out, Tag{
			File:       path,
			Line:       i + 1,
			Module:     m[2],
			Decl:       m[3],
			Deprecated: m[1] != "",
		})
	}
	return out
}

// RuleRefs finds every `Module.decl` rule reference in a prose document, such
// as a row of the traceability table. The table's rule IDs are the Lean
// declarations, so a reference that resolves to nothing is the same defect as
// a dangling tag - and the one nothing checked until now, which let twelve
// rows name a rule by its bare declaration where no mechanical reader could
// resolve it.
func RuleRefs(contents string) []Tag {
	var out []Tag
	for i, line := range strings.Split(contents, "\n") {
		for _, m := range ruleRefPattern.FindAllStringSubmatch(line, -1) {
			// `Residency.lean` is a filename, not a rule named lean.
			switch m[2] {
			case "lean", "md", "go", "yml", "toml":
				continue
			}
			out = append(out, Tag{Line: i + 1, Module: m[1], Decl: m[2]})
		}
	}
	return out
}

// ParseDecls finds every declaration one Lean module introduces.
func ParseDecls(contents string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, m := range declPattern.FindAllStringSubmatch(contents, -1) {
		out[m[1]] = struct{}{}
	}
	return out
}

// ParseTheorems finds the rules one Lean module proves. A rule is a theorem:
// the structures and abbreviations beside it are the vocabulary the rules are
// written in, and a tag may name one, but no code owes a type an
// implementation.
func ParseTheorems(contents string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, m := range theoremPattern.FindAllStringSubmatch(contents, -1) {
		out[m[1]] = struct{}{}
	}
	return out
}

// Dangling reports the tags naming a rule its module does not declare. A
// module with no entry in decls is itself reported, because a tag against a
// module that does not exist is the same defect one level up.
func Dangling(tags []Tag, decls map[string]map[string]struct{}) []string {
	var out []string
	for _, t := range tags {
		known, ok := decls[t.Module]
		if !ok {
			out = append(out, fmt.Sprintf("%s:%d: no Lean module %q", t.File, t.Line, t.Module))
			continue
		}
		if _, ok := known[t.Decl]; !ok {
			out = append(out, fmt.Sprintf("%s:%d: %s declares no %q", t.File, t.Line, t.Module, t.Decl))
		}
	}
	sort.Strings(out)
	return out
}
