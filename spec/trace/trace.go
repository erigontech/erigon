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
	tagPattern  = regexp.MustCompile(`//\s*spec:(deprecated:)?([A-Z][A-Za-z0-9_]*)\.([A-Za-z0-9_']+)`)
	declPattern = regexp.MustCompile(`(?m)^\s*(?:theorem|def|abbrev|structure|inductive)\s+([A-Za-z0-9_']+)`)
)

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

// ParseDecls finds every declaration one Lean module introduces.
func ParseDecls(contents string) map[string]struct{} {
	out := map[string]struct{}{}
	for _, m := range declPattern.FindAllStringSubmatch(contents, -1) {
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
