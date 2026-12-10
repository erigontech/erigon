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
	"regexp"
	"sort"
	"strings"
)

// Assertion is one row of the traceability table read as structure: the Lean
// declarations the row names, and one Go declaration it names as carrying
// them. The table is where the mapping lives; a `// spec:` comment beside the
// code is advisory, a note to whoever reads the function next.
type Assertion struct {
	Line  int
	Rules []string
	File  string
	Decl  string
}

var (
	cellPathPattern  = regexp.MustCompile("`([A-Za-z0-9_./-]+\\.go)`")
	cellIdentPattern = regexp.MustCompile("`([A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)?)`")
)

// Assertions reads the traceability table's rows. known names the Lean
// modules, which is what tells a rule reference apart from a Go one: both are
// capitalised dotted names in backticks, and only the spec can say which is
// which.
func Assertions(table string, known map[string]map[string]struct{}) []Assertion {
	var out []Assertion
	line := 0
	for text := range strings.SplitSeq(table, "\n") {
		line++
		trimmed := strings.TrimSpace(text)
		if !strings.HasPrefix(trimmed, "|") || strings.Contains(trimmed, "---") {
			continue
		}
		var rules []string
		for _, ref := range RuleRefs(text) {
			if module, ok := known[ref.Module]; ok {
				if _, declared := module[ref.Decl]; declared {
					rules = append(rules, ref.Module+"."+ref.Decl)
				}
			}
		}
		if len(rules) == 0 {
			continue
		}
		sort.Strings(rules)
		// The Go column comes before the production-entry column, and both can
		// name a path, so the first cell that names one is the implementation.
		for cell := range strings.SplitSeq(trimmed, "|") {
			paths := cellPathPattern.FindAllStringSubmatchIndex(cell, -1)
			if len(paths) == 0 {
				continue
			}
			for _, ident := range cellIdentPattern.FindAllStringSubmatchIndex(cell, -1) {
				name := cell[ident[2]:ident[3]]
				if strings.HasSuffix(name, ".go") || isRuleRef(name, known) {
					continue
				}
				file := ""
				for _, p := range paths {
					if p[0] < ident[0] {
						file = cell[p[2]:p[3]]
					}
				}
				if file == "" {
					continue
				}
				out = append(out, Assertion{Line: line, Rules: rules, File: file, Decl: name})
			}
			break
		}
	}
	return out
}

func isRuleRef(name string, known map[string]map[string]struct{}) bool {
	module, decl, found := strings.Cut(name, ".")
	if !found {
		return false
	}
	declared, ok := known[module]
	if !ok {
		return false
	}
	_, is := declared[decl]
	return is
}
