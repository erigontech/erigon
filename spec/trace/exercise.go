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
	"sort"
	"strings"
)

// Covered is one run of consecutive lines a coverage profile reports on, and
// whether any test reached it.
type Covered struct {
	StartLine int
	EndLine   int
	Hits      int
}

// Coverage is a parsed Go coverage profile, keyed by the file suffix the
// profile names. Profiles carry import paths while tags carry repo-relative
// paths, so lookup is by suffix rather than by equality.
type Coverage map[string][]Covered

// ParseCoverage reads a Go coverage profile. A line it cannot read is an
// error: silently skipping one would under-report coverage and so report
// exercised code as unexercised, which is the expensive direction to be wrong
// in.
func ParseCoverage(profile string) (Coverage, error) {
	out := Coverage{}
	for i, line := range strings.Split(profile, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "mode:") {
			continue
		}
		colon := strings.LastIndex(line, ":")
		if colon < 0 {
			return nil, fmt.Errorf("coverage line %d: %q has no file separator", i+1, line)
		}
		file := line[:colon]
		var startLine, startCol, endLine, endCol, stmts, hits int
		if _, err := fmt.Sscanf(line[colon+1:], "%d.%d,%d.%d %d %d",
			&startLine, &startCol, &endLine, &endCol, &stmts, &hits); err != nil {
			return nil, fmt.Errorf("coverage line %d: %q: %w", i+1, line, err)
		}
		out[file] = append(out[file], Covered{StartLine: startLine, EndLine: endLine, Hits: hits})
	}
	return out, nil
}

// Exercise splits the resolved implementations by what coverage can say about
// them.
//
// unexercised is the answerable, failing case: a function in the profile's
// scope that no test reached. unmeasured is the unanswerable one, and must not
// be read as failure - either the declaration has no statements to count (a
// constant, a type), or its file is outside the profile's -coverpkg scope, in
// which case the profile is silent about it rather than damning.
//
// Collapsing the two is how a narrow profile makes correct code look untested.
func Exercise(impls map[string][]Impl, cov Coverage) (unexercised, unmeasured []string) {
	for file, forFile := range impls {
		blocks, inScope := cov.blocksFor(file)
		for _, impl := range forFile {
			if impl.Decl == "" {
				continue
			}
			where := fmt.Sprintf("%s:%d: %s.%s is implemented by %s",
				impl.Rule.File, impl.Rule.Line, impl.Rule.Module, impl.Rule.Decl, impl.Decl)
			switch {
			case !impl.IsFunc:
				unmeasured = append(unmeasured, where+", which has no statements to count")
			case !inScope:
				unmeasured = append(unmeasured, where+", whose file this profile does not cover")
			case !reached(blocks, impl):
				unexercised = append(unexercised, where+", which no test runs")
			}
		}
	}
	sort.Strings(unexercised)
	sort.Strings(unmeasured)
	return unexercised, unmeasured
}

func reached(blocks []Covered, impl Impl) bool {
	for _, b := range blocks {
		if b.Hits > 0 && b.StartLine <= impl.EndLine && b.EndLine >= impl.StartLine {
			return true
		}
	}
	return false
}

// blocksFor finds the profile entry whose path ends with this file's, so a
// repo-relative tag path matches an import-path-qualified profile entry. The
// second return distinguishes a file the profile covers with no hits from one
// it never mentions.
func (c Coverage) blocksFor(file string) ([]Covered, bool) {
	if blocks, ok := c[file]; ok {
		return blocks, true
	}
	for path, blocks := range c {
		if strings.HasSuffix(path, "/"+file) {
			return blocks, true
		}
	}
	return nil, false
}
