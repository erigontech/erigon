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
// profile names. Profiles carry import paths while the table carries repo-relative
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

// describes reports whether the profile has anything to say about this
// declaration at all. A profile is read by line, so one taken from a different
// state of the file describes nothing here - and that is unmeasured, not
// untested: a shifted profile must not be read as a missing test.
func describes(blocks []Covered, d Decl) bool {
	for _, b := range blocks {
		if b.StartLine >= d.StartLine && b.EndLine <= d.EndLine {
			return true
		}
	}
	return false
}

func reached(blocks []Covered, d Decl) bool {
	for _, b := range blocks {
		if b.Hits > 0 && b.StartLine <= d.EndLine && b.EndLine >= d.StartLine {
			return true
		}
	}
	return false
}

// blocksFor finds the profile entry whose path ends with this file's, so a
// repo-relative table path matches an import-path-qualified profile entry. The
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

// Evidence is what this profile can say about one declaration, in the same
// three readings Exercise reports: a profile that does not cover the file, or
// a declaration with no statements, yields no evidence either way.
func (c Coverage) Evidence(file string, d Decl) string {
	if c == nil {
		return EvidenceUnknown
	}
	if !d.IsFunc {
		return EvidenceUnmeasured
	}
	blocks, inScope := c.blocksFor(file)
	if !inScope {
		return EvidenceUnmeasured
	}
	switch {
	case !describes(blocks, d):
		return EvidenceUnmeasured
	case reached(blocks, d):
		return EvidenceExercised
	}
	return EvidenceUntested
}
