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

// Command spectrace audits spec-to-code traceability: it resolves every
// `// spec:` tag to the declaration it marks, checks the rule exists, and -
// given a coverage profile - checks a test reaches the implementation.
//
// A rule with no tag is reported as a TODO rather than a failure. The spec is
// meant to run ahead of the code; what must not happen is a tag that claims
// more than it can show.
//
//	go test ./... -coverprofile=cover.out
//	go run ./spec/trace/cmd/spectrace -cover cover.out
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"

	"github.com/erigontech/erigon/spec/trace"
)

func main() {
	root := flag.String("root", ".", "repository root")
	cover := flag.String("cover", "", "coverage profile from `go test -coverprofile`")
	todo := flag.String("todo", "", "write the untagged rules to this file as a TODO list")
	flag.Parse()

	var cov trace.Coverage
	if *cover != "" {
		body, err := os.ReadFile(*cover)
		if err != nil {
			fail(err)
		}
		if cov, err = trace.ParseCoverage(string(body)); err != nil {
			fail(err)
		}
	}

	rep, err := trace.Audit(*root, cov)
	if err != nil {
		fail(err)
	}

	tagged := make([]string, 0, len(rep.Tagged))
	for id := range rep.Tagged {
		tagged = append(tagged, id)
	}
	sort.Strings(tagged)

	fmt.Printf("rules %d  tagged %d  untagged %d\n", len(rep.Rules), len(tagged), len(rep.Untagged))
	for _, id := range tagged {
		for _, impl := range rep.Tagged[id] {
			fmt.Printf("  %-56s %s:%d %s\n", id, impl.Rule.File, impl.StartLine, impl.Decl)
		}
	}
	if *cover == "" {
		fmt.Println("\nno coverage profile given: the exercise check did not run")
	}

	for _, section := range []struct {
		title    string
		findings []string
	}{
		{"tags naming a rule that does not exist", rep.Dangling},
		{"tags marking no declaration", rep.Unresolved},
		{"implementations no test runs", rep.Unexercised},
		{"implementations this profile cannot speak for", rep.Unmeasured},
	} {
		if len(section.findings) == 0 {
			continue
		}
		fmt.Printf("\n%s:\n", section.title)
		for _, f := range section.findings {
			fmt.Printf("  %s\n", f)
		}
	}

	if *todo != "" {
		if err := os.WriteFile(*todo, []byte(trace.TodoList(rep)), 0o644); err != nil {
			fail(err)
		}
		fmt.Printf("\nwrote %d untagged rules to %s\n", len(rep.Untagged), *todo)
	}

	if v := rep.Violations(); len(v) > 0 {
		fmt.Fprintf(os.Stderr, "\n%d traceability violations\n", len(v))
		os.Exit(1)
	}
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
