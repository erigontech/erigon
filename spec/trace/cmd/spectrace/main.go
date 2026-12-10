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

// Command spectrace checks spec-to-code traceability.
//
// The structure is the traceability table: it names which Go declaration
// carries which rule. spectrace resolves each row against the AST, hashes the
// declaration's code, and compares both with the recorded ledger, so that
// rewriting code under a claim is caught rather than assumed away. Given a
// coverage profile it also records whether a test runs the code, and with
// -retest it runs the tests itself.
//
// A `// spec:` comment beside the code is advisory - a note to the next reader
// - so a comment that moved or went is reported only under -tags.
//
// A rule no row names is a TODO, not a failure: the spec is meant to run ahead
// of the code.
//
//	go test ./... -coverprofile=cover.out
//	go run ./spec/trace/cmd/spectrace -cover cover.out
//	go run ./spec/trace/cmd/spectrace -cover cover.out -record
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/erigontech/erigon/spec/trace"
)

const ledgerPath = "spec/lean/implementations.json"

func main() {
	root := flag.String("root", ".", "repository root")
	cover := flag.String("cover", "", "coverage profile from `go test -coverprofile`")
	todo := flag.String("todo", "", "write the rules no row names to this file")
	ledger := flag.String("ledger", ledgerPath, "recorded claims")
	record := flag.Bool("record", false, "rewrite the ledger from the tree, affirming every claim")
	retest := flag.Bool("retest", false, "run the tests of the packages whose claims drifted")
	tags := flag.Bool("tags", false, "also report spec comments that moved or went")
	flag.Parse()

	cov := readCoverage(*cover)
	claims, structural, err := trace.TableClaims(*root, cov)
	if err != nil {
		fail(err)
	}
	recorded := readLedger(*ledger)
	drifted, advisory := trace.Drift(recorded, claims)

	if *retest && len(drifted) > 0 {
		fresh, failures, retestErr := trace.Retest(claims, trace.GoTest(context.Background(), *root))
		if retestErr != nil {
			fail(retestErr)
		}
		structural = append(structural, failures...)
		if claims, _, err = trace.TableClaims(*root, fresh); err != nil {
			fail(err)
		}
		drifted, advisory = trace.Drift(recorded, claims)
	}

	rep, err := trace.Audit(*root, cov)
	if err != nil {
		fail(err)
	}

	fmt.Printf("rules %d  claimed %d  untagged %d\n", len(rep.Rules), len(claims), len(rep.Untagged))
	for _, c := range claims {
		fmt.Printf("  %-64s %s %s\n", c.File+" "+c.Decl, c.Hash, evidence(c.Evidence))
	}
	if *cover == "" && !*retest {
		fmt.Println("\nno coverage profile given: the exercise check did not run")
	}

	sections := []struct {
		title    string
		findings []string
	}{
		{"the table names code that is not there, or whose tests fail", structural},
		{"claims the ledger no longer covers", drifted},
		{"tags naming a rule that does not exist", rep.Dangling},
		{"tags marking no declaration", rep.Unresolved},
		{"implementations this profile cannot speak for", rep.Unmeasured},
	}
	if *tags {
		sections = append(sections, struct {
			title    string
			findings []string
		}{"spec comments that moved or went (advisory)", advisory})
	}
	for _, section := range sections {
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
		fmt.Printf("\nwrote %d unclaimed rules to %s\n", len(rep.Untagged), *todo)
	}

	if *record {
		body, marshalErr := trace.MarshalLedger(claims)
		if marshalErr != nil {
			fail(marshalErr)
		}
		if err := os.WriteFile(*ledger, body, 0o644); err != nil {
			fail(err)
		}
		fmt.Printf("\nrecorded %d claims in %s\n", len(claims), *ledger)
		return
	}

	fatal := len(structural) + len(drifted) + len(rep.Dangling) + len(rep.Unresolved)
	if fatal > 0 {
		fmt.Fprintf(os.Stderr, "\n%d traceability violations\n", fatal)
		os.Exit(1)
	}
}

func evidence(of string) string {
	if of == "" {
		return "unknown"
	}
	return of
}

func readCoverage(path string) trace.Coverage {
	if path == "" {
		return nil
	}
	body, err := os.ReadFile(path)
	if err != nil {
		fail(err)
	}
	cov, err := trace.ParseCoverage(string(body))
	if err != nil {
		fail(err)
	}
	return cov
}

func readLedger(path string) []trace.Claim {
	body, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		fail(err)
	}
	claims, err := trace.ParseLedger(body)
	if err != nil {
		fail(err)
	}
	return claims
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
