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
// of the code, and on the current estimate will for about a year. The check is
// a forward ratchet rather than a gate - what it refuses is a rule losing its
// last claim, including under -record, which is the one step that could make
// the loss the new record.
//
//	go test ./... -coverprofile=cover.out
//	go run ./spec/trace/cmd/spectrace -cover cover.out
//	go run ./spec/trace/cmd/spectrace -cover cover.out -record
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"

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
	godoc := flag.Bool("godoc", false, "render the recorded ledger as "+trace.GodocPath)
	assert := flag.Bool("assert", false, "write each claimed package's compile-time "+trace.AssertionsFile)
	flag.Parse()

	if err := requireMeasurement(*cover, *retest); err != nil {
		fail(err)
	}

	cov := readCoverage(*cover)
	claims, structural, err := trace.TableClaims(*root, cov)
	if err != nil {
		fail(err)
	}
	recorded := readLedger(*ledger)
	drifted, advisory := trace.Drift(recorded, claims)

	if shouldRetest(*retest, len(drifted)) {
		fresh, failures, retestErr := trace.Retest(claims, trace.GoTest(context.Background(), *root))
		if retestErr != nil {
			fail(retestErr)
		}
		structural = append(structural, failures...)
		cov = fresh
		if claims, _, err = trace.TableClaims(*root, fresh); err != nil {
			fail(err)
		}
		drifted, advisory = trace.Drift(recorded, claims)
	}

	rep, err := trace.Audit(*root, cov)
	if err != nil {
		fail(err)
	}
	sites, err := trace.Uncalled(*root, claims)
	if err != nil {
		fail(err)
	}

	fmt.Printf("rules %d  claims %d  outstanding %d\n", len(rep.Rules), len(claims), len(trace.Outstanding(rep, claims)))
	for _, c := range claims {
		fmt.Printf("  %-64s %s %s\n", c.File+" "+c.Decl, c.Hash, evidence(c.Evidence))
	}
	sections := []struct {
		title    string
		findings []string
	}{
		{"the table names code that is not there, or whose tests fail", structural},
		{"claims the ledger no longer covers", drifted},
		{"tags naming a rule that does not exist", rep.Dangling},
		{"tags marking no declaration", rep.Unresolved},
		{"claimed implementations no test reaches", rep.Unexercised},
		{"claimed implementations nothing calls at all", sites.Unreached},
		{"claimed implementations only tests call", sites.TestOnly},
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
		if err := os.WriteFile(*todo, []byte(trace.TodoList(rep, claims)), 0o644); err != nil {
			fail(err)
		}
		fmt.Printf("\nwrote %d outstanding rules to %s\n", len(trace.Outstanding(rep, claims)), *todo)
	}

	if *record {
		if err := trace.CanRecord(cov, recorded, claims); err != nil {
			fail(err)
		}
		body, marshalErr := trace.MarshalLedger(claims)
		if marshalErr != nil {
			fail(marshalErr)
		}
		if err := os.WriteFile(*ledger, body, 0o644); err != nil {
			fail(err)
		}
		fmt.Printf("\nrecorded %d claims in %s\n", len(claims), *ledger)
		recorded = claims
	}

	// The rendered record follows the ledger, never the working tree: an
	// unaffirmed translation has no business being published as one.
	if *godoc {
		body, marshalErr := trace.MarshalRules(rep.Declared)
		if marshalErr != nil {
			fail(marshalErr)
		}
		if err := os.WriteFile(filepath.Join(*root, filepath.FromSlash(trace.RulesPath)), body, 0o644); err != nil {
			fail(err)
		}
		if err := writeGodoc(*root, recorded); err != nil {
			fail(err)
		}
		fmt.Printf("\nrendered %d spec names in %s and %d claims in %s\n",
			len(rep.Declared), trace.RulesPath, len(recorded), trace.GodocPath)
	}
	if *assert {
		written, unassertable, err := writeAssertions(*root, recorded)
		if err != nil {
			fail(err)
		}
		fmt.Printf("\nwrote %s into %d packages\n", trace.AssertionsFile, written)
		for _, u := range unassertable {
			fmt.Printf("  no reference compiles for %s\n", u)
		}
	}
	if *record {
		return
	}

	if fatal := check(structural, drifted, sites, rep); len(fatal) > 0 {
		fmt.Fprintf(os.Stderr, "\n%d traceability violations\n", len(fatal))
		os.Exit(1)
	}
}

// requireMeasurement refuses a run that cannot speak for coverage. An exercise
// check that did not run reports nothing, and nothing is indistinguishable
// from a clean result.
func requireMeasurement(cover string, retest bool) error {
	if cover == "" && !retest {
		return errors.New("nothing would be measured: pass -cover with a profile, or -retest to run the tests")
	}
	return nil
}

// shouldRetest reports whether this run measures the claims itself. Claims that
// did not drift carry the oldest evidence, so waiting for drift leaves the
// quiet packages unmeasured for as long as they stay quiet.
func shouldRetest(retest bool, drifted int) bool { return retest }

// check is every finding that must fail the run: the ones measured against the
// ledger, plus the report's own.
func check(structural, drifted []string, sites trace.CallSites, rep trace.Report) []string {
	uncalled := sites.All()
	out := make([]string, 0, len(structural)+len(drifted)+len(uncalled))
	out = append(out, structural...)
	out = append(out, drifted...)
	out = append(out, uncalled...)
	return append(out, rep.Violations()...)
}

// writeAssertions puts the references beside the code they name, which is what
// makes a rename a build failure rather than a reader's problem.
func writeAssertions(root string, claims []trace.Claim) (int, []string, error) {
	modulePath, err := modulePathOf(root)
	if err != nil {
		return 0, nil, err
	}
	files, unassertable, err := trace.AssertionFiles(root, modulePath, claims)
	if err != nil {
		return 0, nil, err
	}
	for rel, body := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.WriteFile(path, body, 0o644); err != nil {
			return 0, nil, err
		}
	}
	return len(files), unassertable, nil
}

func writeGodoc(root string, claims []trace.Claim) error {
	modulePath, err := modulePathOf(root)
	if err != nil {
		return err
	}
	leanDirs, err := trace.LeanModuleDirs(root)
	if err != nil {
		return err
	}
	body, err := trace.MarshalGodoc(modulePath, leanDirs, claims)
	if err != nil {
		return err
	}
	path := filepath.Join(root, filepath.FromSlash(trace.GodocPath))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o644)
}

// modulePathOf reads the module path, which doc links need to name code in
// another package.
func modulePathOf(root string) (string, error) {
	body, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return "", err
	}
	if path := trace.ModulePath(string(body)); path != "" {
		return path, nil
	}
	return "", fmt.Errorf("no module path in %s/go.mod", root)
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
