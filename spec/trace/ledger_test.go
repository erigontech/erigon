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

func hashOf(t *testing.T, src string) string {
	t.Helper()
	decls, err := Declarations("x.go", src)
	require.NoError(t, err)
	d, ok := decls["Good"]
	require.True(t, ok)
	require.NotEmpty(t, d.Hash)
	return d.Hash
}

var leanNames = map[string]map[string]struct{}{
	"Demo": {"rule": {}, "other": {}},
}

// A comment edit is not a change of implementation, and neither is a reflow.
// Were they, every claim would need affirming again for a typo fix, and the
// signal would be ignored inside a week.
func TestHashIgnoresCommentsAndFormatting(t *testing.T) {
	t.Parallel()

	plain := hashOf(t, `package p

func Good(a int) int {
	return a + 1
}
`)
	annotated := hashOf(t, `package p

// Good adds one, as the rule says.
// spec:Demo.rule
func Good(a int) int {
	// an interior remark
	return a + 1
}
`)
	require.Equal(t, plain, annotated)
}

func TestHashChangesWithTheBody(t *testing.T) {
	t.Parallel()

	before := hashOf(t, "package p\n\nfunc Good(a int) int { return a + 1 }\n")
	after := hashOf(t, "package p\n\nfunc Good(a int) int { return a + 2 }\n")
	require.NotEqual(t, before, after)
}

const tableRow = "| `Demo.rule`, `Demo.other` | `D.md` § S | `good.go` `Good` | entry | **full** |"

func resolved(t *testing.T, root string, cov Coverage) []Claim {
	t.Helper()
	claims, findings, err := Resolve(root, Assertions(tableRow, leanNames), cov)
	require.NoError(t, err)
	require.Empty(t, findings)
	return claims
}

// One declaration can carry several rules: grouping is allowed, so the row's
// rules land on one claim rather than multiplying it.
func TestARowNamingTwoRulesIsOneClaim(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{"good.go": "package p\n\nfunc Good() {}\n"})
	claims := resolved(t, root, nil)
	require.Len(t, claims, 1)
	require.Equal(t, []string{"Demo.other", "Demo.rule"}, claims[0].Rules)
	require.Equal(t, "Good", claims[0].Decl)
}

// The table is the structure, so a row naming code that is not there is a
// finding - the mapping is wrong, whatever the comments beside the code say.
func TestARowNamingCodeThatIsNotThereIsAFinding(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{"good.go": "package p\n\nfunc Other() {}\n"})
	claims, findings, err := Resolve(root, Assertions(tableRow, leanNames), nil)
	require.NoError(t, err)
	require.Empty(t, claims)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "declares no Good")
}

func TestResolveRecordsWhetherATestRunsTheCode(t *testing.T) {
	t.Parallel()

	root := fixture(t, map[string]string{"good.go": "package p\n\nfunc Good() {\n\tprintln(1)\n}\n"})
	cov := Coverage{"good.go": {{StartLine: 3, EndLine: 5, Hits: 0}}}
	require.Equal(t, EvidenceUntested, resolved(t, root, cov)[0].Evidence)

	cov = Coverage{"good.go": {{StartLine: 3, EndLine: 5, Hits: 4}}}
	require.Equal(t, EvidenceExercised, resolved(t, root, cov)[0].Evidence)
}

func TestDriftReportsAChangedImplementation(t *testing.T) {
	t.Parallel()

	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "old", Evidence: EvidenceExercised}}
	current := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "new", Evidence: EvidenceExercised}}

	findings, advisory := Drift(recorded, current)
	require.Empty(t, advisory)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "old -> new")
	require.Contains(t, findings[0], "exercised evidence")
	require.Contains(t, findings[0], "now exercised")
}

// Untested is the finding the hash exists to make reachable: once the code has
// changed, the question is whether a test runs the new code.
func TestDriftReportsCodeNoTestRuns(t *testing.T) {
	t.Parallel()

	claim := Claim{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}
	recorded := []Claim{claim}
	claim.Evidence = EvidenceUntested

	findings, _ := Drift(recorded, []Claim{claim})
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "no test runs it")
}

func TestDriftReportsAClaimTheLedgerDoesNotHold(t *testing.T) {
	t.Parallel()

	findings, _ := Drift(nil, []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}})
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "not recorded")
}

func TestDriftReportsARecordTheTableDropped(t *testing.T) {
	t.Parallel()

	findings, _ := Drift([]Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}, nil)
	require.Len(t, findings, 1)
	require.Contains(t, findings[0], "nothing claims now")
}

// A spec comment is advisory, so moving or deleting one is reported where it
// can be read and ignored, not where it fails a build.
func TestAMovedOrDeletedSpecCommentIsAdvisoryOnly(t *testing.T) {
	t.Parallel()

	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h", Tags: []string{"Demo.rule"}}}
	current := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}

	findings, advisory := Drift(recorded, current)
	require.Empty(t, findings)
	require.Len(t, advisory, 1)
	require.Contains(t, advisory[0], "nothing")
}

func TestALedgerSurvivesARoundTrip(t *testing.T) {
	t.Parallel()

	claims := []Claim{
		{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h1", Evidence: EvidenceExercised},
		{File: "y.go", Decl: "Other", Rules: []string{"Demo.other"}, Hash: "h2", Tags: []string{"Demo.other"}},
	}
	body, err := MarshalLedger(claims)
	require.NoError(t, err)
	back, err := ParseLedger(body)
	require.NoError(t, err)
	require.Equal(t, claims, back)
}

// The ledger is the recorded reading of the rules against this code. Changing
// the code fails this test, and regenerating the ledger is the act of saying
// the translation still holds - so it must not be automatic.
func TestTheCheckedInLedgerMatchesTheTree(t *testing.T) {
	root := repoRoot(t)

	current, findings, err := TableClaims(root, nil)
	require.NoError(t, err)
	require.Empty(t, findings, "the traceability table names code that is not there")

	body, err := os.ReadFile(filepath.Join(root, "spec", "lean", "implementations.json"))
	require.NoError(t, err)
	recorded, err := ParseLedger(body)
	require.NoError(t, err)

	drifted, advisory := Drift(recorded, current)
	for _, d := range drifted {
		t.Errorf("%s", d)
	}
	for _, a := range advisory {
		t.Logf("advisory: %s", a)
	}
}

// The ledger's worth is the evidence recorded beside each hash. Recording
// without a measurement replaces that evidence with silence, which reads as
// "nobody has ever tested this" and is indistinguishable from the truth
// afterwards - so a record with nothing to record is refused instead.
func TestRecordingWithoutAMeasurementIsRefused(t *testing.T) {
	measured := Coverage{"a/a.go": {{StartLine: 1, EndLine: 9, Hits: 1}}}

	require.NoError(t, CanRecord(measured, nil, nil))
	require.Error(t, CanRecord(nil, nil, nil))
	require.ErrorContains(t, CanRecord(Coverage{}, nil, nil), "nothing was measured")
}
