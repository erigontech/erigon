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
	"testing"

	"github.com/stretchr/testify/require"
)

// The table is a forward ratchet: a rule no code claims is a TODO, but a rule
// that was claimed and now is not has lost coverage that someone had, and the
// table cannot be the record of that silently.
func TestARuleLosingItsLastClaimIsARetraction(t *testing.T) {
	t.Parallel()

	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule", "Demo.other"}, Hash: "h"}}
	current := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}

	retracted := Retractions(recorded, current)
	require.Len(t, retracted, 1)
	require.Contains(t, retracted[0], "Demo.other")
}

// Moving a claim to another declaration is how an implementation is allowed to
// change. The rule is still claimed, so the ratchet has not slipped.
func TestMovingAClaimIsNotARetraction(t *testing.T) {
	t.Parallel()

	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}
	current := []Claim{{File: "y.go", Decl: "Better", Rules: []string{"Demo.rule"}, Hash: "g"}}

	require.Empty(t, Retractions(recorded, current))
}

// A rule the ledger never held cannot be retracted by anything the tree does.
func TestAddingAClaimIsNotARetraction(t *testing.T) {
	t.Parallel()

	current := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}
	require.Empty(t, Retractions(nil, current))
}

// Recording is what advances the ratchet, so it is also what must not reverse
// it: affirming a tree that dropped a rule would make the loss the new record
// and leave nothing to compare against afterwards.
func TestRecordingARetractionIsRefused(t *testing.T) {
	t.Parallel()

	measured := Coverage{"x.go": {{StartLine: 1, EndLine: 9, Hits: 1}}}
	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}

	require.NoError(t, CanRecord(measured, recorded, recorded))
	err := CanRecord(measured, recorded, nil)
	require.ErrorContains(t, err, "Demo.rule")
	require.ErrorContains(t, err, "retract")
}

// A moved claim keeps every rule, so Drift reports where it went without
// failing the build over it.
func TestAMovedClaimIsReportedWithoutFailing(t *testing.T) {
	t.Parallel()

	recorded := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}, Hash: "h"}}
	current := []Claim{{File: "y.go", Decl: "Better", Rules: []string{"Demo.rule"}, Hash: "g"}}

	findings, advisory := Drift(recorded, current)
	require.Len(t, findings, 1, "the new site still has to be affirmed")
	require.Contains(t, findings[0], "not recorded")
	require.Len(t, advisory, 1, "and the old site's departure is worth reading")
	require.Contains(t, advisory[0], "Demo.rule")
}

// The table is the structure: a row naming a rule is a claim, while a
// `// spec:` comment beside the code is advisory. A backlog built from the
// comments alone lists work that is already done, and a backlog nobody trusts
// is not a backlog - which matters over a year of carrying one.
func TestTheBacklogExcludesWhatTheTableAlreadyClaims(t *testing.T) {
	t.Parallel()

	rep := Report{Rules: []string{"Demo.rule", "Demo.other"}, Untagged: []string{"Demo.rule", "Demo.other"}}
	claims := []Claim{{File: "x.go", Decl: "Good", Rules: []string{"Demo.rule"}}}

	list := TodoList(rep, claims)
	require.NotContains(t, list, "Demo.rule", "a rule the table claims is not outstanding")
	require.Contains(t, list, "Demo.other")
	require.Contains(t, list, "1 of 2 rules are claimed", "and the count follows the same reckoning")
}
