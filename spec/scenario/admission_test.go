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

package scenario

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/snapshotauth"
)

// Optionality with no outcome is a spec fault, not an untested case: if the
// rules admit a configuration they must say what it does.
func TestEveryAdmissionCaseHasADefinedOutcome(t *testing.T) {
	t.Parallel()

	cases := Admission()
	require.NotEmpty(t, cases)

	for _, c := range cases {
		require.NotEqual(t, UnknownExercise, c.Exercise, "exercise undefined for %s", c)
		require.NotEqual(t, UnknownCounts, c.Counts, "counts undefined for %s", c)
	}
}

// The matrix has to be a cross-product, or a dimension silently drops out and
// the framework stops exercising it.
func TestTheMatrixCoversEveryCombination(t *testing.T) {
	t.Parallel()

	require.Len(t, Admission(), AdmissionCases)

	seen := map[string]struct{}{}
	for _, c := range Admission() {
		_, dup := seen[c.String()]
		require.False(t, dup, "duplicate case %s", c)
		seen[c.String()] = struct{}{}
	}
}

// The override is the one dimension with an implementation, so the matrix's
// expectation for it must be the implementation's answer rather than a second
// opinion about it.
func TestTheOverrideDimensionAgreesWithTheImplementation(t *testing.T) {
	t.Parallel()

	const granted = "admit-1"

	for _, c := range Admission() {
		var policy []any
		if c.Override != NoOverride {
			var err error
			policy, err = snapshotauth.AdmitKeyPolicy(granted)
			require.NoError(t, err)
		}
		presented := granted
		if c.Override == MismatchedKeyID {
			presented = "admit-2"
		}

		permitted := snapshotauth.AdmitPermitsKey(policy, presented)
		require.Equal(t, c.Override != MismatchedKeyID, permitted,
			"override disagreement for %s", c)
		if c.Exercise == RefusedOverride {
			require.False(t, permitted, "%s", c)
		}
	}
}

// An admission does not lapse, so denominator membership must not move with
// the window or with a revote. Reading it off the matrix is how that stays
// true as dimensions are added.
func TestDenominatorMembershipIgnoresTheWindowAndRevotes(t *testing.T) {
	t.Parallel()

	byKey := map[string]Counts{}
	for _, c := range Admission() {
		k := Case{
			Grant: c.Grant, Format: c.Format, Provenance: c.Provenance,
			GrantStart: c.GrantStart,
		}.String()
		if prior, ok := byKey[k]; ok {
			require.Equal(t, prior, c.Counts,
				"membership moved with the window or a revote: %s", c)
			continue
		}
		byKey[k] = c.Counts
	}
}

// A single-publisher swarm is quorum 1 over the dev root. It cannot show a
// second identity or an era boundary, so those cases must be marked - and the
// rest must not be, or the swarm set grows without cause.
func TestSwarmCasesAreExactlyTheOnesOneProcessCannotShow(t *testing.T) {
	t.Parallel()

	var needing, local int
	for _, c := range Admission() {
		want := c.Grant == Delegated || c.GrantStart != WithinEra
		require.Equal(t, want, c.NeedsSwarm, "%s", c)
		if c.NeedsSwarm {
			needing++
		} else {
			local++
		}
	}
	require.NotZero(t, local, "a single-publisher swarm must cover something")
	require.NotZero(t, needing, "and must not be claimed to cover everything")
}
