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

package snapshotauth

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A UCAN audience fragment is inert - principal alignment MUST NOT consider
// fragments - so the key an admission is pinned to cannot ride in `aud`. It
// rides where the envelope already has room for a constraint on how a grant is
// used: the delegation's policy over the invocation's arguments.
func TestAdmitKeyPolicyPinsOneKey(t *testing.T) {
	t.Parallel()

	policy, err := AdmitKeyPolicy("admit-1")
	require.NoError(t, err)

	require.NoError(t, EvaluatePolicy(policy, AdmitArgs("admit-1")))
	require.Error(t, EvaluatePolicy(policy, AdmitArgs("admit-2")),
		"a key presenting under another id must not exercise the grant")

	t.Run("an unusable key id is refused at mint time", func(t *testing.T) {
		_, err := AdmitKeyPolicy("")
		require.Error(t, err)
		_, err = AdmitKeyPolicy("admit 1")
		require.Error(t, err)
	})

	t.Run("a missing argument does not satisfy the policy", func(t *testing.T) {
		require.Error(t, EvaluatePolicy(policy, map[string]any{}))
		require.Error(t, EvaluatePolicy(policy, nil))
	})
}

// The existing invariant: a policy only ever narrows a grant, so one nothing
// understands must refuse rather than read as the grant without it. Widening
// the evaluator must not widen that.
func TestEvaluatePolicyRefusesWhatItCannotRead(t *testing.T) {
	t.Parallel()

	require.NoError(t, EvaluatePolicy(nil, nil), "no policy narrows nothing")
	require.NoError(t, EvaluatePolicy([]any{}, nil))

	for name, policy := range map[string][]any{
		"an unknown operator":   {[]any{"any", ".key", "x"}},
		"a non-string operand":  {[]any{"==", ".key", 7}},
		"a malformed selector":  {[]any{"==", "key", "x"}},
		"the wrong arity":       {[]any{[]any{"==", ".key"}}},
		"a non-list predicate":  {"=="},
		"a nested unknown form": {[]any{"and", []any{[]any{"==", ".key", "x"}}}},
	} {
		t.Run(name, func(t *testing.T) {
			require.Error(t, EvaluatePolicy(policy, map[string]any{"key": "x"}))
		})
	}
}

// What a verifier asks of a grant: may this signing key exercise it?
func TestAdmitPermitsOnlyTheNamedKey(t *testing.T) {
	t.Parallel()

	keyed, err := AdmitKeyPolicy("admit-1")
	require.NoError(t, err)

	require.True(t, AdmitPermitsKey(keyed, "admit-1"))
	require.False(t, AdmitPermitsKey(keyed, "admit-2"))

	t.Run("the id outlives a roll of the key behind it", func(t *testing.T) {
		// A roll re-binds admit-1 to new material through the DID document.
		// The grant names the id, so it still permits it.
		require.True(t, AdmitPermitsKey(keyed, "admit-1"))
	})

	t.Run("a grant carrying no policy permits any of the identity's keys", func(t *testing.T) {
		require.True(t, AdmitPermitsKey(nil, "admit-1"))
		require.True(t, AdmitPermitsKey(nil, "anything"))
	})

	t.Run("a policy it cannot read permits nothing", func(t *testing.T) {
		require.False(t, AdmitPermitsKey([]any{[]any{"any", ".key", "x"}}, "admit-1"))
	})
}
