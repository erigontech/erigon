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

	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// A UCAN audience fragment is inert - principal alignment MUST NOT consider
// fragments - so the key an admission is pinned to cannot ride in `aud`. It
// rides where the envelope already has room for a constraint on how a grant is
// used: the delegation's policy over the invocation's arguments.
func TestAdmitKeyPolicyPinsOneKey(t *testing.T) {
	t.Parallel()

	held := []byte{1, 2, 3}
	rotated := []byte{4, 5, 6}

	policy, err := AdmitKeyPolicy(scid.KeyFragment(held))
	require.NoError(t, err)

	require.NoError(t, EvaluatePolicy(policy, AdmitArgs(scid.KeyFragment(held))))
	require.Error(t, EvaluatePolicy(policy, AdmitArgs(scid.KeyFragment(rotated))),
		"a rotation must not inherit the role")

	t.Run("a fragment that names no key shape is refused at mint time", func(t *testing.T) {
		_, err := AdmitKeyPolicy("key-1")
		require.Error(t, err)
		_, err = AdmitKeyPolicy("")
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

	held := []byte{1, 2, 3}
	rotated := []byte{4, 5, 6}

	keyed, err := AdmitKeyPolicy(scid.KeyFragment(held))
	require.NoError(t, err)

	require.True(t, AdmitPermitsKey(keyed, held))
	require.False(t, AdmitPermitsKey(keyed, rotated))

	t.Run("a grant carrying no policy permits any of the identity's keys", func(t *testing.T) {
		require.True(t, AdmitPermitsKey(nil, held))
		require.True(t, AdmitPermitsKey(nil, rotated))
	})

	t.Run("a policy it cannot read permits nothing", func(t *testing.T) {
		require.False(t, AdmitPermitsKey([]any{[]any{"any", ".key", "x"}}, held))
	})
}
