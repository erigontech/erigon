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

package scid

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestFrozenKey_IsAnIdentityThatContainsTheKey(t *testing.T) {
	_, pub := keyPair(t)

	g, err := FrozenKey(pub)
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID)
	require.Equal(t, [][]byte{pub}, state.Authorities,
		"the key is what the identity currently names, not the identity")
}

func TestFrozenKey_IsTheSameIdentityEveryTime(t *testing.T) {
	_, pub := keyPair(t)

	a, err := FrozenKey(pub)
	require.NoError(t, err)
	b, err := FrozenKey(pub)
	require.NoError(t, err)

	require.Equal(t, a.SCID, b.SCID, "an operator respelling one key must not repoint their datadir")
}

func TestFrozenKey_DifferentKeysAreDifferentIdentities(t *testing.T) {
	_, a := keyPair(t)
	_, b := keyPair(t)

	ga, err := FrozenKey(a)
	require.NoError(t, err)
	gb, err := FrozenKey(b)
	require.NoError(t, err)

	require.NotEqual(t, ga.SCID, gb.SCID)
}

// Frozen means frozen: a bare key commits to no successor, so there is
// nothing a later entry can prove it was authorised by.
func TestFrozenKey_CanNeverBeExtended(t *testing.T) {
	key, pub := keyPair(t)
	_, nextPub := keyPair(t)

	g, err := FrozenKey(pub)
	require.NoError(t, err)

	entry, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{KeyHash(nextPub)},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(key))
	require.NoError(t, err, "minting it is possible; accepting it must not be")

	_, err = VerifyLog([]map[string]any{g.Doc, entry})
	require.ErrorContains(t, err, "committed to no successor")
}

func TestFrozenKey_RefusesANonKey(t *testing.T) {
	_, err := FrozenKey(nil)
	require.Error(t, err)
	_, err = FrozenKey([]byte{0x02, 0x03})
	require.Error(t, err)
}
