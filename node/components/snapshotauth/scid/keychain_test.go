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

	"github.com/erigontech/erigon/common/crypto"
)

func seed32(fill byte) []byte { return bytesOf(32, fill) }

func TestKeychain_SameSeedAndGenerationGiveTheSameKey(t *testing.T) {
	a, err := AuthorityKeyAt(seed32(0x11), 0)
	require.NoError(t, err)
	b, err := AuthorityKeyAt(seed32(0x11), 0)
	require.NoError(t, err)

	require.Equal(t, crypto.CompressPubkey(&a.PublicKey), crypto.CompressPubkey(&b.PublicKey))
}

func TestKeychain_GenerationsDiffer(t *testing.T) {
	a, err := AuthorityKeyAt(seed32(0x11), 0)
	require.NoError(t, err)
	b, err := AuthorityKeyAt(seed32(0x11), 1)
	require.NoError(t, err)

	require.NotEqual(t, crypto.CompressPubkey(&a.PublicKey), crypto.CompressPubkey(&b.PublicKey))
}

func TestKeychain_SeedsDiffer(t *testing.T) {
	a, err := AuthorityKeyAt(seed32(0x11), 0)
	require.NoError(t, err)
	b, err := AuthorityKeyAt(seed32(0x22), 0)
	require.NoError(t, err)

	require.NotEqual(t, crypto.CompressPubkey(&a.PublicKey), crypto.CompressPubkey(&b.PublicKey))
}

// A seed with too little entropy would make the whole chain guessable, and
// every key in it can rewrite the identity.
func TestKeychain_RefusesAThinSeed(t *testing.T) {
	for _, n := range []int{0, 1, 31} {
		_, err := AuthorityKeyAt(bytesOf(n, 0x11), 0)
		require.Error(t, err, "seed of %d bytes should be refused", n)
	}
}

// The point of deriving the chain: generation n+1 can be produced when the
// time comes to rotate, so pre-rotation commits to a key that still exists
// after a rebuild.
func TestKeychain_DrivesARotationThatVerifies(t *testing.T) {
	seed := seed32(0x5a)
	gen0, err := AuthorityKeyAt(seed, 0)
	require.NoError(t, err)
	gen1, err := AuthorityKeyAt(seed, 1)
	require.NoError(t, err)
	gen2, err := AuthorityKeyAt(seed, 2)
	require.NoError(t, err)

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen0.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&gen1.PublicKey))},
		NodeKeys:      [][]byte{bytesOf(33, 0x03)},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	rotated, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen1.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&gen2.PublicKey))},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, LocalSigner(gen1))
	require.NoError(t, err)

	state, err := VerifyLog([]map[string]any{g.Doc, rotated})
	require.NoError(t, err)
	require.Equal(t, g.SCID, state.SCID, "rotating a key does not change the identity")
	require.Equal(t, [][]byte{crypto.CompressPubkey(&gen1.PublicKey)}, state.Authorities)
}
