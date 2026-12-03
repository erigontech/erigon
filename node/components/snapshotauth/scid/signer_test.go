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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
)

// detachedSigner stands in for a key held somewhere this process cannot
// reach into: it returns the 64-byte signature such a signer produces and
// never yields the key.
type detachedSigner struct {
	pub    []byte
	sign   func(digest []byte) []byte
	called int
}

func (d *detachedSigner) PublicKey() []byte { return d.pub }

func (d *detachedSigner) Sign(_ context.Context, digest []byte) ([]byte, error) {
	d.called++
	return d.sign(digest), nil
}

func detached(t *testing.T, seed []byte, generation uint32) *detachedSigner {
	t.Helper()
	key, err := AuthorityKeyAt(seed, generation)
	require.NoError(t, err)
	return &detachedSigner{
		pub: crypto.CompressPubkey(&key.PublicKey),
		sign: func(digest []byte) []byte {
			sig, serr := crypto.Sign(digest, key)
			require.NoError(t, serr)
			return sig[:64] // drop the recovery id, as a remote signer does
		},
	}
}

// A remote signer returns a plain ES256K signature with no recovery id.
// Recovering the signer instead of checking against the keys the entry
// already names would make every such signature unverifiable.
func TestSigner_DetachedSignerWithNoRecoveryIDVerifies(t *testing.T) {
	seed := seed32(0x5a)
	gen1 := detached(t, seed, 1)

	gen0key, err := AuthorityKeyAt(seed, 0)
	require.NoError(t, err)
	gen2key, err := AuthorityKeyAt(seed, 2)
	require.NoError(t, err)

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen0key.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(gen1.PublicKey())},
		NodeKeys:      [][]byte{bytesOf(33, 0x03)},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	entry, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{gen1.PublicKey()},
		NextKeyHashes: [][]byte{KeyHash(crypto.CompressPubkey(&gen2key.PublicKey))},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, gen1)
	require.NoError(t, err)
	require.Equal(t, 1, gen1.called, "the key never leaves the signer")

	state, err := VerifyLog([]map[string]any{g.Doc, entry})
	require.NoError(t, err)
	require.Equal(t, [][]byte{gen1.PublicKey()}, state.Authorities)
}

func TestSigner_SeedKeyringMatchesTheDerivedChain(t *testing.T) {
	seed := seed32(0x5a)
	ring := SeedKeyring{Seed: seed, Suite: Secp256k1}

	for _, gen := range []uint32{0, 1, 7} {
		s, err := ring.At(t.Context(), gen)
		require.NoError(t, err)
		want, err := AuthorityKeyAt(seed, gen)
		require.NoError(t, err)
		require.Equal(t, crypto.CompressPubkey(&want.PublicKey), s.PublicKey())
	}
}

func TestSigner_SeedKeyringRefusesAThinSeed(t *testing.T) {
	_, err := SeedKeyring{Seed: bytesOf(8, 0x01)}.At(t.Context(), 0)
	require.Error(t, err)
}

// Whoever signed, the entry is only valid if a key it names did it.
func TestSigner_AStrangerSignatureIsRefused(t *testing.T) {
	seed := seed32(0x5a)
	gen0key, err := AuthorityKeyAt(seed, 0)
	require.NoError(t, err)
	gen1 := detached(t, seed, 1)

	stranger, err := crypto.GenerateKey()
	require.NoError(t, err)
	imposter := &detachedSigner{
		pub: gen1.PublicKey(), // claims gen1 ...
		sign: func(digest []byte) []byte {
			sig, serr := crypto.Sign(digest, stranger) // ... signs as someone else
			require.NoError(t, serr)
			return sig[:64]
		},
	}

	g, err := NewNodeGenesis(NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&gen0key.PublicKey)},
		NextKeyHashes: [][]byte{KeyHash(gen1.PublicKey())},
		NodeKeys:      [][]byte{bytesOf(33, 0x03)},
		Time:          time.Unix(1764500000, 0).UTC(),
	})
	require.NoError(t, err)

	entry, err := AppendEntry(t.Context(), g.Doc, EntryParams{
		UpdateKeys:    [][]byte{gen1.PublicKey()},
		NextKeyHashes: [][]byte{KeyHash(bytesOf(33, 0x09))},
		Time:          time.Unix(1764600000, 0).UTC(),
	}, imposter)
	require.NoError(t, err)

	_, err = VerifyLog([]map[string]any{g.Doc, entry})
	require.Error(t, err)
	require.Contains(t, err.Error(), "signed by a key it does not name")
}
