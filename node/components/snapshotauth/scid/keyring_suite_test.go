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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A keyring that names no suite stays secp256k1. Changing this default would
// silently re-key every identity that already exists.
func TestSeedKeyring_DefaultsToSecp256k1(t *testing.T) {
	ring := SeedKeyring{Seed: mldsaSeed(30)}
	signer, err := ring.At(context.Background(), 0)
	require.NoError(t, err)
	assert.Len(t, signer.PublicKey(), Secp256k1.PublicKeySize())

	want, err := AuthoritySignerAt(mldsaSeed(30), 0, Secp256k1)
	require.NoError(t, err)
	assert.Equal(t, want.PublicKey(), signer.PublicKey())
}

func TestSeedKeyring_HonoursItsSuite(t *testing.T) {
	for _, suite := range []*Suite{Secp256k1, MLDSA44, Hybrid} {
		ring := SeedKeyring{Seed: mldsaSeed(31), Suite: suite}
		signer, err := ring.At(context.Background(), 2)
		require.NoError(t, err, suite.Name())
		assert.Len(t, signer.PublicKey(), suite.PublicKeySize(), suite.Name())

		want, err := AuthoritySignerAt(mldsaSeed(31), 2, suite)
		require.NoError(t, err)
		assert.Equal(t, want.PublicKey(), signer.PublicKey(), suite.Name())
	}
}

func TestSeedKeyring_RefusesAShortSeed(t *testing.T) {
	ring := SeedKeyring{Seed: []byte("too short"), Suite: Hybrid}
	_, err := ring.At(context.Background(), 0)
	require.Error(t, err)
}
