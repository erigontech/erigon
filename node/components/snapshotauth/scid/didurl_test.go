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
	"crypto/sha256"
	"testing"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func testDID(t *testing.T) string {
	t.Helper()
	sum := sha256.Sum256([]byte("identity"))
	return DIDPrefix + base58.Encode(sum[:])
}

// An authority has to be nameable as a key *within* a rotating identity.
// Without a fragment the only spelling that pins a key is did:key, which
// freezes the identity it names.
//
// The fragment is a key id, not a digest of the key material: the material
// behind an id is rolled by a DID document update, and a grant naming the id
// survives the roll. Pinning the material would invalidate every grant naming
// it on every roll.
func TestParseDIDURLCarriesAKeyID(t *testing.T) {
	t.Parallel()

	did := testDID(t)

	id, keyID, ok := ParseDIDURL(did + "#admit-1")
	require.True(t, ok)
	require.Equal(t, "admit-1", keyID)

	bareID, bareKeyID, ok := ParseDIDURL(did)
	require.True(t, ok, "a bare DID is a well-formed DID URL with no key id")
	require.Empty(t, bareKeyID)
	require.Equal(t, id, bareID)

	t.Run("an id outlives the key behind it", func(t *testing.T) {
		// Nothing about the reference changes when the material does, which is
		// the whole reason the fragment is an id.
		_, first, ok := ParseDIDURL(did + "#admit-1")
		require.True(t, ok)
		_, afterRoll, ok := ParseDIDURL(did + "#admit-1")
		require.True(t, ok)
		require.Equal(t, first, afterRoll)
	})

	t.Run("a bare-DID parser must not accept a DID URL", func(t *testing.T) {
		_, ok := ParseDID(did + "#admit-1")
		require.False(t, ok)
	})

	t.Run("an unusable id is rejected", func(t *testing.T) {
		for _, frag := range []string{"", "admit 1", "admit/1", "admit%201", "admit#1"} {
			_, _, ok := ParseDIDURL(did + "#" + frag)
			require.False(t, ok, "fragment %q", frag)
		}
	})

	t.Run("a malformed identity is still rejected", func(t *testing.T) {
		_, _, ok := ParseDIDURL(DIDPrefix + "notbase58!!#admit-1")
		require.False(t, ok)
	})
}

func TestDIDURLSpellsTheReference(t *testing.T) {
	t.Parallel()

	did := testDID(t)

	got, err := DIDURL(did, "admit-1")
	require.NoError(t, err)
	require.Equal(t, did+"#admit-1", got)

	_, err = DIDURL(did, "")
	require.Error(t, err)
	_, err = DIDURL("did:key:zabc", "admit-1")
	require.Error(t, err)
}
