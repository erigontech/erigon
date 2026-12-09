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
// freezes the identity it names - so the choice would be between an identity
// that can rotate and knowing which of its keys carries the role.
func TestParseDIDURLCarriesAFragment(t *testing.T) {
	t.Parallel()

	did := testDID(t)
	key := []byte{1, 2, 3}
	frag := KeyFragment(key)

	id, got, ok := ParseDIDURL(did + "#" + frag)
	require.True(t, ok)
	require.Equal(t, frag, got)

	bareID, bareFrag, ok := ParseDIDURL(did)
	require.True(t, ok, "a bare DID is a well-formed DID URL with no fragment")
	require.Empty(t, bareFrag)
	require.Equal(t, id, bareID)

	t.Run("a bare-DID parser must not accept a DID URL", func(t *testing.T) {
		_, ok := ParseDID(did + "#" + frag)
		require.False(t, ok)
	})

	t.Run("a fragment that names no key shape is rejected", func(t *testing.T) {
		_, _, ok := ParseDIDURL(did + "#key-1")
		require.False(t, ok)
		_, _, ok = ParseDIDURL(did + "#")
		require.False(t, ok)
	})

	t.Run("a malformed identity is still rejected", func(t *testing.T) {
		_, _, ok := ParseDIDURL(DIDPrefix + "notbase58!!#" + frag)
		require.False(t, ok)
	})
}

// The fragment resolves to one of the identity's authorities, so a grant
// naming did#key can be checked against the log without the grant carrying
// the key itself.
func TestAuthorityByFragment(t *testing.T) {
	t.Parallel()

	first := []byte{1, 2, 3}
	second := []byte{4, 5, 6}
	st := &State{SCID: "s", Authorities: [][]byte{first, second}}

	got, ok := st.AuthorityByFragment(KeyFragment(second))
	require.True(t, ok)
	require.Equal(t, second, got)

	_, ok = st.AuthorityByFragment(KeyFragment([]byte{9, 9, 9}))
	require.False(t, ok, "a key the identity does not list is not one of its authorities")

	t.Run("fragments are per key, not per position", func(t *testing.T) {
		reordered := &State{SCID: "s", Authorities: [][]byte{second, first}}
		got, ok := reordered.AuthorityByFragment(KeyFragment(second))
		require.True(t, ok)
		require.Equal(t, second, got)
	})
}
