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
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// rotatingRoot returns a root whose log rotates from first to second at
// the given moment, together with both keys.
func rotatingRoot(t *testing.T, at time.Time) (ResolvedRoot, []byte, []byte) {
	t.Helper()
	g, _, next := mintLog(t)
	nextPub := crypto.CompressPubkey(&next.PublicKey)
	later, err := crypto.GenerateKey()
	require.NoError(t, err)

	entry, err := scid.AppendEntry(t.Context(), g.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{nextPub},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&later.PublicKey))},
		Time:          at,
	}, scid.LocalSigner(next))
	require.NoError(t, err)

	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	resolved, err := ResolveTrustRoots(roots, func(string) ([]map[string]any, error) {
		return []map[string]any{g.Doc, entry}, nil
	})
	require.NoError(t, err)

	state, err := scid.VerifyLog([]map[string]any{g.Doc})
	require.NoError(t, err)
	return resolved[0], state.Authorities[0], nextPub
}

// An accept-set names identities, so a key that is the identity today
// is accepted without the operator touching their configuration.
func TestRootNaming_FollowsARotation(t *testing.T) {
	rotatedAt := time.Unix(1700001000, 0).UTC()
	root, _, after := rotatingRoot(t, rotatedAt)

	_, ok := RootNaming([]ResolvedRoot{root}, after, rotatedAt.Add(time.Hour))
	require.True(t, ok, "the identity's current key must be accepted")
}

// A key that signed while it held authority goes on having signed.
func TestRootNaming_DoesNotVoidWhatTheOldKeySigned(t *testing.T) {
	rotatedAt := time.Unix(1700001000, 0).UTC()
	root, before, after := rotatingRoot(t, rotatedAt)

	_, ok := RootNaming([]ResolvedRoot{root}, before, rotatedAt.Add(-time.Minute))
	require.True(t, ok, "asked as of issuance, the old key still held authority")

	_, ok = RootNaming([]ResolvedRoot{root}, before, rotatedAt.Add(time.Hour))
	require.False(t, ok, "asked as of now, it does not")

	_, ok = RootNaming([]ResolvedRoot{root}, after, rotatedAt.Add(-time.Minute))
	require.False(t, ok, "a successor holds no authority before it arrives")
}

func TestRootNaming_EmptySetAcceptsNothing(t *testing.T) {
	_, pub := compressedPubkeyHex(t)
	_, ok := RootNaming(nil, pub, time.Now())
	require.False(t, ok)
}
