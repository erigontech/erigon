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
	"crypto/ecdsa"
	"encoding/hex"
	"testing"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/p2p/enode"
	"github.com/erigontech/erigon/p2p/enr"
)

func compressedPubkeyHex(t *testing.T) (string, []byte) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	pub := crypto.CompressPubkey(&key.PublicKey)
	return hex.EncodeToString(pub), pub
}

func enrStringFor(t *testing.T, key *ecdsa.PrivateKey) string {
	t.Helper()
	var r enr.Record
	require.NoError(t, enode.SignV4(&r, key))
	n, err := enode.New(enode.ValidSchemes, &r)
	require.NoError(t, err)
	return n.String()
}

// A trust root is who vouches, so it is named as an identity. A key is only
// what that identity signs with today; naming one would pin the root to a key
// it can never rotate, and to that key's algorithm.
func TestParseTrustRoots_AKeyIsNotARoot(t *testing.T) {
	hexPub, pub := compressedPubkeyHex(t)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	for name, spec := range map[string]string{
		"hex key":     hexPub,
		"0x hex key":  "0x" + hexPub,
		"did:key":     "did:key:z" + base58.Encode(append([]byte{0xe7, 0x01}, pub...)),
		"enr":         enrStringFor(t, key),
		"enode":       enode.NewV4(&key.PublicKey, nil, 0, 0).URLv4(),
		"among roots": DevRootSpec + "," + hexPub,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseTrustRoots(spec)
			require.ErrorContains(t, err, "did:scid")
		})
	}
}

func TestParseTrustRoots_IdentitiesAndWhitespace(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots("  " + g.DID + " , ," + DevRootSpec + "  ")
	require.NoError(t, err)
	require.Len(t, roots, 2)
	require.Equal(t, g.SCID, roots[0].SCID)
	require.Equal(t, DevRootSpec, roots[1].DID)
}

func TestParseTrustRoots_Empty(t *testing.T) {
	for _, spec := range []string{"", "   ", " , , "} {
		roots, err := ParseTrustRoots(spec)
		require.NoError(t, err)
		require.Nil(t, roots)
	}
}

func TestParseTrustRoots_Errors(t *testing.T) {
	for name, spec := range map[string]string{
		"garbage":         "not-a-root",
		"did:web":         "did:web:erigon.network",
		"unsupported did": "did:example:123",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseTrustRoots(spec)
			require.Error(t, err)
		})
	}
}

// rootForKey is the frozen identity a bare key amounts to, for tests that need
// a root without minting a rotatable one.
func rootForKey(pub []byte) (TrustRoot, error) {
	return frozenRoot(pub, hex.EncodeToString(pub))
}
