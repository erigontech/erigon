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
	"testing"
	"time"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

// mintLog returns a one-entry log and the key that holds authority over it.
func mintLog(t *testing.T) (*scid.Genesis, *ecdsa.PrivateKey, *ecdsa.PrivateKey) {
	t.Helper()
	cur, err := crypto.GenerateKey()
	require.NoError(t, err)
	next, err := crypto.GenerateKey()
	require.NoError(t, err)
	g, err := scid.NewChainGenesis(scid.GenesisParams{
		Chain:         scid.ChainRef{Name: "hoodi", GenesisHash: common.HexToHash("0xbe1a")},
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&cur.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&next.PublicKey))},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)
	return g, cur, next
}

func TestParseTrustRoots_SCIDIsUnresolved(t *testing.T) {
	g, _, _ := mintLog(t)

	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	require.Len(t, roots, 1)
	require.Equal(t, RootSCID, roots[0].Kind)
	require.Equal(t, g.SCID, roots[0].SCID)
	require.Equal(t, g.DID, roots[0].DID)
	require.Empty(t, roots[0].Pubkey, "an SCID names a log, not a key; the key comes from resolving it")
}

func TestVerify_RefusesUnresolvedSCIDRoot(t *testing.T) {
	g, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)

	_, err = NewVerifier(roots).Verify(nil, nil, nil, time.Now(), nil)
	require.ErrorContains(t, err, "not resolved")
}

func TestResolveTrustRoots_SCIDBecomesItsAuthorities(t *testing.T) {
	g, _, next := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)

	later, err := crypto.GenerateKey()
	require.NoError(t, err)
	entry, err := scid.AppendEntry(g.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&next.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&later.PublicKey))},
		Time:          time.Unix(1700001000, 0).UTC(),
	}, next)
	require.NoError(t, err)

	resolved, err := ResolveTrustRoots(roots, func(id string) ([]map[string]any, error) {
		require.Equal(t, g.SCID, id)
		return []map[string]any{g.Doc, entry}, nil
	})
	require.NoError(t, err)
	require.Len(t, resolved, 1)
	require.Equal(t, RootDID, resolved[0].Kind)
	require.Equal(t, g.DID, resolved[0].DID)
	require.Equal(t, crypto.CompressPubkey(&next.PublicKey), resolved[0].Pubkey,
		"the rotation moved authority; the trust root follows it")
}

func TestResolveTrustRoots_RefusesALogForAnotherIdentity(t *testing.T) {
	g, _, _ := mintLog(t)
	other, _, _ := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)

	_, err = ResolveTrustRoots(roots, func(string) ([]map[string]any, error) {
		return []map[string]any{other.Doc}, nil
	})
	require.ErrorContains(t, err, "does not identify")
}

func TestResolveTrustRoots_LeavesOtherKindsAlone(t *testing.T) {
	hexPub, pub := compressedPubkeyHex(t)
	roots, err := ParseTrustRoots(hexPub + "," + didKeyFor(pub))
	require.NoError(t, err)

	resolved, err := ResolveTrustRoots(roots, func(string) ([]map[string]any, error) {
		t.Fatal("no SCID root here, nothing to resolve")
		return nil, nil
	})
	require.NoError(t, err)
	require.Equal(t, roots, resolved)
}

func TestTrustRootsFingerprint_DistinguishesSCIDs(t *testing.T) {
	a, _, _ := mintLog(t)
	b, _, _ := mintLog(t)
	require.NotEqual(t, a.SCID, b.SCID)

	rootsA, err := ParseTrustRoots(a.DID)
	require.NoError(t, err)
	rootsB, err := ParseTrustRoots(b.DID)
	require.NoError(t, err)

	require.NotEqual(t, TrustRootsFingerprint(rootsA), TrustRootsFingerprint(rootsB),
		"an SCID root carries no pubkey, so the identifier is all there is to tell two apart")
}

// Rotating the keys behind an SCID must not read as a change of trust
// universe, or the first rotation bricks every datadir pinned to it.
func TestTrustRootsFingerprint_SurvivesARotationBehindTheSCID(t *testing.T) {
	g, _, next := mintLog(t)
	roots, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	before := TrustRootsFingerprint(roots)

	later, err := crypto.GenerateKey()
	require.NoError(t, err)
	entry, err := scid.AppendEntry(g.Doc, scid.EntryParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&next.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&later.PublicKey))},
		Time:          time.Unix(1700001000, 0).UTC(),
	}, next)
	require.NoError(t, err)
	_, err = ResolveTrustRoots(roots, func(string) ([]map[string]any, error) {
		return []map[string]any{g.Doc, entry}, nil
	})
	require.NoError(t, err)

	reparsed, err := ParseTrustRoots(g.DID)
	require.NoError(t, err)
	require.Equal(t, before, TrustRootsFingerprint(reparsed))
}

func TestParseTrustRoots_SCIDMalformed(t *testing.T) {
	for _, spec := range []string{
		scid.DIDPrefix,
		scid.DIDPrefix + "not-base58-0OIl",
		scid.DIDPrefix + base58.Encode([]byte("too short")),
	} {
		_, err := ParseTrustRoots(spec)
		require.Error(t, err, spec)
	}
}
