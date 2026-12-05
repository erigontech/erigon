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

package manifest_exchange

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha1"
	"encoding/hex"
	"testing"
	"time"

	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/cidstore"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
	"github.com/erigontech/erigon/p2p/enr"
)

var identityNow = time.Unix(1764600000, 0).UTC()

// peerWithIdentity mints an identity binding the given host key and
// registers its log with the mock fetcher, returning what a manifest
// and a record would carry.
func peerWithIdentity(t *testing.T, f *mockSidecarFetcher, host *ecdsa.PublicKey) (claimed enr.SCID, logHashHex string) {
	t.Helper()
	ring := scid.SeedKeyring{Seed: make([]byte, 32)}
	a0, err := ring.At(t.Context(), 0)
	require.NoError(t, err)
	a1, err := ring.At(t.Context(), 1)
	require.NoError(t, err)

	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{a0.PublicKey()},
		NextKeyHashes: [][]byte{scid.KeyHash(a1.PublicKey())},
		NodeKeys:      [][]byte{crypto.CompressPubkey(host)},
		Time:          identityNow.Add(-time.Hour),
	})
	require.NoError(t, err)

	raw, err := scid.MarshalLog([]map[string]any{g.Doc})
	require.NoError(t, err)

	var h [20]byte
	copy(h[:], sha1.New().Sum(raw)[:20])
	f.register(h, raw)

	digest, err := base58.Decode(g.SCID)
	require.NoError(t, err)
	copy(claimed[:], digest)
	return claimed, hex.EncodeToString(h[:])
}

func hostPub(t *testing.T) *ecdsa.PublicKey {
	t.Helper()
	k, err := crypto.GenerateKey()
	require.NoError(t, err)
	return &k.PublicKey
}

// A peer that claims nothing is not held to a claim — the existing gate
// decides it, exactly as before.
func TestVerifyPeerIdentity_NoClaimIsInert(t *testing.T) {
	f := newMockSidecarFetcher()
	_, err := verifyPeerIdentity(context.Background(), f, "peer", enr.SCID{}, "", "", nil, nil, 0, hostPub(t), identityNow)
	require.NoError(t, err)
}

func TestVerifyPeerIdentity_BoundPeerPasses(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, logHash := peerWithIdentity(t, f, host)

	_, err := verifyPeerIdentity(context.Background(), f, "peer", claimed, logHash, "", nil, nil, 0, host, identityNow)
	require.NoError(t, err)
}

// Claiming an identity you cannot back is worse than claiming none:
// advertising needs the binding.
func TestVerifyPeerIdentity_ClaimWithoutALogIsRefused(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, _ := peerWithIdentity(t, f, host)

	_, err := verifyPeerIdentity(context.Background(), f, "peer", claimed, "", "", nil, nil, 0, host, identityNow)
	require.Error(t, err)
	require.Contains(t, err.Error(), "no identity log")
}

func TestVerifyPeerIdentity_UnboundPeerIsRefused(t *testing.T) {
	f := newMockSidecarFetcher()
	claimed, logHash := peerWithIdentity(t, f, hostPub(t))

	_, err := verifyPeerIdentity(context.Background(), f, "peer", claimed, logHash, "", nil, nil, 0, hostPub(t), identityNow)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not bind")
}

func TestVerifyPeerIdentity_WrongIdentityIsRefused(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	_, logHash := peerWithIdentity(t, f, host)

	var stranger enr.SCID
	stranger[0] = 0xff
	_, err := verifyPeerIdentity(context.Background(), f, "peer", stranger, logHash, "", nil, nil, 0, host, identityNow)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not identify")
}

func TestVerifyPeerIdentity_UnfetchableLogIsRefused(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, _ := peerWithIdentity(t, f, host)

	_, err := verifyPeerIdentity(context.Background(), f, "peer", claimed, hex.EncodeToString(make([]byte, 20)), "", nil, nil, 0, host, identityNow)
	require.Error(t, err)
}

func TestVerifyPeerIdentity_MalformedLogHashIsRefused(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, _ := peerWithIdentity(t, f, host)

	_, err := verifyPeerIdentity(context.Background(), f, "peer", claimed, "not-hex", "", nil, nil, 0, host, identityNow)
	require.Error(t, err)
	require.Contains(t, err.Error(), "malformed")
}

// A claiming peer whose fetcher cannot reach a log is refused rather
// than quietly let through unchecked.
func TestVerifyPeerIdentity_NoFetcherIsRefusedNotSkipped(t *testing.T) {
	host := hostPub(t)
	f := newMockSidecarFetcher()
	claimed, logHash := peerWithIdentity(t, f, host)

	_, err := verifyPeerIdentity(context.Background(), nil, "peer", claimed, logHash, "", nil, nil, 0, host, identityNow)
	require.Error(t, err)
	require.Contains(t, err.Error(), "fetch a log")
}

// The info-hash a log arrived under is a SHA-1 digest and only a locator. The
// CID is what says these are the bytes the publisher meant, so bytes it does
// not name are refused however they were routed.
func TestVerifyPeerIdentity_RefusesALogTheCIDDoesNotName(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, logHash := peerWithIdentity(t, f, host)

	otherCID, err := cidstore.CIDOf([]byte("some other document"))
	require.NoError(t, err)

	_, err = verifyPeerIdentity(context.Background(), f, "peer", claimed, logHash,
		otherCID.String(), nil, nil, 0, host, identityNow)
	require.ErrorContains(t, err, "identity log")
}

// The same log, named correctly, is accepted — so the check refuses the
// mismatch and not the mechanism.
func TestVerifyPeerIdentity_AcceptsALogItsCIDNames(t *testing.T) {
	f := newMockSidecarFetcher()
	host := hostPub(t)
	claimed, logHash := peerWithIdentity(t, f, host)

	hash, ok := decodeHash(logHash)
	require.True(t, ok)
	logBytes, err := f.FetchPeerIdentityLog(context.Background(), "peer", hash, nil, 0)
	require.NoError(t, err)
	id, err := cidstore.CIDOf(logBytes)
	require.NoError(t, err)

	_, err = verifyPeerIdentity(context.Background(), f, "peer", claimed, logHash,
		id.String(), nil, nil, 0, host, identityNow)
	require.NoError(t, err)
}
