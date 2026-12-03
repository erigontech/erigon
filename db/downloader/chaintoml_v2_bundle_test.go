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

package downloader

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/node/components/snapshotauth"
	"github.com/erigontech/erigon/node/components/snapshotauth/scid"
)

func bundleSourceForTest(t *testing.T, validity time.Duration) *snapshotauth.BundleSource {
	t.Helper()
	authority, err := crypto.GenerateKey()
	require.NoError(t, err)
	successor, err := crypto.GenerateKey()
	require.NoError(t, err)
	nodeKey, err := crypto.GenerateKey()
	require.NoError(t, err)

	g, err := scid.NewNodeGenesis(scid.NodeParams{
		UpdateKeys:    [][]byte{crypto.CompressPubkey(&authority.PublicKey)},
		NextKeyHashes: [][]byte{scid.KeyHash(crypto.CompressPubkey(&successor.PublicKey))},
		NodeKeys:      [][]byte{crypto.CompressPubkey(&nodeKey.PublicKey)},
		Time:          time.Unix(1700000000, 0).UTC(),
	})
	require.NoError(t, err)

	return &snapshotauth.BundleSource{
		Identity: &snapshotauth.NodeIdentity{SCID: g.SCID, DID: g.DID, Log: []map[string]any{g.Doc}},
		Signer:   scid.LocalSigner(authority),
		Grants:   []snapshotauth.GrantSpec{{Command: snapshotauth.CommandAdvertise, Validity: validity}},
	}
}

// The real producer, not a stub: a node's proof bundle is re-asked for on
// every publish, and a live grant has to render the same bytes every time.
// Bytes that move would name a new sidecar, which names a new generation —
// and a .torrent built for the previous bytes, which is the failure that
// stalled a consumer's gate for a whole soak leg.
func TestRollingV2Publisher_LiveBundleRepublishesIdentically(t *testing.T) {
	snapDir := t.TempDir()
	pub, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	pub.SetENRFingerprint(testENRFP)

	bundles := bundleSourceForTest(t, time.Hour)
	now := time.Unix(1700000500, 0).UTC()
	pub.SetDelegationSource(func() ([]byte, error) { return bundles.Bundle(context.Background(), now) })

	inv := rollingTestInventory(t, 0x50)
	first, err := pub.Publish(context.Background(), inv, 0, nil)
	require.NoError(t, err)
	genA := pub.History()[0]

	now = now.Add(time.Minute)
	second, err := pub.Publish(context.Background(), inv, 0, nil)
	require.NoError(t, err)

	require.Equal(t, first, second, "an unchanged inventory and a live grant are the same generation")
	require.Equal(t, []string{genA}, pub.History(), "no second generation was created")
	require.Len(t, listAuthorityUCANRevs(t, snapDir), 1, "one bundle, one sidecar")
}

// Past its half-life the grant is reissued, which is a real change: a new
// sidecar, a new hash in the manifest, and a new generation. The point is
// that it stays coherent — the manifest names the sidecar that exists.
func TestRollingV2Publisher_RenewedBundleStaysCoherent(t *testing.T) {
	snapDir := t.TempDir()
	pub, err := NewRollingV2Publisher(snapDir, NewAtomicTorrentFS(snapDir), nil)
	require.NoError(t, err)
	pub.SetENRFingerprint(testENRFP)

	bundles := bundleSourceForTest(t, time.Hour)
	now := time.Unix(1700000500, 0).UTC()
	pub.SetDelegationSource(func() ([]byte, error) { return bundles.Bundle(context.Background(), now) })

	inv := rollingTestInventory(t, 0x50)
	_, err = pub.Publish(context.Background(), inv, 0, nil)
	require.NoError(t, err)

	now = now.Add(50 * time.Minute)
	_, err = pub.Publish(context.Background(), inv, 0, nil)
	require.NoError(t, err)

	require.Len(t, listAuthorityUCANRevs(t, snapDir), 2, "the reissued grant is its own sidecar")

	latest, ok := pub.LatestGenID()
	require.True(t, ok)
	tomlBytes, err := os.ReadFile(filepath.Join(snapDir, ChainTomlV2FileName(testENRFP, latest)))
	require.NoError(t, err)
	manifest, err := ParseV2(tomlBytes)
	require.NoError(t, err)
	require.NotEmpty(t, manifest.AuthorityUCANHash)

	current, err := bundles.Bundle(context.Background(), now)
	require.NoError(t, err)
	named := filepath.Join(snapDir, ChainAuthorityUCANFileName(testENRFP, genIDFromContent(current)))
	require.FileExists(t, named, "the manifest's generation must name a sidecar that is on disk")
	onDisk, err := os.ReadFile(named)
	require.NoError(t, err)
	require.Equal(t, current, onDisk)
}
