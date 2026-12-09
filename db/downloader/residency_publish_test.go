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

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enr"
)

// residencyTestPublisher stands up a publisher whose two advertised files
// exist on disk with torrents and content roots, which is what residency
// needs: a root names the generation and the torrent gives the piece count.
func residencyTestPublisher(t *testing.T) (*RollingV2Publisher, string, *snapshotinv.Inventory) {
	t.Helper()
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "domain"), 0o755))

	names := []string{"v1.0-accounts.0-1024.kv", "v1.0-storage.0-1024.kv"}
	inv := snapshotinv.NewInventory()
	domains := []snapshotinv.Domain{snapshotinv.DomainAccounts, snapshotinv.DomainStorage}
	for i, name := range names {
		body := make([]byte, 20_000+i)
		for j := range body {
			body[j] = byte(i + j)
		}
		require.NoError(t, os.WriteFile(filepath.Join(snapDir, "domain", name), body, 0o644))
		require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
			Domain:      domains[i],
			FromStep:    0,
			ToStep:      1024,
			Name:        name,
			Kind:        snapshotinv.KindKV,
			TorrentHash: [20]byte{byte(i + 1)},
			Local:       true,
			Trust:       snapshotinv.TrustVerified,
		}))
	}

	fs := NewAtomicTorrentFS(snapDir)
	for _, name := range names {
		_, err := BuildTorrentIfNeed(context.Background(), filepath.Join("domain", name), snapDir, fs)
		require.NoError(t, err)
	}

	pub, err := NewRollingV2Publisher(snapDir, fs, nil)
	require.NoError(t, err)
	pub.SetENRFingerprint(testENRFP)
	pub.StartContentRoots(context.Background())

	// The roots are hashed off the publish path, so wait for them before
	// publishing: without a root there is no generation for a claim to name.
	deadline := time.Now().Add(10 * time.Second)
	for {
		ready := 0
		for _, name := range names {
			if _, _, ok := pub.contentRoots.Lookup(filepath.Join(snapDir, "domain", name)); ok {
				ready++
			}
		}
		if ready == len(names) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("content roots were never computed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return pub, snapDir, inv
}

func TestPublishResidencyClaimsTheAdvertisedFiles(t *testing.T) {
	pub, snapDir, inv := residencyTestPublisher(t)

	var advertised []enr.Manifest
	_, err := pub.Publish(context.Background(), inv, 0, func(m enr.Manifest) { advertised = append(advertised, m) })
	require.NoError(t, err)
	require.Len(t, advertised, 1)
	require.Equal(t, [20]byte{}, advertised[0].ResidencyHash, "nothing is advertised before the first residency publish")

	now := time.Unix(1_700_000_000, 0).UTC()
	require.NoError(t, pub.PublishResidency(context.Background(), now))

	docs := ResidencySidecarNames(snapDir, testENRFP)
	require.Len(t, docs, 1)

	body, err := os.ReadFile(filepath.Join(snapDir, docs[0]))
	require.NoError(t, err)
	doc, err := ParseResidency(body)
	require.NoError(t, err)
	require.Equal(t, uint64(1), doc.Seq)
	require.Len(t, doc.Entries, 2)
	for _, e := range doc.Entries {
		require.NotEmpty(t, e.Root)
		require.Len(t, e.Data, 1)
		require.Equal(t, uint64(0), e.Data[0][0])
		require.Greater(t, e.Data[0][1], uint64(0))
		require.False(t, e.Expired(now))
		require.False(t, e.Expired(now.Add(ResidencyRenewal)),
			"a lease must outlast the period it is renewed in")
	}

	require.Len(t, advertised, 2)
	require.NotEqual(t, [20]byte{}, advertised[1].ResidencyHash)
	require.Equal(t, advertised[0].InfoHash, advertised[1].InfoHash,
		"a residency renewal must not disturb the manifest locator")
}

// Renewal within a period changes nothing, so it must not mint a document,
// a torrent or an ENR update.
func TestPublishResidencyWithinAPeriodIsANoOp(t *testing.T) {
	pub, snapDir, inv := residencyTestPublisher(t)
	var advertised []enr.Manifest
	_, err := pub.Publish(context.Background(), inv, 0, func(m enr.Manifest) { advertised = append(advertised, m) })
	require.NoError(t, err)

	now := time.Unix(1_700_000_000, 0).UTC()
	require.NoError(t, pub.PublishResidency(context.Background(), now))
	first := ResidencySidecarNames(snapDir, testENRFP)
	require.Len(t, first, 1)
	after := len(advertised)

	require.NoError(t, pub.PublishResidency(context.Background(), now.Add(time.Minute)))
	require.Equal(t, first, ResidencySidecarNames(snapDir, testENRFP))
	require.Len(t, advertised, after)
}

// A lapsed lease is not an older reading of a live claim, so the document it
// was written in does not stay on offer.
func TestPublishResidencyRenewalReplacesTheLapsedDocument(t *testing.T) {
	pub, snapDir, inv := residencyTestPublisher(t)
	_, err := pub.Publish(context.Background(), inv, 0, nil)
	require.NoError(t, err)

	now := time.Unix(1_700_000_000, 0).UTC()
	require.NoError(t, pub.PublishResidency(context.Background(), now))
	first := ResidencySidecarNames(snapDir, testENRFP)
	require.Len(t, first, 1)

	require.NoError(t, pub.PublishResidency(context.Background(), now.Add(2*ResidencyRenewal)))
	second := ResidencySidecarNames(snapDir, testENRFP)
	require.Len(t, second, 1, "exactly one residency document stands at a time")
	require.NotEqual(t, first[0], second[0])
	require.NoFileExists(t, filepath.Join(snapDir, first[0]+".torrent"))

	body, err := os.ReadFile(filepath.Join(snapDir, second[0]))
	require.NoError(t, err)
	doc, err := ParseResidency(body)
	require.NoError(t, err)
	require.Equal(t, uint64(2), doc.Seq, "a renewal that changed the lease advances the sequence")
}

// Residency claims pieces of named generations. Before the first manifest
// publish there are none to name.
func TestPublishResidencyBeforeAnyManifestIsANoOp(t *testing.T) {
	pub, snapDir, _ := residencyTestPublisher(t)
	require.NoError(t, pub.PublishResidency(context.Background(), time.Now()))
	require.Empty(t, ResidencySidecarNames(snapDir, testENRFP))
}
