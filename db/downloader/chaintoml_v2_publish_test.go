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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/enr"
)

// seedInventory populates an inventory with a canonical block file and two
// canonical accounts files, enough to exercise GenerateV2 + ENR field
// computation without reaching into non-canonical territory.
func seedInventory(t *testing.T) *snapshotinv.Inventory {
	t.Helper()
	inv := snapshotinv.NewInventory()

	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "v1.0-000000-000500-headers.seg",
		TorrentHash: [20]byte{0xaa, 0xbb},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})

	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    0,
		ToStep:      2048,
		Name:        "v1.0-accounts.0-2048.kv",
		TorrentHash: [20]byte{0x11, 0x22},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    2048,
		ToStep:      4096,
		Name:        "v1.0-accounts.2048-4096.kv",
		TorrentHash: [20]byte{0x33, 0x44},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})
	return inv
}

func TestComputeENRFieldsFromManifest(t *testing.T) {
	inv := seedInventory(t)
	manifest := GenerateV2(inv)
	domainSteps, mergeDepth, minStep := ComputeENRFields(manifest)

	// accounts has two canonical files [0,2048) + [2048,4096); Coverage[1] = 4096.
	require.Equal(t, uint64(4096), domainSteps, "DomainSteps = max Coverage[1] across domains")
	// Largest file is 2048 steps wide.
	require.Equal(t, uint64(2048), mergeDepth, "MergeDepth = largest canonical file size")
	// Floor is the smallest Coverage[0] across domains; full-history publisher has 0.
	require.Zero(t, minStep, "MinStep = floor of advertised step range; 0 for a full-history publisher")
}

func TestComputeENRFieldsEmptyManifest(t *testing.T) {
	empty := &ChainTomlV2{Version: ChainTomlV2Version}
	domainSteps, mergeDepth, minStep := ComputeENRFields(empty)
	require.Zero(t, domainSteps)
	require.Zero(t, mergeDepth)
	require.Zero(t, minStep)

	var nilManifest *ChainTomlV2
	domainSteps, mergeDepth, minStep = ComputeENRFields(nilManifest)
	require.Zero(t, domainSteps)
	require.Zero(t, mergeDepth)
	require.Zero(t, minStep)
}

// TestComputeENRFields_MinStepFromFloor confirms MinStep reflects a
// pruned publisher's retention floor: with the smallest Coverage[0] at
// step 1000, the ENR advertises MinStep=1000 so consumers wanting
// older history skip this peer.
func TestComputeENRFields_MinStepFromFloor(t *testing.T) {
	pruned := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Domains: map[string]*DomainManifest{
			"accounts": {Coverage: [2]uint64{1000, 4096}},
			"storage":  {Coverage: [2]uint64{1200, 4096}},
		},
	}
	_, _, minStep := ComputeENRFields(pruned)
	require.Equal(t, uint64(1000), minStep,
		"MinStep is the smallest Coverage[0] — the lowest floor a consumer can request from this peer")
}

func TestPublishChainTomlV2Roundtrip(t *testing.T) {
	snapDir := t.TempDir()
	torrentFS := NewAtomicTorrentFS(snapDir)
	inv := seedInventory(t)

	var capturedENR enr.Manifest
	var enrCalls int
	enrUpdater := func(ct enr.Manifest) {
		capturedENR = ct
		enrCalls++
	}

	hash, err := PublishChainTomlV2(snapDir, torrentFS, inv, 12345, testENRFP, enrUpdater)
	require.NoError(t, err)
	require.NotEqual(t, [20]byte{}, hash, "infohash must be non-zero after publish")

	// The file was written — exactly one chain.v2.*.toml generation.
	genIDs := listV2Generations(t, snapDir)
	require.Len(t, genIDs, 1)
	gen0 := ChainTomlV2FileName(testENRFP, genIDs[0])
	tomlBytes, err := os.ReadFile(filepath.Join(snapDir, gen0))
	require.NoError(t, err)
	require.NotEmpty(t, tomlBytes)
	require.Equal(t, 2, DetectVersion(tomlBytes), "on-disk file must parse as V2")

	// The torrent file was built.
	torrentExists, err := torrentFS.Exists(gen0)
	require.NoError(t, err)
	require.True(t, torrentExists, "%s.torrent must exist", gen0)

	// ENR updater was called exactly once with the computed fields.
	require.Equal(t, 1, enrCalls)
	require.Equal(t, uint64(12345), capturedENR.AuthoritativeBlocks)
	require.Equal(t, uint64(12345), capturedENR.KnownBlocks)
	require.Equal(t, [20]byte(hash), capturedENR.InfoHash,
		"ENR InfoHash must match the V2 torrent hash")
	require.Equal(t, uint64(4096), capturedENR.DomainSteps)
	require.Equal(t, uint64(2048), capturedENR.MergeDepth)
}

func TestPublishChainTomlV2NilEnrUpdaterSkipped(t *testing.T) {
	snapDir := t.TempDir()
	torrentFS := NewAtomicTorrentFS(snapDir)
	inv := seedInventory(t)

	_, err := PublishChainTomlV2(snapDir, torrentFS, inv, 0, testENRFP, nil)
	require.NoError(t, err, "nil enrUpdater must be a tolerated no-op")

	// A chain.v2.*.toml was still written even with a nil ENR updater.
	require.Len(t, listV2Generations(t, snapDir), 1,
		"a chain.v2 manifest must be written even when ENR updater is nil")
}

// TestPublishLocalChainTomlV2EmptyFingerprintGate pins the startup
// race fix: PublishLocalChainTomlV2 returns nil silently when the
// downloader hasn't yet been told its own ENR fingerprint. Pre-fix
// every early-startup invocation fell through to
// RollingV2Publisher.Publish which logs "ENR fingerprint not set"
// and errors.
func TestPublishLocalChainTomlV2EmptyFingerprintGate(t *testing.T) {
	d := &Downloader{}
	inv := seedInventory(t)
	require.Empty(t, d.SelfENRFingerprint(), "precondition: fingerprint must start empty on a zero-value Downloader")
	err := d.PublishLocalChainTomlV2(inv)
	require.NoError(t, err, "empty fingerprint must be a silent no-op, not an error")
}

func TestPublishChainTomlV2Regenerates(t *testing.T) {
	snapDir := t.TempDir()
	torrentFS := NewAtomicTorrentFS(snapDir)
	inv := seedInventory(t)

	hash1, err := PublishChainTomlV2(snapDir, torrentFS, inv, 0, testENRFP, nil)
	require.NoError(t, err)

	// Add another canonical file; the manifest and its hash must change.
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainStorage,
		FromStep:    0,
		ToStep:      1024,
		Name:        "v1.0-storage.0-1024.kv",
		TorrentHash: [20]byte{0x77, 0x88},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})

	hash2, err := PublishChainTomlV2(snapDir, torrentFS, inv, 0, testENRFP, nil)
	require.NoError(t, err)
	require.NotEqual(t, hash1, hash2, "infohash must change when inventory changes")
}

func TestPublishChainTomlV2RejectsNil(t *testing.T) {
	snapDir := t.TempDir()
	torrentFS := NewAtomicTorrentFS(snapDir)

	_, err := PublishChainTomlV2(snapDir, torrentFS, nil, 0, testENRFP, nil)
	require.Error(t, err)

	_, err = PublishChainTomlV2(snapDir, nil, seedInventory(t), 0, testENRFP, nil)
	require.Error(t, err)
}

func dirExists(path string) (bool, error) {
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, err
}

// OnFilesChange fires every slot, and most slots change no file. A generation
// is named by a hash of its own content, so an unchanged set reproduces the
// same sidecar at the same info-hash — re-reading every .torrent on disk to
// get there is the cost worth skipping.
func TestShouldPublish(t *testing.T) {
	d := &Downloader{}
	d.SetSelfENRFingerprint(testENRFP)
	inv := seedInventory(t)

	require.True(t, d.shouldPublish(inv), "nothing has been published yet")
	require.False(t, d.shouldPublish(inv), "the same set is the same generation")

	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainStorage, FromStep: 0, ToStep: 1024,
		Name: "v1.0-storage.0-1024.kv", TorrentHash: [20]byte{0x77, 0x88},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	require.True(t, d.shouldPublish(inv), "a file joined the set")
	require.False(t, d.shouldPublish(inv))

	inv.RemoveFile("v1.0-storage.0-1024.kv")
	require.True(t, d.shouldPublish(inv), "a file left the set")
}

// The publish is what reads a torrent hash off disk, so a set still missing
// one has something to pick up and must not be skipped.
func TestShouldPublishWhileATorrentHashIsStillMissing(t *testing.T) {
	d := &Downloader{}
	d.SetSelfENRFingerprint(testENRFP)
	inv := snapshotinv.NewInventory()
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: "v1.0-000000-000500-headers.seg", Local: true,
		Trust: snapshotinv.TrustVerified,
	}))

	require.True(t, d.shouldPublish(inv))
	require.True(t, d.shouldPublish(inv), "the hash is read during the publish, not before it")
}

// The first-publish gate and a missing ENR fingerprint both make the publish a
// no-op, so a set seen in that state was never advertised. Recording it as
// published would leave the node silent until some file happened to change.
func TestShouldPublishUntilTheV2PublishCanShip(t *testing.T) {
	inv := seedInventory(t)

	gated := &Downloader{}
	gated.EnableV2PublishGate()
	gated.SetSelfENRFingerprint(testENRFP)
	require.True(t, gated.shouldPublish(inv))
	require.True(t, gated.shouldPublish(inv), "nothing shipped while the gate is shut")

	gated.OpenV2PublishGate()
	require.True(t, gated.shouldPublish(inv), "the set still has to be advertised once")
	require.False(t, gated.shouldPublish(inv))

	unnamed := &Downloader{}
	require.True(t, unnamed.shouldPublish(inv))
	require.True(t, unnamed.shouldPublish(inv), "no fingerprint, no advertisement")
}

// What reaches the manifest is not only which files exist. A file becoming
// advertisable, a trust promotion and a stamped anchor each change the
// generation while leaving every name and torrent hash alone, so a gate that
// digests only names withholds them until some unrelated file happens to move.
func TestShouldPublishOnEntryStateTheManifestCarries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		what  string
		touch func(*snapshotinv.Inventory)
	}{
		{"a file became advertisable", func(inv *snapshotinv.Inventory) {
			require.True(t, inv.MarkAdvertisable("v1.0-accounts.0-2048.kv"))
		}},
		{"trust was promoted", func(inv *snapshotinv.Inventory) {
			require.True(t, inv.PromoteTrust("v1.0-consensus.0-64.kv", snapshotinv.TrustVerified))
		}},
		{"an anchor was stamped", func(inv *snapshotinv.Inventory) {
			require.True(t, inv.SetAnchors("v1.0-accounts.0-2048.kv", snapshotinv.Anchors{
				Root: [32]byte{0x11}, AtBlock: 4262685, AtTxNum: 160546874, IsPartialBlock: true,
			}))
		}},
	} {
		t.Run(tc.what, func(t *testing.T) {
			d := &Downloader{}
			d.SetSelfENRFingerprint(testENRFP)
			inv := seedInventory(t)
			require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
				Domain: snapshotinv.DomainAccounts, FromStep: 0, ToStep: 64,
				Name: "v1.0-consensus.0-64.kv", TorrentHash: [20]byte{0x55},
				Local: true, Trust: snapshotinv.TrustConsensus,
			}))
			require.True(t, d.shouldPublish(inv))
			require.False(t, d.shouldPublish(inv))

			tc.touch(inv)
			require.True(t, d.shouldPublish(inv), tc.what)
		})
	}
}
