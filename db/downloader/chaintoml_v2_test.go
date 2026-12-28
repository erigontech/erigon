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
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	snapshotinv "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/p2p/forkid"
)

// newCommitmentEntry builds the commitment-domain FileEntry used
// across the V2 anchor tests. Only the Anchors vary; everything
// else (name, step range, torrent hash, local/trust) is fixed
// boilerplate.
func newCommitmentEntry(a snapshotinv.Anchors) *snapshotinv.FileEntry {
	return &snapshotinv.FileEntry{
		Domain: snapshotinv.DomainCommitment, FromStep: 0, ToStep: 256,
		Name: "v2.0-commitment.0-256.kv", TorrentHash: [20]byte{0x02},
		Local: true, Trust: snapshotinv.TrustVerified,
		Anchors: a,
	}
}

func TestDetectVersion(t *testing.T) {
	// V1: no version field.
	v1 := []byte(`"v1.0-000000-000500-headers.seg" = "abc123"` + "\n")
	require.Equal(t, 1, DetectVersion(v1))

	// V2: has version field.
	v2 := []byte("version = 2\n[blocks]\n")
	require.Equal(t, 2, DetectVersion(v2))

	// Garbage.
	require.Equal(t, 1, DetectVersion([]byte("not valid toml {{{")))
}

func TestGenerateV2FromInventory(t *testing.T) {
	inv := snapshotinv.NewInventory()

	// Add block files.
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "v1.0-000000-000500-headers.seg",
		TorrentHash: [20]byte{0xab, 0xcd},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})

	// Add domain files — mix of canonical and non-canonical.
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
		ToStep:      3072,
		Name:        "v1.0-accounts.2048-3072.kv",
		TorrentHash: [20]byte{0x33, 0x44},
		Local:       true,
		Trust:       snapshotinv.TrustConsensus,
	})
	// Non-canonical file (size 100, not power-of-2) — offered, declared
	// transitional, and kept out of the canonical view.
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    3072,
		ToStep:      3172,
		Name:        "v1.0-accounts.3072-3172.kv",
		TorrentHash: [20]byte{0x55, 0x66},
		Local:       true,
		Trust:       snapshotinv.TrustNone,
	})

	manifest := GenerateV2(inv)

	require.Equal(t, ChainTomlV2Version, manifest.Version)
	require.Len(t, manifest.Blocks, 1)
	require.Contains(t, blockNames(manifest.Blocks), "v1.0-000000-000500-headers.seg")

	// Domain: every held file is offered; the non-canonical one is marked.
	acc := manifest.Domains["accounts"]
	require.NotNil(t, acc)
	require.Len(t, acc.Files, 3)
	require.Equal(t, "v1.0-accounts.0-2048.kv", acc.Files[0].Name)
	require.Equal(t, "verified", acc.Files[0].Trust)
	require.False(t, acc.Files[0].PendingReplacement)
	require.Equal(t, "v1.0-accounts.2048-3072.kv", acc.Files[1].Name)
	require.Equal(t, "consensus", acc.Files[1].Trust)
	require.False(t, acc.Files[1].PendingReplacement)
	require.Equal(t, "v1.0-accounts.3072-3172.kv", acc.Files[2].Name)
	require.True(t, acc.Files[2].PendingReplacement, "size 100 is not power-of-2 aligned")

	require.Equal(t, [2]uint64{0, 3072}, acc.Coverage,
		"a transitional entry does not move the domain's canonical span")
}

// TestGenerateV2_AdvertisesAccessors verifies that accessor files
// (a domain primary's .bt/.kvi/.kvei and a block .seg's .idx) are
// carried in the V2 manifest — the domain section as Kind="accessor"
// entries, the block .idx as a flat Blocks map entry — and survive a
// Marshal/Parse round trip.
func TestGenerateV2_AdvertisesAccessors(t *testing.T) {
	inv := snapshotinv.NewInventory()

	// Block primary + its .idx accessor.
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: "v1.0-000000-000500-headers.seg", TorrentHash: [20]byte{0x01},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: "v1.0-000000-000500-headers.idx", TorrentHash: [20]byte{0x02},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))

	// Domain primary + its three accessors, all on [0, 2048).
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: "v1.0-accounts.0-2048.kv", TorrentHash: [20]byte{0x10},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	for ext, h := range map[string]byte{".bt": 0x11, ".kvi": 0x12, ".kvei": 0x13} {
		require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
			Name: "v1.0-accounts.0-2048" + ext, TorrentHash: [20]byte{h},
			Local: true, Trust: snapshotinv.TrustVerified,
		}))
	}

	manifest := GenerateV2(inv)

	// Block .idx rides in the Blocks list alongside the .seg.
	names := blockNames(manifest.Blocks)
	require.Contains(t, names, "v1.0-000000-000500-headers.seg")
	require.Contains(t, names, "v1.0-000000-000500-headers.idx")

	acc := manifest.Domains["accounts"]
	require.NotNil(t, acc)
	require.Len(t, acc.Files, 4) // .kv + .bt + .kvi + .kvei
	require.Equal(t, [2]uint64{0, 2048}, acc.Coverage, "coverage from kv only, unaffected by accessors")

	accessorNames := map[string]bool{}
	for _, f := range acc.Files {
		if f.Kind == KindAccessorName {
			accessorNames[f.Name] = true
		}
	}
	require.Equal(t, map[string]bool{
		"v1.0-accounts.0-2048.bt":   true,
		"v1.0-accounts.0-2048.kvi":  true,
		"v1.0-accounts.0-2048.kvei": true,
	}, accessorNames)

	// Round trip.
	data, err := MarshalV2(manifest)
	require.NoError(t, err)
	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.Len(t, parsed.Domains["accounts"].Files, 4)
	require.Contains(t, blockNames(parsed.Blocks), "v1.0-000000-000500-headers.idx")
}

func TestV2MarshalRoundTrip(t *testing.T) {
	inv := snapshotinv.NewInventory()
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "v1.0-000000-000500-headers.seg",
		TorrentHash: [20]byte{0xab},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain:      snapshotinv.DomainAccounts,
		FromStep:    0,
		ToStep:      4096,
		Name:        "v1.0-accounts.0-4096.kv",
		TorrentHash: [20]byte{0xcd},
		Local:       true,
		Trust:       snapshotinv.TrustVerified,
	})

	original := GenerateV2(inv)

	data, err := MarshalV2(original)
	require.NoError(t, err)

	parsed, err := ParseV2(data)
	require.NoError(t, err)

	require.Equal(t, original.Version, parsed.Version)
	require.Equal(t, original.Blocks, parsed.Blocks)
	require.Len(t, parsed.Domains, 1)
	require.Len(t, parsed.Domains["accounts"].Files, 1)
	require.Equal(t, original.Domains["accounts"].Files[0].Name, parsed.Domains["accounts"].Files[0].Name)
}

func TestParseV2RejectsV1(t *testing.T) {
	v1 := []byte(`"v1.0-headers.seg" = "abc123"` + "\n")
	_, err := ParseV2(v1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "version")
}

// TestV2FullScopeRoundTrip exercises every section a V2 manifest can carry —
// blocks, meta, salt, domains with mixed kv/history/idx files, and caplin.
// Roundtrip must preserve names, hashes, kinds, and per-domain coverage.
func TestV2FullScopeRoundTrip(t *testing.T) {
	inv := snapshotinv.NewInventory()

	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "v1.1-000000-000100-headers.seg",
		TorrentHash: [20]byte{0xb1}, Local: true, Trust: snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Kind: snapshotinv.KindMeta, Name: "erigondb.toml",
		TorrentHash: [20]byte{0x1e}, Local: true, Trust: snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Kind: snapshotinv.KindSalt, Name: "salt-blocks.txt",
		TorrentHash: [20]byte{0x5a}, Local: true, Trust: snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Kind: snapshotinv.KindCaplin, Name: "v1.1-000000-000010-beaconblocks.seg",
		TorrentHash: [20]byte{0xca}, Local: true, Trust: snapshotinv.TrustVerified,
	})
	for _, kind := range []snapshotinv.FileKind{snapshotinv.KindKV, snapshotinv.KindHistory, snapshotinv.KindIdx} {
		ext := map[snapshotinv.FileKind]string{snapshotinv.KindKV: "kv", snapshotinv.KindHistory: "v", snapshotinv.KindIdx: "ef"}[kind]
		_ = inv.AddFile(&snapshotinv.FileEntry{
			Domain: snapshotinv.DomainAccounts, Kind: kind,
			FromStep: 0, ToStep: 128,
			Name:        "v1.1-accounts.0-128." + ext,
			TorrentHash: [20]byte{0xa0 + byte(len(ext))},
			Local:       true, Trust: snapshotinv.TrustVerified,
		})
	}

	original := GenerateV2(inv)
	data, err := MarshalV2(original)
	require.NoError(t, err)

	parsed, err := ParseV2(data)
	require.NoError(t, err)

	require.Equal(t, original.Blocks, parsed.Blocks)
	require.Equal(t, original.Meta, parsed.Meta)
	require.Equal(t, original.Salt, parsed.Salt)
	require.Equal(t, original.Caplin, parsed.Caplin)

	require.Len(t, parsed.Domains, 1)
	files := parsed.Domains["accounts"].Files
	require.Len(t, files, 3)
	gotKinds := map[string]bool{}
	for _, f := range files {
		gotKinds[f.Kind] = true
		require.Equal(t, [2]uint64{0, 128}, f.Range)
	}
	require.True(t, gotKinds["kv"] && gotKinds["history"] && gotKinds["idx"],
		"every kind must roundtrip; got %v", gotKinds)

	// Coverage is computed from kv only — even with history+idx present.
	require.Equal(t, [2]uint64{0, 128}, parsed.Domains["accounts"].Coverage)

	// Determinism: marshalling the same inventory twice must produce
	// byte-identical output.
	again, err := MarshalV2(GenerateV2(inv))
	require.NoError(t, err)
	require.Equal(t, data, again, "GenerateV2 + MarshalV2 must be deterministic")
}

// TestV2SerializationIsCanonical is the manifest-determinism guard.
// genID and the manifest's BitTorrent info-hash are derived from the
// exact MarshalV2 bytes, so a node MUST serialize the same logical
// inventory to byte-identical TOML regardless of the order files were
// discovered/added — otherwise its own genID would shift across runs
// or releases, defeating no-op-republish dedup and restart stability.
// (The L3 advertisement is per-node by design and is not expected to
// match across publishers — this is purely a per-node determinism
// requirement.) If the property is lost — a dropped sort.Slice, a
// swapped encoder — this test fails. It builds the same archive in two
// opposite insertion orders and pins byte-identical output and an
// identical genID.
func TestV2SerializationIsCanonical(t *testing.T) {
	// A varied archive: multiple block / meta / salt / caplin entries
	// and two domains with several ranges × kinds, so map-key sorting
	// and the domain-file sort.Slice both matter.
	files := []*snapshotinv.FileEntry{
		{Name: "v1.1-000200-000300-headers.seg", TorrentHash: [20]byte{0xb3}, Local: true, Trust: snapshotinv.TrustVerified},
		{Name: "v1.1-000000-000100-headers.seg", TorrentHash: [20]byte{0xb1}, Local: true, Trust: snapshotinv.TrustVerified},
		{Name: "v1.1-000100-000200-bodies.seg", TorrentHash: [20]byte{0xb2}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindMeta, Name: "erigondb.toml", TorrentHash: [20]byte{0x1e}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindMeta, Name: "aaa-meta.toml", TorrentHash: [20]byte{0x1f}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindSalt, Name: "salt-state.txt", TorrentHash: [20]byte{0x5b}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindSalt, Name: "salt-blocks.txt", TorrentHash: [20]byte{0x5a}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindCaplin, Name: "v1.1-000010-000020-beaconblocks.seg", TorrentHash: [20]byte{0xc2}, Local: true, Trust: snapshotinv.TrustVerified},
		{Kind: snapshotinv.KindCaplin, Name: "v1.1-000000-000010-beaconblocks.seg", TorrentHash: [20]byte{0xc1}, Local: true, Trust: snapshotinv.TrustVerified},
		{Domain: snapshotinv.DomainStorage, Kind: snapshotinv.KindKV, FromStep: 0, ToStep: 128, Name: "v1.1-storage.0-128.kv", TorrentHash: [20]byte{0x50}, Local: true, Trust: snapshotinv.TrustVerified},
		{Domain: snapshotinv.DomainAccounts, Kind: snapshotinv.KindKV, FromStep: 128, ToStep: 256, Name: "v1.1-accounts.128-256.kv", TorrentHash: [20]byte{0xa2}, Local: true, Trust: snapshotinv.TrustVerified},
		{Domain: snapshotinv.DomainAccounts, Kind: snapshotinv.KindKV, FromStep: 0, ToStep: 128, Name: "v1.1-accounts.0-128.kv", TorrentHash: [20]byte{0xa0}, Local: true, Trust: snapshotinv.TrustVerified},
		{Domain: snapshotinv.DomainAccounts, Kind: snapshotinv.KindHistory, FromStep: 0, ToStep: 128, Name: "v1.1-accounts.0-128.v", TorrentHash: [20]byte{0xa1}, Local: true, Trust: snapshotinv.TrustVerified},
		{Domain: snapshotinv.DomainAccounts, Kind: snapshotinv.KindIdx, FromStep: 0, ToStep: 128, Name: "v1.1-accounts.0-128.ef", TorrentHash: [20]byte{0xa3}, Local: true, Trust: snapshotinv.TrustVerified},
	}

	build := func(order []*snapshotinv.FileEntry) []byte {
		inv := snapshotinv.NewInventory()
		for _, f := range order {
			cp := *f
			_ = inv.AddFile(&cp)
		}
		data, err := MarshalV2(GenerateV2(inv))
		require.NoError(t, err)
		return data
	}

	forward := append([]*snapshotinv.FileEntry(nil), files...)
	reversed := make([]*snapshotinv.FileEntry, len(files))
	for i, f := range files {
		reversed[len(files)-1-i] = f
	}

	fwdBytes := build(forward)
	revBytes := build(reversed)
	require.Equal(t, fwdBytes, revBytes,
		"MarshalV2 must be byte-identical regardless of inventory insertion order")
	require.Equal(t, genIDFromContent(fwdBytes), genIDFromContent(revBytes),
		"insertion order must not change the content-addressed genID")
}

func TestDomainManifestStepRanges(t *testing.T) {
	dm := &DomainManifest{
		Coverage: [2]uint64{0, 4096},
		Files: []DomainFileEntry{
			{Name: "a.kv", Range: [2]uint64{0, 2048}, Hash: "aa", Trust: "verified"},
			{Name: "b.kv", Range: [2]uint64{2048, 4096}, Hash: "bb", Trust: "consensus"},
		},
	}

	ranges := dm.StepRanges()
	require.True(t, ranges.IsComplete(0, 4096))
	require.Equal(t, uint64(4096), ranges.Coverage())
}

func TestDomainManifestFilesAtTrust(t *testing.T) {
	dm := &DomainManifest{
		Files: []DomainFileEntry{
			{Name: "a.kv", Trust: "verified"},
			{Name: "b.kv", Trust: "consensus"},
			{Name: "c.kv", Trust: "none"},
		},
	}

	require.Len(t, dm.FilesAtTrust(snapshotinv.TrustNone), 3)
	require.Len(t, dm.FilesAtTrust(snapshotinv.TrustConsensus), 2)
	require.Len(t, dm.FilesAtTrust(snapshotinv.TrustVerified), 1)
}

func TestIsCanonicalFile(t *testing.T) {
	// Canonical: power-of-2, aligned.
	require.True(t, isCanonicalFile(snapshotinv.StepRange{From: 0, To: 2048}))
	require.True(t, isCanonicalFile(snapshotinv.StepRange{From: 2048, To: 4096}))
	require.True(t, isCanonicalFile(snapshotinv.StepRange{From: 4096, To: 5120}))

	// Non-canonical: not power-of-2.
	require.False(t, isCanonicalFile(snapshotinv.StepRange{From: 0, To: 3000}))
	require.False(t, isCanonicalFile(snapshotinv.StepRange{From: 0, To: 100}))

	// Non-canonical: misaligned.
	require.False(t, isCanonicalFile(snapshotinv.StepRange{From: 100, To: 1124}))
}

// TestV2StepHeaderRoundTrip verifies that the step-header anchors
// (ProofRoot / AtBlock / AtTxNum / IsPartialBlock) on a FileEntry flow
// into the manifest, survive marshal+parse, and stay zero/empty for
// files that the validator hasn't populated yet.
func TestV2StepHeaderRoundTrip(t *testing.T) {
	inv := snapshotinv.NewInventory()

	// Block file — no step-header anchors apply (lives in Blocks section, not Domains).
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name:        "v1.1-000000-000500-headers.seg",
		TorrentHash: [20]byte{0x01},
		Local:       true, Trust: snapshotinv.TrustVerified,
	})

	// Commitment file with the validator-populated step-header anchors —
	// represents a typical post-validation state.
	commitmentRoot := [32]byte{0xd1, 0xe5, 0x56, 0x19, 0xbb, 0x21, 0x05, 0xd1}
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainCommitment, FromStep: 0, ToStep: 256,
		Name:        "v2.0-commitment.0-256.kv",
		TorrentHash: [20]byte{0x02},
		Local:       true, Trust: snapshotinv.TrustVerified,
		Anchors: snapshotinv.Anchors{
			Root: commitmentRoot, AtBlock: 12345, AtTxNum: 99999999, IsPartialBlock: true,
		},
	})

	// Accounts file — no step-header anchors yet (the state-trie
	// validator only records on the commitment domain in this iteration).
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainAccounts, FromStep: 0, ToStep: 256,
		Name:        "v2.0-accounts.0-256.kv",
		TorrentHash: [20]byte{0x03},
		Local:       true, Trust: snapshotinv.TrustVerified,
	})

	manifest := GenerateV2(inv)
	bytes, err := MarshalV2(manifest)
	require.NoError(t, err)

	parsed, err := ParseV2(bytes)
	require.NoError(t, err)

	// Find the commitment file in the parsed manifest.
	commitmentDM := parsed.Domains["commitment"]
	require.NotNil(t, commitmentDM, "commitment domain should be in manifest")
	require.Len(t, commitmentDM.Files, 1)
	cf := commitmentDM.Files[0]

	// Step-header anchors round-tripped intact.
	require.Equal(t, "d1e55619bb2105d1000000000000000000000000000000000000000000000000", cf.ProofRoot)
	require.Equal(t, uint64(12345), cf.AtBlock)
	require.Equal(t, uint64(99999999), cf.AtTxNum)
	require.True(t, cf.IsPartialBlock, "commitment file should be marked partial-block")

	// Accounts file in the same domain group should have NO step-header
	// anchors — empty/zero on round-trip, not bogus all-zero hashes.
	accountsDM := parsed.Domains["accounts"]
	require.NotNil(t, accountsDM)
	require.Len(t, accountsDM.Files, 1)
	require.Empty(t, accountsDM.Files[0].ProofRoot, "accounts file without populated root must marshal to empty ProofRoot, not zero hash")
	require.Zero(t, accountsDM.Files[0].AtBlock)
	require.Zero(t, accountsDM.Files[0].AtTxNum)
	require.False(t, accountsDM.Files[0].IsPartialBlock)
}

// TestParseChainTomlAutoV1V2 verifies that the consumer's auto-detect
// parser (parseChainTomlAuto) routes V1 + V2 input into the same flat
// name -> hash map shape the merge path consumes. Step-header anchors
// are intentionally dropped at this layer — they need an inventory-aware
// application path to land on local FileEntries.
func TestParseChainTomlAutoV1V2(t *testing.T) {
	v1 := []byte("\"v1.1-000000-000500-headers.seg\" = \"aabb\"\n\"v1.1-000000-000500-bodies.seg\" = \"ccdd\"\n")
	out, err := parseChainTomlAuto(v1)
	require.NoError(t, err)
	require.Equal(t, "aabb", out["v1.1-000000-000500-headers.seg"])
	require.Equal(t, "ccdd", out["v1.1-000000-000500-bodies.seg"])

	inv := snapshotinv.NewInventory()
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Name: "v1.1-000000-000500-headers.seg", TorrentHash: [20]byte{0x01},
		Local: true, Trust: snapshotinv.TrustVerified,
	})
	_ = inv.AddFile(&snapshotinv.FileEntry{
		Domain: snapshotinv.DomainCommitment, FromStep: 0, ToStep: 256,
		Name: "v2.0-commitment.0-256.kv", TorrentHash: [20]byte{0x02},
		Local: true, Trust: snapshotinv.TrustVerified,
	})
	v2bytes, err := MarshalV2(GenerateV2(inv))
	require.NoError(t, err)

	out2, err := parseChainTomlAuto(v2bytes)
	require.NoError(t, err)
	require.Equal(t, "01"+strings.Repeat("00", 19), out2["v1.1-000000-000500-headers.seg"])
	require.Equal(t, "02"+strings.Repeat("00", 19), out2["v2.0-commitment.0-256.kv"])
}

// TestApplyV2AnchorsToInventory verifies the consumer-side anchor
// plumbing: a V2 manifest's step-header anchors land on matching local
// FileEntries via SetAnchors, and the optional cross-check rejects
// entries whose ProofRoot disagrees with the chain header's stateRoot.
func TestApplyV2AnchorsToInventory(t *testing.T) {
	publisher := snapshotinv.NewInventory()
	publisherRoot := [32]byte{0xd1, 0xe5, 0x56, 0x19}
	require.NoError(t, publisher.AddFile(newCommitmentEntry(snapshotinv.Anchors{
		Root: publisherRoot, AtBlock: 12345, AtTxNum: 99999, IsPartialBlock: true,
	})))
	manifest := GenerateV2(publisher)

	// Local consumer inventory has the matching file but no anchors yet.
	consumer := snapshotinv.NewInventory()
	require.NoError(t, consumer.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))

	// No cross-check: anchors apply unconditionally.
	applied, mismatches, err := ApplyV2AnchorsToInventory(consumer, manifest, nil)
	require.NoError(t, err)
	require.Empty(t, mismatches)
	require.Equal(t, 1, applied)

	files := consumer.AllDomainFiles(snapshotinv.DomainCommitment)
	require.Len(t, files, 1)
	require.Equal(t, publisherRoot, files[0].Anchors.Root)
	require.Equal(t, uint64(12345), files[0].Anchors.AtBlock)
	require.Equal(t, uint64(99999), files[0].Anchors.AtTxNum)
	require.True(t, files[0].Anchors.IsPartialBlock)

	// With matching cross-check: still applies (idempotent).
	applied2, mismatches2, err := ApplyV2AnchorsToInventory(consumer, manifest, func(b uint64) ([32]byte, error) {
		require.Equal(t, uint64(12345), b)
		return publisherRoot, nil
	})
	require.NoError(t, err)
	require.Empty(t, mismatches2)
	require.Equal(t, 0, applied2, "second pass with same values is a no-op")

	// Mismatch: chain reports a different stateRoot — entry rejected. Only a
	// block-aligned root is a claim about the header, so the publisher entry
	// is rebuilt as one.
	alignedPublisher := snapshotinv.NewInventory()
	require.NoError(t, alignedPublisher.AddFile(newCommitmentEntry(snapshotinv.Anchors{
		Root: publisherRoot, AtBlock: 12345, AtTxNum: 99999,
	})))
	alignedManifest := GenerateV2(alignedPublisher)

	consumer2 := snapshotinv.NewInventory()
	require.NoError(t, consumer2.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))
	chainRoot := [32]byte{0xff, 0xff, 0xff, 0xff}
	applied3, mismatches3, err := ApplyV2AnchorsToInventory(consumer2, alignedManifest, func(b uint64) ([32]byte, error) {
		return chainRoot, nil
	})
	require.NoError(t, err)
	require.Equal(t, 0, applied3, "mismatched anchor must not be applied")
	require.Len(t, mismatches3, 1)
	require.Equal(t, "v2.0-commitment.0-256.kv", mismatches3[0].Name)
	require.Equal(t, uint64(12345), mismatches3[0].AtBlock)
	require.Equal(t, publisherRoot, mismatches3[0].Manifest)
	require.Equal(t, chainRoot, mismatches3[0].ChainState)

	files2 := consumer2.AllDomainFiles(snapshotinv.DomainCommitment)
	require.Len(t, files2, 1)
	require.True(t, files2[0].Anchors.IsZero(), "rejected entry must keep zero anchors")
}

// TestFindPartialBlockCommitmentsWithoutCoverage mirrors the
// publisher-side defensive pause: a partial-block commitment is only
// usable as a snapshot tip when the same manifest carries the block
// .seg covering AtBlock. The consumer refuses to load entries the
// publisher hasn't bundled with their block data.
func TestFindPartialBlockCommitmentsWithoutCoverage(t *testing.T) {
	t.Parallel()

	makeManifest := func(commitFile DomainFileEntry, blockFiles map[string]string) *ChainTomlV2 {
		m := &ChainTomlV2{
			Version: ChainTomlV2Version,
			Blocks:  blocksFromMap(blockFiles),
			Domains: map[string]*DomainManifest{
				"commitment": {Files: []DomainFileEntry{commitFile}},
			},
		}
		return m
	}

	commitPartial := DomainFileEntry{
		Name: "v2.0-commitment.0-256.kv", Hash: "ab", Trust: "verified",
		Range: [2]uint64{0, 256}, Kind: KindKVName,
		ProofRoot: "ab", AtBlock: 25049601, AtTxNum: 99, IsPartialBlock: true,
	}
	commitWhole := DomainFileEntry{
		Name: "v2.0-commitment.0-256.kv", Hash: "ab", Trust: "verified",
		Range: [2]uint64{0, 256}, Kind: KindKVName,
		ProofRoot: "ab", AtBlock: 25049601, AtTxNum: 99, IsPartialBlock: false,
	}

	t.Run("partial_with_block_coverage_passes", func(t *testing.T) {
		m := makeManifest(commitPartial, map[string]string{
			"v1.1-025040-025050-headers.seg": "h",
			"v1.1-025040-025050-bodies.seg":  "b",
		})
		require.Empty(t, FindPartialBlockCommitmentsWithoutCoverage(m))
	})

	t.Run("partial_without_block_coverage_flagged", func(t *testing.T) {
		m := makeManifest(commitPartial, map[string]string{
			"v1.1-025030-025040-headers.seg": "h",
		})
		got := FindPartialBlockCommitmentsWithoutCoverage(m)
		require.Len(t, got, 1)
		require.Equal(t, "v2.0-commitment.0-256.kv", got[0].Name)
		require.Equal(t, uint64(25049601), got[0].AtBlock)
	})

	t.Run("non_partial_never_flagged", func(t *testing.T) {
		// Even with no block coverage at all, a non-partial commitment
		// is fine — block-aligned commitments don't need replay.
		m := makeManifest(commitWhole, map[string]string{})
		require.Empty(t, FindPartialBlockCommitmentsWithoutCoverage(m))
	})

	t.Run("nil_manifest_safe", func(t *testing.T) {
		require.Nil(t, FindPartialBlockCommitmentsWithoutCoverage(nil))
	})
}

// TestApplyV2Manifest verifies the combined consumer gate: uncovered
// partial-blocks are skipped, mismatched anchors don't apply, the rest
// are stamped onto the inventory.
func TestApplyV2Manifest(t *testing.T) {
	t.Parallel()

	publisherRoot := [32]byte{0xab, 0xcd}
	publisher := snapshotinv.NewInventory()
	require.NoError(t, publisher.AddFile(newCommitmentEntry(snapshotinv.Anchors{
		Root: publisherRoot, AtBlock: 25049601, AtTxNum: 99, IsPartialBlock: true,
	})))
	manifestWithCoverage := GenerateV2(publisher)
	manifestWithCoverage.Blocks = blocksFromMap(map[string]string{
		"v1.1-025040-025050-headers.seg": "h",
	})

	t.Run("partial_with_coverage_applies", func(t *testing.T) {
		consumer := snapshotinv.NewInventory()
		require.NoError(t, consumer.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))
		res, err := ApplyV2Manifest(consumer, manifestWithCoverage, nil)
		require.NoError(t, err)
		require.Empty(t, res.UncoveredPartial)
		require.Empty(t, res.MismatchedAnchors)
		require.Equal(t, 1, res.Applied)
	})

	t.Run("partial_without_coverage_skipped", func(t *testing.T) {
		manifest := GenerateV2(publisher) // no Blocks → uncovered
		consumer := snapshotinv.NewInventory()
		require.NoError(t, consumer.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))
		res, err := ApplyV2Manifest(consumer, manifest, nil)
		require.NoError(t, err)
		require.Len(t, res.UncoveredPartial, 1)
		require.Equal(t, 0, res.Applied, "uncovered partial-block must not apply")
	})

	t.Run("mismatched_anchor_rejected", func(t *testing.T) {
		alignedPublisher := snapshotinv.NewInventory()
		require.NoError(t, alignedPublisher.AddFile(newCommitmentEntry(snapshotinv.Anchors{
			Root: publisherRoot, AtBlock: 25049601, AtTxNum: 99,
		})))
		aligned := GenerateV2(alignedPublisher)

		consumer := snapshotinv.NewInventory()
		require.NoError(t, consumer.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))
		res, err := ApplyV2Manifest(consumer, aligned, func(uint64) ([32]byte, error) {
			return [32]byte{0xff}, nil
		})
		require.NoError(t, err)
		require.Len(t, res.MismatchedAnchors, 1)
		require.Equal(t, 0, res.Applied)
	})
}

// TestGenerateV2_PreverifiedAccessorsSurvive is the round-trip
// regression for the accessor-advertising fix: an inventory built from
// the real upstream preverified.toml (which advertises thousands of
// accessor files) must produce a V2 manifest that still carries
// accessors. Before the fix, GenerateV2 dropped every accessor.
func TestGenerateV2_PreverifiedAccessorsSurvive(t *testing.T) {
	const preverifiedPath = "../snapshotsync/testdata/snapshot-flow/mainnet-2026-05-15-upstream.toml"
	data, err := os.ReadFile(preverifiedPath)
	require.NoError(t, err)

	var preverified map[string]string
	require.NoError(t, toml.Unmarshal(data, &preverified))

	isAccessor := func(name string) bool {
		for _, ext := range []string{".bt", ".kvi", ".kvei", ".vi", ".efi", ".idx"} {
			if strings.HasSuffix(name, ext) {
				return true
			}
		}
		return false
	}

	inv := snapshotinv.NewInventory()
	srcAccessors := map[string]bool{}
	for name, hashHex := range preverified {
		h, err := hex.DecodeString(hashHex)
		if err != nil || len(h) != 20 {
			continue
		}
		var th [20]byte
		copy(th[:], h)
		if err := inv.AddFile(&snapshotinv.FileEntry{
			Name: name, TorrentHash: th, Local: true, Trust: snapshotinv.TrustVerified,
		}); err != nil {
			continue
		}
		if isAccessor(name) {
			srcAccessors[name] = true
		}
	}
	require.NotEmpty(t, srcAccessors, "fixture must contain accessor files")

	manifest := GenerateV2(inv)

	manifestAccessors := map[string]bool{}
	for _, dm := range manifest.Domains {
		for _, f := range dm.Files {
			if f.Kind == KindAccessorName {
				manifestAccessors[f.Name] = true
			}
		}
	}
	for _, b := range manifest.Blocks {
		if isAccessor(b.Name) {
			manifestAccessors[b.Name] = true
		}
	}

	require.NotEmpty(t, manifestAccessors,
		"GenerateV2 dropped every accessor — the regression this guards against")
	// No fabrication: every emitted accessor traces to a preverified entry.
	for name := range manifestAccessors {
		require.True(t, srcAccessors[name],
			"manifest accessor %q is not in the source preverified set", name)
	}
}

func TestBuildChainIdentity(t *testing.T) {
	genesis := common.Hash{0x01, 0x02, 0x03}
	london := uint64(12965000)
	shanghai := uint64(1681338455)
	cfg := &chain.Config{
		LondonBlock:  &london,
		ShanghaiTime: &shanghai,
	}

	gf, forks := BuildChainIdentity(cfg, genesis, 0)

	// genesis-fork is hex(forkid.NewIDFromForks(nil,nil,genesis,0,0).Hash).
	expectZero := forkid.NewIDFromForks(nil, nil, genesis, 0, 0)
	require.Equal(t, hex.EncodeToString(expectZero.Hash[:]), gf)

	// Fork list has both activations, each labeled by its config field name.
	require.Len(t, forks, 2)
	var sawLondon, sawShanghai bool
	for _, f := range forks {
		switch {
		case f.Block == london:
			sawLondon = true
			require.Equal(t, "LondonBlock", f.Name)
			require.Zero(t, f.Time)
		case f.Time == shanghai:
			sawShanghai = true
			require.Equal(t, "ShanghaiTime", f.Name)
			require.Zero(t, f.Block)
		}
	}
	require.True(t, sawLondon, "London should appear as a Block entry")
	require.True(t, sawShanghai, "Shanghai should appear as a Time entry")

	// The derived fork ID from the manifest's (genesisHash, forks) must
	// match what p2p/forkid produces directly from the same chain config
	// — the contract that makes the manifest's identity load-bearing.
	heights, times := forkid.GatherForks(cfg, 0)
	expectID := forkid.NewIDFromForks(heights, times, genesis, london, shanghai)
	var ourHeights, ourTimes []uint64
	for _, f := range forks {
		if f.Block != 0 {
			ourHeights = append(ourHeights, f.Block)
		}
		if f.Time != 0 {
			ourTimes = append(ourTimes, f.Time)
		}
	}
	derived := forkid.NewIDFromForks(ourHeights, ourTimes, genesis, london, shanghai)
	require.Equal(t, expectID, derived)
}

func TestBuildChainIdentity_NilConfig(t *testing.T) {
	genesis := common.Hash{0xab, 0xcd}
	gf, forks := BuildChainIdentity(nil, genesis, 0)
	require.NotEmpty(t, gf, "genesis-fork must be computed even without a chain config")
	require.Nil(t, forks)
}

func TestBuildChainIdentity_NoForks(t *testing.T) {
	genesis := common.Hash{0x42}
	cfg := &chain.Config{}
	gf, forks := BuildChainIdentity(cfg, genesis, 0)
	require.NotEmpty(t, gf)
	require.Empty(t, forks)
}

// TestParentSection_RoundTrip pins the V2 manifest's [parent] section
// — populated only on a fork (shadow-fork) manifest. Round-trip must
// preserve every field including the CL identity fields that let a
// fork-follower stand up Caplin alongside the EL.
func TestParentSection_RoundTrip(t *testing.T) {
	original := &ChainTomlV2{
		Version:     2,
		GenesisFork: "deadbeef",
		Parent: &ParentSection{
			Chain:                   "mainnet",
			ManifestHash:            "1234567890abcdef1234567890abcdef12345678",
			CutBlock:                23760000,
			CutTxNum:                987654321,
			CutBlockHash:            "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			Name:                    "mainnet-fork-23760000",
			NetworkID:               23760000,
			CLGenesisValidatorsRoot: "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
			CLForkVersion:           "10000001",
			CLConfigName:            "msf-0",
		},
	}

	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.Contains(t, string(data), "[parent]",
		"section header must be emitted as `[parent]`")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent, "Parent section must round-trip")
	require.Equal(t, original.Parent, parsed.Parent)
}

// TestParentSection_OmittedOnRootChain confirms a root-chain manifest
// (no fork) emits NO `[parent]` section — back-compat preserved for
// every chain that exists today.
func TestParentSection_OmittedOnRootChain(t *testing.T) {
	original := &ChainTomlV2{Version: 2, GenesisFork: "deadbeef"}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.NotContains(t, string(data), "[parent]",
		"root chain must not emit a [parent] section")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.Nil(t, parsed.Parent)
}

// TestParentSection_ValidParentTrustRootsRoundTrip pins the
// valid_parent_trust_roots field: a fork manifest emitting an
// operator-pinned accept-set must round-trip every entry's kind,
// pubkey hex, and DID.
func TestParentSection_ValidParentTrustRootsRoundTrip(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:        "mainnet",
			ManifestHash: "1234567890abcdef1234567890abcdef12345678",
			CutBlock:     23760000,
			CutBlockHash: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			NetworkID:    23760000,
			ValidParentTrustRoots: []string{
				"did:scid:vh:1:5s1UFpk7nvwX47HGTFTVuKzksHW2h41QtBZujdcEw9Bb",
				"did:scid:vh:1:2b3Ljd9QwKpYv7rNxTcFmHs4GaZeU6XoWiBvRnMkTqLd",
			},
		},
	}

	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.Contains(t, string(data), "valid_parent_trust_roots")
	require.Contains(t, string(data), "did:scid:vh:1:5s1UFpk7nvwX47HGTFTVuKzksHW2h41QtBZujdcEw9Bb")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent)
	require.Equal(t, original.Parent.ValidParentTrustRoots, parsed.Parent.ValidParentTrustRoots)
}

// TestParentSection_MinForkUnwindBlockRoundTrip pins the
// min_fork_unwind_block TOML field. A fork whose operator wants to
// permit unwind past cut sets a positive value here; the manifest
// carries it so followers see the same floor.
func TestParentSection_MinForkUnwindBlockRoundTrip(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:              "mainnet",
			ManifestHash:       "1234567890abcdef1234567890abcdef12345678",
			CutBlock:           23760000,
			CutBlockHash:       "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			NetworkID:          23760000,
			MinForkUnwindBlock: 20000000,
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.Contains(t, string(data), "min_fork_unwind_block = 20000000")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent)
	require.Equal(t, uint64(20000000), parsed.Parent.MinForkUnwindBlock)
}

// TestParentSection_ParentGenesisAndForksRoundTrip pins the E.2
// schema additions: parent_genesis_hash + parent_forks round-trip
// through TOML unchanged.
func TestParentSection_ParentGenesisAndForksRoundTrip(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:             "mainnet",
			ManifestHash:      "1234567890abcdef1234567890abcdef12345678",
			CutBlock:          20_000_000,
			CutBlockHash:      "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			NetworkID:         20_000_000,
			ParentGenesisHash: "d4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3",
			ParentForks: []ForkActivation{
				{Name: "Byzantium", Block: 4_370_000},
				{Name: "ShanghaiTime", Time: 1_681_338_455},
			},
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.Contains(t, string(data), "parent_genesis_hash")
	require.Contains(t, string(data), "[[parent.parent_forks]]")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent)
	require.Equal(t, original.Parent.ParentGenesisHash, parsed.Parent.ParentGenesisHash)
	require.Equal(t, original.Parent.ParentForks, parsed.Parent.ParentForks)
}

// TestParentSection_ParentGenesisAndForksOmittedWhenEmpty confirms
// early manifests that don't populate the E.2 fields stay minimal on
// the wire (permissive back-compat for the fork-from CLI predating
// E.2 hardening).
func TestParentSection_ParentGenesisAndForksOmittedWhenEmpty(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:        "mainnet",
			ManifestHash: "1234567890abcdef1234567890abcdef12345678",
			CutBlock:     20_000_000,
			CutBlockHash: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			NetworkID:    20_000_000,
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.NotContains(t, string(data), "parent_genesis_hash")
	require.NotContains(t, string(data), "parent_forks")
}

// TestParentSection_MinForkUnwindBlockOmittedWhenZero confirms the
// zero-value (which the runtime interprets as CutBlock — "unwind
// within own fork only") emits nothing on the wire, so unconfigured
// forks stay minimal.
func TestParentSection_MinForkUnwindBlockOmittedWhenZero(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:        "mainnet",
			ManifestHash: "1234567890abcdef1234567890abcdef12345678",
			CutBlock:     23760000,
			CutBlockHash: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
			NetworkID:    23760000,
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.NotContains(t, string(data), "min_fork_unwind_block")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent)
	require.Zero(t, parsed.Parent.MinForkUnwindBlock)
}

// TestParentSection_ValidParentTrustRootsOmittedWhenEmpty confirms
// that a fork manifest with no operator-pinned accept-set emits no
// `valid_parent_trust_roots` field (back-compat for fork-from
// invocations that don't supply the flag).
func TestParentSection_ValidParentTrustRootsOmittedWhenEmpty(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Parent: &ParentSection{
			Chain:        "mainnet",
			ManifestHash: "1234567890abcdef1234567890abcdef12345678",
			CutBlock:     23760000,
			NetworkID:    23760000,
			// ValidParentTrustRoots: nil — not pinned
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	require.NotContains(t, string(data), "valid_parent_trust_roots",
		"unpinned accept-set must not emit the field")

	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.NotNil(t, parsed.Parent)
	require.Empty(t, parsed.Parent.ValidParentTrustRoots)
}

// TestParseV2_AcceptsLegacyBlocksMap pins the back-compat path: an
// older publisher that emits the flat `[blocks]` form parses cleanly
// into the typed BlockFileEntry slice, with the per-entry block range
// derived from the filename.
func TestParseV2_AcceptsLegacyBlocksMap(t *testing.T) {
	legacy := []byte(`version = 2

[blocks]
"v1.0-000000-000500-headers.seg" = "0100000000000000000000000000000000000000"
"v1.0-000500-001000-headers.seg" = "0200000000000000000000000000000000000000"
`)
	parsed, err := ParseV2(legacy)
	require.NoError(t, err)
	require.Len(t, parsed.Blocks, 2)

	require.Equal(t, "v1.0-000000-000500-headers.seg", parsed.Blocks[0].Name)
	require.Equal(t, "0100000000000000000000000000000000000000", parsed.Blocks[0].Hash)
	// snaptype.ParseRange applies the *1000 step→block convention
	// to block-file step strings: 000000-000500 → [0, 500_000).
	require.Equal(t, [2]uint64{0, 500_000}, parsed.Blocks[0].Range,
		"legacy entries must have their range derived from the filename")
	require.Empty(t, parsed.Blocks[0].Trust, "legacy form carries no trust field")
	require.Empty(t, parsed.Blocks[0].ProofRoot)

	require.Equal(t, "v1.0-000500-001000-headers.seg", parsed.Blocks[1].Name)
	require.Equal(t, [2]uint64{500_000, 1_000_000}, parsed.Blocks[1].Range)
}

// TestParseV2_AcceptsTypedBlocksList pins the canonical new form:
// `[[blocks]]` array-of-tables with per-entry name + range + hash +
// trust + proof_root.
func TestParseV2_AcceptsTypedBlocksList(t *testing.T) {
	typed := []byte(`version = 2

[[blocks]]
name = "v1.0-000000-000500-headers.seg"
range = [0, 500]
hash = "0100000000000000000000000000000000000000"
trust = "verified"

[[blocks]]
name = "v1.0-000500-001000-headers.seg"
range = [500, 1000]
hash = "0200000000000000000000000000000000000000"
trust = "consensus"
proof_root = "deadbeef"
`)
	parsed, err := ParseV2(typed)
	require.NoError(t, err)
	require.Len(t, parsed.Blocks, 2)

	require.Equal(t, BlockFileEntry{
		Name:  "v1.0-000000-000500-headers.seg",
		Range: [2]uint64{0, 500},
		Hash:  "0100000000000000000000000000000000000000",
		Trust: "verified",
	}, parsed.Blocks[0])

	require.Equal(t, BlockFileEntry{
		Name:      "v1.0-000500-001000-headers.seg",
		Range:     [2]uint64{500, 1000},
		Hash:      "0200000000000000000000000000000000000000",
		Trust:     "consensus",
		ProofRoot: "deadbeef",
	}, parsed.Blocks[1])
}

// TestMarshalV2_EmitsTypedBlocks confirms the writer side: the new
// publisher always emits the `[[blocks]]` array-of-tables form,
// regardless of whether the input came from a legacy fixture (round
// trip via blocksFromMap) or a freshly-built inventory.
func TestMarshalV2_EmitsTypedBlocks(t *testing.T) {
	m := &ChainTomlV2{
		Version: 2,
		Blocks: blocksFromMap(map[string]string{
			"v1.0-000000-000500-headers.seg": "0100000000000000000000000000000000000000",
		}),
	}
	data, err := MarshalV2(m)
	require.NoError(t, err)
	require.Contains(t, string(data), "[[blocks]]",
		"writer must emit typed array-of-tables form")
	require.NotContains(t, string(data), "[blocks]\n",
		"writer must NOT emit the legacy flat-map form")
}

// TestChainTomlV2ToCanonicalItems_FiltersPendingReplacement pins the
// canonical-promotion surface: entries flagged PendingReplacement
// (jagged-step files from a fork-from non-aligned cut) must NOT
// reach CanonicalView.Observe, so quorum doesn't lock onto a
// transitional shape.
func TestChainTomlV2ToCanonicalItems_FiltersPendingReplacement(t *testing.T) {
	t.Parallel()
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "v1.0-000000-000500-headers.seg", Hash: "a1"},
			{Name: "v1.0-000500-000713-headers.seg", Hash: "a2", PendingReplacement: true},
		},
		Domains: map[string]*DomainManifest{
			"accounts": {Files: []DomainFileEntry{
				{Name: "v1.0-accounts.0-2048.kv", Hash: "b1"},
				{Name: "v1.0-accounts.2048-2192.kv", Hash: "b2", PendingReplacement: true},
			}},
		},
		Meta: []PlainFileEntry{{Name: "erigondb.toml", Hash: "c1"}},
	}

	all := ChainTomlV2ToItems(m)
	require.Len(t, all, 5,
		"ChainTomlV2ToItems includes every entry — download planning needs the bytes regardless of PendingReplacement")

	canon := ChainTomlV2ToCanonicalItems(m)
	canonNames := make(map[string]string, len(canon))
	for _, it := range canon {
		canonNames[it.Name] = it.Hash
	}
	require.Contains(t, canonNames, "v1.0-000000-000500-headers.seg")
	require.Contains(t, canonNames, "v1.0-accounts.0-2048.kv")
	require.Contains(t, canonNames, "erigondb.toml")
	require.NotContains(t, canonNames, "v1.0-000500-000713-headers.seg",
		"PendingReplacement block entry must not reach the canonical-promotion surface")
	require.NotContains(t, canonNames, "v1.0-accounts.2048-2192.kv",
		"PendingReplacement domain entry must not reach the canonical-promotion surface")
}

// TestChainTomlV2ToCanonicalItems_JaggedSupersededByAligned covers the
// A.2 transition scenario: a jagged-step block file marked
// PendingReplacement=true coexists with its superseding aligned file
// during the retire→merge window. The canonical-promotion surface
// must expose the aligned entry alone; the pending one stays in
// ChainTomlV2ToItems (download planning still needs it) but never
// reaches quorum.
func TestChainTomlV2ToCanonicalItems_JaggedSupersededByAligned(t *testing.T) {
	t.Parallel()
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "v1.0-000500-000713-headers.seg", Hash: "aa", PendingReplacement: true},
			{Name: "v1.0-000500-001000-headers.seg", Hash: "bb"},
		},
	}

	all := ChainTomlV2ToItems(m)
	require.Len(t, all, 2, "download planning includes both entries")

	canon := ChainTomlV2ToCanonicalItems(m)
	names := make([]string, len(canon))
	for i, it := range canon {
		names[i] = it.Name
	}
	require.NotContains(t, names, "v1.0-000500-000713-headers.seg",
		"jagged pending entry must be filtered from canonical view")
	require.Contains(t, names, "v1.0-000500-001000-headers.seg",
		"aligned superseding entry must reach canonical view")
}

// TestChainTomlV2ToCanonicalItems_JaggedAloneStillFiltered covers the
// pre-supersession state: a PendingReplacement=true jagged entry
// exists ALONE in the manifest (retire produced it but the aligned
// successor hasn't landed yet). Canonical view must be empty for that
// range — quorum cannot promote a transitional shape.
func TestChainTomlV2ToCanonicalItems_JaggedAloneStillFiltered(t *testing.T) {
	t.Parallel()
	m := &ChainTomlV2{
		Version: ChainTomlV2Version,
		Blocks: []BlockFileEntry{
			{Name: "v1.0-000500-000713-headers.seg", Hash: "aa", PendingReplacement: true},
		},
	}

	canon := ChainTomlV2ToCanonicalItems(m)
	for _, it := range canon {
		require.NotEqual(t, "v1.0-000500-000713-headers.seg", it.Name,
			"pending jagged entry must never reach canonical view, even alone")
	}
}

// TestRoundTrip_TypedBlocks confirms that a typed manifest survives
// Marshal → Parse without drift on Range / Trust / ProofRoot.
func TestRoundTrip_TypedBlocks(t *testing.T) {
	original := &ChainTomlV2{
		Version: 2,
		Blocks: []BlockFileEntry{
			{
				Name:      "v1.0-000000-000500-headers.seg",
				Range:     [2]uint64{0, 500},
				Hash:      "0100000000000000000000000000000000000000",
				Trust:     "verified",
				ProofRoot: "abcd",
			},
		},
	}
	data, err := MarshalV2(original)
	require.NoError(t, err)
	parsed, err := ParseV2(data)
	require.NoError(t, err)
	require.Equal(t, original.Blocks, parsed.Blocks)
}

// ParseV2 decodes through a struct declared separately from ChainTomlV2, so a
// field added to one and not the other is dropped in silence. Every hash the
// consumer needs to fetch a sidecar travels this way.
func TestParseV2_KeepsTheSidecarHashes(t *testing.T) {
	m := &ChainTomlV2{
		Version:           2,
		AuthorityUCANHash: "aa",
		IdentityLogHash:   "bb",
	}
	raw, err := MarshalV2(m)
	require.NoError(t, err)

	back, err := ParseV2(raw)
	require.NoError(t, err)
	require.Equal(t, "aa", back.AuthorityUCANHash)
	require.Equal(t, "bb", back.IdentityLogHash)
}

// The two producers that feed the publisher's inventory spell a state file
// differently — the disk scan registers "domain/x.kv", the retire wire
// registers "x.kv". A manifest that lists both tells consumers to wait for a
// file nothing will ever download, and their phase-1 gate never opens.
func TestGenerateV2_ListsAFileOnceWhateverItsSpelling(t *testing.T) {
	inv := snapshotinv.NewInventory()
	const base = "v1.2-accounts.0-256.kvei"

	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: "domain/" + base, TorrentHash: [20]byte{0x21},
		Local: true, Trust: snapshotinv.TrustVerified,
	}))
	require.NoError(t, inv.AddFile(&snapshotinv.FileEntry{
		Name: base, TorrentHash: [20]byte{0x21}, Local: true,
	}))

	acc := GenerateV2(inv).Domains["accounts"]
	require.NotNil(t, acc)
	require.Len(t, acc.Files, 1, "one file, one manifest entry")
	require.Equal(t, "domain/"+base, acc.Files[0].Name)
}

// A step boundary lands inside a block far more often than on its edge,
// so a commitment file's last record is usually the state after part of
// a block. That root is not what any header records, and the chain has
// nothing to contradict it with.
func TestApplyV2AnchorsToInventory_KeepsAPartialBlockRootTheHeaderCannotRecord(t *testing.T) {
	t.Parallel()

	publisher := snapshotinv.NewInventory()
	partialRoot := [32]byte{0xcf, 0x5b, 0x01, 0x98}
	require.NoError(t, publisher.AddFile(newCommitmentEntry(snapshotinv.Anchors{
		Root: partialRoot, AtBlock: 4262685, AtTxNum: 160546874, IsPartialBlock: true,
	})))
	manifest := GenerateV2(publisher)

	consumer := snapshotinv.NewInventory()
	require.NoError(t, consumer.AddFile(newCommitmentEntry(snapshotinv.Anchors{})))

	applied, mismatches, err := ApplyV2AnchorsToInventory(consumer, manifest, func(uint64) ([32]byte, error) {
		return [32]byte{0x8c, 0x3d, 0x5f, 0x89}, nil
	})
	require.NoError(t, err)
	require.Empty(t, mismatches,
		"a mid-block root makes no claim about the header's stateRoot")
	require.Equal(t, 1, applied)

	files := consumer.AllDomainFiles(snapshotinv.DomainCommitment)
	require.Len(t, files, 1)
	require.True(t, files[0].Anchors.IsPartialBlock,
		"the entry stays marked unverifiable against a header")
}
