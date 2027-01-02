// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.

package integrity

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	goethkzg "github.com/crate-crypto/go-eth-kzg"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/ethconfig"
)

func openReviewBeaconSnapshots(t *testing.T, dirs datadir.Dirs, cfg *clparams.BeaconChainConfig) *freezeblocks.CaplinSnapshots {
	t.Helper()
	snaps := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(snaps.Close)
	require.NoError(t, snaps.OpenFolder())
	return snaps
}

func TestCheckCaplinBlobSidecarsRejectsMissingSidecar(t *testing.T) {
	const slot = uint64(7)
	const limit = snaptype.CaplinMergeLimit

	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockHash[0] = 1
	block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	root, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(current uint64) []byte {
		if current != slot {
			return nil
		}
		return encodeBeaconBlockSnapshot(t, block)
	})
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err = CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "expected 1 sidecars, got 0")
	err = CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, false, nil, log.New())
	require.ErrorContains(t, err, "expected 1 sidecars, got 0")
}

func TestCheckCaplinBlobSidecarsRejectsUnavailableSnapshots(t *testing.T) {
	err := CheckCaplinBlobSidecars(t.Context(), nil, nil, &clparams.MainnetBeaconConfig, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, "caplin snapshots are unavailable")
}

func TestCheckCaplinBlobSidecarsRejectsMissingCanonicalBlock(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, nil, nil, common.Hash{1}, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "canonical block is missing")
}

func TestCheckCaplinBlobSidecarsRejectsWrongIndex(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	sidecar.Index = 1

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "expected index 0, got 1")
}

func TestCheckCaplinBlobSidecarsRejectsWrongHeaderSignature(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	sidecar.SignedBlockHeader.Signature[0] = 1

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "header signature")
}

func TestCheckCaplinBlobSidecarsRejectsNonCanonicalRoot(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	sidecar.SignedBlockHeader.Header.ProposerIndex++

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.EqualError(t, err, "blob snapshot slot 7 index 0: sidecar block root does not match canonical root")
}

func TestCheckCaplinBlobSidecarsRejectsInvalidKZGProof(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	sidecar.KzgProof[0] ^= 0xff

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "KZG")
}

func TestCheckCaplinBlobSidecarsAcceptsValidSidecar(t *testing.T) {
	const slot = snaptype.CaplinMergeLimit - 1
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityDataWithTransactions(t, &cfg, slot, [][]byte{{1, 2, 3}})

	require.NoError(t, checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil))
}

func TestCheckCaplinBlobSidecarsRejectsMismatchedBeaconSnapshot(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	canonicalBlock, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	otherBlock := *canonicalBlock
	otherMessage := *canonicalBlock.Block
	otherMessage.ProposerIndex++
	otherBlock.Block = &otherMessage

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, &otherBlock, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "beacon snapshot root")
}

func TestCheckCaplinBlobSidecarsRejectsMissingBlobSnapshotRange(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, "missing blob snapshot coverage")
	require.ErrorContains(t, err, "0-10000")
}

func TestCheckCaplinBlobSidecarsWithoutBlobArchive(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name        string
		blobStarts  []uint64
		floor       uint64
		blobArchive bool
		wantErr     string
	}{
		{"no blob files", nil, limit / 2, false, ""},
		{"starts at the floor", []uint64{limit}, limit, false, ""},
		{"starts above the floor", []uint64{2 * limit}, limit, false, "missing blob snapshot coverage 10000-20000"},
		{"gap above the floor", []uint64{limit, 3 * limit}, limit, false, "is not visible"},
		{"gap below the floor", []uint64{limit, 3 * limit}, 3*limit + limit/2, false, "is not visible"},
		{"blob archive", nil, limit / 2, true, "missing blob snapshot coverage 10000-30000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for from := uint64(0); from < 4*limit; from += limit {
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, from, from+limit, slotWords{}.at)
			}
			for _, from := range tc.blobStarts {
				writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, from, from+limit, slotWords{}.at)
			}
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch = 0
			snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
			err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, tc.floor, tc.blobArchive, true, nil, log.New())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCaplinBlobSidecarsIgnoresPreDenebBeaconIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
	require.NoError(t, dir.RemoveFile(info.Path))
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, limit, 2*limit, func(uint64) []byte { return nil })

	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = (limit + cfg.SlotsPerEpoch - 1) / cfg.SlotsPerEpoch
	db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, limit, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsAcceptsDenebGenesisWithEmptyPayload(t *testing.T) {
	cfg := denebBlobIntegrityConfig()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = 0
	rootValue, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)

	require.NoError(t, checkCaplinBlobIntegrityFixture(t, &cfg, 0, block, nil, common.Hash(rootValue), nil))
}

func TestCheckCaplinBlobSidecarsAcceptsBlobSnapshotsFromArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, limit, 2*limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, limit+limit/2, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsRoundsTheArchiveStartUpToASegment(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	for _, tc := range []struct {
		name       string
		denebEpoch uint64
		start      uint64
		beaconTo   uint64
		blobsFrom  []uint64
		wantErr    string
	}{
		{name: "first segment at the boundary above the start", start: limit / 2, blobsFrom: []uint64{limit}},
		{name: "first segment one file above a start on a boundary", start: limit, blobsFrom: []uint64{2 * limit}, wantErr: "missing blob snapshot coverage 10000-20000"},
		{name: "a missing range above a rounded start", start: limit / 2, blobsFrom: []uint64{2 * limit}, wantErr: "missing blob snapshot coverage 10000-20000"},
		{name: "start 0 needs every segment", blobsFrom: []uint64{limit}, wantErr: "missing blob snapshot coverage 0-10000"},
		{name: "a segment that holds the start", start: limit + limit/2, blobsFrom: []uint64{limit}},
		{name: "no segment is due below the boundary", start: limit + limit/2},
		{name: "start below Deneb in its segment", denebEpoch: 412, start: 10_005, beaconTo: 40_000, blobsFrom: []uint64{20_000}, wantErr: "missing blob snapshot coverage 10000-20000"},
		{name: "start at Deneb", denebEpoch: 412, start: 13_184, beaconTo: 40_000, blobsFrom: []uint64{20_000}, wantErr: "missing blob snapshot coverage 10000-20000"},
		{name: "start above Deneb", denebEpoch: 412, start: 25_000, beaconTo: 50_000, blobsFrom: []uint64{30_000}},
		{name: "missing first segment above Deneb", denebEpoch: 412, start: 25_000, beaconTo: 50_000, wantErr: "missing blob snapshot coverage 30000-40000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for from := uint64(0); from < max(3*limit, tc.beaconTo); from += limit {
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, from, from+limit, func(uint64) []byte { return nil })
			}
			for _, from := range tc.blobsFrom {
				writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, from, from+limit, func(uint64) []byte { return nil })
			}

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch = tc.denebEpoch
			snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

			err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, tc.start, true, true, nil, log.New())
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestCheckCaplinBlobSidecarsRejectsMissingBlobSnapshotRangeAboveArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	for from := uint64(0); from < 3*limit; from += limit {
		writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, from, from+limit, func(uint64) []byte { return nil })
	}
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 2*limit, 3*limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, limit/2, true, true, nil, log.New())
	require.ErrorContains(t, err, "missing blob snapshot coverage 10000-20000")
}

func TestCheckCaplinBlobSidecarsRejectsPreDenebBlobSnapshotBelowArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = limit/cfg.SlotsPerEpoch + 1
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, limit+limit/2, true, true, nil, log.New())
	require.ErrorContains(t, err, "pre-Deneb blob snapshot range 0-10000")
}

func TestCheckCaplinBlobSidecarsAcceptsBlobSnapshotsFromDenebBelowArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, limit, 2*limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = limit/cfg.SlotsPerEpoch + 1
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, limit+limit/2, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsAcceptsRetainedBlobSnapshotBelowArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 2*limit, 3*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 2*limit+limit/2, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsRejectsBlobSnapshotHiddenPastGapBelowArchiveSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 2*limit, 3*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 2*limit, 3*limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 2*limit+limit/2, true, true, nil, log.New())
	require.ErrorContains(t, err, snaptype.BlobSidecars.FileName(version.ZeroVersion, 2*limit, 3*limit)+" is not visible")
}

func TestCheckCaplinBlobSidecarsAcceptsCoveredMergeInput(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, 2*limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	mergeInput := snaptype.BlobSidecars.FileName(version.ZeroVersion, 0, limit)
	covered := newRecordingLogger(t, "[integrity] blob snapshot segment covered by a visible segment")
	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, covered.logger))
	require.Contains(t, covered.logged(), mergeInput)
}

func TestCheckCaplinBlobSidecarsRejectsMalformedBlobSnapshotIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	malformed := "corrupt-000000-010000-" + snaptype.CaplinIndexes.BlobSidecarSlot.Name + ".idx"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, malformed), nil, 0o644))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, malformed)
	require.ErrorContains(t, err, "invalid index filename")
}

func TestCheckCaplinBlobSidecarsIgnoresUnrelatedSnapshotFiles(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	for _, name := range []string{
		"v1.1-000000-010000-unknownindex.idx",
		"notes-blobsidecars.txt",
		"v1.1-000000-010000-unknownindex.seg",
	} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), nil, 0o644))
	}

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsReportsBothLayoutErrorsInCollectingMode(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegmentWithExtraWord(t, dirs, snaptype.BlobSidecars, 0, limit)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, false, nil, log.New())
	require.ErrorContains(t, err, "expected 10000 words, got 10001")
	require.ErrorContains(t, err, "expected 10000 index keys, got 10001")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CheckCaplinBlobSidecars(ctx, db, snapshots, &cfg, 0, true, false, nil, log.New()), context.Canceled)
}

func TestCheckCaplinBlobSidecarsAcceptsSupersededBlobSnapshotIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	superseded := snaptype.IdxFileName(version.V1_0, 0, limit, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, superseded), nil, 0o644))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	supersededLogger := newRecordingLogger(t, "[integrity] blob snapshot index file is superseded by the segment index")
	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, supersededLogger.logger))
	require.Contains(t, supersededLogger.logged(), superseded)
}

func TestCheckCaplinBlobSidecarsRejectsUnusedIndexBesideActiveIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	indexName := snaptype.CaplinIndexes.BlobSidecarSlot.Name
	current := snaptype.IdxFileName(version.V1_1, 0, limit, indexName)
	for _, stray := range []string{
		strings.TrimSuffix(current, ".idx") + ".bak.idx",
		snaptype.IdxFileName(version.V1_2, 0, limit, indexName),
	} {
		t.Run(stray, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
			writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch = 0
			snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, stray), nil, 0o644))
			err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
			require.ErrorContains(t, err, stray)
		})
	}
}

func TestCheckCaplinBlobSidecarsRejectsIndexNameAsSegmentFile(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	misnamed := "v1.1-000000-010000-" + snaptype.CaplinIndexes.BlobSidecarSlot.Name + ".seg"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, misnamed), nil, 0o644))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, misnamed)
	require.ErrorContains(t, err, "invalid segment filename")
}

func TestCheckCaplinBlobSidecarsRejectsMissingBlobSnapshotIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegmentData(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, snaptype.BlobSidecars.FileName(version.ZeroVersion, 0, limit)+": index is missing")
}

func TestCheckCaplinBlobSidecarsRejectsMissingBeaconSnapshotIndexAfterDeneb(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit)+": index is missing")
}

func TestCheckCaplinBlobSidecarsIgnoresMissingPreDenebBeaconIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = limit/cfg.SlotsPerEpoch + 1
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New()))
}

func TestCheckCaplinBlobSidecarsRejectsMalformedRecord(t *testing.T) {
	const slot = uint64(7)
	const limit = snaptype.CaplinMergeLimit

	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockHash[0] = 1
	root, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(current uint64) []byte {
		if current == slot {
			return encodeBeaconBlockSnapshot(t, block)
		}
		return nil
	})
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(current uint64) []byte {
		if current == slot {
			return []byte{1}
		}
		return nil
	})

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	err = CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "invalid sidecar list length")
}

func TestCheckCaplinBlobSidecarsRejectsZeroCountFromWrongBeaconBlock(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	_, _, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	wrongBlock := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	wrongBlock.Block.Slot = slot
	wrongBlock.Block.Body.ExecutionPayload.BlockHash[0] = 1

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, wrongBlock, nil, canonicalRoot, nil)
	require.ErrorContains(t, err, "slot 7")
	require.ErrorContains(t, err, "beacon snapshot root")
}

func TestCheckCaplinBlobSidecarsAcceptsZeroBlobBlock(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockHash[0] = 1
	canonicalRoot, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)

	require.NoError(t, checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, nil, canonicalRoot, nil))
}

func TestCheckCaplinBlobSidecarsAcceptsPreDenebEmptySlotAndBlock(t *testing.T) {
	const slot = uint64(31)
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.DenebForkEpoch = 1
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.CapellaVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockHash[0] = 1
	canonicalRoot, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)

	require.NoError(t, checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, nil, canonicalRoot, nil))
}

func TestCheckCaplinBlobSidecarsAcceptsFuluSidecar(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	block, sidecar, canonicalRoot := validBlobIntegrityDataForVersion(t, &cfg, slot, clparams.FuluVersion)

	require.NoError(t, checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil))
}

func TestCheckCaplinBlobSidecarsRejectsInvalidCommitmentInclusionProof(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, canonicalRoot := validBlobIntegrityData(t, &cfg, slot)
	sidecar.CommitmentInclusionProof.Set(0, common.Hash{1})

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "KZG/proof verification failed")
}

func TestCheckCaplinBlobSidecarsRejectsExtraSidecarAtEmptySlot(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	_, sidecar, _ := validBlobIntegrityData(t, &cfg, slot)

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, nil, []*cltypes.BlobSidecar{sidecar}, common.Hash{}, nil)
	require.EqualError(t, err, "blob snapshot slot 7: beacon block is missing but found 1 sidecars")
}

func TestCheckCaplinBlobSidecarsRejectsBeaconBodyRootMismatch(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	block, sidecar, _ := validBlobIntegrityData(t, &cfg, slot)
	header := block.SignedBeaconBlockHeader()
	header.Header.BodyRoot[0] ^= 0xff
	canonicalRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)
	encodedBlock := encodeBeaconBlockSnapshotWithBodyRoot(t, block, header.Header.BodyRoot)

	err = checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, encodedBlock)
	require.ErrorContains(t, err, "body root does not match decoded body")
}

func TestCheckCaplinBlobSidecarsRejectsGloasCommitmentMismatch(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	block, sidecar, canonicalRoot := gloasBlobIntegrityData(t, &cfg, slot)
	sidecar.KzgCommitment[0] ^= 0xff

	err := checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, nil)
	require.ErrorContains(t, err, "sidecar commitment does not match beacon block")
}

func TestCheckCaplinBlobSidecarsRejectsGloasBodyRootMismatch(t *testing.T) {
	const slot = uint64(7)
	cfg := denebBlobIntegrityConfig()
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	block, sidecar, _ := gloasBlobIntegrityData(t, &cfg, slot)
	header := block.SignedBeaconBlockHeader()
	header.Header.BodyRoot[0] ^= 0xff
	canonicalRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)
	encodedBlock := encodeBeaconBlockSnapshotWithBodyRoot(t, block, header.Header.BodyRoot)

	err = checkCaplinBlobIntegrityFixture(t, &cfg, slot, block, []*cltypes.BlobSidecar{sidecar}, canonicalRoot, encodedBlock)
	require.ErrorContains(t, err, "body root does not match decoded body")
}

func TestCheckCaplinBlobSidecarsRejectsBlobSegmentWithExtraWord(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegmentWithExtraWord(t, dirs, snaptype.BlobSidecars, 0, limit)

	cfg := denebBlobIntegrityConfig()
	db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, "expected 10000 words, got 10001")
}

func TestCheckCaplinBlobSidecarsRejectsUnopenedBlobFile(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(uint64) []byte { return nil })
	extra := snaptype.BlobSidecars.FileName(version.ZeroVersion, limit, 2*limit)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, extra), nil, 0o644))

	cfg := denebBlobIntegrityConfig()
	db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlobSidecars(t.Context(), db, snapshots, &cfg, 0, true, true, nil, log.New())
	require.ErrorContains(t, err, extra)
}

func TestCaplinBlobSidecarsIsAvailableIntegrityCheck(t *testing.T) {
	require.Contains(t, AllChecks, Check("CaplinBlobSidecars"))
	require.NotContains(t, FastChecks, Check("CaplinBlobSidecars"))
	require.Contains(t, SlowChecks, Check("CaplinBlobSidecars"))
}

func denebBlobIntegrityConfig() clparams.BeaconChainConfig {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.ElectraForkEpoch = math.MaxUint64
	cfg.FuluForkEpoch = math.MaxUint64
	cfg.GloasForkEpoch = math.MaxUint64
	return cfg
}

type recordingLogger struct {
	matched []string
	logger  log.Logger
}

func newRecordingLogger(t *testing.T, msg string) *recordingLogger {
	t.Helper()
	r := &recordingLogger{logger: log.New()}
	r.logger.SetHandler(log.FilterHandler(func(record *log.Record) bool {
		if record.Msg == msg {
			r.matched = append(r.matched, fmt.Sprint(record.Ctx...))
		}
		return false
	}, log.DiscardHandler()))
	return r
}

func (r *recordingLogger) logged() string { return strings.Join(r.matched, ",") }

func checkCaplinBlobIntegrityFixture(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, block *cltypes.SignedBeaconBlock, sidecars []*cltypes.BlobSidecar, canonicalRoot common.Hash, encodedBlock []byte) error {
	t.Helper()
	const limit = snaptype.CaplinMergeLimit
	if encodedBlock == nil && block != nil {
		encodedBlock = encodeBeaconBlockSnapshot(t, block)
	}
	encodedSidecars := make([]byte, 0)
	for _, sidecar := range sidecars {
		encoded, err := sidecar.EncodeSSZ(nil)
		require.NoError(t, err)
		encodedSidecars = append(encodedSidecars, encoded...)
	}

	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(current uint64) []byte {
		if current == slot {
			return encodedBlock
		}
		return nil
	})
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, limit, func(current uint64) []byte {
		if current == slot {
			return encodedSidecars
		}
		return nil
	})

	db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, canonicalRoot)
	}))
	snapshots := openReviewBeaconSnapshots(t, dirs, cfg)
	return CheckCaplinBlobSidecars(t.Context(), db, snapshots, cfg, 0, true, true, nil, log.New())
}

func validBlobIntegrityData(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, common.Hash) {
	t.Helper()
	return validBlobIntegrityDataWithTransactions(t, cfg, slot, nil)
}

func validBlobIntegrityDataForVersion(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, stateVersion clparams.StateVersion) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, common.Hash) {
	t.Helper()
	return validBlobIntegrityDataForVersionWithTransactions(t, cfg, slot, stateVersion, nil)
}

func validBlobIntegrityDataWithTransactions(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, transactions [][]byte) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, common.Hash) {
	t.Helper()
	return validBlobIntegrityDataForVersionWithTransactions(t, cfg, slot, clparams.DenebVersion, transactions)
}

func validBlobIntegrityDataForVersionWithTransactions(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, stateVersion clparams.StateVersion, transactions [][]byte) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, common.Hash) {
	t.Helper()
	blob := goethkzg.Blob{}
	commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0)
	require.NoError(t, err)
	proof, err := kzg.Ctx().ComputeBlobKZGProof(&blob, commitment, 0)
	require.NoError(t, err)

	block := cltypes.NewSignedBeaconBlock(cfg, stateVersion)
	block.Block.Slot = slot
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(transactions)
	block.Block.Body.ExecutionPayload.BlockHash[0] = 1
	block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&commitment))
	branch, err := block.Block.Body.KzgCommitmentMerkleProof(0)
	require.NoError(t, err)
	inclusionProof := solid.NewHashVector(len(branch))
	for i, node := range branch {
		inclusionProof.Set(i, common.Hash(node))
	}
	header := block.SignedBeaconBlockHeader()
	root, err := header.Header.HashSSZ()
	require.NoError(t, err)
	sidecar := cltypes.NewBlobSidecar(0, (*cltypes.Blob)(&blob), common.Bytes48(commitment), common.Bytes48(proof), header, inclusionProof)
	return block, sidecar, root
}

func gloasBlobIntegrityData(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, common.Hash) {
	t.Helper()
	blob := goethkzg.Blob{}
	commitment, err := kzg.Ctx().BlobToKZGCommitment(&blob, 0)
	require.NoError(t, err)
	proof, err := kzg.Ctx().ComputeBlobKZGProof(&blob, commitment, 0)
	require.NoError(t, err)
	block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	block.GetBlobKzgCommitments().Append((*cltypes.KZGCommitment)(&commitment))
	header := block.SignedBeaconBlockHeader()
	root, err := header.Header.HashSSZ()
	require.NoError(t, err)
	sidecar := cltypes.NewBlobSidecar(0, (*cltypes.Blob)(&blob), common.Bytes48(commitment), common.Bytes48(proof), header, solid.NewHashVector(cltypes.CommitmentBranchSize))
	return block, sidecar, root
}

func writeCaplinIntegritySegment(t *testing.T, dirs datadir.Dirs, snapshotType snaptype.Type, from, to uint64, word func(uint64) []byte) {
	t.Helper()
	info := writeCaplinIntegritySegmentData(t, dirs, snapshotType, from, to, word)
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
}

func writeCaplinIntegritySegmentData(t *testing.T, dirs datadir.Dirs, snapshotType snaptype.Type, from, to uint64, word func(uint64) []byte) snaptype.FileInfo {
	t.Helper()
	name := snapshotType.FileName(version.ZeroVersion, from, to)
	info, _, ok := snaptype.ParseFileName(dirs.Snap, name)
	require.True(t, ok)

	compressor, err := seg.NewCompressor(t.Context(), "test "+snapshotType.Name(), info.Path, dirs.Tmp, seg.DefaultCfg, log.LvlCrit, log.New())
	require.NoError(t, err)
	defer compressor.Close()
	for slot := from; slot < to; slot++ {
		require.NoError(t, compressor.AddWord(word(slot)))
	}
	require.NoError(t, compressor.Compress())
	return info
}

func writeCaplinIntegritySegmentWithExtraWord(t *testing.T, dirs datadir.Dirs, snapshotType snaptype.Type, from, to uint64) {
	t.Helper()
	name := snapshotType.FileName(version.ZeroVersion, from, to)
	info, _, ok := snaptype.ParseFileName(dirs.Snap, name)
	require.True(t, ok)
	compressor, err := seg.NewCompressor(t.Context(), "test "+snapshotType.Name(), info.Path, dirs.Tmp, seg.DefaultCfg, log.LvlCrit, log.New())
	require.NoError(t, err)
	defer compressor.Close()
	for slot := from; slot <= to; slot++ {
		require.NoError(t, compressor.AddWord(nil))
	}
	require.NoError(t, compressor.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
}

func encodeBeaconBlockSnapshot(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	var encoded bytes.Buffer
	writer, err := zstd.NewWriter(&encoded)
	require.NoError(t, err)
	_, err = snapshot_format.WriteBlockForSnapshot(writer, block, nil)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return encoded.Bytes()
}

func encodeBeaconBlockSnapshotWithBodyRoot(t *testing.T, block *cltypes.SignedBeaconBlock, bodyRoot common.Hash) []byte {
	t.Helper()
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)
	copy(raw.Bytes()[1:33], bodyRoot[:])

	var encoded bytes.Buffer
	writer, err := zstd.NewWriter(&encoded)
	require.NoError(t, err)
	_, err = writer.Write(raw.Bytes())
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return encoded.Bytes()
}

func TestCheckCaplinBlobSidecarsFollowsTheChildsPayloadStatus(t *testing.T) {
	const edge = snaptype.CaplinMergeLimit - 1
	for _, tc := range []struct {
		name    string
		slot    uint64
		onChain bool
		chain   integrityChain
		stored  bool
		err     string
	}{
		{"payload skipped", 7, false, integrityChain{}, false, ""},
		{"payload skipped, its blobs kept", 7, false, integrityChain{}, true, ""},
		{"payload on chain", 7, true, integrityChain{}, false, "expected 1 sidecars, got 0"},
		{"payload skipped by a block that is not canonical", 7, false, integrityChain{canonical: map[uint64]common.Hash{9: {0xee}}}, false, "blob snapshot slot 7: payload status: block at slot 9 is not canonical"},
		{"payload skipped by a finalized child not frozen yet", edge, false, integrityChain{}, false, ""},
		{"payload skipped by a child not frozen yet, no finalized slot", edge, false, integrityChain{noFinal: true}, false, "blob snapshot slot 9999: payload status: the finalized slot is not known yet"},
		{"child in a beacon segment whose index starts past it", edge, false, integrityChain{nextBase: new(uint64(snaptype.CaplinMergeLimit + 1))}, false, "blob snapshot slot 9999: payload status: slot 10000 is before the base data id 10001"},
		{"child in a beacon segment with a stale index", edge, false, integrityChain{nextBase: new(uint64(0))}, false, "blob snapshot slot 9999: payload status: slot 10000 is at or after the index end 10000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := gloasBlobIntegrityConfig()
			block, sidecar, child := gloasBlockAndChild(t, &cfg, tc.slot, tc.onChain)
			if tc.stored {
				sidecar.SignedBlockHeader = block.SignedBeaconBlockHeader()
				tc.chain.blobs = map[uint64][]*cltypes.BlobSidecar{tc.slot: {sidecar}}
			}

			err := checkCaplinBlobIntegrityChain(t, &cfg, tc.chain, block, child)
			if tc.err == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.err)
		})
	}
}

func TestCheckCaplinBlobSidecarsDoesNotCacheARangeThatDependsOnTheChildsPayloadStatus(t *testing.T) {
	const edge = snaptype.CaplinMergeLimit - 1
	cfg := gloasBlobIntegrityConfig()
	cache, err := LoadIntegrityCache(filepath.Join(t.TempDir(), "integrity.cache"))
	require.NoError(t, err)

	block, _, child := gloasBlockAndChild(t, &cfg, edge, false)
	require.NoError(t, checkCaplinBlobIntegrityChain(t, &cfg, integrityChain{cache: cache}, block, child))

	block, _, child = gloasBlockAndChild(t, &cfg, edge, true)
	require.ErrorContains(t, checkCaplinBlobIntegrityChain(t, &cfg, integrityChain{cache: cache}, block, child), "expected 1 sidecars, got 0")
}

func TestCheckCaplinBlobSidecarsReturnsACancelledContextWithNoRangeToCheck(t *testing.T) {
	cfg := denebBlobIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CheckCaplinBlobSidecars(ctx, mdbxtest.NewTestDB(t, dbcfg.CaplinDB), snapshots, &cfg, 0, true, true, nil, log.New()), context.Canceled)
}

func gloasBlobIntegrityConfig() clparams.BeaconChainConfig {
	cfg := denebBlobIntegrityConfig()
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	return cfg
}

func gloasBlockAndChild(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, payloadOnChain bool) (*cltypes.SignedBeaconBlock, *cltypes.BlobSidecar, *cltypes.SignedBeaconBlock) {
	t.Helper()
	block, sidecar, _ := gloasBlobIntegrityData(t, cfg, slot)
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0x01}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	child.Block.Slot = slot + 2
	child.Block.ParentRoot = root
	child.Block.Body.SyncAggregate = cltypes.NewSyncAggregate()
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0x02}
	if payloadOnChain {
		child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0x01}
	}
	return block, sidecar, child
}

type integrityChain struct {
	canonical map[uint64]common.Hash
	nextBase  *uint64
	blobs     map[uint64][]*cltypes.BlobSidecar
	cache     *IntegrityCache
	noFinal   bool
}

func checkCaplinBlobIntegrityChain(t *testing.T, cfg *clparams.BeaconChainConfig, chain integrityChain, blocks ...*cltypes.SignedBeaconBlock) error {
	t.Helper()
	words := map[uint64][]byte{}
	db := mdbxtest.NewTestDB(t, dbcfg.CaplinDB)
	for _, block := range blocks {
		slot := block.Block.Slot
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		if override, ok := chain.canonical[slot]; ok {
			root = override
		}
		finalized := (slot/cfg.SlotsPerEpoch+2)*cfg.SlotsPerEpoch - 1
		if chain.noFinal {
			finalized = 0
		}
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.WriteHighestFinalized(tx, finalized); err != nil {
				return err
			}
			if slot >= snaptype.CaplinMergeLimit && chain.nextBase == nil {
				return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true)
			}
			words[slot] = encodeBeaconBlockSnapshot(t, block)
			return beacon_indicies.MarkRootCanonical(tx, slot, root)
		}))
	}
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, func(slot uint64) []byte { return words[slot] })
	writeCaplinIntegritySegment(t, dirs, snaptype.BlobSidecars, 0, snaptype.CaplinMergeLimit, func(slot uint64) []byte {
		var word []byte
		for _, sidecar := range chain.blobs[slot] {
			encoded, err := sidecar.EncodeSSZ(nil)
			require.NoError(t, err)
			word = append(word, encoded...)
		}
		return word
	})
	for _, typ := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		writeTorrentFile(t, filepath.Join(dirs.Snap, typ.FileName(version.ZeroVersion, 0, snaptype.CaplinMergeLimit)))
	}
	if chain.nextBase != nil {
		info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, snaptype.CaplinMergeLimit, 2*snaptype.CaplinMergeLimit, func(slot uint64) []byte { return words[slot] })
		want := filepath.Join(info.Dir(), info.Type.IdxFileName(info.Version, info.From, info.To))
		info.From = *chain.nextBase
		require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
		if built := filepath.Join(info.Dir(), info.Type.IdxFileName(info.Version, info.From, info.To)); built != want {
			require.NoError(t, os.Rename(built, want))
		}
	}
	snapshots := openReviewBeaconSnapshots(t, dirs, cfg)
	if chain.cache != nil {
		require.NoError(t, verifyTorrentFiles(t.Context(), dirs.Snap, true, log.New(), chain.cache.markVerified))
	}
	return CheckCaplinBlobSidecars(t.Context(), db, snapshots, cfg, 0, true, true, chain.cache, log.New())
}

func TestCheckCaplinBlobSidecarsChecksEverySegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 3)
	bed.markCanonical(t, 2*limit+1, common.Hash{1})
	require.ErrorContains(t, bed.check(t, true, nil), fmt.Sprintf("blob snapshot slot %d:", 2*limit+1))
}

func TestCheckCaplinBlobSidecarsReturnsTheFirstBrokenSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 3)
	bed.markCanonical(t, 2*limit+1, common.Hash{1})
	bed.markCanonical(t, limit+1, common.Hash{1})
	require.ErrorContains(t, bed.check(t, false, nil), fmt.Sprintf("blob snapshot slot %d:", limit+1))
}

func TestCheckCaplinBlobSidecarsSkipsASegmentTheCacheHasPassed(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 2)
	cache, err := LoadIntegrityCache(filepath.Join(t.TempDir(), "integrity.cache"))
	require.NoError(t, err)
	require.NoError(t, bed.check(t, true, cache))

	var hits atomic.Int32
	logger := log.New()
	logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
		if r.Msg == "[integrity] CaplinBlobSidecars skipping (cache hit)" {
			hits.Add(1)
		}
		return false
	}, log.DiscardHandler()))
	require.NoError(t, CheckCaplinBlobSidecars(t.Context(), bed.db, bed.snapshots, &bed.cfg, 0, true, true, cache, logger))
	require.EqualValues(t, 2, hits.Load())
}

func TestCheckCaplinBlobSidecarsRechecksASegmentWhoseCanonicalRootChanged(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 2)
	cache, err := LoadIntegrityCache(filepath.Join(t.TempDir(), "integrity.cache"))
	require.NoError(t, err)
	require.NoError(t, bed.check(t, true, cache))

	bed.markCanonical(t, limit+1, common.Hash{1})
	require.ErrorContains(t, bed.check(t, true, cache), "does not match canonical root")
}

func TestCheckCaplinBlobSidecarsDoesNotCacheABrokenSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 2)
	bed.markCanonical(t, limit+1, common.Hash{1})
	cache, err := LoadIntegrityCache(filepath.Join(t.TempDir(), "integrity.cache"))
	require.NoError(t, err)
	require.ErrorContains(t, bed.check(t, false, cache), "does not match canonical root")
	require.ErrorContains(t, bed.check(t, false, cache), "does not match canonical root")
}

func TestCaplinBlobFingerprintsCoverTheOverlappingBeaconSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	bed := newBlobIntegrityBed(t, 2)
	view := bed.snapshots.View()
	defer view.Close()
	var fps []fileFingerprint
	require.NoError(t, bed.db.View(t.Context(), func(tx kv.Tx) (err error) {
		fps, err = caplinBlobFingerprints(tx, view.BlobSidecars()[1], view.BeaconBlocks())
		return err
	}))
	names := make([]string, 0, len(fps))
	for _, fp := range fps {
		names = append(names, fp.basename)
	}
	require.Equal(t, []string{
		snaptype.BlobSidecars.FileName(version.ZeroVersion, limit, 2*limit),
		snaptype.BeaconBlocks.FileName(version.ZeroVersion, limit, 2*limit),
		"canonical-roots",
	}, names)
}

type blobIntegrityBed struct {
	cfg       clparams.BeaconChainConfig
	db        kv.RwDB
	snapshots *freezeblocks.CaplinSnapshots
}

func newBlobIntegrityBed(t *testing.T, segments uint64) *blobIntegrityBed {
	t.Helper()
	const limit = snaptype.CaplinMergeLimit
	bed := &blobIntegrityBed{cfg: denebBlobIntegrityConfig(), db: mdbxtest.NewTestDB(t, dbcfg.CaplinDB)}
	dirs := datadir.New(t.TempDir())
	for i := range segments {
		from, to := i*limit, (i+1)*limit
		slot := from + 1
		block, sidecar, root := validBlobIntegrityData(t, &bed.cfg, slot)
		encodedBlock := encodeBeaconBlockSnapshot(t, block)
		encodedSidecar, err := sidecar.EncodeSSZ(nil)
		require.NoError(t, err)
		for _, file := range []struct {
			typ  snaptype.Type
			word []byte
		}{{snaptype.BeaconBlocks, encodedBlock}, {snaptype.BlobSidecars, encodedSidecar}} {
			writeCaplinIntegritySegment(t, dirs, file.typ, from, to, func(current uint64) []byte {
				if current == slot {
					return file.word
				}
				return nil
			})
			writeTorrentFile(t, filepath.Join(dirs.Snap, file.typ.FileName(version.ZeroVersion, from, to)))
		}
		bed.markCanonical(t, slot, root)
	}
	bed.snapshots = openReviewBeaconSnapshots(t, dirs, &bed.cfg)
	return bed
}

func (bed *blobIntegrityBed) markCanonical(t *testing.T, slot uint64, root common.Hash) {
	t.Helper()
	require.NoError(t, bed.db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
}

func (bed *blobIntegrityBed) check(t *testing.T, failFast bool, cache *IntegrityCache) error {
	t.Helper()
	if cache != nil {
		if err := verifyTorrentFiles(t.Context(), bed.snapshots.Dir(), true, log.New(), cache.markVerified); err != nil {
			return err
		}
	}
	return CheckCaplinBlobSidecars(t.Context(), bed.db, bed.snapshots, &bed.cfg, 0, true, failFast, cache, log.New())
}
