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

package integrity

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"

	"github.com/klauspost/compress/zstd"
)

func TestCheckCaplinBlocksAcceptsValidChain(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New()))
}

func TestCheckCaplinBlocksAcceptsNoBeaconSegments(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New()))
}

func TestCheckCaplinBlocksRejectsGap(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 2*limit, 3*limit, func(uint64) []byte { return nil })

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, snaptype.BeaconBlocks.FileName(version.ZeroVersion, 2*limit, 3*limit)+" is not visible")
	require.ErrorContains(t, err, "visible beacon snapshots cover 0-10000")
}

func TestCheckCaplinBlocksRejectsUnindexedSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "beacon snapshot segment "+snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit)+": index is missing")
}

func TestCheckCaplinBlocksRejectsSegmentsAfterSlotZero(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "beacon snapshot segments start at slot 10000, expected slot 0")
}

func TestCheckCaplinBlocksFromSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name           string
		blocksFromZero bool
		gap            bool
		wantErr        string
	}{
		{"starts at the floor", false, false, ""},
		{"starts above the floor", true, false, "beacon snapshot segments start at slot 10000, expected slot 0"},
		{"gap above the floor", false, true, "is not visible"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, slotWords{}.at)
			if tc.gap {
				writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 3*limit, 4*limit, slotWords{}.at)
			}
			cfg := clparams.MainnetBeaconConfig
			snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
			err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, tc.blocksFromZero, true, log.New())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckCaplinBlocksDoesNotUseGenesisBeforeVisibleHistory(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	genesisRoot := common.Hash{0xaa}
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, limit, common.Hash{0xbb})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, slotWords{limit: encodeBeaconBlockSnapshot(t, block)}.at)
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	var logs bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, &genesisRoot, true, false, logger)
	require.ErrorContains(t, err, "beacon snapshot segments start at slot 10000")
	require.NotContains(t, logs.String(), "expected genesis parent root")
}

func TestCheckCaplinBlocksRejectsShortSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit-1, func(uint64) []byte { return nil })
	shortName := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit)
	shortInfo, _, ok := snaptype.ParseFileName(dirs.Snap, shortName)
	require.True(t, ok)
	require.NoError(t, os.Rename(info.Path, shortInfo.Path))
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), shortInfo, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000000-000010-beaconblocks.seg: expected 10000 words, got 9999")
}

func TestCheckCaplinBlocksRejectsWrongIndexBase(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	wrongInfo := info
	wrongInfo.From = 1
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), wrongInfo, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
	currentIndex := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V1_1, 0, limit))
	legacyIndex := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V1_0, 0, limit))
	require.NoError(t, os.Rename(currentIndex, legacyIndex))

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, "expected index base 0, got 1")
	require.ErrorContains(t, err, filepath.Base(legacyIndex))
}

func TestCaplinBlocksRejectsEmptyIndexRange(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, 8, func(uint64) []byte { return nil })
	orphan := filepath.Join(dirs.Snap, snaptype.BeaconBlocks.IdxFileName(version.V1_1, 0, 0))
	require.NoError(t, os.WriteFile(orphan, nil, 0o644))
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, filepath.Base(orphan))
	require.ErrorContains(t, err, "empty index range")
}

func TestCheckCaplinBlocksRejectsWrongIndexOffset(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, info.From, map[uint64]uint64{1: 1})

	cfgBeacon := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfgBeacon)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfgBeacon, nil, true, true, log.New())
	require.ErrorContains(t, err, "index ordinal 1 points to offset 2")
	require.ErrorContains(t, err, filepath.Base(info.Type.IdxFileName(info.Version, info.From, info.To)))
}

func TestCheckCaplinBlocksReportsWordAndStructuralErrors(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, slotWords{0: encodeBeaconBlockSnapshotWithBodyRoot(t, block, common.Hash{0x01})}.at)
	info, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit))
	require.True(t, ok)
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, info.From, map[uint64]uint64{1: 1})
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	err := CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, true, false, logger)
	require.ErrorContains(t, err, "expected body root")
	require.Contains(t, logs.String(), "expected body root")
	require.Contains(t, logs.String(), "index ordinal 1 points to offset")
}

func writeCaplinIntegrityIndex(t *testing.T, info snaptype.FileInfo, tmpDir string, base uint64, deltas map[uint64]uint64) {
	t.Helper()
	var num [binary.MaxVarintLen64]byte
	salt := uint32(1)
	indexCfg := recsplit.RecSplitArgs{
		Enums:      true,
		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     tmpDir,
		Salt:       &salt,
		BaseDataID: base,
	}
	require.NoError(t, snaptype.BuildIndexWithSnapName(t.Context(), info, indexCfg, log.LvlCrit, &background.Progress{}, func(idx *recsplit.RecSplit, ordinal, offset uint64, _ []byte) error {
		offset += deltas[ordinal]
		n := binary.PutUvarint(num[:], ordinal)
		return idx.AddKey(num[:n], offset)
	}, log.New()))
}

func TestCheckCaplinBlocksRejectsUnavailableSnapshots(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	require.EqualError(t, CheckCaplinBlocks(t.Context(), nil, &cfg, nil, true, true, log.New()), "beacon snapshot integrity: caplin snapshots are unavailable")
}

func TestCheckCaplinBlocksRejectsMissingConfig(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	snapshots := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)

	require.EqualError(t, CheckCaplinBlocks(t.Context(), snapshots, nil, nil, true, true, log.New()), "beacon snapshot integrity: beacon chain config is missing")
}

func TestCheckCaplinBlocksAcceptsValidChainWithMissedSlots(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())

	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	block2, root2 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2, root0)
	blockLast, rootLast := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, limit-1, root2)
	blockNext, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, limit+1, rootLast)
	words := map[uint64][]byte{
		0:         encodeBeaconBlockSnapshot(t, block0),
		2:         encodeBeaconBlockSnapshot(t, block2),
		limit - 1: encodeBeaconBlockSnapshot(t, blockLast),
		limit + 1: encodeBeaconBlockSnapshot(t, blockNext),
	}
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(slot uint64) []byte { return words[slot] })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(slot uint64) []byte { return words[slot] })

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New()))
}

func TestCheckCaplinBlocksRejectsBrokenParentLink(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	block2, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2, common.Hash{0x99})
	words := map[uint64][]byte{0: encodeBeaconBlockSnapshot(t, block0), 2: encodeBeaconBlockSnapshot(t, block2)}
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(slot uint64) []byte { return words[slot] })

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 2: expected parent root "+root0.Hex()+", got "+common.Hash{0x99}.Hex())
}

func TestCheckCaplinBlocksRejectsBrokenSegmentBoundary(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	blockLast, rootLast := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, limit-1, root0)
	blockNext, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, limit+1, common.Hash{0x77})
	firstWords := map[uint64][]byte{0: encodeBeaconBlockSnapshot(t, block0), limit - 1: encodeBeaconBlockSnapshot(t, blockLast)}
	secondWords := map[uint64][]byte{limit + 1: encodeBeaconBlockSnapshot(t, blockNext)}
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(slot uint64) []byte { return firstWords[slot] })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(slot uint64) []byte { return secondWords[slot] })

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "beacon snapshot segment v1.1-000010-000020-beaconblocks.seg slot 10001: expected parent root "+rootLast.Hex()+", got "+common.Hash{0x77}.Hex())
}

func TestCheckCaplinBlocksRejectsCopiedSegmentWord(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	encoded := encodeBeaconBlockSnapshot(t, block)
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, slotWords{limit: encoded}.at)

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000010-000020-beaconblocks.seg slot 10000: expected header slot 10000, got 0")
}

func TestCheckCaplinBlocksRejectsChangedBody(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	bodyRoot, err := block.Block.Body.HashSSZ()
	require.NoError(t, err)
	block.Block.Body.Graffiti[0] = 1
	changedBodyRoot, err := block.Block.Body.HashSSZ()
	require.NoError(t, err)
	encoded := encodeBeaconBlockSnapshotWithBodyRoot(t, block, common.Hash(bodyRoot))
	err = checkSingleCaplinWord(t, &cfg, 0, encoded, nil)
	require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 0: expected body root "+common.Hash(bodyRoot).Hex()+", got "+common.Hash(changedBodyRoot).Hex())
}

func TestCheckCaplinBlocksRejectsWrongVersion(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.AltairVersion, 0, common.Hash{})
	err := checkSingleCaplinWord(t, &cfg, 0, encodeBeaconBlockSnapshot(t, block), nil)
	require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 0: read block header: slot 0: expected version 0, got 1")
}

func TestCheckCaplinBlocksDoesNotLinkAfterUnreadableWord(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block0, root0 := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	block2, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 2, common.Hash{0xaa})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(slot uint64) []byte {
		switch slot {
		case 0:
			return encodeBeaconBlockSnapshot(t, block0)
		case 1:
			return []byte{1}
		case 2:
			return encodeBeaconBlockSnapshot(t, block2)
		default:
			return nil
		}
	})
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	err := CheckCaplinBlocks(t.Context(), snaps, &cfg, &root0, true, false, logger)
	require.ErrorContains(t, err, "read block header")
	require.NotContains(t, logs.String(), "expected parent root")
}

func TestCheckCaplinBlocksRejectsMissingGenesisAnchor(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 1, common.Hash{})
	genesisRoot := common.Hash{0xaa}

	err := checkSingleCaplinWord(t, &cfg, 1, encodeBeaconBlockSnapshot(t, block), &genesisRoot)
	require.EqualError(t, err, "beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 1: expected genesis parent root "+genesisRoot.Hex()+", got "+common.Hash{}.Hex())
}

func TestCheckCaplinBlocksRejectsWrongGenesisRootAtSlotZero(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	genesisRoot := common.Hash{0xaa}
	require.NotEqual(t, genesisRoot, root)

	err := checkSingleCaplinWord(t, &cfg, 0, encodeBeaconBlockSnapshot(t, block), &genesisRoot)
	require.EqualError(t, err, "beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 0: expected genesis block root "+genesisRoot.Hex()+", got header root "+root.Hex())
}

func TestCheckCaplinBlocksAcceptsChainWithoutGenesisRoot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 1, common.Hash{0xbb})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, slotWords{1: encodeBeaconBlockSnapshot(t, block)}.at)

	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)

	require.NoError(t, CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New()))
}

func TestCaplinBlocksIsAvailableIntegrityCheck(t *testing.T) {
	require.Contains(t, AllChecks, CaplinBlocks)
	require.NotContains(t, FastChecks, CaplinBlocks)
	require.Contains(t, SlowChecks, CaplinBlocks)
}

func newCaplinIntegrityBlock(t *testing.T, cfg *clparams.BeaconChainConfig, version clparams.StateVersion, slot uint64, parentRoot common.Hash) (*cltypes.SignedBeaconBlock, common.Hash) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	block.Block.Slot = slot
	block.Block.ParentRoot = parentRoot
	root, err := block.SignedBeaconBlockHeader().Header.HashSSZ()
	require.NoError(t, err)
	return block, common.Hash(root)
}

func caplinBlocksIntegrityConfig() clparams.BeaconChainConfig {
	cfg := denebBlobIntegrityConfig()
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	cfg.ElectraForkEpoch = 0
	cfg.FuluForkEpoch = 0
	cfg.GloasForkEpoch = 0
	return cfg
}

func denebBlockIntegrityConfig() clparams.BeaconChainConfig {
	cfg := denebBlobIntegrityConfig()
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 0
	cfg.CapellaForkEpoch = 0
	return cfg
}

func TestCaplinBlocksAcceptsCoveredFile(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	blocks := snaptype.BeaconBlocks
	empty := func(uint64) []byte { return nil }
	for _, mode := range []string{"merged", "versions"} {
		t.Run(mode, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinIntegritySegmentWithExtraWord(t, dirs, blocks, 0, limit)
			covered := blocks.FileName(version.ZeroVersion, 0, limit)
			wantDirty := 2
			switch mode {
			case "merged":
				writeCaplinIntegritySegment(t, dirs, blocks, limit, 2*limit, empty)
				writeCaplinIntegritySegment(t, dirs, blocks, 0, 2*limit, empty)
				wantDirty = 3
			case "versions":
				moveReviewBeaconPairToV10(t, dirs)
				covered = blocks.FileName(version.V1_0, 0, limit)
				writeCaplinIntegritySegment(t, dirs, blocks, 0, limit, empty)
			}

			snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)
			var counts []int
			snaps.WalkDirtySegments(blocks.Enum(), func(s *snapshotsync.DirtySegment) bool {
				if s.IsIndexed() {
					counts = append(counts, s.Count())
				}
				return true
			})
			require.Len(t, counts, wantDirty)
			require.Contains(t, counts, int(limit+1))
			view := snaps.View()
			visibleCount := len(view.BeaconBlocks())
			view.Close()
			require.Equal(t, 1, visibleCount)
			logger, logs := caplinTestLogger()
			require.NoError(t, CheckCaplinBlocks(t.Context(), snaps, &clparams.MainnetBeaconConfig, nil, true, true, logger))
			require.Contains(t, logs.String(), covered)
			require.Contains(t, logs.String(), "covered by a visible segment")
		})
	}
}

func moveReviewBeaconPairToV10(t *testing.T, dirs datadir.Dirs) {
	t.Helper()
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	current := snaptype.FileName(blocks.Versions().Current, 0, limit, blocks.Name())
	older := snaptype.FileName(version.V1_0, 0, limit, blocks.Name())
	for _, ext := range []string{".seg", ".idx"} {
		require.NoError(t, os.Rename(filepath.Join(dirs.Snap, current+ext), filepath.Join(dirs.Snap, older+ext)))
	}
}

func TestCaplinBlocksNamesBrokenVersion(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	writeCaplinIntegritySegment(t, dirs, blocks, 0, limit, func(uint64) []byte { return nil })
	moveReviewBeaconPairToV10(t, dirs)
	writeCaplinIntegritySegmentWithExtraWord(t, dirs, blocks, 0, limit)
	snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)
	err := CheckCaplinBlocks(t.Context(), snaps, &clparams.MainnetBeaconConfig, nil, true, true, log.New())
	require.ErrorContains(t, err, blocks.FileName(blocks.Versions().Current, 0, limit))
}

func TestCaplinBlocksSkippedFile(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, mode := range []string{"zero-length", "malformed-name"} {
		t.Run(mode, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			blocks := snaptype.BeaconBlocks
			empty := func(uint64) []byte { return nil }
			writeCaplinIntegritySegment(t, dirs, blocks, 0, limit, empty)
			writeCaplinIntegritySegment(t, dirs, blocks, limit, 2*limit, empty)
			path := filepath.Join(dirs.Snap, blocks.FileName(version.ZeroVersion, limit, 2*limit))
			if mode == "zero-length" {
				require.NoError(t, os.Truncate(path, 0))
			} else {
				require.NoError(t, os.Rename(path, filepath.Join(dirs.Snap, "v1.1-000010-bad-beaconblocks.seg")))
			}
			snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)
			err := CheckCaplinBlocks(t.Context(), snaps, &clparams.MainnetBeaconConfig, nil, true, true, log.New())
			require.Errorf(t, err, "accepted a %s tail segment with its index still on disk", mode)
		})
	}
}

func TestCaplinBlocksRejectsMalformedSegmentWithoutIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, func(uint64) []byte { return nil })
	name := "v1.1-000010-bad-beaconblocks.seg"
	require.NoError(t, os.Rename(info.Path, filepath.Join(dirs.Snap, name)))

	cfg := clparams.MainnetBeaconConfig
	snapshots := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinBlocks(t.Context(), snapshots, &cfg, nil, true, true, log.New())
	require.EqualError(t, err, "beacon snapshot file "+name+": invalid segment filename")
}

func TestCaplinBlocksReportsBothHiddenRanges(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	for _, start := range []uint64{0, 2 * limit, 4 * limit} {
		writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, start, start+limit, func(uint64) []byte { return nil })
	}
	snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)
	logger, output := caplinTestLogger()
	err := CheckCaplinBlocks(t.Context(), snaps, &clparams.MainnetBeaconConfig, nil, true, false, logger)
	hidden := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 2*limit, 3*limit)
	alsoHidden := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 4*limit, 5*limit)
	require.ErrorContains(t, err, hidden+" is not visible")
	require.Contains(t, output.String(), hidden+" is not visible")
	require.Contains(t, output.String(), alsoHidden+" is not visible")
}

func checkSingleCaplinWord(t *testing.T, cfg *clparams.BeaconChainConfig, slot uint64, word []byte, genesisBlockRoot *common.Hash) error {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, slotWords{slot: word}.at)
	snaps := openReviewBeaconSnapshots(t, dirs, cfg)
	return CheckCaplinBlocks(t.Context(), snaps, cfg, genesisBlockRoot, true, true, log.New())
}

func TestCaplinBlocksAcceptsPreMergeBellatrixBody(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.AltairForkEpoch = 0
	cfg.BellatrixForkEpoch = 1
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.BellatrixVersion)
	block.Block.Slot = cfg.SlotsPerEpoch
	require.NoError(t, checkSingleCaplinWord(t, &cfg, block.Block.Slot, encodeBeaconBlockSnapshot(t, block), nil))
}

func TestCaplinBlocksAcceptsDenebEmptyPayloadFromWriter(t *testing.T) {
	cfg := denebBlockIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.DenebVersion, 0, common.Hash{})
	require.NoError(t, checkSingleCaplinWord(t, &cfg, 0, encodeBeaconBlockSnapshot(t, block), nil))
}

func TestCheckCaplinBlocksRejectsNonCanonicalBlockEncoding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     func() clparams.BeaconChainConfig
		version clparams.StateVersion
	}{
		{"full", caplinBlocksIntegrityConfig, clparams.GloasVersion},
		{"blinded", denebBlockIntegrityConfig, clparams.DenebVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg()
			block, _ := newCaplinIntegrityBlock(t, &cfg, tc.version, 0, common.Hash{})
			require.NoError(t, checkSingleCaplinWord(t, &cfg, 0, encodeBeaconBlockSnapshot(t, block), nil))

			err := checkSingleCaplinWord(t, &cfg, 0, encodeNonCanonicalBeaconBlockSnapshot(t, block), nil)
			require.EqualError(t, err, "CaplinBlocks: beacon snapshot segment v1.1-000000-000010-beaconblocks.seg slot 0: read block header: beacon snapshot block is not canonically SSZ encoded")
		})
	}
}

// encodeNonCanonicalBeaconBlockSnapshot shifts the signed-block offset by one and inserts a gap
// byte before the block, which permissive SSZ decoding accepts as the same block.
func encodeNonCanonicalBeaconBlockSnapshot(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)
	frame := raw.Bytes()
	payload := frame[41:]
	require.Greater(t, len(payload), 100)
	require.Equal(t, uint32(100), binary.LittleEndian.Uint32(payload))

	inflated := make([]byte, 0, len(payload)+1)
	inflated = append(inflated, payload[:100]...)
	inflated = append(inflated, 0)
	inflated = append(inflated, payload[100:]...)
	binary.LittleEndian.PutUint32(inflated, 101)

	nonCanonical := make([]byte, 41, 41+len(inflated))
	copy(nonCanonical, frame[:41])
	binary.BigEndian.PutUint64(nonCanonical[33:41], uint64(len(inflated)))
	nonCanonical = append(nonCanonical, inflated...)

	var encoded bytes.Buffer
	writer, err := zstd.NewWriter(&encoded)
	require.NoError(t, err)
	_, err = writer.Write(nonCanonical)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	return encoded.Bytes()
}

func TestCaplinBlocksReportsMixedCaseFile(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	name := strings.Replace(snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, snaptype.CaplinMergeLimit), "beaconblocks", "BeaconBlocks", 1)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), nil, 0o644))
	cfg := clparams.MainnetBeaconConfig
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)
	err := CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, name)
}

func TestCaplinBlocksIdentifiesChangedVersionByte(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)
	raw.Bytes()[0] = byte(clparams.AltairVersion)
	encoder, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	defer encoder.Close()
	err = checkSingleCaplinWord(t, &cfg, 0, encoder.EncodeAll(raw.Bytes(), nil), nil)
	require.ErrorContains(t, err, "slot 0: expected version 0, got 1")
}

func checkCaplinParentErrors(t *testing.T, parents map[uint64]common.Hash, segments uint64) (string, error) {
	t.Helper()
	const size = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	for i := range segments {
		writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, i*size, (i+1)*size, func(slot uint64) []byte {
			parent, ok := parents[slot]
			if !ok {
				return nil
			}
			block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, slot, parent)
			return encodeBeaconBlockSnapshot(t, block)
		})
	}
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)

	logger, logs := caplinTestLogger()
	err := CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, true, false, logger)
	return logs.String(), err
}

func caplinTestLogger() (log.Logger, *bytes.Buffer) {
	var logs bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&logs, log.LogfmtFormat()))
	return logger, &logs
}

type slotWords map[uint64][]byte

func (w slotWords) at(slot uint64) []byte { return w[slot] }

func TestCaplinBlocksReportsFirstBrokenLinkPerFile(t *testing.T) {
	logs, err := checkCaplinParentErrors(t, map[uint64]common.Hash{0: {}, 1: {0xaa}, 2: {0xbb}}, 1)
	require.ErrorContains(t, err, "slot 1: expected parent root")
	require.Contains(t, logs, "slot 1: expected parent root")
}

func TestCaplinBlocksKeepsValidBoundaryAfterBrokenLink(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	_, first := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	_, last := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, size+1, common.Hash{0xaa})
	logs, err := checkCaplinParentErrors(t, map[uint64]common.Hash{
		0: {}, size: first, size + 1: {0xaa}, 2 * size: last,
	}, 3)
	require.ErrorContains(t, err, "slot 10001: expected parent root")
	require.NotContains(t, logs, "slot 20000:", "valid boundary at slot 20000 was reported")
}

func TestCaplinBlocksDoesNotJoinAcrossUnreadSegment(t *testing.T) {
	const size = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	var parent, genesis common.Hash
	for from := uint64(0); from < 3*size; from += size {
		block, root := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, from, parent)
		if from == 0 {
			genesis = root
		}
		parent = root
		info := writeCaplinIntegritySegmentData(t, dirs, snaptype.BeaconBlocks, from, from+size, slotWords{from: encodeBeaconBlockSnapshot(t, block)}.at)
		if from == size {
			info.From++
		}
		require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
	}
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)
	logger, logs := caplinTestLogger()
	for _, anchor := range []*common.Hash{nil, &genesis} {
		logs.Reset()
		err := CheckCaplinBlocks(t.Context(), snaps, &cfg, anchor, true, false, logger)
		require.ErrorContains(t, err, "expected index base 10000, got 10001")
		require.NotContains(t, logs.String(), "slot 20000:", "the next segment cannot be linked across an unread segment")
	}
}

func TestCaplinBlocksFailFastStopsAtTheFirstWordError(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	cfg := caplinBlocksIntegrityConfig()
	dirs := datadir.New(t.TempDir())
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, slotWords{0: encodeBeaconBlockSnapshotWithBodyRoot(t, block, common.Hash{0x01})}.at)
	info, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit))
	require.True(t, ok)
	writeCaplinIntegrityIndex(t, info, dirs.Tmp, info.From, map[uint64]uint64{1: 1})
	snaps := openReviewBeaconSnapshots(t, dirs, &cfg)

	err := CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, true, true, log.New())
	require.ErrorContains(t, err, "expected body root")
	require.NotContains(t, err.Error(), "index ordinal")
}

func TestCaplinBlocksStopsOnCanceledContext(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CheckCaplinBlocks(ctx, snaps, &clparams.MainnetBeaconConfig, nil, true, false, log.New()), context.Canceled)
}

func TestCaplinBlocksStopsOnCanceledContextWithNoSegments(t *testing.T) {
	snaps := openReviewBeaconSnapshots(t, datadir.New(t.TempDir()), &clparams.MainnetBeaconConfig)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CheckCaplinBlocks(ctx, snaps, &clparams.MainnetBeaconConfig, nil, true, false, log.New()), context.Canceled)
}

func TestCheckCaplinSnapshotSegmentRejectsInvalidWordLength(t *testing.T) {
	const wordCount = 1
	data := binary.BigEndian.AppendUint64(nil, wordCount)
	data = binary.BigEndian.AppendUint64(data, 0)
	data = binary.BigEndian.AppendUint64(data, 0)
	// The first word starts with the terminator instead of a length code.
	positions := []byte{1, 0, 1, 1}
	data = binary.BigEndian.AppendUint64(data, uint64(len(positions)))
	data = append(data, positions...)
	data = append(data, 0)
	path := filepath.Join(t.TempDir(), "invalid-length.seg")
	require.NoError(t, os.WriteFile(path, data, 0o644))
	segment := snapshotsync.NewDirtySegment(snaptype.BeaconBlocks, version.ZeroVersion, 0, wordCount, false)
	var err error
	segment.Decompressor, err = seg.NewDecompressor(path)
	require.NoError(t, err)
	t.Cleanup(segment.Decompressor.Close)

	err = checkCaplinSnapshotSegment(t.Context(), "beacon", segment, false, func(uint64, []byte) error {
		t.Error("invalid word reached the payload check")
		return nil
	})
	require.ErrorContains(t, err, "word 0 has an invalid length")
}

func TestCheckCaplinSnapshotSegmentStopsOnCancellation(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeCaplinIntegritySegment(t, dirs, snaptype.BeaconBlocks, 0, limit, func(uint64) []byte { return nil })
	snaps := openReviewBeaconSnapshots(t, dirs, &clparams.MainnetBeaconConfig)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	words := 0
	snaps.WalkDirtySegments(snaptype.BeaconBlocks.Enum(), func(segment *snapshotsync.DirtySegment) bool {
		if segment.Decompressor == nil {
			return true
		}
		err := checkCaplinSnapshotSegment(ctx, "beacon", segment, false, func(uint64, []byte) error {
			words++
			cancel()
			return nil
		})
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, words, "the walk continued after cancellation")
		return false
	})
}

func TestCaplinBlocksRejectsTrailingZstdData(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	word := encodeBeaconBlockSnapshot(t, block)
	word = append(word, 0)
	err := checkSingleCaplinWord(t, &cfg, 0, word, nil)
	require.ErrorContains(t, err, "zstd frame")
}

// flushBeaconBlockFrame encodes a stored block word the way WriteBeaconBlock did while it finalized the
// encoder with Flush: the frame ends at a block boundary with no terminator and no content checksum.
func flushBeaconBlockFrame(t *testing.T, raw []byte) []byte {
	t.Helper()
	var encoded bytes.Buffer
	encoder, err := zstd.NewWriter(&encoded,
		zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
		zstd.WithLowerEncoderMem(true))
	require.NoError(t, err)
	_, err = encoder.Write(raw)
	require.NoError(t, err)
	require.NoError(t, encoder.Flush())
	word := bytes.Clone(encoded.Bytes())
	require.NoError(t, encoder.Close())
	return word
}

func encodeFlushedBeaconBlockSnapshot(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)
	return flushBeaconBlockFrame(t, raw.Bytes())
}

func TestCaplinBlocksAcceptsLegacyFlushedWord(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	require.NoError(t, checkSingleCaplinWord(t, &cfg, 0, encodeFlushedBeaconBlockSnapshot(t, block), nil))
}

func TestCaplinBlocksRejectsCorruptLegacyFlushedWord(t *testing.T) {
	cfg := caplinBlocksIntegrityConfig()
	block, _ := newCaplinIntegrityBlock(t, &cfg, clparams.GloasVersion, 0, common.Hash{})
	word := encodeFlushedBeaconBlockSnapshot(t, block)
	var raw bytes.Buffer
	_, err := snapshot_format.WriteBlockForSnapshot(&raw, block, nil)
	require.NoError(t, err)

	// Appending to a flushed frame keeps the stored payload decodable, so only the drain check stands
	// between these words and a clean read: an empty last block without its checksum, a truncated block,
	// and a frame that decodes past the declared payload.
	for _, tc := range []struct {
		name    string
		word    []byte
		wantErr string
	}{
		{"final block without checksum", append(bytes.Clone(word), 0x01, 0x00, 0x00), "zstd frame"},
		{"block truncated", append(bytes.Clone(word), 0x28, 0x00, 0x00, 0x00), "zstd frame"},
		{"extra decoded bytes", flushBeaconBlockFrame(t, append(raw.Bytes(), 0)), "zstd frame has trailing data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, checkSingleCaplinWord(t, &cfg, 0, tc.word, nil), tc.wantErr)
		})
	}
}
