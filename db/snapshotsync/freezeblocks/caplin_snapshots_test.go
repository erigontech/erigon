// Copyright 2024 The Erigon Authors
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

package freezeblocks

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format/getters"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type unavailableExecutionBlockReader struct{}

func (unavailableExecutionBlockReader) TransactionsAndWithdrawals(uint64, common.Hash) (*solid.TransactionsSSZ, *solid.ListSSZ[*cltypes.Withdrawal], error) {
	return nil, nil, snapshot_format.ErrExecutionBodyNotFound
}

func (unavailableExecutionBlockReader) SetBeaconChainConfig(*clparams.BeaconChainConfig) {}

func (unavailableExecutionBlockReader) CacheBody(uint64, common.Hash, [][]byte, []*types.Withdrawal) {
}

// TestDumpBeaconBlocksNoPanic is a higher-level regression test: the production
// panic occurred inside DumpBeaconBlocks when chooseSegmentEnd was called with
// nil snCfg. This test uses toSlot=CaplinMergeLimit so the loop body executes
// (doesn't break early), exercising the exact code path that panicked.
func TestDumpBeaconBlocksNoPanic(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())

	// toSlot == CaplinMergeLimit fills one segment, so the loop reaches dumpBeaconBlocksRange.
	// Before the fix this panicked; now it returns an error (no snap dir / empty db).
	var err error
	require.NotPanics(t, func() {
		err = DumpBeaconBlocks(t.Context(), db, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, log.LvlDebug, log.New())
	})
	require.ErrorContains(t, err, "skipped too many blocks in a row")
}

func writeSparseCanonicalChain(t *testing.T, db kv.RwDB, bodylessSlot uint64) (bodylessRoot common.Hash) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var prevRoot common.Hash
		// One block every 500 slots keeps skippedInARow below its 1000 limit.
		for slot := uint64(0); slot < snaptype.CaplinMergeLimit; slot += 500 {
			var root common.Hash
			binary.BigEndian.PutUint64(root[:], slot+1)
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
			if err := beacon_indicies.WriteParentBlockRoot(tx, root, prevRoot); err != nil {
				return err
			}
			prevRoot = root
			if slot == bodylessSlot {
				bodylessRoot = root
				continue
			}
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), root[:]); err != nil {
				return err
			}
		}
		return nil
	}))
	return bodylessRoot
}

// dumpBeaconBlocksRange indexes the segment it just compressed, which is only safe because
// Compress fsyncs and renames before returning.
func TestDumpBeaconBlocksRangeBuildsSegAndIdx(t *testing.T) {
	ctx := t.Context()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	writeSparseCanonicalChain(t, db, math.MaxUint64)

	require.NoError(t, dumpBeaconBlocksRange(ctx, db, 0, snaptype.CaplinMergeLimit, 1, dirs, 1, log.LvlDebug, log.New()))

	segName := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, snaptype.CaplinMergeLimit)
	f, _, ok := snaptype.ParseFileName(dirs.Snap, segName)
	require.True(t, ok)

	d, err := seg.NewDecompressor(f.Path)
	require.NoError(t, err)
	defer d.Close()
	require.Equal(t, uint64(snaptype.CaplinMergeLimit), uint64(d.Count()))

	idxPaths, err := filepath.Glob(filepath.Join(dirs.Snap, "*.idx"))
	require.NoError(t, err)
	require.Len(t, idxPaths, 1)

	idx, err := recsplit.OpenIndex(idxPaths[0])
	require.NoError(t, err)
	defer idx.Close()
	require.Equal(t, uint64(snaptype.CaplinMergeLimit), idx.KeyCount())
}

func TestDumpBeaconBlocksRangeFailsOnCanonicalRootWithoutBody(t *testing.T) {
	for name, tc := range map[string]struct {
		slot      uint64
		emptyBody bool
	}{
		"first":            {slot: 0},
		"last":             {slot: snaptype.CaplinMergeLimit - 500},
		"last, empty body": {slot: snaptype.CaplinMergeLimit - 500, emptyBody: true},
	} {
		t.Run(name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			dirs := datadir.New(t.TempDir())
			root := writeSparseCanonicalChain(t, db, tc.slot)
			if tc.emptyBody {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(tc.slot, root), []byte{})
				}))
			}

			err := dumpBeaconBlocksRange(t.Context(), db, 0, snaptype.CaplinMergeLimit, 1, dirs, 1, log.LvlDebug, log.New())
			require.ErrorContains(t, err, "has no body", "slot %d", tc.slot)
			files, globErr := filepath.Glob(filepath.Join(dirs.Snap, "*beaconblocks*"))
			require.NoError(t, globErr)
			require.Empty(t, files, "slot %d", tc.slot)
		})
	}
}

// Pre-Deneb chains never freeze blobs, so the answer must be 0 regardless of visible segments.
func TestFrozenBlobsZeroBeforeDeneb(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = math.MaxUint64

	dirs := datadir.New(t.TempDir())
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)

	require.Equal(t, uint64(0), sn.FrozenBlobs())
}

// FrozenBlobs is the blob-antiquation watermark, so it must report the end of the
// visible blob segments rather than a constant.
func TestFrozenBlobsReportsVisibleSegmentEnd(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeEmptyBlobSidecarsSegment(t, dirs, 0, snaptype.CaplinMergeLimit)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	require.Equal(t, uint64(snaptype.CaplinMergeLimit), sn.FrozenBlobs())
}

// Blocks run ahead of blobs (blobs only start at Deneb).
func TestCaplinWatermarks(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true)
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, true)
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 2*limit, 3*limit, false)
	writeEmptyCaplinSegment(t, dirs, snaptype.BlobSidecars, 0, limit, true)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 2, "the unindexed tail segment must not be visible")
	require.Len(t, view.BlobSidecars(), 1)

	// visible-backed, inclusive To-1: the unindexed tail is not counted, so the archive
	// backfill walks back over it.
	require.Equal(t, uint64(2*limit-1), sn.SegmentsMax())
	require.Equal(t, uint64(2*limit-1), sn.IndicesMax())
	require.Equal(t, uint64(2*limit-1), sn.BlocksAvailable())
	require.Equal(t, uint64(limit), sn.FrozenBlobs())
}

// The archive backfill takes SegmentsMax as the last slot readable from beacon-block
// snapshots, so blob segments past a block gap or past the last block segment must not raise it.
func TestCaplinSegmentsMaxIgnoresBlobSidecars(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	for _, tc := range []struct {
		name   string
		blocks [][2]uint64
		blobs  [][2]uint64
	}{
		{
			name:   "blobs past a block gap",
			blocks: [][2]uint64{{0, limit}, {2 * limit, 3 * limit}},
			blobs:  [][2]uint64{{0, limit}, {limit, 2 * limit}, {2 * limit, 3 * limit}},
		},
		{
			name:   "blobs past the last block segment",
			blocks: [][2]uint64{{0, limit}},
			blobs:  [][2]uint64{{0, 2 * limit}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for _, r := range tc.blocks {
				writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, r[0], r[1], true)
			}
			for _, r := range tc.blobs {
				writeEmptyCaplinSegment(t, dirs, snaptype.BlobSidecars, r[0], r[1], true)
			}

			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())

			require.Equal(t, uint64(limit-1), sn.SegmentsMax())
		})
	}
}

// A hole in the beacon-block files below the first indexed one hides every block segment, so
// readers fall back to MDBX and the archive backfill walks down through the hole. Unindexed files
// with no hole below the visible set do not: the index build after the backfill makes them visible.
func TestCaplinSegmentsMaxAnchorsAtLowestSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	for _, tc := range []struct {
		name      string
		indexed   [][2]uint64
		unindexed [][2]uint64
		want      uint64
	}{
		{
			name:      "unindexed segment below a gap",
			indexed:   [][2]uint64{{2 * limit, 3 * limit}},
			unindexed: [][2]uint64{{0, limit}},
			want:      0,
		},
		{
			name:      "unindexed segment directly below",
			indexed:   [][2]uint64{{limit, 2 * limit}},
			unindexed: [][2]uint64{{0, limit}},
			want:      2*limit - 1,
		},
		{
			name:      "two unindexed segments directly below",
			indexed:   [][2]uint64{{2 * limit, 3 * limit}},
			unindexed: [][2]uint64{{0, limit}, {limit, 2 * limit}},
			want:      3*limit - 1,
		},
		{
			name:      "unindexed segment covered by an indexed one of the same start",
			indexed:   [][2]uint64{{0, 2 * limit}},
			unindexed: [][2]uint64{{0, limit}},
			want:      2*limit - 1,
		},
		{
			name:    "lowest segment above slot zero",
			indexed: [][2]uint64{{limit, 2 * limit}},
			want:    2*limit - 1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for _, r := range tc.indexed {
				writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, r[0], r[1], true)
			}
			for _, r := range tc.unindexed {
				writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, r[0], r[1], false)
			}

			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())

			require.Equal(t, tc.want, sn.SegmentsMax())
			require.Equal(t, tc.want, sn.BlocksAvailable())
		})
	}
}

// The Deneb short-circuit wins over visible blob segments, so a pre-Deneb chain
// reports 0 even with blobs on disk.
func TestFrozenBlobsZeroBeforeDenebWithVisibleSegments(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = math.MaxUint64

	dirs := datadir.New(t.TempDir())
	writeEmptyBlobSidecarsSegment(t, dirs, 0, snaptype.CaplinMergeLimit)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BlobSidecars(), 1)
	require.Equal(t, uint64(0), sn.FrozenBlobs())
}

// A blob segment with one empty word per slot: enough for OpenFolder to make it
// visible, without needing a populated blob store.
func writeEmptyBlobSidecarsSegment(t *testing.T, dirs datadir.Dirs, from, to uint64) {
	t.Helper()
	writeEmptyCaplinSegment(t, dirs, snaptype.BlobSidecars, from, to, true)
}

// withIndex=false leaves the .seg on disk unindexed, which keeps it out of the
// visible generation while still counting as dirty.
func writeEmptyCaplinSegment(t *testing.T, dirs datadir.Dirs, sType snaptype.Type, from, to uint64, withIndex bool) {
	t.Helper()
	writeCaplinSegment(t, dirs, sType, from, to, withIndex, func(uint64) []byte { return nil })
}

// slotWord makes each word the slot it is stored at, so a read can be checked against
// the slot it asked for.
func slotWord(slot uint64) []byte {
	w := make([]byte, 8)
	binary.BigEndian.PutUint64(w, slot)
	return w
}

func writeCaplinSegment(t *testing.T, dirs datadir.Dirs, sType snaptype.Type, from, to uint64, withIndex bool, word func(slot uint64) []byte) {
	t.Helper()
	writeCaplinSegmentVersion(t, dirs, sType, from, to, version.ZeroVersion, withIndex, word)
}

func writeCaplinSegmentVersion(t *testing.T, dirs datadir.Dirs, sType snaptype.Type, from, to uint64, v version.Version, withIndex bool, word func(slot uint64) []byte) {
	t.Helper()
	segName := sType.FileName(v, from, to)
	f, _, ok := snaptype.ParseFileName(dirs.Snap, segName)
	require.True(t, ok)

	c, err := seg.NewCompressor(t.Context(), "test "+sType.Name(), f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer c.Close()
	for slot := from; slot < to; slot++ {
		require.NoError(t, c.AddWord(word(slot)))
	}
	require.NoError(t, c.Compress())

	if !withIndex {
		return
	}
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 1, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
}

// ReadHeader picks its segment through a pinned view, so the word it decodes
// has to be the one stored at the slot asked for - and a slot with no block, or one past
// the last segment, has to come back empty rather than as a decode error.
func TestReadHeaderReadsSlotFromSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const blockSlot = 42

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = blockSlot
	block.Block.ProposerIndex = 9
	word := blockSnapshotWord(t, block)

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true, func(slot uint64) []byte {
		if slot == blockSlot {
			return word
		}
		return nil
	})

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	header, elBlockNumber, elBlockHash, err := sn.ReadHeader(blockSlot, nil)
	require.NoError(t, err)
	require.NotNil(t, header)
	require.Equal(t, uint64(blockSlot), header.Header.Slot)
	require.Equal(t, uint64(9), header.Header.ProposerIndex)
	require.Zero(t, elBlockNumber)
	require.Equal(t, common.Hash{}, elBlockHash)

	empty, _, _, err := sn.ReadHeader(blockSlot+1, nil)
	require.NoError(t, err)
	require.Nil(t, empty, "a slot with no block must not decode")

	beyond, _, _, err := sn.ReadHeader(limit, nil)
	require.NoError(t, err)
	require.Nil(t, beyond, "a slot past the last segment has no view to read")
}

func TestBeaconSnapshotReaderPropagatesUnavailableExecutionBody(t *testing.T) {
	const slot = 42

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.BlockNumber = 42
	block.Block.Body.ExecutionPayload.BlockHash = common.Hash{0x42}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, true)
	}))

	dirs := datadir.New(t.TempDir())
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, &clparams.MainnetBeaconConfig)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		byRoot, err := reader.ReadBlockByRoot(t.Context(), tx, root)
		require.ErrorIs(t, err, snapshot_format.ErrExecutionBodyNotFound)
		require.Nil(t, byRoot)

		bySlot, err := reader.ReadBlockBySlot(t.Context(), tx, slot)
		require.ErrorIs(t, err, snapshot_format.ErrExecutionBodyNotFound)
		require.Nil(t, bySlot)
		return nil
	}))
}

func blockWithPayload(t *testing.T, version clparams.StateVersion, slot uint64) *cltypes.SignedBeaconBlock {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(cfg, version)
	block.Signature = common.Bytes96{1}
	block.Block.Slot = slot
	payload := block.Block.Body.ExecutionPayload
	payload.BlockHash = common.Hash{2}
	payload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{1, 2, 3}, {4}})
	payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(cfg.MaxWithdrawalsPerPayload), 44)
	payload.Withdrawals.Append(&cltypes.Withdrawal{Index: 7, Amount: 9})
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{1})
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{2})
	return block
}

func TestReadBlindedBlockBySlotKeepsTheBodyRootOfTheStoredBlock(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const snapshotSlot, dbSlot = 10, limit + 10
	versions := []clparams.StateVersion{clparams.DenebVersion, clparams.ElectraVersion, clparams.FuluVersion}

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	snapshotWords := map[uint64][]byte{}
	for i, version := range versions {
		snapshotWords[snapshotSlot+uint64(i)] = blockSnapshotWord(t, blockWithPayload(t, version, snapshotSlot+uint64(i)))
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteBeaconBlockAndIndicies(tx, blockWithPayload(t, version, dbSlot+uint64(i)), true)
		}))
	}
	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true, func(slot uint64) []byte { return snapshotWords[slot] })
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, &clparams.MainnetBeaconConfig)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for i, version := range versions {
			for name, slot := range map[string]uint64{"snapshot": snapshotSlot + uint64(i), "db": dbSlot + uint64(i)} {
				want := blockWithPayload(t, version, slot).SignedBeaconBlockHeader()

				blinded, err := reader.ReadBlindedBlockBySlot(t.Context(), tx, slot)
				require.NoError(t, err, "%s %s", version, name)
				require.NotNil(t, blinded, "%s %s", version, name)
				require.Equal(t, want, blinded.SignedBeaconBlockHeader(), "%s %s", version, name)

				promoted, err := reader.ReadBeaconBlockBodyBySlot(t.Context(), tx, slot)
				require.NoError(t, err)
				require.NotEqual(t, want.Header.BodyRoot, promoted.SignedBeaconBlockHeader().Header.BodyRoot,
					"the promoted block must not hash to the stored body root, or this test proves nothing")
			}
		}
		return nil
	}))
}

func TestReadBlindedBlockBySlotWithoutABlindedForm(t *testing.T) {
	const slot = snaptype.CaplinMergeLimit + 10
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	gloas := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	gloas.Block.Slot = slot
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, gloas, true)
	}))
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, datadir.New(t.TempDir()), log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, &clparams.MainnetBeaconConfig)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		blinded, err := reader.ReadBlindedBlockBySlot(t.Context(), tx, slot)
		require.ErrorIs(t, err, cltypes.ErrGloasCannotBlind)
		require.Nil(t, blinded)

		blinded, err = reader.ReadBlindedBlockBySlot(t.Context(), tx, slot+1)
		require.NoError(t, err)
		require.Nil(t, blinded, "a slot with no block")
		return nil
	}))
}

func blockSnapshotWord(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	t.Helper()
	var b bytes.Buffer
	enc, err := zstd.NewWriter(&b)
	require.NoError(t, err)
	_, err = snapshot_format.WriteBlockForSnapshot(enc, block, nil)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	return b.Bytes()
}

// A blob word is the concatenated SSZ of every sidecar at that slot, so ReadBlobSidecars
// has to split it on the fixed sidecar size and reject a word that is not a multiple of it.
func TestReadBlobSidecars(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const blobSlot = 7
	const truncatedSlot = 8

	encoded, err := blobSidecar(blobSlot, 3).EncodeSSZ(nil)
	require.NoError(t, err)
	require.Len(t, encoded, sidecarSSZSize)

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BlobSidecars, 0, limit, true, func(slot uint64) []byte {
		switch slot {
		case blobSlot:
			return encoded
		case truncatedSlot:
			return encoded[:len(encoded)-1]
		default:
			return nil
		}
	})

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	sidecars, err := sn.ReadBlobSidecars(blobSlot)
	require.NoError(t, err)
	require.Len(t, sidecars, 1)
	require.Equal(t, uint64(3), sidecars[0].Index)
	require.Equal(t, uint64(blobSlot), sidecars[0].SignedBlockHeader.Header.Slot)

	_, err = sn.ReadBlobSidecars(truncatedSlot)
	require.ErrorContains(t, err, "invalid sidecar list length")

	empty, err := sn.ReadBlobSidecars(blobSlot + 2)
	require.NoError(t, err)
	require.Empty(t, empty, "a slot with no sidecars must not decode")

	beyond, err := sn.ReadBlobSidecars(limit)
	require.NoError(t, err)
	require.Empty(t, beyond, "a slot past the last segment has no view to read")
}

func blobSidecar(slot, index uint64) *cltypes.BlobSidecar {
	return &cltypes.BlobSidecar{
		Index:                    index,
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
}

// FrozenBlobs reads the visible generation OpenFolder republishes, so it must go
// through a pinned view rather than the raw slice. Meaningful under -race.
func TestFrozenBlobsConcurrentWithOpenFolder(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 100 {
			sn.FrozenBlobs()
		}
	}()
	var err error
	for range 100 {
		if err = sn.OpenFolder(); err != nil {
			break
		}
	}
	<-done
	require.NoError(t, err)
}

// Close unmaps every dirty segment, so the visible generation has to be dropped
// with it — a View() taken afterwards would hand out closed decompressors.
func TestCloseClearsVisibleSegments(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeEmptyBlobSidecarsSegment(t, dirs, 0, snaptype.CaplinMergeLimit)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	closeOnce := sync.OnceFunc(sn.Close)
	t.Cleanup(closeOnce)
	require.NoError(t, sn.OpenFolder())
	require.Equal(t, uint64(snaptype.CaplinMergeLimit), sn.FrozenBlobs())

	closeOnce()

	view := sn.View()
	defer view.Close()
	require.Empty(t, view.BlobSidecars())
}

// A view pins the generation it read: a segment dropped from the set by a concurrent
// republish must stay mapped and readable until that view closes. Meaningful under -race.
//
// The drop is driven by excluding the segment from OpenList rather than unlinking it:
// Windows refuses to remove a file a reader still has mapped, and OpenList retires
// what is missing from the list as RetireReasonWasDeletedFromDisk, which is the same
// close-only generation path an on-disk removal takes.
func TestViewSurvivesConcurrentSegmentRemoval(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true, slotWord)
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, limit, 2*limit, true, slotWord)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	view := sn.View()
	defer view.Close()
	tail, ok := view.BeaconBlocksSegment(limit)
	require.True(t, ok)
	dropped := tail.Src().FileName()

	keep := make([]string, 0, 2)
	for _, f := range sn.SegFileNames(0, 2*limit) {
		if !strings.HasPrefix(f, strings.TrimSuffix(dropped, ".seg")) {
			keep = append(keep, f)
		}
	}
	require.NotEmpty(t, keep, "the first segment must survive the republish")

	var eg errgroup.Group
	eg.Go(func() error {
		return sn.OpenList(keep, false)
	})

	for slot := uint64(limit); slot < limit+2_000; slot++ {
		word, err := tail.Get(slot)
		require.NoError(t, err)
		require.Equal(t, slotWord(slot), word)
	}
	require.NoError(t, eg.Wait())

	word, err := tail.Get(limit)
	require.NoError(t, err)
	require.Equal(t, slotWord(limit), word)

	fresh := sn.View()
	defer fresh.Close()
	require.Len(t, fresh.BeaconBlocks(), 1, "the dropped segment must have left the visible set")
}

// A dump or a merge owns its range while it works, and its .seg lands before its index.
// BuildMissingIndices must leave a claimed range to its owner instead of racing it.
func TestBuildMissingIndicesSkipsClaimedRange(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, false)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)

	// The segment has to be dirty before the claim: openSegments skips a claimed range, so
	// claiming first would keep it out of the walk and never exercise the guard.
	require.NoError(t, sn.OpenFolder())
	require.True(t, sn.TryAcquireRange(snaptype.CaplinEnums.BeaconBlocks, 0, limit))
	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
	require.Empty(t, caplinIdxFiles(t, dirs))

	sn.ReleaseRange(snaptype.CaplinEnums.BeaconBlocks, 0, limit)
	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
	require.Len(t, caplinIdxFiles(t, dirs), 1)

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 1, "a freshly indexed segment must be published")
}

// A corrupt .idx is not a missing one: the strict open rejects it, so the discovery open
// inside BuildMissingIndices has to be optimistic or the node can never repair itself.
func TestBuildMissingIndicesRebuildsCorruptIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true)
	idx := caplinIdxFiles(t, dirs)
	require.Len(t, idx, 1)
	require.NoError(t, os.WriteFile(idx[0], []byte("not an index"), 0o600))

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.Error(t, sn.OpenFolder(), "a strict open must not accept a corrupt index")

	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
	require.NoError(t, sn.OpenFolder())

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 1, "the reindexed segment must be published")
}

// OpenFolder opens every typed segment, as EL's does: a covered segment and one past a gap
// enter the dirty set, and visibility hides them.
func TestOpenFolderOpensEveryBeaconBlocksSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true)
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, 2*limit, true)
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 3*limit, 4*limit, true)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	var dirty int
	sn.WalkDirtySegments(snaptype.CaplinEnums.BeaconBlocks, func(*snapshotsync.DirtySegment) bool {
		dirty++
		return true
	})
	require.Equal(t, 3, dirty)
	require.Equal(t, uint64(2*limit-1), sn.SegmentsMax())

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 1)
}

// Two versions of one range both enter the dirty set, and visibility serves the newer one, as
// for EL.
func TestOpenFolderServesTheNewerVersionOfARange(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, true)
	older := snaptype.BeaconBlocks.FileName(version.V1_0, 0, limit)
	newer := snaptype.BeaconBlocks.FileName(version.ZeroVersion, 0, limit)
	olderPrefix, newerPrefix := strings.SplitN(older, "-", 2)[0]+"-", strings.SplitN(newer, "-", 2)[0]+"-"
	require.NotEqual(t, olderPrefix, newerPrefix)
	files, err := filepath.Glob(filepath.Join(dirs.Snap, newerPrefix+"*beaconblocks*"))
	require.NoError(t, err)
	require.Len(t, files, 2)
	for _, f := range files {
		data, err := os.ReadFile(f)
		require.NoError(t, err)
		name := olderPrefix + strings.TrimPrefix(filepath.Base(f), newerPrefix)
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), data, 0o644))
	}

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	var dirty int
	sn.WalkDirtySegments(snaptype.CaplinEnums.BeaconBlocks, func(*snapshotsync.DirtySegment) bool {
		dirty++
		return true
	})
	require.Equal(t, 2, dirty)

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 1)
	require.Equal(t, newer, view.BeaconBlocks()[0].Src().FileName())
}

func markPendingBeacon(t *testing.T, dirs datadir.Dirs, f snaptype.FileInfo) *snaptype.PrivateBeaconFiles {
	t.Helper()
	require.NoError(t, os.Rename(f.Path, f.Path+".tmp"))
	files, err := snaptype.PreparePrivateSegment(dirs.Snap, f)
	require.NoError(t, err)
	require.NoError(t, files.WritePending(dirs.Snap))
	require.NoError(t, os.Rename(f.Path+".tmp", f.Path))
	return files
}

func TestPrivateBeaconRollbackKeepsOlderVersion(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, version.V1_0, true, slotWord)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	require.EqualValues(t, limit-1, sn.BlocksAvailable())

	f := blocks.FileInfo(dirs.Snap, 0, limit)
	writeEmptyCaplinSegment(t, dirs, blocks, 0, limit, true)
	markPendingBeacon(t, dirs, f)
	blocked := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName+".tmp")
	require.NoError(t, os.MkdirAll(filepath.Join(blocked, "occupied"), 0o700))
	require.ErrorContains(t, sn.OpenFolderWithBeaconFile(&f), "private Caplin marker")
	require.NoError(t, dir.RemoveAll(blocked))
	require.NoError(t, sn.RemoveOverlaps(nil))
	require.EqualValues(t, limit-1, sn.BlocksAvailable())
	view := sn.View()
	defer view.Close()
	s, ok := view.BeaconBlocksSegment(42)
	require.True(t, ok)
	word, err := s.Get(42)
	require.NoError(t, err)
	require.Equal(t, slotWord(42), word)
}

func TestPrivateBeaconRebuildsExactIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	blocks := snaptype.BeaconBlocks
	for _, phase := range []string{"pending", "committed", "legacy", "pending with older segment"} {
		t.Run(phase, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, version.V1_0, true, func(uint64) []byte { return nil })
			if phase != "pending with older segment" {
				require.NoError(t, dir.RemoveFile(filepath.Join(dirs.Snap, blocks.FileName(version.V1_0, 0, limit))))
			}
			f := blocks.FileInfo(dirs.Snap, 0, limit)
			writeCaplinSegment(t, dirs, blocks, 0, limit, false, slotWord)
			if phase == "legacy" {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
			} else {
				files := markPendingBeacon(t, dirs, f)
				if phase == "committed" {
					require.NoError(t, files.FinishPending(dirs.Snap))
				}
			}
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolderOptimistically())
			require.Zero(t, sn.BlocksAvailable())
			require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
			view := sn.View()
			s, ok := view.BeaconBlocksSegment(42)
			require.True(t, ok)
			require.True(t, s.MatchesBeaconFile(&f))
			word, err := s.Get(42)
			require.NoError(t, err)
			require.Equal(t, slotWord(42), word)
			view.Close()
			require.NoError(t, sn.RemoveOverlaps(nil))
			require.NoFileExists(t, filepath.Join(dirs.Snap, blocks.FileName(version.V1_0, 0, limit)))
			require.NoFileExists(t, filepath.Join(dirs.Snap, blocks.IdxFileName(version.V1_0, 0, limit)))
		})
	}
}

func TestPrivateBeaconRecovery(t *testing.T) {
	const n = snaptype.CaplinMergeLimit
	b := snaptype.BeaconBlocks
	for _, mode := range []string{"stale index", "orphan index", "gap", "unverified", "replacement", "committed", "truncated", "cover", "subset", "restore", "acquire", "merge"} {
		t.Run(mode, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			f := b.FileInfo(dirs.Snap, 0, n)
			switch mode {
			case "subset":
				writeCaplinSegment(t, dirs, b, 0, n/2, true, slotWord)
				writeCaplinSegment(t, dirs, b, 0, n, false, slotWord)
				markPendingBeacon(t, dirs, f)
			case "restore":
				writeCaplinSegmentVersion(t, dirs, b, 0, n, version.V1_0, true, slotWord)
				writeCaplinSegment(t, dirs, b, n, 2*n, true, slotWord)
				require.NoError(t, sn.OpenFolder())
				writeCaplinSegment(t, dirs, b, 0, n, false, slotWord)
				markPendingBeacon(t, dirs, f)
				require.Error(t, sn.OpenFolderWithBeaconFile(&f))
				require.NoError(t, sn.OpenFolderOptimistically())
				view := sn.View()
				_, ok := view.BeaconBlocksSegment(42)
				view.Close()
				require.True(t, ok)
			case "acquire":
				writeEmptyCaplinSegment(t, dirs, b, 0, n, false)
				require.NoError(t, sn.OpenFolder())
				require.NoError(t, sn.AcquireForReplacement(f))
				writeCaplinSegment(t, dirs, b, 0, n, true, slotWord)
				markPendingBeacon(t, dirs, f)
				sn.ReleaseRange(b.Enum(), 0, n)
				require.NoError(t, sn.OpenFolderWithBeaconFile(&f))
			case "merge":
				writeCaplinSegment(t, dirs, b, 0, n, true, slotWord)
				writeCaplinSegment(t, dirs, b, n, 2*n, true, slotWord)
				pending := b.FileInfo(dirs.Snap, n, 2*n)
				markPendingBeacon(t, dirs, pending)
				require.NoError(t, sn.OpenFolder())
				merger := snapshotsync.NewMerger(dirs.Tmp, 1, log.LvlDebug, nil, &chain.Config{}, log.New())
				require.NoError(t, merger.Merge(t.Context(), &sn.BaseRoSnapshots, []snaptype.Type{b}, []snapshotsync.Range{snapshotsync.NewRange(0, 2*n)}, dirs.Snap, true, nil, nil))
				require.FileExists(t, pending.Path)
				require.NoError(t, sn.OpenFolder())
				require.EqualValues(t, 2*n-1, sn.BlocksAvailable())
				return
			case "orphan index":
				writeCaplinSegment(t, dirs, b, 0, n, true, slotWord)
				name := b.IdxFileName(f.Version.BumpMinor(), 0, n)
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), nil, 0o600))
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
			case "gap", "unverified":
				writeCaplinSegment(t, dirs, b, 0, n, true, slotWord)
				writeCaplinSegment(t, dirs, b, 2*n, 3*n, false, slotWord)
				tail := b.FileInfo(dirs.Snap, 2*n, 3*n)
				if mode == "unverified" {
					markPendingBeacon(t, dirs, f)
					require.NoError(t, dir.RemoveFile(f.Path))
				} else {
					markPendingBeacon(t, dirs, tail)
				}
				require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
				require.FileExists(t, filepath.Join(dirs.Snap, b.IdxFileName(tail.Version, 2*n, 3*n)))
				if mode == "unverified" {
					require.Zero(t, sn.BlocksAvailable())
					return
				}
				require.EqualValues(t, n-1, sn.BlocksAvailable())
			case "replacement":
				writeCaplinSegmentVersion(t, dirs, b, 0, n, version.V1_0, true, slotWord)
				require.NoError(t, sn.OpenFolder())
				writeCaplinSegment(t, dirs, b, 0, n, false, slotWord)
				markPendingBeacon(t, dirs, f)
				require.Error(t, sn.OpenFolderWithBeaconFile(&f))
				require.EqualValues(t, n-1, sn.BlocksAvailable())
			case "stale index":
				writeEmptyCaplinSegment(t, dirs, b, 0, n, true)
				writeCaplinSegment(t, dirs, b, 0, n, false, slotWord)
				markPendingBeacon(t, dirs, f)
				require.NoError(t, sn.OpenFolderOptimistically())
				require.Zero(t, sn.BlocksAvailable())
			case "committed", "truncated", "cover":
				writeCaplinSegment(t, dirs, b, 0, n, true, slotWord)
				files := markPendingBeacon(t, dirs, f)
				if mode == "committed" {
					require.NoError(t, files.FinishPending(dirs.Snap))
					writeEmptyCaplinSegment(t, dirs, b, 0, 2*n, true)
				} else {
					writeCaplinSegment(t, dirs, b, 0, 2*n, true, slotWord)
					if mode == "truncated" {
						path := b.FileInfo(dirs.Snap, 0, 2*n).Path
						info, err := os.Stat(path)
						require.NoError(t, err)
						require.NoError(t, os.Truncate(path, info.Size()-1))
						require.Error(t, sn.OpenFolderOptimistically())
						return
					}
				}
			}
			require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
			require.NoError(t, sn.RemoveOverlaps(nil))
			segment, ok, closeSegment := sn.ViewSingleFile(b, 42)
			defer closeSegment()
			require.True(t, ok)
			if mode == "cover" {
				require.EqualValues(t, 2*n, segment.To())
			} else {
				require.FileExists(t, f.Path)
				require.True(t, segment.MatchesBeaconFile(&f))
			}
			word, err := segment.Get(42)
			require.NoError(t, err)
			require.Equal(t, slotWord(42), word)
		})
	}
}

func TestPrivateMarkerRejectsStaleCoverIndex(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	writeEmptyCaplinSegment(t, dirs, blocks, 0, limit, true)
	markPendingBeacon(t, dirs, blocks.FileInfo(dirs.Snap, 0, limit))
	writeEmptyCaplinSegment(t, dirs, blocks, 0, 2*limit, true)
	writeCaplinSegment(t, dirs, blocks, 0, 2*limit, false, func(slot uint64) []byte {
		if slot == limit+1 {
			return slotWord(slot)
		}
		return nil
	})
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.ErrorContains(t, sn.OpenFolder(), "not active")
	require.Zero(t, sn.BlocksAvailable())
	require.NoError(t, dir.RemoveFile(blocks.FileInfo(dirs.Snap, 0, limit).Path))
	require.NoError(t, sn.OpenFolder())
	require.Zero(t, sn.BlocksAvailable())
}

func TestPrivateMarkerRecoversMissingIndexBeforePendingRange(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	writeEmptyCaplinSegment(t, dirs, blocks, 0, limit, true)
	writeEmptyCaplinSegment(t, dirs, blocks, limit, 2*limit, false)
	writeEmptyCaplinSegment(t, dirs, blocks, 2*limit, 3*limit, true)
	pending := blocks.FileInfo(dirs.Snap, 2*limit, 3*limit)
	markPendingBeacon(t, dirs, pending)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolderOptimistically())
	require.EqualValues(t, limit-1, sn.BlocksAvailable())
	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
	require.EqualValues(t, 3*limit-1, sn.BlocksAvailable())
	require.Contains(t, sn.Files(), pending.Name())
}

func TestPrivateMarkerPreservesVersionGate(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
	writeCaplinSegment(t, dirs, blocks, 0, limit, true, slotWord)
	writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, version.V2_0, false, slotWord)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	panicValue := recoverPanic(func() { _ = sn.OpenFolder() })
	require.Contains(t, fmt.Sprint(panicValue), blocks.FileName(version.V2_0, 0, limit))
}

func TestUnverifiedPrivateMarkerPreservesVersionGate(t *testing.T) {
	for _, opener := range caplinOpeners {
		t.Run(opener.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			blocks := snaptype.BeaconBlocks
			const limit = snaptype.CaplinMergeLimit
			writeCaplinSegment(t, dirs, blocks, 0, limit, false, slotWord)
			pending := blocks.FileInfo(dirs.Snap, 0, limit)
			markPendingBeacon(t, dirs, pending)
			require.NoError(t, dir.RemoveFile(pending.Path))
			writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, version.V2_0, false, slotWord)
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			name := blocks.FileName(version.V2_0, 0, limit)
			panicValue := recoverPanic(func() { _ = opener.open(sn, name) })
			require.Contains(t, fmt.Sprint(panicValue), name)
		})
	}
}

func TestPrivateMarkerAllowsPublishedVersions(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	writeCaplinSegment(t, dirs, blocks, 0, limit, true, slotWord)
	newer := blocks.Versions().Current.BumpMinor()
	writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, newer, true, slotWord)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), fmt.Appendf(nil, "private\n%d\n", limit), 0o600))
	writeCaplinSegment(t, dirs, blocks, limit, 2*limit, true, slotWord)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	view := sn.View()
	defer view.Close()
	require.Len(t, view.BeaconBlocks(), 2)
	require.Equal(t, blocks.FileName(newer, 0, limit), view.BeaconBlocks()[0].Src().FileName())
}

func TestCaplinKeepsBlobIndexAfterGap(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	for _, r := range [][2]uint64{{0, 10_000}, {20_000, 30_000}, {20_000, 40_000}} {
		writeEmptyBlobSidecarsSegment(t, dirs, r[0], r[1])
	}
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	var dropped []string
	require.NoError(t, sn.RemoveOverlaps(func(names []string) error {
		dropped = append(dropped, names...)
		return nil
	}))
	require.Empty(t, dropped)
}

func TestArchiveKeepsIndexedBeaconVersionUntilReplacementIsReady(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	f := blocks.FileInfo(dirs.Snap, 0, limit)
	newer := f.Version.BumpMinor()
	writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, newer, false, func(uint64) []byte { return nil })
	writeCaplinSegment(t, dirs, blocks, 0, limit, true, slotWord)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	require.NoError(t, sn.RemoveOverlaps(nil))
	view := sn.View()
	segment, ok := view.BeaconBlocksSegment(42)
	require.True(t, ok)
	word, err := segment.Get(42)
	require.NoError(t, err)
	require.Equal(t, slotWord(42), word)
	require.True(t, segment.MatchesBeaconFile(&f))
	view.Close()
	require.FileExists(t, f.Path)
	idx := filepath.Join(dirs.Snap, blocks.IdxFileName(f.Version, 0, limit))
	require.FileExists(t, idx)

	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
	require.NoError(t, sn.RemoveOverlaps(nil))
	require.NoFileExists(t, f.Path)
	require.NoFileExists(t, idx)
	view = sn.View()
	defer view.Close()
	segment, ok = view.BeaconBlocksSegment(42)
	require.True(t, ok)
	require.Equal(t, blocks.FileName(newer, 0, limit), segment.Src().FileName())
	require.Equal(t, blocks.IdxFileName(newer, 0, limit), segment.Src().Index().FileName())
}

func TestCaplinIndexesWithOlderVersion(t *testing.T) {
	const n = snaptype.CaplinMergeLimit
	b := snaptype.BeaconBlocks
	for _, private := range []bool{false, true} {
		t.Run(fmt.Sprintf("private_%t", private), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinSegmentVersion(t, dirs, b, 0, n, version.V1_0, true, slotWord)
			writeCaplinSegment(t, dirs, b, 0, n, private, slotWord)
			if private {
				files := markPendingBeacon(t, dirs, b.FileInfo(dirs.Snap, 0, n))
				require.NoError(t, files.FinishPending(dirs.Snap))
			} else {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, b.IdxFileName(version.V1_0, 0, n)), []byte("bad"), 0o600))
			}
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
			require.EqualValues(t, n-1, sn.BlocksAvailable())
			if private {
				sn.WalkDirtySegments(b.Enum(), func(s *snapshotsync.DirtySegment) bool {
					require.True(t, s.IsIndexed(), s.FileName())
					return true
				})
			}
		})
	}
}

func TestCaplinRebuildsIndexFromAnotherVersion(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, typ := range snaptype.CaplinSnapshotTypes {
		t.Run(typ.Name(), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			v := typ.Versions().Current
			newer := v.BumpMinor()
			writeCaplinSegmentVersion(t, dirs, typ, 0, limit, newer, true, slotWord)
			writeEmptyCaplinSegment(t, dirs, typ, 0, limit, false)
			require.NoError(t, os.Rename(filepath.Join(dirs.Snap, typ.IdxFileName(newer, 0, limit)), filepath.Join(dirs.Snap, typ.IdxFileName(v, 0, limit))))
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())
			require.Empty(t, sn.Files())
			require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))
			segment, ok, closeSegment := sn.ViewSingleFile(typ, 42)
			defer closeSegment()
			require.True(t, ok)
			word, err := segment.Get(42)
			require.NoError(t, err)
			require.Equal(t, slotWord(42), word)
		})
	}
}

func TestBlobIndexMatchesVisibleSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	blobs := snaptype.BlobSidecars
	f := blobs.FileInfo(dirs.Snap, 0, limit)
	writeCaplinSegmentVersion(t, dirs, blobs, 0, limit, f.Version.BumpMinor(), false, func(uint64) []byte { return nil })
	writeCaplinSegment(t, dirs, blobs, 0, limit, true, slotWord)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	segment, ok, closeSegment := sn.ViewSingleFile(blobs, 42)
	defer closeSegment()
	require.True(t, ok)
	require.Equal(t, f.Name(), segment.Src().FileName())
	word, err := segment.Get(42)
	require.NoError(t, err)
	require.Equal(t, slotWord(42), word)
}

func TestBeaconIndexUsesRequestedSegment(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blocks := snaptype.BeaconBlocks
	const limit = snaptype.CaplinMergeLimit
	f := blocks.FileInfo(dirs.Snap, 0, limit)
	writeCaplinSegmentVersion(t, dirs, blocks, 0, limit, f.Version.BumpMinor(), false, func(uint64) []byte { return nil })
	writeCaplinSegment(t, dirs, blocks, 0, limit, true, slotWord)
	index, err := recsplit.OpenIndex(filepath.Join(dirs.Snap, blocks.IdxFileName(f.Version, 0, limit)))
	require.NoError(t, err)
	defer index.Close()
	d, err := seg.NewDecompressor(f.Path)
	require.NoError(t, err)
	defer d.Close()
	_, offset := d.MakeGetter().Next(nil)
	require.Equal(t, offset, index.OrdinalLookup(1))
}

func caplinIdxFiles(t *testing.T, dirs datadir.Dirs) []string {
	t.Helper()
	idx, err := filepath.Glob(filepath.Join(dirs.Snap, "*beaconblocks*.idx"))
	require.NoError(t, err)
	return idx
}

// The antiquary and the history-download stage both call OpenFolder on the same
// CaplinSnapshots, so publishing must happen while dirtyLock is still held —
// recalcVisibleFiles walks the dirty btree a concurrent OpenList is mutating.
// Meaningful under -race.
func TestOpenListDirtyLockRace(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeEmptyBlobSidecarsSegment(t, dirs, 0, snaptype.CaplinMergeLimit)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	files, err := snapshotsync.AllTypedSegments(dirs.Snap, sn.Types())
	require.NoError(t, err)
	require.NotEmpty(t, files)
	list := make([]string, 0, len(files))
	for i := range files {
		_, fName := filepath.Split(files[i].Path)
		list = append(list, fName)
	}

	// One caller sees the segment, the other does not — the same divergence two
	// concurrent folder scans hit while the antiquary is dumping a new file.
	var eg errgroup.Group
	for _, l := range [][]string{list, nil} {
		eg.Go(func() error {
			for range 50 {
				if err := sn.OpenList(l, true); err != nil {
					return err
				}
			}
			return nil
		})
	}
	require.NoError(t, eg.Wait())
}

func TestIndexMissedConcurrentWithOpenFolder(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, false)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	files, err := snapshotsync.AllTypedSegments(dirs.Snap, sn.Types())
	require.NoError(t, err)
	list := make([]string, 0, len(files))
	for i := range files {
		_, fName := filepath.Split(files[i].Path)
		list = append(list, fName)
	}
	require.NoError(t, sn.OpenList(list, true))

	var eg errgroup.Group
	eg.Go(func() error {
		return sn.IndexMissed(t.Context(), "caplin", dirs.Tmp, nil, log.New())
	})
	eg.Go(func() error {
		for range 200 {
			_ = sn.OpenFolder()
		}
		return nil
	})
	require.NoError(t, eg.Wait())
}

func TestCaplinBuildMissingIndicesIndexesPastGap(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit

	dirs := datadir.New(t.TempDir())
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, limit, false)
	writeEmptyCaplinSegment(t, dirs, snaptype.BeaconBlocks, 2*limit, 3*limit, false)

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet", ProduceE2: true}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.BuildMissingIndices(t.Context(), log.New()))

	require.Len(t, caplinIdxFiles(t, dirs), 2)
	require.Equal(t, uint64(limit-1), sn.SegmentsMax())
}

// Without a count from the blocks, a slot whose count row is missing from the blob store
// reads as blobless and freezes as an empty entry.
func TestDumpBlobSidecarsRangeRequiresBlobCount(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())

	err := DumpBlobSidecarsRange(t.Context(), db, store, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, nil, log.LvlDebug, log.New())
	require.ErrorContains(t, err, "blob count")

	written, err := filepath.Glob(filepath.Join(dirs.Snap, "*blobsidecars*"))
	require.NoError(t, err)
	require.Empty(t, written)
}

// A slot outside every frozen block segment reads as no block, the same as an empty slot, so
// counting it as blobless would freeze a hole wherever the blob store is pruned.
func TestBlobCountFromBlocksRejectsSlotsWithoutBlockSegment(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 20_000, 30_000, true, func(uint64) []byte { return nil })
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	require.Equal(t, uint64(30_000), sn.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum()))

	blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &clparams.MainnetBeaconConfig))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		n, _, err := blobCount(tx, 25_000)
		require.NoError(t, err, "an empty slot inside a frozen block segment is blobless")
		require.Zero(t, n)
		return nil
	}))

	store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	err := DumpBlobSidecarsRange(t.Context(), db, store, 10_000, 20_000, 0, dirs, 1, blobCount, log.LvlDebug, log.New())
	require.ErrorContains(t, err, "no frozen beacon block segment")
}

func TestOpenBeaconBlocksIgnoresDamagedBlobSegments(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 20_000, 30_000, true, func(uint64) []byte { return nil })
	blobSeg := snaptype.BlobSidecars.FileName(version.ZeroVersion, 20_000, 30_000)
	blobIdx := snaptype.IdxFileName(version.V1_1, 20_000, 30_000, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
	for _, name := range []string{blobSeg, blobIdx} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), bytes.Repeat([]byte{0xff}, 31), 0o644))
	}

	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenBeaconBlocks())
	require.Equal(t, uint64(30_000), sn.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum()))
	require.Zero(t, sn.VisibleSegmentsMaxTo(snaptype.BlobSidecars.Enum()))
}

func TestRemoveBlobIndexAndTorrents(t *testing.T) {
	dirs := datadir.New(filepath.Join(t.TempDir(), "dd[1]"))
	idx := func(v version.Version, from, to uint64) string {
		return snaptype.IdxFileName(v, from, to, snaptype.CaplinIndexes.BlobSidecarSlot.Name)
	}
	seg := snaptype.BlobSidecars.FileName(version.V1_1, 30_000, 40_000)
	removed := []string{seg + ".torrent", idx(version.V1_1, 30_000, 40_000), idx(version.V1_1, 30_000, 40_000) + ".torrent", idx(version.V1_0, 30_000, 40_000)}
	kept := []string{
		seg,
		snaptype.BlobSidecars.FileName(version.V1_1, 40_000, 50_000) + ".torrent",
		idx(version.V1_1, 40_000, 50_000),
		snaptype.BeaconBlocks.FileName(version.V1_1, 30_000, 40_000) + ".torrent",
	}
	for _, name := range append(removed, kept...) {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{1}, 0o644))
	}

	require.NoError(t, removeBlobIndexAndTorrents(dirs.Snap, 30_000, 40_000))

	entries, err := os.ReadDir(dirs.Snap)
	require.NoError(t, err)
	var left []string
	for _, e := range entries {
		if !e.IsDir() {
			left = append(left, e.Name())
		}
	}
	require.ElementsMatch(t, kept, left)
}

func TestRetireBlobsBelowDropsSegmentsUnderTheFloor(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name        string
		floor       uint64
		wantRetired int
		wantFirst   uint64
	}{
		{name: "zero floor keeps everything", floor: 0, wantRetired: 0, wantFirst: 0},
		{name: "floor inside the first segment keeps it", floor: limit - 1, wantRetired: 0, wantFirst: 0},
		{name: "floor at a segment end retires it", floor: limit, wantRetired: 1, wantFirst: limit},
		{name: "floor inside the second segment", floor: limit + 1, wantRetired: 1, wantFirst: limit},
		{name: "floor past the tip keeps the newest segment", floor: 10 * limit, wantRetired: 2, wantFirst: 2 * limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for i := range uint64(3) {
				writeEmptyBlobSidecarsSegment(t, dirs, i*limit, (i+1)*limit)
			}
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())

			var deleted []string
			_, err := sn.RetireBlobsBelow(tc.floor, func(paths []string) error {
				deleted = append(deleted, paths...)
				return nil
			})
			require.NoError(t, err)

			view := sn.View()
			defer view.Close()
			segs := view.BlobSidecars()
			require.Len(t, segs, 3-tc.wantRetired)
			require.Equal(t, tc.wantFirst, segs[0].From())
			require.Equal(t, uint64(3*limit), sn.FrozenBlobs())
			if tc.wantRetired == 0 {
				require.Empty(t, deleted)
			} else {
				require.NotEmpty(t, deleted)
				for _, path := range deleted {
					require.False(t, strings.Contains(filepath.Base(path), "beaconblocks"))
				}
			}
		})
	}
}

func TestRetireBlobsBelowWaitsForOverlapCleanup(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	writeEmptyBlobSidecarsSegment(t, dirs, 0, limit)
	writeEmptyBlobSidecarsSegment(t, dirs, limit, 2*limit)
	writeEmptyBlobSidecarsSegment(t, dirs, 0, 2*limit)
	writeEmptyBlobSidecarsSegment(t, dirs, 2*limit, 3*limit)
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &clparams.MainnetBeaconConfig, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	retired, err := sn.RetireBlobsBelow(10*limit, func([]string) error {
		t.Fatal("no file may be handed to the seeder while superseded segments remain")
		return nil
	})
	require.NoError(t, err)
	require.False(t, retired)
	require.Equal(t, uint64(3*limit), sn.FrozenBlobs())
}

func TestBlobCountFromBlocksFollowsTheChildsPayloadStatus(t *testing.T) {
	const slot = 7
	const unfrozen = snaptype.CaplinMergeLimit + 1
	epochEnd := func(slot uint64) uint64 { return slot/32*32 + 31 }
	for _, tc := range []struct {
		name      string
		onChain   bool
		stored    bool
		childSlot uint64
		childRoot common.Hash
		finalized uint64
		parent    common.Hash
		expected  uint64
		err       string
	}{
		{"payload skipped", false, false, slot + 3, common.Hash{}, 0, common.Hash{}, 0, ""},
		{"payload skipped, its blobs stored", false, true, slot + 3, common.Hash{}, 0, common.Hash{}, 0, ""},
		{"payload on chain", true, false, slot + 3, common.Hash{}, 0, common.Hash{}, 2, "blob storage count mismatch at slot 7"},
		{"payload skipped by a block that is not canonical", false, true, slot + 3, common.Hash{0xee}, 0, common.Hash{}, 0, "block at slot 10 is not canonical"},
		{"payload skipped by a finalized child not frozen yet", false, true, unfrozen, common.Hash{}, epochEnd(unfrozen + 32), common.Hash{}, 0, ""},
		{"payload skipped by a child after the finalized checkpoint", false, true, unfrozen, common.Hash{}, epochEnd(unfrozen), common.Hash{}, 2, ""},
		{"next block builds on another parent", false, true, slot + 3, common.Hash{}, 0, common.Hash{0xaa}, 2, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := clparams.MainnetBeaconConfig
			cfg.GloasForkEpoch = 0
			block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
			block.Block.Slot = slot
			bid := block.Block.Body.GetSignedExecutionPayloadBid().Message
			bid.BlockHash = common.Hash{0x01}
			for range 2 {
				block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			child := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
			child.Block.Slot = tc.childSlot
			child.Block.ParentRoot = root
			if tc.parent != (common.Hash{}) {
				child.Block.ParentRoot = tc.parent
			}
			child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0x02}
			if tc.onChain {
				child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = bid.BlockHash
			}

			dirs := datadir.New(t.TempDir())
			writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(s uint64) []byte {
				switch s {
				case slot:
					return blockSnapshotWord(t, block)
				case tc.childSlot:
					return blockSnapshotWord(t, child)
				}
				return nil
			})
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			childRoot, err := child.Block.HashSSZ()
			require.NoError(t, err)
			if tc.childRoot != (common.Hash{}) {
				childRoot = tc.childRoot
			}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
				require.NoError(t, beacon_indicies.WriteHighestFinalized(tx, tc.finalized))
				if tc.childSlot < snaptype.CaplinMergeLimit {
					return beacon_indicies.MarkRootCanonical(tx, tc.childSlot, childRoot)
				}
				return beacon_indicies.WriteBeaconBlockAndIndicies(tx, child, true)
			}))

			blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &cfg))
			var n uint64
			var skipped bool
			err = db.View(t.Context(), func(tx kv.Tx) (err error) {
				n, skipped, err = blobCount(tx, slot)
				return err
			})
			if tc.childRoot != (common.Hash{}) {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected, n)
			require.Equal(t, tc.expected == 0, skipped)

			store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
			if tc.stored {
				require.NoError(t, store.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{blobSidecar(slot, 0), blobSidecar(slot, 1)}))
			}
			err = DumpBlobSidecarsRange(t.Context(), db, store, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, blobCount, log.LvlDebug, log.New())
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expected > 0, len(dumpedBlobWord(t, dirs, slot)) > 0)
		})
	}
}

func dumpedBlobWord(t *testing.T, dirs datadir.Dirs, slot uint64) []byte {
	t.Helper()
	f, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BlobSidecars.FileName(version.ZeroVersion, 0, snaptype.CaplinMergeLimit))
	require.True(t, ok)
	d, err := seg.NewDecompressor(f.Path)
	require.NoError(t, err)
	defer d.Close()
	g := d.MakeGetter()
	for range slot {
		g.Skip()
	}
	word, _ := g.Next(nil)
	return word
}

func TestDumpBlobSidecarsRangeStopsWhenTheFrozenWordIsNotTheCanonicalBlock(t *testing.T) {
	const slot = 7
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0x01}
	for range 2 {
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	child.Block.Slot = slot + 1
	child.Block.ParentRoot = root
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0x02}
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)
	other := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	other.Block.Slot = slot - 1
	otherRoot, err := other.Block.HashSSZ()
	require.NoError(t, err)
	gloasOther := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	gloasOther.Block.Slot = slot - 1
	for range 2 {
		gloasOther.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	gloasOtherRoot, err := gloasOther.Block.HashSSZ()
	require.NoError(t, err)
	blobless := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	blobless.Block.Slot = slot
	blobless.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{0x01}})
	deneb := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	deneb.Block.Slot = slot
	deneb.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{0x01}})
	for range 2 {
		deneb.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	denebRoot, err := deneb.Block.HashSSZ()
	require.NoError(t, err)
	denebBodyRoot, err := deneb.Block.Body.HashSSZ()
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		word      []byte
		canonical common.Hash
		stored    bool
		err       string
	}{
		{"canonical block missing from the beacon segment", nil, root, true, "canonical block at slot 7 is missing"},
		{"canonical block missing from the beacon segment without stored commitments", nil, root, false, "canonical block at slot 7 is missing"},
		{"frozen block not canonical at its slot", blockSnapshotWord(t, block), common.Hash{0xee}, true, "block at slot 7 is not canonical"},
		{"frozen block of another slot", blockSnapshotWord(t, other), otherRoot, true, "blob storage count mismatch at slot 7: 0 != 2"},
		{"frozen Gloas block of another slot, canonical by root", blockSnapshotWord(t, gloasOther), gloasOtherRoot, true, "block at slot 7 is not canonical"},
		{"frozen blobless Deneb block not canonical at its slot", blockSnapshotWord(t, blobless), common.Hash{0xee}, true, "blob storage count mismatch at slot 7: 0 != 2"},
		{"frozen Deneb word whose body lost its commitments", withBodyRoot(t, blockSnapshotWord(t, blobless), denebBodyRoot), denebRoot, true, "blob storage count mismatch at slot 7: 0 != 2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(s uint64) []byte {
				switch {
				case s == slot:
					return tc.word
				case s == slot+1:
					return blockSnapshotWord(t, child)
				}
				return nil
			})
			sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
			t.Cleanup(sn.Close)
			require.NoError(t, sn.OpenFolder())

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, tc.canonical))
				return beacon_indicies.MarkRootCanonical(tx, slot+1, childRoot)
			}))
			store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
			if tc.stored {
				require.NoError(t, store.WriteBlobSidecars(t.Context(), tc.canonical, []*cltypes.BlobSidecar{blobSidecar(slot, 0), blobSidecar(slot, 1)}))
			} else {
				count, countErr := store.KzgCommitmentsCount(t.Context(), tc.canonical)
				require.NoError(t, countErr)
				require.Zero(t, count)
			}

			blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &cfg))
			err := DumpBlobSidecarsRange(t.Context(), db, store, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, blobCount, log.LvlDebug, log.New())
			require.ErrorContains(t, err, tc.err)
			require.NoFileExists(t, filepath.Join(dirs.Snap, snaptype.BlobSidecars.FileName(version.ZeroVersion, 0, snaptype.CaplinMergeLimit)))
		})
	}
}

func withBodyRoot(t *testing.T, word []byte, bodyRoot common.Hash) []byte {
	t.Helper()
	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	raw, err := dec.DecodeAll(word, nil)
	dec.Close()
	require.NoError(t, err)
	copy(raw[1:1+len(bodyRoot)], bodyRoot[:])
	var b bytes.Buffer
	enc, err := zstd.NewWriter(&b)
	require.NoError(t, err)
	_, err = enc.Write(raw)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	return b.Bytes()
}

func TestBlobCountFromBlocksStopsOnCancel(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(uint64) []byte { return nil })
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	blobCount := BlobCountFromBlocks(ctx, sn, NewBeaconSnapshotReader(sn, nil, &cfg))
	err := db.View(t.Context(), func(tx kv.Tx) error {
		_, _, err := blobCount(tx, 7)
		return err
	})
	require.ErrorIs(t, err, context.Canceled)
}

func TestBlobCountFromBlocksDumpsACanonicalDenebBlockWithTransactions(t *testing.T) {
	const slot = 7
	cfg := clparams.MainnetBeaconConfig
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{0x01, 0x02}})
	for range 2 {
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	blobless := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	blobless.Block.Slot = slot + 1
	blobless.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions([][]byte{{0x03}})
	blobLessRoot, err := blobless.Block.HashSSZ()
	require.NoError(t, err)

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(s uint64) []byte {
		switch s {
		case slot:
			return blockSnapshotWord(t, block)
		case slot + 1:
			return blockSnapshotWord(t, blobless)
		}
		return nil
	})
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot+1, blobLessRoot))
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
	store := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	require.NoError(t, store.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{blobSidecar(slot, 0), blobSidecar(slot, 1)}))

	blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &cfg))
	require.NoError(t, DumpBlobSidecarsRange(t.Context(), db, store, 0, snaptype.CaplinMergeLimit, 0, dirs, 1, blobCount, log.LvlDebug, log.New()))
	require.NotEmpty(t, dumpedBlobWord(t, dirs, slot))
	require.Empty(t, dumpedBlobWord(t, dirs, slot+1))
}

func TestBlobCountFromBlocksRejectsAPreGloasChildOfAGloasBlock(t *testing.T) {
	const slot = 7
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	for range 2 {
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	child.Block.Slot = slot + 1
	child.Block.ParentRoot = root

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(s uint64) []byte {
		switch s {
		case slot:
			return blockSnapshotWord(t, block)
		case slot + 1:
			return blockSnapshotWord(t, child)
		}
		return nil
	})
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))

	blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &cfg))
	require.NotPanics(t, func() {
		err = db.View(t.Context(), func(tx kv.Tx) error {
			_, _, countErr := blobCount(tx, slot)
			return countErr
		})
	})
	require.ErrorContains(t, err, "block at slot 8: pre-Gloas block after a Gloas block")
}

func TestBlobCountFromBlocksRejectsMissingCanonicalChild(t *testing.T) {
	const slot = 7
	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 0
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0x01}
	for range 2 {
		block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	}
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	child := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
	child.Block.Slot = slot + 2
	child.Block.ParentRoot = root
	child.Block.Body.GetSignedExecutionPayloadBid().Message.ParentBlockHash = common.Hash{0x02}
	childRoot, err := child.Block.HashSSZ()
	require.NoError(t, err)

	dirs := datadir.New(t.TempDir())
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(s uint64) []byte {
		switch s {
		case slot:
			return blockSnapshotWord(t, block)
		case slot + 2:
			return blockSnapshotWord(t, child)
		}
		return nil
	})
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot+1, common.Hash{0xaa}))
		return beacon_indicies.MarkRootCanonical(tx, slot+2, childRoot)
	}))

	blobCount := BlobCountFromBlocks(t.Context(), sn, NewBeaconSnapshotReader(sn, nil, &cfg))
	err = db.View(t.Context(), func(tx kv.Tx) error {
		_, _, countErr := blobCount(tx, slot)
		return countErr
	})
	require.ErrorContains(t, err, "canonical block at slot 8 is missing")
}

func writeGloasGenesis(t *testing.T) (kv.RwDB, *cltypes.SignedBeaconBlock, common.Hash) {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	genesis := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	genesis.Block.StateRoot = common.Hash{1}
	root, err := genesis.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, genesis, true)
	}))
	return db, genesis, root
}

func writeGloasGenesisSegment(t *testing.T, dirs datadir.Dirs, genesis *cltypes.SignedBeaconBlock) {
	t.Helper()
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, 0, snaptype.CaplinMergeLimit, true, func(slot uint64) []byte {
		if slot == 0 {
			return blockSnapshotWord(t, genesis)
		}
		return nil
	})
}

func TestGenesisBlockIsReadFromTheDBWithoutSnapshots(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	db, genesis, root := writeGloasGenesis(t)

	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	require.Zero(t, snapshots.BlocksAvailable())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, cfg)

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		header, err := reader.ReadHeaderByRoot(t.Context(), tx, root)
		require.NoError(t, err)
		require.NotNil(t, header, "header by root")
		require.Equal(t, genesis.Block.StateRoot, header.Header.Root)

		bySlot, err := reader.ReadBlockBySlot(t.Context(), tx, 0)
		require.NoError(t, err)
		require.NotNil(t, bySlot, "block by slot")

		stored, err := reader.ReadBeaconBlockBodyBySlot(t.Context(), tx, 0)
		require.NoError(t, err)
		require.NotNil(t, stored, "stored block by slot")

		byRoot, err := reader.ReadBlockByRoot(t.Context(), tx, root)
		require.NoError(t, err)
		require.NotNil(t, byRoot, "block by root")
		return nil
	}))
}

func TestGenesisBlockIsReadFromTheSegmentWhenFrozen(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	genesis := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
	genesis.Block.StateRoot = common.Hash{1}
	dirs := datadir.New(t.TempDir())
	writeGloasGenesisSegment(t, dirs, genesis)
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, cfg)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		block, err := reader.ReadBlockBySlot(t.Context(), tx, 0)
		require.NoError(t, err)
		require.NotNil(t, block, "the DB is empty, so the block must come from the segment")
		require.Equal(t, genesis.Block.StateRoot, block.Block.StateRoot)
		return nil
	}))
}

func TestReadBlockBySlotWithCoverage(t *testing.T) {
	const from = snaptype.CaplinMergeLimit
	stored := rangeBlock(from + 5)
	reader, db := readerWithBeaconSegment(t, from, stored)
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	for slot, want := range map[uint64]bool{
		0:                                    false,
		from - 1:                             false,
		from:                                 true,
		from + 5:                             true,
		from + snaptype.CaplinMergeLimit - 1: true,
		from + snaptype.CaplinMergeLimit:     false,
	} {
		block, frozen, err := reader.ReadBlockBySlotWithCoverage(t.Context(), tx, slot)
		require.NoError(t, err)
		require.Equal(t, want, frozen, "slot %d", slot)
		require.Equal(t, slot == stored.Block.Slot, block != nil, "slot %d", slot)

		header, err := reader.ReadFrozenHeaderBySlot(slot)
		require.NoError(t, err)
		if block == nil {
			require.Nil(t, header, "slot %d", slot)
			continue
		}
		wantRoot, err := stored.Block.HashSSZ()
		require.NoError(t, err)
		root, err := header.Header.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, common.Hash(wantRoot), common.Hash(root))
	}
}

func TestSnapshotReadsAfterTheIndexEnd(t *testing.T) {
	const indexed = 1000
	cfg := &clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	for _, segment := range []snaptype.Type{snaptype.BeaconBlocks, snaptype.BlobSidecars} {
		writeCaplinSegment(t, dirs, segment, 0, indexed, true, func(uint64) []byte { return nil })
	}
	files, err := filepath.Glob(filepath.Join(dirs.Snap, "*-000000-000001-*"))
	require.NoError(t, err)
	require.Len(t, files, 4)
	for _, file := range files {
		require.NoError(t, os.Rename(file, strings.Replace(file, "-000001-", "-000010-", 1)))
	}
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	require.Equal(t, uint64(snaptype.CaplinMergeLimit-1), snapshots.BlocksAvailable())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, cfg)

	for name, read := range map[string]func(slot uint64) (found bool, err error){
		"header": func(slot uint64) (bool, error) {
			header, err := reader.ReadFrozenHeaderBySlot(slot)
			return header != nil, err
		},
		"block body": func(slot uint64) (bool, error) {
			block, err := snapshots.ReadFrozenBeaconBlockBodyForIntegrity(slot)
			return block != nil, err
		},
		"blob sidecars": func(slot uint64) (bool, error) {
			sidecars, err := snapshots.ReadBlobSidecars(slot)
			return sidecars != nil, err
		},
	} {
		t.Run(name, func(t *testing.T) {
			found, err := read(indexed - 1)
			require.NoError(t, err)
			require.False(t, found)
			_, err = read(indexed)
			require.ErrorContains(t, err, "slot 1000 is at or after the index end 1000")
		})
	}
}

func TestReadBlockBySlotWithoutTransactionReturnsError(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	snapshots := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, datadir.New(t.TempDir()), log.New())
	t.Cleanup(snapshots.Close)
	require.NoError(t, snapshots.OpenFolder())
	reader := NewBeaconSnapshotReader(snapshots, unavailableExecutionBlockReader{}, cfg)

	var err error
	require.NotPanics(t, func() {
		_, err = reader.ReadBlockBySlot(t.Context(), nil, 0)
	})
	require.EqualError(t, err, "no mdbx transaction provided for slot 0")
}

type snapshotChangeTx struct {
	kv.Tx
	table  string
	change func() error
}

func (tx snapshotChangeTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == tx.table {
		if err := tx.change(); err != nil {
			return nil, err
		}
	}
	return tx.Tx.GetOne(table, key)
}

func TestGenesisReadsKeepPinnedView(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	db, genesis, root := writeGloasGenesis(t)

	dirs := datadir.New(t.TempDir())
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	writeGloasGenesisSegment(t, dirs, genesis)
	require.Zero(t, sn.BlocksAvailable())
	reader := NewBeaconSnapshotReader(sn, unavailableExecutionBlockReader{}, cfg)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		publish := snapshotChangeTx{Tx: tx, table: kv.BlockRootToSlot, change: sn.OpenFolder}
		block, err := reader.ReadBlockByRoot(t.Context(), publish, root)
		require.NoError(t, err)
		require.Positive(t, sn.BlocksAvailable())
		require.NotNil(t, block, "read genesis from DB after the first segment opens")

		retire := snapshotChangeTx{Tx: tx, table: kv.CanonicalBlockRoots, change: func() error {
			return sn.OpenList(nil, false)
		}}
		header, err := reader.ReadHeaderByRoot(t.Context(), retire, root)
		require.NoError(t, err)
		require.Zero(t, sn.BlocksAvailable())
		require.NotNil(t, header, "read the pinned header after the segment retires")
		require.Equal(t, genesis.Block.StateRoot, header.Header.Root)
		return nil
	}))
}

var beaconReadMethods = []string{"ReadBlockBySlot", "ReadBeaconBlockBodyBySlot", "ReadBlindedBlockBySlot", "ReadBlockByRoot", "ReadHeaderByRoot"}

func readerWithBeaconSegment(t *testing.T, from uint64, blocks ...*cltypes.SignedBeaconBlock) (BeaconSnapshotReader, kv.RwDB) {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	dirs := datadir.New(t.TempDir())
	end := from + snaptype.CaplinMergeLimit
	words := make(map[uint64][]byte, len(blocks))
	for _, block := range blocks {
		words[block.Block.Slot] = blockSnapshotWord(t, block)
	}
	writeCaplinSegment(t, dirs, snaptype.BeaconBlocks, from, end, true, func(slot uint64) []byte { return words[slot] })
	sn := NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	view := sn.View()
	defer view.Close()
	segments := view.BeaconBlocks()
	require.Len(t, segments, 1)
	require.Equal(t, from, segments[0].From())
	require.Equal(t, end, segments[0].To())
	require.Equal(t, end-1, sn.BlocksAvailable())
	el := getters.NewExecutionEngineReader(t.Context(), nil)
	el.SetBeaconChainConfig(cfg)
	return NewBeaconSnapshotReader(sn, el, cfg), mdbxtest.NewTestDB(t, dbcfg.ChainDB)
}

func rangeBlock(slot uint64) *cltypes.SignedBeaconBlock {
	b := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	b.Block.Slot = slot
	b.Block.ProposerIndex = slot + 17
	b.Block.StateRoot = common.BytesToHash(dbutils.EncodeBlockNumber(slot + 91))
	b.Signature = common.Bytes96{0xaa, byte(slot)}
	return b
}

func storeRangeBlock(t *testing.T, db kv.RwDB, b *cltypes.SignedBeaconBlock, canonical bool) common.Hash {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteBeaconBlockAndIndicies(tx, b, canonical)
	}))
	root, err := b.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

func checkBeaconRead(t *testing.T, reader BeaconSnapshotReader, db kv.RoDB, method string, slot uint64, root common.Hash, want *cltypes.SignedBeaconBlock) {
	t.Helper()
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	var header *cltypes.SignedBeaconBlockHeader
	var block *cltypes.SignedBeaconBlock
	switch method {
	case "ReadBlockBySlot":
		block, err = reader.ReadBlockBySlot(t.Context(), tx, slot)
	case "ReadBeaconBlockBodyBySlot":
		block, err = reader.ReadBeaconBlockBodyBySlot(t.Context(), tx, slot)
	case "ReadBlockByRoot":
		block, err = reader.ReadBlockByRoot(t.Context(), tx, root)
	case "ReadHeaderByRoot":
		header, err = reader.ReadHeaderByRoot(t.Context(), tx, root)
	case "ReadBlindedBlockBySlot":
		var blinded *cltypes.SignedBlindedBeaconBlock
		blinded, err = reader.ReadBlindedBlockBySlot(t.Context(), tx, slot)
		if err == nil && blinded != nil {
			header = blinded.SignedBeaconBlockHeader()
		}
	default:
		t.Fatalf("unknown beacon reader %q", method)
	}
	require.NoError(t, err)
	if block != nil {
		header = block.SignedBeaconBlockHeader()
	}
	if want == nil {
		require.Nilf(t, header, "%s at slot %d for root %s", method, slot, root)
		return
	}
	if header == nil {
		t.Fatalf("%s at slot %d returned nil", method, slot)
	}
	wantRoot, err := want.Block.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot, "%s at slot %d", method, slot)
	require.Equal(t, want.Signature, header.Signature, "%s signature at slot %d", method, slot)
}

func checkMDBXBeaconReads(t *testing.T, method string, from uint64, slots ...uint64) {
	t.Helper()
	reader, db := readerWithBeaconSegment(t, from)
	for i, slot := range slots {
		t.Run(fmt.Sprintf("from_%d/slot_%d", from, slot), func(t *testing.T) {
			block := rangeBlock(slot)
			if i == 1 {
				block = blockWithPayload(t, clparams.DenebVersion, slot)
				payload := block.Block.Body.ExecutionPayload
				payload.BlockHash = common.BytesToHash(dbutils.EncodeBlockNumber(slot + 113))
				payload.BlockNumber = slot + 53
				switch method {
				case "ReadBlockBySlot", "ReadBlockByRoot":
					body := payload.Body()
					reader.CacheBlockBody(payload.BlockNumber, payload.BlockHash, body.Transactions, body.Withdrawals)
				case "ReadBeaconBlockBodyBySlot":
					payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
					payload.Withdrawals = solid.NewStaticListSSZ[*cltypes.Withdrawal](int(clparams.MainnetBeaconConfig.MaxWithdrawalsPerPayload), 44)
				}
			}
			root := storeRangeBlock(t, db, block, true)
			if method == "ReadHeaderByRoot" && i == 1 {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return tx.Delete(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root))
				}))
			}
			sibling := rangeBlock(slot)
			sibling.Block.ProposerIndex++
			siblingRoot := storeRangeBlock(t, db, sibling, false)
			require.NotEqual(t, root, siblingRoot)
			checkBeaconRead(t, reader, db, method, slot, root, block)
			if method == "ReadBlockByRoot" || method == "ReadHeaderByRoot" {
				checkBeaconRead(t, reader, db, method, slot, siblingRoot, sibling)
			}
		})
	}
}

func TestBeaconReadersBelowFirstSegment(t *testing.T) {
	for _, method := range beaconReadMethods {
		t.Run(method, func(t *testing.T) {
			const L = snaptype.CaplinMergeLimit
			for _, from := range []uint64{L, 3 * L} {
				checkMDBXBeaconReads(t, method, from, from-1, from-L/2-17, 0)
			}
		})
	}
}

func TestBeaconReadersUseCoveredSegment(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	blocks := []*cltypes.SignedBeaconBlock{rangeBlock(L), rangeBlock(2*L - 1)}
	reader, db := readerWithBeaconSegment(t, L, blocks...)
	for i, block := range blocks {
		stored := *block
		stored.Signature[0] ^= 0xff
		root := storeRangeBlock(t, db, &stored, true)
		if i == 1 {
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := tx.Delete(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, root)); err != nil {
					return err
				}
				return tx.Delete(kv.BeaconBlockHeaders, root[:])
			}))
		}
		sibling := rangeBlock(block.Block.Slot)
		sibling.Block.ProposerIndex++
		siblingRoot := storeRangeBlock(t, db, sibling, false)
		require.NotEqual(t, root, siblingRoot)
		for _, method := range beaconReadMethods {
			checkBeaconRead(t, reader, db, method, block.Block.Slot, root, block)
		}
		for _, method := range []string{"ReadBlockByRoot", "ReadHeaderByRoot"} {
			checkBeaconRead(t, reader, db, method, block.Block.Slot, siblingRoot, nil)
		}
	}
	for _, slot := range []uint64{L + 1, 2*L - 2} {
		root := storeRangeBlock(t, db, rangeBlock(slot), true)
		for _, method := range beaconReadMethods {
			checkBeaconRead(t, reader, db, method, slot, root, nil)
		}
	}
}

func TestBeaconReadersOutsideSegmentBounds(t *testing.T) {
	const L = snaptype.CaplinMergeLimit
	for _, method := range beaconReadMethods {
		t.Run(method, func(t *testing.T) {
			checkMDBXBeaconReads(t, method, L, 2*L, 3*L+53)
		})
	}
	reader, db := readerWithBeaconSegment(t, L)
	for _, slot := range []uint64{0, L - 1} {
		root := common.BytesToHash(dbutils.EncodeBlockNumber(slot + 47))
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteHeaderSlot(tx, root, slot)
		}))
		for _, method := range beaconReadMethods {
			checkBeaconRead(t, reader, db, method, slot, root, nil)
		}
	}
}
