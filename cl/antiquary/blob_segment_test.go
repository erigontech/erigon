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

package antiquary

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_storage_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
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
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

// frozenSegments models the snapshot frontiers by where the last blob and block segments end.
type frozenSegments struct{ blobsTo, blocksTo uint64 }

func (f frozenSegments) FrozenBlobs() uint64 { return f.blobsTo }

func (f frozenSegments) VisibleSegmentsMaxTo(t snaptype.Enum) uint64 {
	if t == snaptype.BeaconBlocks.Enum() {
		return f.blocksTo
	}
	return f.blobsTo
}

func TestNextBlobSegment(t *testing.T) {
	// Deneb at slot 132,608*32 = 4,243,456, so the lowest blob segment starts at 4,240,000.
	cfg := &clparams.BeaconChainConfig{DenebForkEpoch: 132_608, SlotsPerEpoch: 32}
	for _, tc := range []struct {
		name                string
		frozen              frozenSegments
		from, to, backlogTo uint64
		ok                  bool
	}{
		{name: "blobs caught up with blocks", frozen: frozenSegments{blobsTo: 11_250_000, blocksTo: 11_250_000}},
		{name: "blocks short of a whole segment past the blobs", frozen: frozenSegments{blobsTo: 11_240_000, blocksTo: 11_249_999}},
		{
			name: "a frozen block segment makes its blob segment retirable", frozen: frozenSegments{blobsTo: 11_240_000, blocksTo: 11_250_000},
			from: 11_240_000, to: 11_250_000, backlogTo: 11_250_000, ok: true,
		},
		{
			name: "a backlog retires only its first segment", frozen: frozenSegments{blobsTo: 10_470_000, blocksTo: 11_190_000},
			from: 10_470_000, to: 10_480_000, backlogTo: 11_190_000, ok: true,
		},
		{
			name: "no blob segments yet starts at the Deneb segment", frozen: frozenSegments{blocksTo: 4_280_000},
			from: 4_240_000, to: 4_250_000, backlogTo: 4_280_000, ok: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from, to, backlogTo, ok := nextBlobSegment(tc.frozen, cfg)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.from, from)
			require.Equal(t, tc.to, to)
			require.Equal(t, tc.backlogTo, backlogTo)
		})
	}
}

// Compression parallelism must follow the backlog, not the one segment dumped from it: a
// single segment on its own reads as tip retirement and would compress a catch-up on one worker.
func TestNextBlobSegmentKeepsTheBacklogForCompressionParallelism(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{DenebForkEpoch: 132_608, SlotsPerEpoch: 32}

	from, to, backlogTo, ok := nextBlobSegment(frozenSegments{blobsTo: 11_240_000, blocksTo: 11_260_000}, cfg)

	require.True(t, ok)
	require.False(t, isBlobBacklog(from, to))
	require.True(t, isBlobBacklog(from, backlogTo), "two pending segments are a catch-up")
}

// A sidecar file lost under a surviving count row is a hole: the segment waits for the file instead of failing the dump.
func TestAntiquateBlobsWaitsForALostSidecarFile(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const slot = uint64(7)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, limit, logger)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	root := common.Hash{byte(slot)}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := tests.NewMockBlockReader()
	reader.U[slot] = block
	emptyBlock := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	emptyBlock.Block.Slot = slot + 1
	reader.U[slot+1] = emptyBlock

	fs := afero.NewMemMapFs()
	storage := blob_storage.NewBlobStore(db, fs)
	emptyRoot := common.Hash{byte(slot + 1)}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot+1, emptyRoot)
	}))
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), emptyRoot, nil))
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))
	require.NoError(t, fs.RemoveAll("0"))

	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, logger, false, false, true, true, nil)
	blobSegment := snaptype.BlobSidecars.FileInfo(dirs.Snap, 0, limit).Path

	require.NoError(t, a.antiquateBlobs())
	require.NoFileExists(t, blobSegment)
	require.Equal(t, slot, mxBlobRetirementGapSlot.GetValueUint64())

	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))
	require.NoError(t, a.antiquateBlobs())
	require.FileExists(t, blobSegment)
	require.Equal(t, uint64(limit), sn.FrozenBlobs())
	count, err := storage.KzgCommitmentsCount(t.Context(), root)
	require.NoError(t, err)
	require.Zero(t, count, "the retired sidecars are pruned from the store")
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		row, err := tx.GetOne(kv.BlockRootToKzgCommitments, emptyRoot[:])
		require.NoError(t, err)
		require.Nil(t, row, "the zero-count row is pruned from the store")
		return nil
	}))
}

func TestNodeBlobRetirementChecksDBWhenCaughtUp(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := &clparams.MainnetBeaconConfig
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, log.New())
	defer sn.Close()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	a := NewAntiquary(ctx, nil, nil, nil, cfg, dirs, nil, db, nil, sn, nil, nil, log.New(), false, true, true, true, nil)
	require.ErrorIs(t, a.antiquateBlobs(), context.Canceled, "the pre-extraction call reports cancellation on an empty range")
}

func TestNodeBlobRetirementDoesNotSweepPublishedSegments(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	writeBlobSweepSegment(t, dirs, 3*limit, 4*limit, logger)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storage := blob_storage_mock_services.NewMockBlobStorage(gomock.NewController(t))
	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, nil, nil, logger, false, false, true, true, nil)
	require.NoError(t, a.antiquateBlobs())
}

func TestNodeBlobRetirementPrunesOnlyDumpedRange(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, 2*limit, logger)
	writeBlobSweepSegment(t, dirs, 0, limit, logger)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	root := common.Hash{1}
	baseStorage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, 0, root)
	}))
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 0}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	require.NoError(t, baseStorage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))
	storage := &countingBlobStorage{BlobStorage: baseStorage}
	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, tests.NewMockBlockReader(), nil, logger, false, false, true, true, nil)
	require.NoError(t, a.antiquateBlobs())
	require.Equal(t, 2*int(limit), storage.kzgCalls)
	require.Equal(t, int(limit), storage.removedCalls)
	count, err := baseStorage.KzgCommitmentsCount(t.Context(), root)
	require.NoError(t, err)
	require.Equal(t, uint32(1), count)
}

type countingBlobStorage struct {
	blob_storage.BlobStorage
	kzgCalls     int
	removedCalls int
}

func (s *countingBlobStorage) KzgCommitmentsCount(ctx context.Context, root common.Hash) (uint32, error) {
	s.kzgCalls++
	return s.BlobStorage.KzgCommitmentsCount(ctx, root)
}

func (s *countingBlobStorage) RemoveBlobSidecars(ctx context.Context, slot uint64, root common.Hash) error {
	s.removedCalls++
	return s.BlobStorage.RemoveBlobSidecars(ctx, slot, root)
}

func TestBlobRetirementPruneSweepIncludesMetadataBeforeHotSidecars(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	writeBlobSweepSegment(t, dirs, 0, limit, logger)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storage := NewBlobRetirementStore(db, afero.NewMemMapFs(), nil)
	metadataRoot, laterRoot := common.Hash{1}, common.Hash{2}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHeaderSlot(tx, metadataRoot, 1); err != nil {
			return err
		}
		return beacon_indicies.MarkRootCanonical(tx, 1, metadataRoot)
	}))
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: limit}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	for _, name := range []string{"metadata only", "later hot sidecar"} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.BlockRootToKzgCommitments, metadataRoot[:], []byte{1, 0, 0, 0})
			}))
			if name == "later hot sidecar" {
				require.NoError(t, storage.WriteBlobSidecars(t.Context(), laterRoot, []*cltypes.BlobSidecar{sidecar}))
			}
			require.NoError(t, PrunePublishedBlobSidecars(t.Context(), db, storage, sn))
			count, err := storage.KzgCommitmentsCount(t.Context(), metadataRoot)
			require.NoError(t, err)
			require.Zero(t, count)
		})
	}
	count, err := storage.KzgCommitmentsCount(t.Context(), laterRoot)
	require.NoError(t, err)
	require.Equal(t, uint32(1), count)
}

func TestBlobRetirementDoesNotPruneHotSidecarsBelowVisibleSegments(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	writeBlobSweepSegment(t, dirs, 3*limit, 4*limit, logger)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	view := sn.View()
	require.Len(t, view.BlobSidecars(), 1)
	view.Close()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	root := common.Hash{1}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := beacon_indicies.WriteHeaderSlot(tx, root, 0); err != nil {
			return err
		}
		return beacon_indicies.MarkRootCanonical(tx, 0, root)
	}))
	storage := NewBlobRetirementStore(db, afero.NewMemMapFs(), nil)
	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: 0}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))

	require.NoError(t, PrunePublishedBlobSidecars(t.Context(), db, storage, sn))
	count, err := storage.KzgCommitmentsCount(t.Context(), root)
	require.NoError(t, err)
	require.Equal(t, uint32(1), count)
}

type blobPruneCountingDB struct {
	kv.RwDB
	writes int
}

func (db *blobPruneCountingDB) BeginRw(ctx context.Context) (kv.RwTx, error) {
	db.writes++
	return db.RwDB.BeginRw(ctx)
}

func (db *blobPruneCountingDB) Update(ctx context.Context, update func(kv.RwTx) error) error {
	db.writes++
	return db.RwDB.Update(ctx, update)
}

func TestPublishedBlobPruneRerunUsesNoWriteTransaction(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	slots := []uint64{1, 2, limit}
	sidecars := make([]*cltypes.BlobSidecar, len(slots))
	for i, slot := range slots {
		sidecars[i] = &cltypes.BlobSidecar{
			SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
			CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
		}
	}
	writeBlobSweepSegment(t, dirs, 0, limit, log.New(), sidecars...)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
	defer sn.Close()
	require.NoError(t, sn.OpenFolder())
	index := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	blobDB := &blobPruneCountingDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	storage := NewBlobRetirementStore(blobDB, afero.NewMemMapFs(), nil)
	roots := make([]common.Hash, len(slots))
	for i, slot := range slots {
		root, err := sidecars[i].SignedBlockHeader.Header.HashSSZ()
		require.NoError(t, err)
		roots[i] = root
		require.NoError(t, index.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.WriteHeaderSlot(tx, root, slot); err != nil {
				return err
			}
			return beacon_indicies.MarkRootCanonical(tx, slot, root)
		}))
		require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecars[i]}))
	}
	blobDB.writes = 0
	require.NoError(t, PrunePublishedBlobSidecars(t.Context(), index, storage, sn))
	for i, want := range []uint32{0, 0, 1} {
		count, err := storage.KzgCommitmentsCount(t.Context(), roots[i])
		require.NoError(t, err)
		require.Equal(t, want, count, "slot %d", slots[i])
	}
	earliest, found, err := storage.EarliestStoredSlot()
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, uint64(limit), earliest)
	firstWrites := blobDB.writes
	blobDB.writes = 0
	require.NoError(t, PrunePublishedBlobSidecars(t.Context(), index, storage, sn))
	require.Zero(t, blobDB.writes, "a rerun opened write transactions on the blob DB")
	require.Equal(t, 1, firstWrites, "the prune must batch writes")
}

func writeBlobSweepSegment(t *testing.T, dirs datadir.Dirs, from, to uint64, logger log.Logger, sidecars ...*cltypes.BlobSidecar) {
	t.Helper()
	name := snaptype.BlobSidecars.FileName(version.ZeroVersion, from, to)
	file, _, ok := snaptype.ParseFileName(dirs.Snap, name)
	require.True(t, ok)
	compressor, err := seg.NewCompressor(t.Context(), "blob sweep", file.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	for slot := from; slot < to; slot++ {
		var word []byte
		for _, sidecar := range sidecars {
			if sidecar.SignedBlockHeader.Header.Slot == slot {
				encoded, err := sidecar.EncodeSSZ(nil)
				require.NoError(t, err)
				word = append(word, encoded...)
			}
		}
		require.NoError(t, compressor.AddWord(word))
	}
	require.NoError(t, compressor.Compress())
	compressor.Close()
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), file, 1, dirs.Tmp, &background.Progress{}, log.LvlDebug, logger))
}

type failRemoveFs struct {
	afero.Fs
	fail string
}

func (f failRemoveFs) Remove(name string) error {
	if f.fail != "" && strings.Contains(name, f.fail) {
		return errors.New("unlink failed")
	}
	return f.Fs.Remove(name)
}

func publishedBlobFixture(t *testing.T, fs afero.Fs, frozen map[uint64]bool, slots ...uint64) (*freezeblocks.CaplinSnapshots, kv.RwDB, *BlobRetirementStore, map[uint64]common.Hash) {
	t.Helper()
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	sidecars := make(map[uint64]*cltypes.BlobSidecar, len(slots))
	var inSegment []*cltypes.BlobSidecar
	for _, slot := range slots {
		sidecars[slot] = &cltypes.BlobSidecar{
			SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
			CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
		}
		if frozen[slot] {
			inSegment = append(inSegment, sidecars[slot])
		}
	}
	writeBlobSweepSegment(t, dirs, 0, limit, log.New(), inSegment...)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	index := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storage := NewBlobRetirementStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), fs, nil)
	roots := make(map[uint64]common.Hash, len(slots))
	for _, slot := range slots {
		root, err := sidecars[slot].SignedBlockHeader.Header.HashSSZ()
		require.NoError(t, err)
		roots[slot] = root
		require.NoError(t, index.Update(t.Context(), func(tx kv.RwTx) error {
			if err := beacon_indicies.WriteHeaderSlot(tx, root, slot); err != nil {
				return err
			}
			return beacon_indicies.MarkRootCanonical(tx, slot, root)
		}))
		require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecars[slot]}))
	}
	return sn, index, storage, roots
}

func TestPublishedBlobPruneKeepsSidecarMissingFromSegment(t *testing.T) {
	sn, index, storage, roots := publishedBlobFixture(t, afero.NewMemMapFs(), map[uint64]bool{2: true}, 1, 2)
	require.Error(t, PrunePublishedBlobSidecars(t.Context(), index, storage, sn))
	present, err := storage.BlobSidecarExists(t.Context(), 1, roots[1], 0)
	require.NoError(t, err)
	require.True(t, present, "the only copy of the sidecar was removed")
	count, err := storage.KzgCommitmentsCount(t.Context(), roots[1])
	require.NoError(t, err)
	require.Equal(t, uint32(1), count)
}

func TestPublishedBlobPruneKeepsRowsOnUnlinkError(t *testing.T) {
	fs := &failRemoveFs{Fs: afero.NewMemMapFs()}
	sn, index, storage, roots := publishedBlobFixture(t, fs, map[uint64]bool{1: true, 2: true}, 1, 2)
	fs.fail = roots[2].String()
	require.Error(t, PrunePublishedBlobSidecars(t.Context(), index, storage, sn))
	for _, slot := range []uint64{1, 2} {
		count, err := storage.KzgCommitmentsCount(t.Context(), roots[slot])
		require.NoError(t, err)
		require.Equal(t, uint32(1), count, "slot %d lost its count row", slot)
	}
	fs.fail = ""
	require.NoError(t, PrunePublishedBlobSidecars(t.Context(), index, storage, sn))
	for _, slot := range []uint64{1, 2} {
		count, err := storage.KzgCommitmentsCount(t.Context(), roots[slot])
		require.NoError(t, err)
		require.Zero(t, count)
	}
}
