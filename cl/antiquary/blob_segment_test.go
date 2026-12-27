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
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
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

func writeEmptyBlobSegment(t *testing.T, dirs datadir.Dirs, from uint64) string {
	t.Helper()
	f := snaptype.BlobSidecars.FileInfo(dirs.Snap, from, from+snaptype.CaplinMergeLimit)
	c, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer c.Close()
	for range snaptype.CaplinMergeLimit {
		require.NoError(t, c.AddWord(nil))
	}
	require.NoError(t, c.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 1, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
	return f.Path
}

func TestRetireBlobSnapshotsBelowBacksOffAfterAFailedOpen(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	first := writeEmptyBlobSegment(t, dirs, 0)
	writeEmptyBlobSegment(t, dirs, snaptype.CaplinMergeLimit)
	valid, err := os.ReadFile(first)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(first, []byte("corrupt"), 0o644))

	synctest.Test(t, func(t *testing.T) {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
		t.Cleanup(sn.Close)
		a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, nil)

		require.Error(t, a.RetireBlobSnapshotsBelow(snaptype.CaplinMergeLimit, true))
		time.Sleep(blobSnapshotsOpenRetryInterval - time.Second)
		require.NoError(t, a.RetireBlobSnapshotsBelow(snaptype.CaplinMergeLimit, true))

		require.NoError(t, os.WriteFile(first, valid, 0o644))
		time.Sleep(time.Second)
		require.NoError(t, a.RetireBlobSnapshotsBelow(snaptype.CaplinMergeLimit, true))
		require.Equal(t, uint64(2*snaptype.CaplinMergeLimit), sn.FrozenBlobs())
		require.FileExists(t, first)
	})
}

func TestRetireBlobSnapshotsBelowBacksOffAfterAPanickingOpen(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	name := snaptype.BlobSidecars.FileName(snaptype.BlobSidecars.Versions().Current.BumpMajor(), 0, snaptype.CaplinMergeLimit)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte("unsupported"), 0o644))

	synctest.Test(t, func(t *testing.T) {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
		t.Cleanup(sn.Close)
		a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, nil)

		pass := func() (panicked any) {
			defer func() { panicked = recover() }()
			require.NoError(t, a.RetireBlobSnapshotsBelow(snaptype.CaplinMergeLimit, true))
			return nil
		}
		require.Contains(t, pass(), name)
		time.Sleep(blobSnapshotsOpenRetryInterval - time.Second)
		require.Nil(t, pass())
		time.Sleep(time.Second)
		require.Contains(t, pass(), name)
	})
}

func TestAntiquateBlobsWaitsForAFinalizedSlot(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const slot = uint64(7)
	const childSlot = uint64(limit + 1)
	for _, tc := range []struct {
		name      string
		finalized uint64
		stored    bool
		frozen    uint64
	}{
		{name: "no finalized slot, blobs missing"},
		{name: "no finalized slot, blobs stored", stored: true},
		{name: "finalized child skips the payload", finalized: childSlot + 32, frozen: limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := log.New()
			dirs := datadir.New(t.TempDir())
			writeStateFixture(t, dirs.Snap, "beaconblocks", 0, limit, logger)
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch = 0
			cfg.GloasForkEpoch = 0
			sn := openTestCaplinSnapshots(t, &cfg, dirs)
			t.Cleanup(sn.Close)

			block := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
			block.Block.Slot = slot
			block.Block.Body.GetSignedExecutionPayloadBid().Message.BlockHash = common.Hash{0x01}
			block.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			child := cltypes.NewSignedBeaconBlock(&cfg, clparams.GloasVersion)
			child.Block.Slot = childSlot
			child.Block.ParentRoot = root
			childRoot, err := child.Block.HashSSZ()
			require.NoError(t, err)
			reader := tests.NewMockBlockReader()
			reader.U[slot] = block
			reader.U[childSlot] = child

			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
				require.NoError(t, beacon_indicies.MarkRootCanonical(tx, childSlot, childRoot))
				return beacon_indicies.WriteHighestFinalized(tx, tc.finalized)
			}))
			storage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
			if tc.stored {
				require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{{
					SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
					CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
				}}))
			}

			a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, logger, false, false, true, true, nil)
			mxBlobRetirementGapSlot.SetUint64(0)
			require.NoError(t, a.antiquateBlobs())
			require.Zero(t, mxBlobRetirementGapSlot.GetValueUint64())
			require.Equal(t, tc.frozen, sn.FrozenBlobs())
		})
	}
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
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
		return beacon_indicies.WriteHighestFinalized(tx, limit)
	}))
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := tests.NewMockBlockReader()
	reader.U[slot] = block

	fs := afero.NewMemMapFs()
	storage := blob_storage.NewBlobStore(db, fs)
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
}
