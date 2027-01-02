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
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/network"
	"github.com/erigontech/erigon/cl/rpc"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapcfg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces/sentinelproto"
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
	const floor = uint64(4_245_000)
	for _, tc := range []struct {
		name                string
		frozen              frozenSegments
		start               uint64
		check               uint64
		from, to, backlogTo uint64
		ok                  bool
	}{
		{name: "blobs caught up with blocks", frozen: frozenSegments{blobsTo: 11_250_000, blocksTo: 11_250_000}},
		{name: "blocks short of a whole segment past the blobs", frozen: frozenSegments{blobsTo: 11_240_000, blocksTo: 11_249_999}},
		{
			name: "a frozen block segment makes its blob segment retirable", frozen: frozenSegments{blobsTo: 11_240_000, blocksTo: 11_250_000},
			check: 11_240_000, from: 11_240_000, to: 11_250_000, backlogTo: 11_250_000, ok: true,
		},
		{
			name: "a backlog retires only its first segment", frozen: frozenSegments{blobsTo: 10_470_000, blocksTo: 11_190_000},
			check: 10_470_000, from: 10_470_000, to: 10_480_000, backlogTo: 11_190_000, ok: true,
		},
		{
			name: "no blob segments yet starts at the Deneb segment", frozen: frozenSegments{blocksTo: 4_280_000},
			check: 4_240_000, from: 4_240_000, to: 4_250_000, backlogTo: 4_280_000, ok: true,
		},
		{
			name: "a bounded archive starts at the boundary above its start", frozen: frozenSegments{blocksTo: 4_300_000}, start: 4_265_000,
			check: floor, from: 4_270_000, to: 4_280_000, backlogTo: 4_300_000, ok: true,
		},
		{
			name: "a start on a boundary is the first segment", frozen: frozenSegments{blocksTo: 4_300_000}, start: 4_270_000,
			check: floor, from: 4_270_000, to: 4_280_000, backlogTo: 4_300_000, ok: true,
		},
		{
			name: "a start below Deneb changes nothing", frozen: frozenSegments{blocksTo: 4_280_000}, start: 1_000,
			check: floor, from: 4_240_000, to: 4_250_000, backlogTo: 4_280_000, ok: true,
		},
		{
			name: "a visible blob segment wins over the start", frozen: frozenSegments{blobsTo: 4_250_000, blocksTo: 4_300_000}, start: 4_265_000,
			check: 4_250_000, from: 4_250_000, to: 4_260_000, backlogTo: 4_300_000, ok: true,
		},
		{name: "blocks short of a whole segment past the start", frozen: frozenSegments{blocksTo: 4_279_999}, start: 4_265_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			from, check, to, backlogTo, ok := nextBlobSegment(tc.frozen, cfg, tc.start, floor)
			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.from, from)
			require.Equal(t, tc.check, check)
			require.Equal(t, tc.to, to)
			require.Equal(t, tc.backlogTo, backlogTo)
		})
	}
}

func TestNextBlobSegmentKeepsTheDenebSegment(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{DenebForkEpoch: 412, SlotsPerEpoch: 32}
	for _, tc := range []struct{ start, from, check uint64 }{
		{0, 10_000, 10_000},
		{10_005, 10_000, 13_184},
		{13_184, 10_000, 13_184},
		{13_185, 20_000, 13_184},
	} {
		t.Run(fmt.Sprint(tc.start), func(t *testing.T) {
			from, check, _, _, ok := nextBlobSegment(frozenSegments{blocksTo: 30_000}, cfg, tc.start, 13_184)
			require.True(t, ok)
			require.Equal(t, tc.from, from)
			require.Equal(t, tc.check, check)
		})
	}
}

// Compression parallelism must follow the backlog, not the one segment dumped from it: a
// single segment on its own reads as tip retirement and would compress a catch-up on one worker.
func TestNextBlobSegmentKeepsTheBacklogForCompressionParallelism(t *testing.T) {
	cfg := &clparams.BeaconChainConfig{DenebForkEpoch: 132_608, SlotsPerEpoch: 32}

	from, _, to, backlogTo, ok := nextBlobSegment(frozenSegments{blobsTo: 11_240_000, blocksTo: 11_260_000}, cfg, 0, 0)

	require.True(t, ok)
	require.False(t, isBlobBacklog(from, to))
	require.True(t, isBlobBacklog(from, backlogTo), "two pending segments are a catch-up")
}

func TestRetireBlobSnapshotsBelowNotifiesDownloaderWithoutBlockRetention(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	first := writeCaplinSegment(t, dirs, snaptype.BlobSidecars, 0, log.New())
	second := writeCaplinSegment(t, dirs, snaptype.BlobSidecars, limit, log.New())
	name := filepath.Base(first)

	freeze := ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}
	previous := append([]byte{}, snapcfg.GetToml(freeze.ChainName)...)
	original, _ := snapcfg.KnownCfg(freeze.ChainName)
	t.Cleanup(func() { require.NoError(t, snapcfg.SetToml(freeze.ChainName, previous, original.Local)) })
	require.NoError(t, snapcfg.SetToml(freeze.ChainName, []byte(fmt.Sprintf(`%q = "aa"`, name)), false))

	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	sn := freezeblocks.NewCaplinSnapshots(freeze, &cfg, dirs, log.New())
	t.Cleanup(sn.Close)
	d := &recordingDownloader{}
	a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, d, nil, nil, sn, nil, nil, log.New(), false, false, false, false, 0, nil, nil)

	require.NoError(t, a.RetireBlobSnapshotsBelow(limit-1, true))
	require.Empty(t, d.deletedNames())
	d.deleteErr = context.Canceled
	require.ErrorIs(t, a.RetireBlobSnapshotsBelow(limit, true), d.deleteErr)
	require.FileExists(t, first)
	require.FileExists(t, second)

	d.deleteErr = nil
	reader := sn.View()
	defer reader.Close()
	require.NoError(t, a.RetireBlobSnapshotsBelow(limit, true))
	require.Len(t, d.deleted, 2)
	require.Contains(t, d.deleted[1], name)
	require.FileExists(t, first)
	reader.Close()
	require.NoFileExists(t, first)
	require.FileExists(t, second)
}

func TestRetireBlobSnapshotsBelowLeavesSegmentsUnopened(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	for _, tc := range []struct {
		name   string
		floor  uint64
		blocks bool
		ready  bool
	}{
		{name: "zero floor"},
		{name: "block history", floor: limit, blocks: true},
		{name: "folder already open", floor: limit, ready: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			cfg := clparams.MainnetBeaconConfig
			cfg.DenebForkEpoch = 0
			sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
			t.Cleanup(sn.Close)
			if tc.ready {
				require.NoError(t, sn.OpenFolder())
			}
			writeCaplinSegment(t, dirs, snaptype.BlobSidecars, 0, log.New())
			a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, tc.blocks, false, false, 0, nil, nil)
			require.NoError(t, a.RetireBlobSnapshotsBelow(tc.floor, true))
			require.Zero(t, sn.FrozenBlobs())
			require.NoError(t, sn.OpenFolder())
			require.Equal(t, uint64(limit), sn.FrozenBlobs())
		})
	}
}

func TestRetireBlobSnapshotsBelowBacksOffAfterAFailedOpen(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	first := writeCaplinSegment(t, dirs, snaptype.BlobSidecars, 0, log.New())
	writeCaplinSegment(t, dirs, snaptype.BlobSidecars, snaptype.CaplinMergeLimit, log.New())
	valid, err := os.ReadFile(first)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(first, []byte("corrupt"), 0o644))

	synctest.Test(t, func(t *testing.T) {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
		t.Cleanup(sn.Close)
		a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, 0, nil, nil)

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
		a := NewAntiquary(t.Context(), nil, nil, nil, &cfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, 0, nil, nil)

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

			a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, logger, false, false, true, true, 0, nil, nil)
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

	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, logger, false, false, true, true, 0, nil, nil)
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

type blobStep struct {
	a       *Antiquary
	sn      *freezeblocks.CaplinSnapshots
	storage blob_storage.BlobStorage
	db      kv.RwDB
	dirs    datadir.Dirs
	cfg     *clparams.BeaconChainConfig
	reader  *tests.MockBlockReader
	logger  log.Logger
}

// newBlobStep has frozen beacon blocks up to blocksTo and no hot blobs.
func newBlobStep(t *testing.T, denebEpoch, blocksTo uint64, blobSegmentsFrom ...uint64) *blobStep {
	t.Helper()
	b := &blobStep{dirs: datadir.New(t.TempDir()), reader: tests.NewMockBlockReader(), logger: log.New()}
	for from := uint64(0); from < blocksTo; from += snaptype.CaplinMergeLimit {
		writeCaplinSegment(t, b.dirs, snaptype.BeaconBlocks, from, b.logger)
	}
	for _, from := range blobSegmentsFrom {
		writeCaplinSegment(t, b.dirs, snaptype.BlobSidecars, from, b.logger)
	}
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = denebEpoch
	b.cfg = &cfg
	b.db = mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, b.db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteHighestFinalized(tx, blocksTo)
	}))
	b.storage = blob_storage.NewBlobStore(b.db, afero.NewMemMapFs())
	b.sn = b.reopen(t)
	b.a = NewAntiquary(t.Context(), b.storage, nil, nil, b.cfg, b.dirs, nil, b.db, nil, b.sn, b.reader, nil, b.logger, false, false, true, true, 0, nil, nil)
	return b
}

func (b *blobStep) reopen(t *testing.T) *freezeblocks.CaplinSnapshots {
	t.Helper()
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, b.cfg, b.dirs, b.logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	return sn
}

func (b *blobStep) boundArchive(t *testing.T, start uint64, currentSlot func() uint64) {
	t.Helper()
	b.a = NewAntiquary(t.Context(), b.storage, nil, nil, b.cfg, b.dirs, nil, b.db, nil, b.sn, b.reader, nil, b.logger, false, false, true, true, start, currentSlot, nil)
}

// addBlobBlock puts a canonical block with one blob at slot, without its sidecar.
func (b *blobStep) addBlobBlock(t *testing.T, slot uint64) common.Hash {
	t.Helper()
	root := common.Hash{byte(slot), byte(slot >> 8), 1}
	require.NoError(t, b.db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
	block := cltypes.NewSignedBeaconBlock(b.cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	b.reader.U[slot] = block
	return root
}

func (b *blobStep) storeSidecar(t *testing.T, slot uint64, root common.Hash) {
	t.Helper()
	require.NoError(t, b.storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}}))
}

func (b *blobStep) hasHotBlob(t *testing.T, slot uint64, root common.Hash) bool {
	t.Helper()
	sidecars, found, err := b.storage.ReadBlobSidecars(t.Context(), slot, root)
	require.NoError(t, err)
	return found && len(sidecars) == 1
}

// writeCaplinSegment writes one indexed segment of empty words.
func writeCaplinSegment(t *testing.T, dirs datadir.Dirs, segmentType snaptype.Type, from uint64, logger log.Logger) string {
	t.Helper()
	f, _, ok := snaptype.ParseFileName(dirs.Snap, segmentType.FileName(version.ZeroVersion, from, from+snaptype.CaplinMergeLimit))
	require.True(t, ok)
	c, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for range snaptype.CaplinMergeLimit {
		require.NoError(t, c.AddWord(nil))
	}
	require.NoError(t, c.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 0, dirs.Tmp, &background.Progress{}, log.LvlDebug, logger))
	return f.Path
}

func blobSegmentStarts(sn *freezeblocks.CaplinSnapshots) []uint64 {
	view := sn.View()
	defer view.Close()
	var starts []uint64
	for _, segment := range view.BlobSidecars() {
		starts = append(starts, segment.From())
	}
	return starts
}

// A segment above the start stops the backfill, so the blobs below it must be stored before it appears.
func TestAntiquateBlobsWaitsForTheBlobsBetweenTheStartAndTheFirstSegment(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const slot = uint64(limit + limit/2 + 1)
	b := newBlobStep(t, 0, 3*limit)
	b.boundArchive(t, limit+limit/2, windowAboveEveryStart)
	root := b.addBlobBlock(t, slot)

	require.NoError(t, b.a.antiquateBlobs())
	require.Empty(t, blobSegmentStarts(b.sn))
	require.Equal(t, slot, mxBlobRetirementGapSlot.GetValueUint64())

	b.storeSidecar(t, slot, root)
	require.NoError(t, b.a.antiquateBlobs())
	require.Equal(t, []uint64{2 * limit}, blobSegmentStarts(b.sn))
	require.True(t, b.hasHotBlob(t, slot, root), "a blob below the first segment has no frozen copy")
}

func TestAntiquateBlobsFreezesTheSegmentAfterTheFirstBoundedOne(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const slot = 2*limit + 7
	b := newBlobStep(t, 0, 4*limit)
	b.boundArchive(t, limit+limit/2, windowAboveEveryStart)
	b.storeSidecar(t, slot, b.addBlobBlock(t, slot))

	require.NoError(t, b.a.antiquateBlobs())
	require.NoError(t, b.a.antiquateBlobs())

	require.Equal(t, []uint64{2 * limit, 3 * limit}, blobSegmentStarts(b.sn))
}

func TestBoundedBlobArchivePassesTheIntegrityCheckAfterReopen(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	for _, start := range []uint64{limit + limit/2, 2 * limit} {
		t.Run(fmt.Sprint(start), func(t *testing.T) {
			b := newBlobStep(t, 0, 3*limit)
			require.NoError(t, b.db.Update(t.Context(), func(tx kv.RwTx) error {
				return rawdb.RaiseCaplinBlobsArchiveFromSlot(tx, start)
			}))
			b.boundArchive(t, start, windowAboveEveryStart)
			require.NoError(t, b.a.antiquateBlobs())

			var stored uint64
			require.NoError(t, b.db.View(t.Context(), func(tx kv.Tx) (err error) {
				stored, err = rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
				return err
			}))
			require.Equal(t, start, stored)
			sn := b.reopen(t)
			require.Equal(t, []uint64{2 * limit}, blobSegmentStarts(sn))
			require.NoError(t, integrity.CheckCaplinBlobSidecars(t.Context(), b.db, sn, b.cfg, stored, true, true, nil, b.logger))
		})
	}
}

func TestAntiquateBlobsRemovesHotBlobsOnlyOnceTheirSegmentIsVisible(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const denebEpoch = 2 * limit / 32
	const slot = 2*limit + 7
	for _, tc := range []struct {
		name     string
		existing []uint64
		hot      bool
		frozen   int
	}{
		{name: "a visible segment replaces the hot copy", frozen: 1},
		{name: "a gap before the new segment hides it", existing: []uint64{0}, hot: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBlobStep(t, denebEpoch, 3*limit, tc.existing...)
			root := b.addBlobBlock(t, slot)
			b.storeSidecar(t, slot, root)

			err := b.a.antiquateBlobs()
			if tc.hot {
				require.ErrorContains(t, err, "is not visible")
			} else {
				require.NoError(t, err)
			}

			require.FileExists(t, snaptype.BlobSidecars.FileInfo(b.dirs.Snap, 2*limit, 3*limit).Path)
			frozen, err := b.reopen(t).ReadBlobSidecars(slot)
			require.NoError(t, err)
			require.Len(t, frozen, tc.frozen)
			require.Equal(t, tc.hot, b.hasHotBlob(t, slot, root))
		})
	}
}

func windowAboveEveryStart() uint64 { return 10_000_000 }

type noPeers struct{ sentinelproto.SentinelClient }

func (noPeers) GetPeers(context.Context, *sentinelproto.EmptyMessage, ...grpc.CallOption) (*sentinelproto.PeerCount, error) {
	return &sentinelproto.PeerCount{}, nil
}

type alwaysSynced struct{}

func (alwaysSynced) Synced() bool { return true }

func (b *blobStep) backfillRequest(t *testing.T, start, currentSlot uint64) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	asked := make(chan string, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case asked <- r.URL.Path:
		default:
		}
		http.NotFound(w, r)
	}))
	defer endpoint.Close()
	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().GetCurrentSlot().Return(currentSlot).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(currentSlot / b.cfg.SlotsPerEpoch).AnyTimes()
	clock.EXPECT().StateVersionByEpoch(gomock.Any()).Return(clparams.DenebVersion).AnyTimes()
	downloader := network.NewBlobHistoryDownloader(ctx, b.cfg, clock, rpc.NewBeaconRpcP2P(ctx, noPeers{}, b.cfg, clock), b.db, b.storage, b.reader, b.sn, alwaysSynced{}, nil, true, start, false, b.logger)
	downloader.SetBlobEndpoints([]string{endpoint.URL}, 1)
	downloader.SetHeadSlot(currentSlot)
	finished := make(chan struct{})
	downloader.SetNotifyBlobBackfilled(network.NewBlobBackfilledNotifier(func(completed bool) {
		if completed {
			close(finished)
		}
	}))
	downloader.Start()
	var path string
	select {
	case path = <-asked:
	case <-finished:
	case <-time.After(time.Minute):
		t.Fatal("the backfill pass neither asked for a blob nor finished")
	}
	cancel()
	require.Eventually(t, func() bool { return !downloader.Running() }, time.Minute, time.Millisecond)
	return path
}

func TestFirstBoundedBlobDumpKeepsTheServingWindowReachable(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const start = limit + limit/2
	const currentSlot = uint64(32_000)
	const serveFloor = uint64(12_000)
	for _, tc := range []struct {
		name  string
		slot  uint64
		waits bool
	}{
		{name: "a missing blob inside the window", slot: serveFloor + 1_000, waits: true},
		{name: "a missing blob that left the window", slot: serveFloor - 1_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBlobStep(t, 0, 3*limit)
			b.cfg.MinEpochsForBlobSidecarsRequests = 625
			require.Equal(t, serveFloor, b.cfg.BlobSidecarServeRangeStartSlot(currentSlot))
			b.boundArchive(t, start, func() uint64 { return currentSlot })
			root := b.addBlobBlock(t, tc.slot)

			require.NoError(t, b.a.antiquateBlobs())

			asked := b.backfillRequest(t, start, currentSlot)
			if tc.waits {
				require.Contains(t, asked, fmt.Sprintf("%x", root), "the backfill no longer asks for the blob")
				require.Empty(t, blobSegmentStarts(b.sn))
				b.storeSidecar(t, tc.slot, root)
				require.NoError(t, b.a.antiquateBlobs())
			} else {
				require.Empty(t, asked)
			}
			require.Equal(t, []uint64{2 * limit}, blobSegmentStarts(b.sn))
		})
	}
}

type lowestSlotReader struct {
	freezeblocks.BeaconSnapshotReader
	lowest uint64
}

func (r *lowestSlotReader) ReadBeaconBlockBodyBySlot(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.lowest = min(r.lowest, slot)
	return r.BeaconSnapshotReader.ReadBeaconBlockBodyBySlot(ctx, tx, slot)
}

func TestFirstBoundedBlobDumpReadsNoBlockBelowDeneb(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const denebEpoch = 2 * limit / 32
	b := newBlobStep(t, denebEpoch, 3*limit)
	reader := &lowestSlotReader{BeaconSnapshotReader: b.reader, lowest: math.MaxUint64}
	b.boundArchive(t, limit/2, windowAboveEveryStart)
	b.a.snReader = reader

	require.NoError(t, b.a.antiquateBlobs())

	require.Equal(t, []uint64{2 * limit}, blobSegmentStarts(b.sn))
	require.Equal(t, 2*limit, reader.lowest)
}

func newFullBlobArchive(t *testing.T) *blobStep {
	t.Helper()
	b := newBlobStep(t, 0, 3*snaptype.CaplinMergeLimit)
	b.cfg.MinEpochsForBlobSidecarsRequests = 625
	require.NoError(t, b.a.antiquateBlobs())
	require.Equal(t, []uint64{0}, blobSegmentStarts(b.sn))
	return b
}

func TestAntiquateBlobsReportsBlobSnapshotsItCannotExtend(t *testing.T) {
	const start, currentSlot, missing = uint64(45_000), uint64(64_000), uint64(12_000)
	b := newFullBlobArchive(t)
	root := b.addBlobBlock(t, missing)
	b.storeSidecar(t, missing, root)

	b.boundArchive(t, start, func() uint64 { return currentSlot })
	floor := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: true, Slot: start}}}.BlobRetentionFloor(b.cfg, currentSlot)
	require.NoError(t, b.storage.PruneBelow(t.Context(), floor))
	require.NoError(t, b.a.RetireBlobSnapshotsBelow(floor, false))
	require.False(t, b.hasHotBlob(t, missing, root))
	require.Empty(t, b.backfillRequest(t, start, currentSlot))

	for range 2 {
		err := b.a.antiquateBlobs()
		require.ErrorContains(t, err, "blob snapshots end at slot 10000")
		require.ErrorContains(t, err, "the blobs of slot 12000 are missing")
		require.ErrorContains(t, err, "remove the blob snapshot files")
		require.ErrorContains(t, err, "lower the start slot from 45000 to 10000 or less in the flag you already use (--caplin.prune.sidecars=from:<slot> or --caplin.blobs-archive-from-slot=<slot>)")
		require.ErrorContains(t, err, "If Caplin retention is stored, follow the reset steps in the Caplin retention docs before you lower the start slot")
	}
	require.Equal(t, []uint64{0}, blobSegmentStarts(b.sn))
}

func TestAntiquateBlobsWaitsWhileTheBackfillStillFetchesTheGap(t *testing.T) {
	const missing = uint64(12_000)
	for _, tc := range []struct {
		name               string
		start, currentSlot uint64
	}{
		{name: "the blob snapshots end inside the serving window", start: 15_000, currentSlot: 29_000},
		{name: "the missing blob is at the archive start", start: missing, currentSlot: 64_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newFullBlobArchive(t)
			root := b.addBlobBlock(t, missing)
			b.boundArchive(t, tc.start, func() uint64 { return tc.currentSlot })

			require.NoError(t, b.a.antiquateBlobs())
			require.Contains(t, b.backfillRequest(t, tc.start, tc.currentSlot), fmt.Sprintf("%x", root))
			require.Equal(t, []uint64{0}, blobSegmentStarts(b.sn))

			b.storeSidecar(t, missing, root)
			require.NoError(t, b.a.antiquateBlobs())
			require.Equal(t, []uint64{0, snaptype.CaplinMergeLimit}, blobSegmentStarts(b.sn))
		})
	}
}

func TestBackfillFetchesALostHotBlobBelowTheFirstBlobSegment(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	const start, currentSlot, lost, frozen = limit + limit/2, uint64(32_000), uint64(13_000), uint64(25_000)
	b := newBlobStep(t, 0, 3*limit)
	b.cfg.MinEpochsForBlobSidecarsRequests = 625
	b.boundArchive(t, start, func() uint64 { return currentSlot })
	root := b.addBlobBlock(t, lost)
	b.storeSidecar(t, lost, root)
	frozenRoot := b.addBlobBlock(t, frozen)
	b.storeSidecar(t, frozen, frozenRoot)
	require.NoError(t, b.a.antiquateBlobs())
	require.Equal(t, []uint64{2 * limit}, blobSegmentStarts(b.sn))

	require.True(t, b.hasHotBlob(t, lost, root))
	require.False(t, b.hasHotBlob(t, frozen, frozenRoot))
	require.Less(t, lost, b.sn.FrozenBlobs())
	_, held, done := b.sn.ViewSingleFile(snaptype.BlobSidecars, lost)
	done()
	require.False(t, held)

	require.NoError(t, b.storage.RemoveBlobSidecars(t.Context(), lost, root))
	require.Contains(t, b.backfillRequest(t, start, currentSlot), fmt.Sprintf("%x", root))
}

type recordingSeeder struct {
	dbservices.DownloaderClient
	seeded []string
}

func (r *recordingSeeder) Seed(_ context.Context, paths []string) error {
	r.seeded = append(r.seeded, paths...)
	return nil
}

func (r *recordingSeeder) Delete(context.Context, []string) error { return nil }

func TestAntiquateBlobsLeavesAnInvisibleDumpAloneUntilTheBackoffEnds(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	b := newBlobStep(t, 2*limit/32, 3*limit, 0)
	seeder := &recordingSeeder{}
	b.a.downloader = seeder
	b.a.NotifyBackfilled()
	idle := func() *retirementStep {
		return &retirementStep{run: func() error { return nil }, onError: func(error) {}}
	}
	var failures []error
	blobs := &retirementStep{run: b.a.antiquateBlobs, onError: func(err error) { failures = append(failures, err) }}

	b.a.retirementTick(idle(), idle(), blobs)
	dump := snaptype.BlobSidecars.FileInfo(b.dirs.Snap, 2*limit, 3*limit).Path
	old := time.Unix(1, 0)
	require.NoError(t, os.Chtimes(dump, old, old))
	b.a.retirementTick(idle(), idle(), blobs)

	info, err := os.Stat(dump)
	require.NoError(t, err)
	require.Equal(t, old, info.ModTime())
	require.Empty(t, seeder.seeded)
	require.Len(t, failures, 1)
}

func TestAntiquateBlobsWithoutAClockWaitsForEveryBlobBelowTheStart(t *testing.T) {
	const limit = uint64(snaptype.CaplinMergeLimit)
	b := newBlobStep(t, 0, 3*limit)
	b.boundArchive(t, limit+limit/2, nil)
	b.addBlobBlock(t, limit/2)

	require.NotPanics(t, func() { require.NoError(t, b.a.antiquateBlobs()) })
	require.Empty(t, blobSegmentStarts(b.sn))
}
