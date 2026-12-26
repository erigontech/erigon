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

package stages

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary"
	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock_services "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/node/ethconfig"
)

type pruningLogHandler struct {
	records []*log.Record
}

func (h *pruningLogHandler) Log(record *log.Record) error {
	h.records = append(h.records, record)
	return nil
}

func (h *pruningLogHandler) Enabled(_ context.Context, _ log.Lvl) bool {
	return true
}

func TestCleanupAndPruningLogsPruneErrors(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	blobErr := errors.New("blob prune failed")
	columnErr := errors.New("column prune failed")
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0

	clock.EXPECT().GetCurrentSlot().Return(uint64(200_000))
	blobStore.EXPECT().PruneBelow(uint64(68_928)).Return(blobErr)
	peerDas.EXPECT().PruneBelow(uint64(199_900)).Return(columnErr)

	handler := &pruningLogHandler{}
	logger := log.New()
	logger.SetHandler(handler)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := &Cfg{
		indiciesDB: db,
		ethClock:   clock,
		beaconCfg:  &beaconCfg,
		blobStore:  blobStore,
		peerDas:    peerDas,
		caplinConfig: clparams.CaplinConfig{
			ColumnKeepSlots: 100,
		},
	}

	require.NoError(t, cleanupAndPruning(t.Context(), logger, cfg, Args{}))
	require.Len(t, handler.records, 2)
	require.Equal(t, "failed to prune blob sidecars", handler.records[0].Msg)
	require.Equal(t, "failed to prune data column sidecars", handler.records[1].Msg)
	require.Contains(t, handler.records[0].Ctx, blobErr)
	require.Contains(t, handler.records[1].Ctx, columnErr)
}

func TestCleanupAndPruningKeepsEveryBlobUnderArchiveFlags(t *testing.T) {
	for _, test := range []struct {
		name   string
		caplin clparams.CaplinConfig
	}{
		{name: "blobs-archive", caplin: clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: true}}, ColumnKeepSlots: 100}},
		{name: "blobs-no-pruning", caplin: clparams.CaplinConfig{BlobPruningDisabled: true, ColumnKeepSlots: 100}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
			peerDas := das_mock_services.NewMockPeerDas(ctrl)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			beaconCfg := clparams.MainnetBeaconConfig
			beaconCfg.DenebForkEpoch = 0

			clock.EXPECT().GetCurrentSlot().Return(uint64(200_000))
			// A zero floor is what makes PruneBelow a no-op; any other value deletes the
			// archive these flags exist to keep.
			blobStore.EXPECT().PruneBelow(uint64(0)).Return(nil)
			peerDas.EXPECT().PruneBelow(uint64(199_900)).Return(nil)

			cfg := &Cfg{
				indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
				ethClock:     clock,
				beaconCfg:    &beaconCfg,
				blobStore:    blobStore,
				peerDas:      peerDas,
				caplinConfig: test.caplin,
			}

			require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
		})
	}
}

func TestCleanupAndPruningBoundedBlobArchiveKeepsFromSlotAndServingWindow(t *testing.T) {
	const currentSlot = uint64(200_000)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	serveFloor := beaconCfg.BlobSidecarServeRangeStartSlot(currentSlot)
	require.Positive(t, serveFloor)

	for _, test := range []struct {
		name      string
		fromSlot  uint64
		wantFloor uint64
	}{
		{name: "from slot below the serving window", fromSlot: 10_000, wantFloor: 10_000},
		{name: "from slot inside the serving window", fromSlot: serveFloor + 1, wantFloor: serveFloor},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
			peerDas := das_mock_services.NewMockPeerDas(ctrl)
			clock := eth_clock.NewMockEthereumClock(ctrl)

			clock.EXPECT().GetCurrentSlot().Return(currentSlot)
			blobStore.EXPECT().PruneBelow(test.wantFloor).Return(nil)
			peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)

			cfg := &Cfg{
				indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
				ethClock:     clock,
				beaconCfg:    &beaconCfg,
				blobStore:    blobStore,
				peerDas:      peerDas,
				caplinConfig: clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Archive: true, Slot: test.fromSlot}}},
			}

			require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
		})
	}
}

func TestCleanupAndPruningResolvesZeroColumnKeepSlotsToTheSpecWindow(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)

	const head = 200_000
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	cfg := &Cfg{
		indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobStore,
		peerDas:      peerDas,
		caplinConfig: clparams.CaplinConfig{},
	}
	// Zero means the spec window, not "keep nothing"; the standalone cmd/caplin binary
	// leaves the field unset.
	specWindow := cfg.beaconCfg.MinEpochsForDataColumnSidecarsRequests * cfg.beaconCfg.SlotsPerEpoch

	clock.EXPECT().GetCurrentSlot().Return(uint64(head))
	blobStore.EXPECT().PruneBelow(uint64(68_928)).Return(nil)
	peerDas.EXPECT().PruneBelow(head - specWindow).Return(nil)

	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
}

func TestCleanupAndPruningKeepsConfiguredBlobRequestWindowWritable(t *testing.T) {
	const (
		head              = uint64(400_015)
		firstRetainedSlot = uint64(137_856)
	)

	ctrl := gomock.NewController(t)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	storage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 16
	beaconCfg.MinEpochsForBlobSidecarsRequests = 16_384
	beaconCfg.DenebForkEpoch = 0
	cfg := &Cfg{
		indiciesDB: db,
		ethClock:   clock,
		beaconCfg:  &beaconCfg,
		blobStore:  storage,
		peerDas:    peerDas,
		caplinConfig: clparams.CaplinConfig{
			ColumnKeepSlots: 1,
		},
	}

	clock.EXPECT().GetCurrentSlot().Return(head)
	peerDas.EXPECT().PruneBelow(head - 1).Return(nil)
	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))

	root := common.Hash{1}
	sidecar := cltypes.NewBlobSidecar(
		0,
		&cltypes.Blob{},
		common.Bytes48{},
		common.Bytes48{},
		&cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: firstRetainedSlot}},
		solid.NewHashVector(cltypes.CommitmentBranchSize),
	)
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))
	_, found, err := storage.ReadBlobSidecars(t.Context(), firstRetainedSlot, root)
	require.NoError(t, err)
	require.True(t, found)

	prunedRoot := common.Hash{2}
	prunedSidecar := cltypes.NewBlobSidecar(
		0,
		&cltypes.Blob{},
		common.Bytes48{},
		common.Bytes48{},
		&cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: firstRetainedSlot - 1}},
		solid.NewHashVector(cltypes.CommitmentBranchSize),
	)
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), prunedRoot, []*cltypes.BlobSidecar{prunedSidecar}))
	_, found, err = storage.ReadBlobSidecars(t.Context(), firstRetainedSlot-1, prunedRoot)
	require.NoError(t, err)
	require.False(t, found)
}

func TestCleanupAndPruningKeepsSidecarsInsideADistanceAboveTheWindow(t *testing.T) {
	const (
		head     = uint64(1_000_000)
		distance = uint64(300_000)
		inside   = uint64(750_000)
		outside  = uint64(600_000)
	)
	ctrl := gomock.NewController(t)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0
	blobs := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	columns := blob_storage.NewDataColumnStore(afero.NewMemMapFs(), &beaconCfg, beaconevents.NewEventEmitter())
	if clparams.GetBeaconConfig() == nil {
		global := clparams.MainnetBeaconConfig
		clparams.InitGlobalStaticConfig(&global)
	}
	for root, slot := range map[common.Hash]uint64{{1}: inside, {2}: outside} {
		header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
		blob := cltypes.NewBlobSidecar(0, &cltypes.Blob{}, common.Bytes48{}, common.Bytes48{}, header, solid.NewHashVector(cltypes.CommitmentBranchSize))
		require.NoError(t, blobs.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{blob}))
		column := cltypes.NewDataColumnSidecar()
		column.SignedBlockHeader = header
		require.NoError(t, columns.WriteColumnSidecars(t.Context(), root, 0, column))
	}

	clock.EXPECT().GetCurrentSlot().Return(head)
	peerDas.EXPECT().PruneBelow(gomock.Any()).DoAndReturn(columns.PruneBelow)
	cfg := &Cfg{
		indiciesDB:   db,
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobs,
		peerDas:      peerDas,
		caplinConfig: clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: distance}}},
	}

	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))

	for root, want := range map[common.Hash]bool{{1}: true, {2}: false} {
		slot := inside
		if root == (common.Hash{2}) {
			slot = outside
		}
		_, found, err := blobs.ReadBlobSidecars(t.Context(), slot, root)
		require.NoError(t, err)
		assert.Equal(t, want, found, "blob at slot %d", slot)
		found, err = columns.ColumnSidecarExists(t.Context(), slot, root, 0)
		require.NoError(t, err)
		assert.Equal(t, want, found, "column at slot %d", slot)
	}
}

func TestCleanupAndPruningRetiresNoBlobSnapshotsForASidecarDistance(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	dirs := datadir.New(t.TempDir())
	writeSegment := func(from uint64) {
		f, _, ok := snaptype.ParseFileName(dirs.Snap, snaptype.BlobSidecars.FileName(version.ZeroVersion, from, from+limit))
		require.True(t, ok)
		compressor, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
		require.NoError(t, err)
		defer compressor.Close()
		for range limit {
			require.NoError(t, compressor.AddWord(nil))
		}
		require.NoError(t, compressor.Compress())
		require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 1, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
	}
	writeSegment(0)
	writeSegment(limit)
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: "mainnet"}, &beaconCfg, dirs, log.New())
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	clock.EXPECT().GetCurrentSlot().Return(uint64(1_000_000))
	blobStore.EXPECT().PruneBelow(uint64(700_000)).Return(nil)
	peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	cfg := &Cfg{
		indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobStore,
		peerDas:      peerDas,
		antiquary:    antiquary.NewAntiquary(t.Context(), nil, nil, nil, &beaconCfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, nil),
		caplinConfig: clparams.CaplinConfig{Retention: clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 300_000}}},
	}

	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))

	view := sn.View()
	defer view.Close()
	require.Len(t, view.BlobSidecars(), 2)
}

func writePruningBlobSegment(t *testing.T, dirs datadir.Dirs, f snaptype.FileInfo, blobSlot uint64) {
	t.Helper()
	compressor, err := seg.NewCompressor(t.Context(), "test", f.Path, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	defer compressor.Close()
	for slot := f.From; slot < f.To; slot++ {
		var word []byte
		if slot == blobSlot {
			header := &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}}
			blob := cltypes.NewBlobSidecar(0, &cltypes.Blob{}, common.Bytes48{}, common.Bytes48{}, header, solid.NewHashVector(cltypes.CommitmentBranchSize))
			word, err = blob.EncodeSSZ(nil)
			require.NoError(t, err)
		}
		require.NoError(t, compressor.AddWord(word))
	}
	require.NoError(t, compressor.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), f, 1, dirs.Tmp, &background.Progress{}, log.LvlDebug, log.New()))
}

func TestCleanupAndPruningRetiresBlobSnapshotsByFloor(t *testing.T) {
	const limit = snaptype.CaplinMergeLimit
	const end = uint64(4 * limit)
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	for _, tc := range []struct {
		name      string
		head      uint64
		stored    bool
		sidecars  clparams.CaplinFloor
		disabled  bool
		unopened  bool
		wantFloor uint64
		wantFirst uint64
	}{
		{name: "minimal", head: 160_000, stored: true, wantFloor: 28_928, wantFirst: 2 * limit},
		{name: "minimal on restart", head: 160_000, stored: true, unopened: true, wantFloor: 28_928, wantFirst: 2 * limit},
		{name: "minimal without a stored regime", head: 160_000, wantFloor: 28_928},
		{name: "distance", head: 160_000, stored: true, sidecars: clparams.CaplinFloor{Distance: 150_000}, wantFloor: 10_000, wantFirst: limit},
		{name: "distance past tip", head: 1_000_000, stored: true, sidecars: clparams.CaplinFloor{Distance: 300_000}, wantFloor: 700_000, wantFirst: 3 * limit},
		{name: "distance without a stored regime", head: 1_000_000, sidecars: clparams.CaplinFloor{Distance: 300_000}, wantFloor: 700_000},
		{name: "keep-all", head: 160_000, stored: true, sidecars: clparams.CaplinFloor{Archive: true}},
		{name: "blobs-no-pruning", head: 160_000, stored: true, disabled: true},
		{name: "from slot", head: 160_000, stored: true, sidecars: clparams.CaplinFloor{Archive: true, Slot: 15_000}, wantFloor: 15_000, wantFirst: limit},
		{name: "from slot without a stored regime", head: 160_000, sidecars: clparams.CaplinFloor{Archive: true, Slot: 15_000}, wantFloor: 15_000, wantFirst: limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			blobSlot := min(tc.wantFloor, end-1)
			for from := uint64(0); from < end; from += limit {
				writePruningBlobSegment(t, dirs, snaptype.BlobSidecars.FileInfo(dirs.Snap, from, from+limit), blobSlot)
			}
			freeze := ethconfig.BlocksFreezing{ChainName: "mainnet"}
			sn := freezeblocks.NewCaplinSnapshots(freeze, &beaconCfg, dirs, log.New())
			t.Cleanup(sn.Close)
			if !tc.unopened {
				require.NoError(t, sn.OpenFolder())
				require.Equal(t, end, sn.FrozenBlobs())
			}

			ctrl := gomock.NewController(t)
			blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
			peerDas := das_mock_services.NewMockPeerDas(ctrl)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			clock.EXPECT().GetCurrentSlot().Return(tc.head)
			blobStore.EXPECT().PruneBelow(tc.wantFloor).Return(nil)
			peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
			retention := clparams.CaplinRetention{Blocks: tc.sidecars.Archive, Sidecars: tc.sidecars}
			cfg := &Cfg{
				indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
				ethClock:     clock,
				beaconCfg:    &beaconCfg,
				blobStore:    blobStore,
				peerDas:      peerDas,
				antiquary:    antiquary.NewAntiquary(t.Context(), nil, nil, nil, &beaconCfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, retention.Blocks, tc.sidecars.Archive, false, nil),
				caplinConfig: clparams.CaplinConfig{Retention: retention, RetentionStored: tc.stored, BlobPruningDisabled: tc.disabled},
			}
			require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
			for from := uint64(0); from < end; from += limit {
				f := snaptype.BlobSidecars.FileInfo(dirs.Snap, from, from+limit)
				idx := filepath.Join(dirs.Snap, snaptype.BlobSidecars.IdxFileName(f.Version, f.From, f.To))
				if from < tc.wantFirst {
					require.NoFileExists(t, f.Path)
					require.NoFileExists(t, idx)
				} else {
					require.FileExists(t, f.Path)
					require.FileExists(t, idx)
				}
			}
			require.Equal(t, end, sn.FrozenBlobs())
			sn.Close()

			reopened := freezeblocks.NewCaplinSnapshots(freeze, &beaconCfg, dirs, log.New())
			defer reopened.Close()
			require.NoError(t, reopened.OpenFolder())
			require.Equal(t, end, reopened.FrozenBlobs())
			sidecars, err := reopened.ReadBlobSidecars(blobSlot)
			require.NoError(t, err)
			require.Len(t, sidecars, 1)
			require.Equal(t, blobSlot, sidecars[0].SignedBlockHeader.Header.Slot)
		})
	}
}

func TestCleanupAndPruningPrunesColumnsBeforeBlobSnapshotRetirement(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	unsupported := snaptype.BlobSidecars.Versions().Current.BumpMajor()
	name := snaptype.BlobSidecars.FileName(unsupported, 0, snaptype.CaplinMergeLimit)
	f, _, ok := snaptype.ParseFileName(dirs.Snap, name)
	require.True(t, ok)
	writePruningBlobSegment(t, dirs, f, 0)

	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.DenebForkEpoch = 0
	freeze := ethconfig.BlocksFreezing{ChainName: "mainnet"}
	sn := freezeblocks.NewCaplinSnapshots(freeze, &beaconCfg, dirs, log.New())
	t.Cleanup(sn.Close)

	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	clock.EXPECT().GetCurrentSlot().Return(uint64(160_000))
	blobStore.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	cfg := &Cfg{
		indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobStore,
		peerDas:      peerDas,
		antiquary:    antiquary.NewAntiquary(t.Context(), nil, nil, nil, &beaconCfg, dirs, nil, nil, nil, sn, nil, nil, log.New(), false, false, false, false, nil),
		caplinConfig: clparams.CaplinConfig{RetentionStored: true},
	}

	defer func() {
		assert.Contains(t, recover(), "Snapshot file is newer than this Erigon build supports: file="+name)
	}()
	_ = cleanupAndPruning(t.Context(), log.New(), cfg, Args{})
}

// The serving window is epoch-based: the earliest required column starts at the first slot
// of current_epoch - MIN_EPOCHS, so subtracting a slot count from a head that sits inside
// an epoch cuts above the boundary and deletes data the node must still serve.
func TestCleanupAndPruningColumnFloorLandsOnTheEpochBoundary(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)

	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 12
	beaconCfg.MinEpochsForDataColumnSidecarsRequests = 4096
	beaconCfg.DenebForkEpoch = 0
	beaconCfg.FuluForkEpoch = 0

	// 59159 is 11 slots into epoch 4929, so the slot-distance floor overshoots by 11.
	const head = 59_159
	const wantFloor = 9_996 // (4929 - 4096) * 12

	cfg := &Cfg{
		indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobStore,
		peerDas:      peerDas,
		caplinConfig: clparams.CaplinConfig{},
	}

	clock.EXPECT().GetCurrentSlot().Return(uint64(head))
	blobStore.EXPECT().PruneBelow(uint64(9_996)).Return(nil)
	peerDas.EXPECT().PruneBelow(uint64(wantFloor)).Return(nil)

	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
}

// An explicit --caplin.columns-keep-slots is a slot count, not an epoch window, so it must
// keep cutting at that exact distance from the head.
func TestCleanupAndPruningKeepsExplicitColumnSlotsUnaligned(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)

	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 12
	beaconCfg.DenebForkEpoch = 0

	const head = 59_159
	cfg := &Cfg{
		indiciesDB:   mdbxtest.NewTestDB(t, dbcfg.ChainDB),
		ethClock:     clock,
		beaconCfg:    &beaconCfg,
		blobStore:    blobStore,
		peerDas:      peerDas,
		caplinConfig: clparams.CaplinConfig{ColumnKeepSlots: 1_000},
	}

	clock.EXPECT().GetCurrentSlot().Return(uint64(head))
	blobStore.EXPECT().PruneBelow(uint64(9_996)).Return(nil)
	peerDas.EXPECT().PruneBelow(uint64(head - 1_000)).Return(nil)

	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{}))
}

func TestCleanupAndPruningFollowsBlockArchivePolicyForEnvelopeSignatures(t *testing.T) {
	for _, test := range []struct {
		name          string
		archiveBlocks bool
		wantBefore    bool
	}{
		{name: "non-archive", wantBefore: false},
		{name: "archive", archiveBlocks: true, wantBefore: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
			peerDas := das_mock_services.NewMockPeerDas(ctrl)
			clock := eth_clock.NewMockEthereumClock(ctrl)
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			const head = uint64(2_000_017)
			windowStart := uint64(943_232)
			slotBefore := windowStart - 1
			slotAt := windowStart
			rootBefore := common.Hash{1}
			rootAt := common.Hash{2}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := beacon_indicies.WriteHighestFinalized(tx, head); err != nil {
					return err
				}
				if err := beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, slotBefore, rootBefore, common.Bytes96{1}); err != nil {
					return err
				}
				return beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, slotAt, rootAt, common.Bytes96{2})
			}))

			clock.EXPECT().GetCurrentSlot().Return(head)
			blobStore.EXPECT().PruneBelow(gomock.Any()).Return(nil)
			peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
			cfg := &Cfg{
				indiciesDB: db,
				ethClock:   clock,
				beaconCfg:  &clparams.MainnetBeaconConfig,
				blobStore:  blobStore,
				peerDas:    peerDas,
				caplinConfig: clparams.CaplinConfig{
					Retention: clparams.CaplinRetention{Blocks: test.archiveBlocks},
				},
			}

			require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{seenSlot: head}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				_, foundBefore, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, slotBefore, rootBefore)
				require.NoError(t, err)
				require.Equal(t, test.wantBefore, foundBefore)
				_, foundAt, err := beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, slotAt, rootAt)
				require.NoError(t, err)
				require.True(t, foundAt)
				return nil
			}))
		})
	}
}

func runBlockPruning(t *testing.T, seenSlot, currentSlot, highestFinalized uint64, slots []uint64) map[uint64]bool {
	t.Helper()
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	beaconCfg := clparams.MainnetBeaconConfig
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := &Cfg{
		indiciesDB: db,
		ethClock:   clock,
		beaconCfg:  &beaconCfg,
		blobStore:  blobStore,
		peerDas:    peerDas,
	}

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for _, slot := range slots {
		require.NoError(t, tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, common.Hash{1}), []byte{1}))
	}
	require.NoError(t, beacon_indicies.WriteHighestFinalized(tx, highestFinalized))
	require.NoError(t, tx.Commit())

	clock.EXPECT().GetCurrentSlot().Return(currentSlot)
	blobStore.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{seenSlot: seenSlot}))

	roTx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer roTx.Rollback()
	kept := make(map[uint64]bool, len(slots))
	for _, slot := range slots {
		found, err := roTx.Has(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, common.Hash{1}))
		require.NoError(t, err)
		kept[slot] = found
	}
	return kept
}

func TestCleanupAndPruningKeepsBlocksForTheBlockRequestWindow(t *testing.T) {
	// Epoch 62500 minus MIN_EPOCHS_FOR_BLOCK_REQUESTS (33024) starts at slot 943232.
	kept := runBlockPruning(t, 2_000_017, 2_000_017, 2_000_017, []uint64{943_231, 943_232, 999_999, 2_000_017})
	require.Equal(t, map[uint64]bool{943_231: false, 943_232: true, 999_999: true, 2_000_017: true}, kept)
}

func TestCleanupAndPruningKeepsBlocksAfterTheFinalizedCheckpoint(t *testing.T) {
	// Highest finalized slot 900031 is the last slot of epoch 28125, which starts at slot 900000.
	kept := runBlockPruning(t, 2_000_017, 2_000_017, 900_031, []uint64{899_999, 900_000, 943_231})
	require.Equal(t, map[uint64]bool{899_999: false, 900_000: true, 943_231: true}, kept)
}

func TestCleanupAndPruningBoundsBlocksPrunedPerRun(t *testing.T) {
	slots := make([]uint64, snaptype.CaplinMergeLimit+1)
	for i := range slots {
		slots[i] = uint64(i)
	}
	kept := runBlockPruning(t, 2_000_017, 2_000_017, 2_000_017, slots)
	require.False(t, kept[snaptype.CaplinMergeLimit-1])
	require.True(t, kept[snaptype.CaplinMergeLimit])
}

func TestCleanupAndPruningBoundsEnvelopeSignaturesPrunedPerRun(t *testing.T) {
	ctrl := gomock.NewController(t)
	blobStore := blob_mock_services.NewMockBlobStorage(ctrl)
	peerDas := das_mock_services.NewMockPeerDas(ctrl)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	cfg := &Cfg{
		indiciesDB: db,
		ethClock:   clock,
		beaconCfg:  &clparams.MainnetBeaconConfig,
		blobStore:  blobStore,
		peerDas:    peerDas,
	}
	const head = uint64(2_000_017)
	root := common.Hash{1}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot := uint64(0); slot <= snaptype.CaplinMergeLimit; slot++ {
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), []byte{1}); err != nil {
				return err
			}
			if err := beacon_indicies.WriteExecutionPayloadEnvelopeSignature(tx, slot, root, common.Bytes96{1}); err != nil {
				return err
			}
		}
		return beacon_indicies.WriteHighestFinalized(tx, head)
	}))

	clock.EXPECT().GetCurrentSlot().Return(head)
	blobStore.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	peerDas.EXPECT().PruneBelow(gomock.Any()).Return(nil)
	require.NoError(t, cleanupAndPruning(t.Context(), log.New(), cfg, Args{seenSlot: head}))

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		found, err := tx.Has(kv.BeaconBlocks, dbutils.BlockBodyKey(snaptype.CaplinMergeLimit-1, root))
		require.NoError(t, err)
		require.False(t, found)
		found, err = tx.Has(kv.BeaconBlocks, dbutils.BlockBodyKey(snaptype.CaplinMergeLimit, root))
		require.NoError(t, err)
		require.True(t, found)
		_, found, err = beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, snaptype.CaplinMergeLimit-1, root)
		require.NoError(t, err)
		require.False(t, found)
		_, found, err = beacon_indicies.ReadExecutionPayloadEnvelopeSignature(tx, snaptype.CaplinMergeLimit, root)
		require.NoError(t, err)
		require.True(t, found)
		return nil
	}))
}

func TestCleanupAndPruningUsesTheWallClockWhenItIsBehindTheStageHead(t *testing.T) {
	// The wall clock at slot 2000031 is in epoch 62500, whose window starts at slot 943232.
	kept := runBlockPruning(t, 2_000_032, 2_000_031, 2_000_032, []uint64{943_231, 943_232})
	require.Equal(t, map[uint64]bool{943_231: false, 943_232: true}, kept)
}

func TestCleanupAndPruningKeepsBlocksWhileFinalityIsUnknown(t *testing.T) {
	kept := runBlockPruning(t, 2_000_017, 2_000_017, 0, []uint64{0, 943_231})
	require.Equal(t, map[uint64]bool{0: true, 943_231: true}, kept)
}
