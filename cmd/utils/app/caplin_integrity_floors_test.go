package app

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestCaplinFloorsAt(t *testing.T) {
	const currentSlot = 14_000_000
	const distance = 300_000
	const archiveFrom = 9_000_000
	cfg := clparams.MainnetBeaconConfig
	blobWindow := cfg.MinEpochsForBlobSidecarsRequests * cfg.SlotsPerEpoch
	keepAll := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	for _, tc := range []struct {
		name          string
		retention     clparams.CaplinRetention
		blobsFromSlot uint64
		want          caplinIntegrityFloors
	}{
		{
			name: "window",
			want: caplinIntegrityFloors{blocksFromZero: false, blobs: currentSlot - blobWindow},
		},
		{
			name:      "sidecar distance",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: distance}},
			want:      caplinIntegrityFloors{blocksFromZero: true, blobs: currentSlot - blobWindow},
		},
		{
			name:      "bounded archive",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: archiveFrom}},
			want:      caplinIntegrityFloors{blocksFromZero: true, blobs: archiveFrom, blobArchive: true},
		},
		{
			name:      "keep-all",
			retention: keepAll,
			want:      caplinIntegrityFloors{blocksFromZero: true, statesFromZero: true, blobArchive: true},
		},
		{
			name:          "keep-all with chain DB floor",
			retention:     keepAll,
			blobsFromSlot: archiveFrom,
			want:          caplinIntegrityFloors{blocksFromZero: true, statesFromZero: true, blobs: archiveFrom, blobArchive: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, caplinFloorsAt(tc.retention, &cfg, currentSlot, tc.blobsFromSlot))
		})
	}

	floors, err := readCaplinIntegrityFloors(t.Context(), nil, nil, nil, archiveFrom, log.New())
	require.NoError(t, err)
	require.Equal(t, caplinIntegrityFloors{blocksFromZero: true, statesFromZero: true, blobs: archiveFrom, blobArchive: true}, floors)
}

func writeCaplinCheckSegment(t *testing.T, dirs datadir.Dirs, typ snaptype.Type, from uint64) {
	t.Helper()
	const limit = snaptype.CaplinMergeLimit
	info, _, ok := snaptype.ParseFileName(dirs.Snap, typ.FileName(version.ZeroVersion, from, from+limit))
	require.True(t, ok)
	c, err := seg.NewCompressor(t.Context(), "test", info.Path, dirs.Tmp, seg.DefaultCfg, log.LvlCrit, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for range limit {
		require.NoError(t, c.AddWord(nil))
	}
	require.NoError(t, c.Compress())
	require.NoError(t, snapshotsync.BeaconSimpleIdx(t.Context(), info, 1, dirs.Tmp, &background.Progress{}, log.LvlCrit, log.New()))
}

func TestCaplinBlockCheckUsesStoredRetention(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	for _, tc := range []struct {
		name      string
		retention *clparams.CaplinRetention
		second    uint64
		wantErr   string
	}{
		{"minimal", &clparams.CaplinRetention{}, 1_960_000, ""},
		{"sidecar distance", &clparams.CaplinRetention{Sidecars: clparams.CaplinFloor{Distance: 131_072}}, 1_960_000, ""},
		{"gap on a minimal node", &clparams.CaplinRetention{}, 1_970_000, "is not visible"},
		{"keep all blocks", &clparams.CaplinRetention{Blocks: true}, 1_960_000, "expected slot 0"},
		{"no stored retention", nil, 1_960_000, "expected slot 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			writeCaplinCheckSegment(t, dirs, snaptype.BeaconBlocks, 1_950_000)
			writeCaplinCheckSegment(t, dirs, snaptype.BeaconBlocks, tc.second)
			snaps := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, log.New())
			defer snaps.Close()
			require.NoError(t, snaps.OpenFolder())

			db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
			require.NoError(t, err)
			defer db.Close()
			if tc.retention != nil {
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					return beacon_indicies.WriteCaplinRetention(tx, *tc.retention)
				}))
			}
			genesisTime := uint64(time.Now().Unix()) - 2_000_000*cfg.SecondsPerSlot
			floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, func() (*uint64, error) { return &genesisTime, nil }, 0, log.New())
			require.NoError(t, err)
			err = integrity.CheckCaplinBlocks(t.Context(), snaps, &cfg, nil, floors.blocksFromZero, true, log.New())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.Equal(t, uint64(1_970_000), snaps.VisibleSegmentsMaxTo(snaptype.BeaconBlocks.Enum()))
				require.NoError(t, err)
			}
		})
	}
}

func openCaplinBlobCheck(t *testing.T, cfg *clparams.BeaconChainConfig, blobFrom uint64) (kv.RwDB, *freezeblocks.CaplinSnapshots) {
	t.Helper()
	const limit = snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	for from := uint64(0); from < blobFrom+2*limit; from += limit {
		writeCaplinCheckSegment(t, dirs, snaptype.BeaconBlocks, from)
	}
	writeCaplinCheckSegment(t, dirs, snaptype.BlobSidecars, blobFrom)
	snaps := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, log.New())
	t.Cleanup(snaps.Close)
	require.NoError(t, snaps.OpenFolder())

	db, err := caplin1.OpenCaplinIndexDb(t.Context(), dirs.CaplinIndexing)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	return db, snaps
}

func TestCaplinBlobCheckWithArchiveStartInsideServingWindow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.MinEpochsForBlobSidecarsRequests = 1_250
	db, snaps := openCaplinBlobCheck(t, &cfg, 20_000)
	retention := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 15_000}}
	floors := caplinFloorsAt(retention, &cfg, 44_000, 0)
	err := integrity.CheckCaplinBlobSidecars(t.Context(), db, snaps, &cfg, floors.blobs, floors.blobArchive, true, nil, log.New())
	require.NoError(t, err)
}

func TestCaplinBlobCheckAfterReducingArchiveToWindow(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.MinEpochsForBlobSidecarsRequests = 1_250
	db, snaps := openCaplinBlobCheck(t, &cfg, 20_000)
	genesisTime := uint64(time.Now().Unix()) - 44_000*cfg.SecondsPerSlot
	const start = 15_000
	for _, retention := range []clparams.CaplinRetention{
		{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: start}},
		{Blocks: true},
	} {
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return beacon_indicies.WriteCaplinRetention(tx, retention)
		}))
		floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, func() (*uint64, error) { return &genesisTime, nil }, start, log.New())
		require.NoError(t, err)
		err = integrity.CheckCaplinBlobSidecars(t.Context(), db, snaps, &cfg, floors.blobs, floors.blobArchive, true, nil, log.New())
		require.NoError(t, err, retention.Flags())
	}
}

func TestCaplinBlobCheckWithSidecarDistance(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	cfg.MinEpochsForBlobSidecarsRequests = 625
	db, snaps := openCaplinBlobCheck(t, &cfg, snaptype.CaplinMergeLimit)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteCaplinRetention(tx, clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: 35_000}})
	}))

	for _, tc := range []struct {
		name        string
		currentSlot uint64
		wantErr     string
	}{
		{"first file inside the serving window", 40_000, ""},
		{"first file above the serving window floor", 25_000, "missing blob snapshot coverage"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			genesisTime := uint64(time.Now().Unix()) - tc.currentSlot*cfg.SecondsPerSlot
			floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, func() (*uint64, error) { return &genesisTime, nil }, 0, log.New())
			require.NoError(t, err)
			err = integrity.CheckCaplinBlobSidecars(t.Context(), db, snaps, &cfg, floors.blobs, floors.blobArchive, true, nil, log.New())
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCaplinArchiveDoesNotNeedGenesisTime(t *testing.T) {
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	retention := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteCaplinRetention(tx, retention)
	}))

	floors, err := readCaplinIntegrityFloors(t.Context(), db, &clparams.MainnetBeaconConfig, func() (*uint64, error) {
		return nil, errors.New("unreadable genesis")
	}, 0, log.New())
	require.NoError(t, err)
	require.Equal(t, caplinIntegrityFloors{blocksFromZero: true, statesFromZero: true, blobArchive: true}, floors)
}

func TestReadCaplinIntegrityFloorsGenesisTime(t *testing.T) {
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteCaplinRetention(tx, clparams.CaplinRetention{})
	}))

	cfg := clparams.MainnetBeaconConfig
	genesisTime := cfg.MinGenesisTime + 86_400
	for _, tc := range []struct {
		name        string
		genesisTime *uint64
		clockStart  uint64
	}{
		{"stored genesis", &genesisTime, genesisTime},
		{"no genesis state", nil, cfg.MinGenesisTime},
	} {
		t.Run(tc.name, func(t *testing.T) {
			loadGenesisTime := func() (*uint64, error) { return tc.genesisTime, nil }
			clock := eth_clock.NewEthereumClock(tc.clockStart, common.Hash{}, &cfg)
			before := cfg.BlobSidecarServeRangeStartSlot(clock.GetCurrentSlot())
			floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, loadGenesisTime, 0, log.New())
			after := cfg.BlobSidecarServeRangeStartSlot(clock.GetCurrentSlot())
			require.NoError(t, err)
			require.Contains(t, []uint64{before, after}, floors.blobs)
		})
	}
}

func TestCaplinIntegrityUsesPendingRetention(t *testing.T) {
	db, err := caplin1.OpenCaplinIndexDb(t.Context(), t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	cfg := clparams.MainnetBeaconConfig
	retention := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 9_000_000}}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.WriteCaplinRetentionPending(tx, retention)
	}))

	genesisTime := uint64(time.Now().Unix()) - 14_000_000*cfg.SecondsPerSlot
	floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, func() (*uint64, error) { return &genesisTime, nil }, 0, log.New())
	require.NoError(t, err)
	require.Equal(t, caplinIntegrityFloors{blocksFromZero: true, blobs: 9_000_000, blobArchive: true}, floors)
}

func TestCaplinBlobCheckRequiresTheDenebSegmentAfterReducingArchive(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 412
	cfg.MinEpochsForBlobSidecarsRequests = 1_250
	db, snaps := openCaplinBlobCheck(t, &cfg, 20_000)
	floors := caplinFloorsAt(clparams.CaplinRetention{Blocks: true}, &cfg, 44_000, 10_005)
	err := integrity.CheckCaplinBlobSidecars(t.Context(), db, snaps, &cfg, floors.blobs, floors.blobArchive, true, nil, log.New())
	require.ErrorContains(t, err, "missing blob snapshot coverage 13184-20000")
}
