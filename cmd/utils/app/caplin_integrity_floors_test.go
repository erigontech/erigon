package app

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

func TestCaplinFloorsAt(t *testing.T) {
	const currentSlot = 14_000_000
	const distance = 300_000
	const archiveFrom = 9_000_000
	cfg := clparams.MainnetBeaconConfig
	blockWindow := cfg.MinEpochsForBlockRequests() * cfg.SlotsPerEpoch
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
			want: caplinIntegrityFloors{blocks: currentSlot - blockWindow, blobs: currentSlot - blobWindow},
		},
		{
			name:      "sidecar distance",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Distance: distance}},
			want:      caplinIntegrityFloors{blobs: currentSlot - distance},
		},
		{
			name:      "bounded archive",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: archiveFrom}},
			want:      caplinIntegrityFloors{blobs: archiveFrom, blobArchive: true},
		},
		{
			name:      "keep-all",
			retention: keepAll,
			want:      caplinIntegrityFloors{statesFromZero: true, blobArchive: true},
		},
		{
			name:          "keep-all with chain DB floor",
			retention:     keepAll,
			blobsFromSlot: archiveFrom,
			want:          caplinIntegrityFloors{statesFromZero: true, blobs: archiveFrom, blobArchive: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, caplinFloorsAt(tc.retention, &cfg, currentSlot, tc.blobsFromSlot))
		})
	}

	floors, err := readCaplinIntegrityFloors(t.Context(), nil, nil, nil, archiveFrom, log.New())
	require.NoError(t, err)
	require.Equal(t, caplinIntegrityFloors{statesFromZero: true, blobs: archiveFrom, blobArchive: true}, floors)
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
			before := cfg.BlockServeRangeStartSlot(clock.GetCurrentSlot())
			floors, err := readCaplinIntegrityFloors(t.Context(), db, &cfg, loadGenesisTime, 0, log.New())
			after := cfg.BlockServeRangeStartSlot(clock.GetCurrentSlot())
			require.NoError(t, err)
			require.Contains(t, []uint64{before, after}, floors.blocks)
		})
	}
}
