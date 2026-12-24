package app

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/log/v3"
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
			want: caplinIntegrityFloors{currentSlot - blockWindow, math.MaxUint64, currentSlot - blobWindow, false},
		},
		{
			name:      "sidecar distance",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Slot: distance}},
			want:      caplinIntegrityFloors{0, math.MaxUint64, currentSlot - distance, false},
		},
		{
			name:      "bounded archive",
			retention: clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: archiveFrom}},
			want:      caplinIntegrityFloors{0, math.MaxUint64, archiveFrom, true},
		},
		{
			name:      "keep-all",
			retention: keepAll,
			want:      caplinIntegrityFloors{0, 0, 0, true},
		},
		{
			name:          "keep-all with chain DB floor",
			retention:     keepAll,
			blobsFromSlot: archiveFrom,
			want:          caplinIntegrityFloors{0, 0, archiveFrom, true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, caplinFloorsAt(tc.retention, &cfg, currentSlot, tc.blobsFromSlot))
		})
	}

	floors, err := readCaplinIntegrityFloors(t.Context(), nil, nil, archiveFrom, log.New())
	require.NoError(t, err)
	require.Equal(t, caplinIntegrityFloors{blobs: archiveFrom, blobArchive: true}, floors)
}
