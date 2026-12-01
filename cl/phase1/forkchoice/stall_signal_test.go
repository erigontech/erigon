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

package forkchoice

import (
	"testing"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/stretchr/testify/require"
)

func TestStallObserved(t *testing.T) {
	const mark = uint64(64)
	store := newTestForkChoiceStore(12, 3, 32, 0, 0, 0)

	require.False(t, store.StallObserved(mark), "unmarked")

	store.MarkStallObserved(0)
	require.False(t, store.StallObserved(0), "zero mark")

	store.highestSeen.Store(mark)
	store.MarkStallObserved(mark)
	require.True(t, store.StallObserved(mark+31), "fresh")
	require.False(t, store.StallObserved(mark+32), "expired")

	store.highestSeen.Store(mark + 1)
	require.False(t, store.StallObserved(mark+1), "head advanced")
}

func TestStallHorizonEpoch(t *testing.T) {
	beaconCfg := clparams.MainnetBeaconConfig
	beaconCfg.SlotsPerEpoch = 8
	slotsPerEpoch := beaconCfg.SlotsPerEpoch
	for _, headSlot := range []uint64{0, slotsPerEpoch - 1, 3 * slotsPerEpoch, 4*slotsPerEpoch - 1} {
		require.Equal(t, headSlot/slotsPerEpoch+4, StallHorizonEpoch(headSlot, &beaconCfg))
	}
}

func TestStallHorizonOnGnosis(t *testing.T) {
	_, cfg, _, err := clparams.GetConfigsByNetworkName("gnosis")
	require.NoError(t, err)
	const head = 64
	want := uint64(head)/cfg.SlotsPerEpoch + 4
	if got := StallHorizonEpoch(head, cfg); got != want {
		t.Errorf("Gnosis head 64: horizon=%d, want %d", got, want)
	}
}
