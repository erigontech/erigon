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
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

type slowChainSegmentGraph struct{ fork_graph.ForkGraph }

func (g slowChainSegmentGraph) AddChainSegment(block *cltypes.SignedBeaconBlock, fullValidation bool) (*state.CachingBeaconState, fork_graph.ChainSegmentInsertionResult, error) {
	time.Sleep(2 * time.Second)
	return g.ForkGraph.AddChainSegment(block, fullValidation)
}

func TestOnBlockLatencyExcludesChainSegmentProcessing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		blocks, anchor, _ := tests.GetElectraRandom()
		block := blocks[0]
		slot := block.Block.Slot
		store := newBlockTestStore(t, anchor)
		store.OnTick(slotStartTimeMs(store, slot))
		store.forkGraph = slowChainSegmentGraph{store.forkGraph}
		clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
		clock.EXPECT().GetCurrentSlot().Return(slot)
		clock.EXPECT().GetSlotTime(slot).Return(time.Now().Add(-time.Second))
		store.ethClock = clock

		latency := metrics.GetOrCreateGauge("block_importing_latency")
		latency.Set(-1)
		require.NoError(t, store.OnBlock(t.Context(), block, false, true, false))
		require.Equal(t, float64(1000), latency.GetValue())
	})
}

// block_importing_latency must be recorded for a block imported in its own
// (current) slot, and skipped for older blocks (e.g. backfill), so the gauge
// reflects head-arrival latency rather than block age.
func TestCollectOnBlockLatency(t *testing.T) {
	ctrl := gomock.NewController(t)
	clock := eth_clock.NewMockEthereumClock(ctrl)
	g := metrics.GetOrCreateGauge("block_importing_latency")
	observedAt := time.Now()

	// A non-current-slot block (e.g. backfill) must not update the metric.
	g.Set(-1)
	collectOnBlockLatencyToUnixTime(clock, 99, 100, observedAt)
	require.Equal(t, float64(-1), g.GetValue(), "non-current-slot block must not update the metric")

	// A current-slot block must record a non-negative latency.
	clock.EXPECT().GetSlotTime(uint64(100)).Return(observedAt.Add(-1500 * time.Millisecond))
	collectOnBlockLatencyToUnixTime(clock, 100, 100, observedAt)
	require.Equal(t, float64(1500), g.GetValue())
}
