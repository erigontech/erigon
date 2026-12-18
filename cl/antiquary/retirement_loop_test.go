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
	"math"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
)

// tickHarness drives retirementTick without a ticker: each step counts its calls and
// returns whatever the test tells it to.
type tickHarness struct {
	a            *Antiquary
	blocks       *retirementStep
	merges       *retirementStep
	blobs        *retirementStep
	blocksRuns   int
	mergesRuns   int
	blobsRuns    int
	blocksFails  bool
	mergesFails  bool
	blobsFails   bool
	cancel       context.CancelFunc
	denebEnabled bool
}

func newTickHarness(t *testing.T) *tickHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	h := &tickHarness{cancel: cancel, denebEnabled: true}
	backfilled, blobBackfilled := &atomic.Bool{}, &atomic.Bool{}
	backfilled.Store(true)
	blobBackfilled.Store(true)

	h.a = &Antiquary{
		blocks:         true,
		ctx:            ctx,
		backfilled:     backfilled,
		blobBackfilled: blobBackfilled,
		cfg:            &clparams.BeaconChainConfig{DenebForkEpoch: 0},
	}
	h.blocks = &retirementStep{
		run: func() error {
			h.blocksRuns++
			if h.blocksFails {
				return errors.New("blocks failed")
			}
			return nil
		},
		onError: func(error) {},
	}
	h.merges = &retirementStep{
		run: func() error {
			h.mergesRuns++
			if h.mergesFails {
				return errors.New("merges failed")
			}
			return nil
		},
		onError: func(error) {},
	}
	h.blobs = &retirementStep{
		run: func() error {
			h.blobsRuns++
			if h.blobsFails {
				return errors.New("blobs failed")
			}
			return nil
		},
		onError: func(error) {},
	}
	return h
}

func (h *tickHarness) tick(n int) {
	for range n {
		h.a.retirementTick(h.blocks, h.merges, h.blobs)
	}
}

// ticksUntilBlobsRun ticks until the blobs step runs again and reports how many ticks
// its backoff refused first, so a test can assert the exact width of the gap.
func (h *tickHarness) ticksUntilBlobsRun(t *testing.T) int {
	t.Helper()
	before := h.blobsRuns
	for skipped := 0; skipped <= maxRetirementSkipTicks*2; skipped++ {
		h.tick(1)
		if h.blobsRuns > before {
			return skipped
		}
	}
	t.Fatal("blobs step never ran again")
	return 0
}

// A step that keeps failing must not drag its sibling down with it.
func TestRetirementTickBacksOffEachStepIndependently(t *testing.T) {
	h := newTickHarness(t)
	h.blocksFails = true

	h.tick(6)

	require.Equal(t, 6, h.blobsRuns, "a succeeding step must run on every tick")
	require.Less(t, h.blocksRuns, 6, "a failing step must be skipped on some ticks")
	require.Positive(t, h.blocksRuns)
}

func TestRetirementTickBacksOffMergesIndependently(t *testing.T) {
	h := newTickHarness(t)
	h.mergesFails = true

	h.tick(6)

	require.Equal(t, 6, h.blocksRuns, "a failing merge must not hold back dumps")
	require.Equal(t, 6, h.blobsRuns)
	require.Less(t, h.mergesRuns, 6)
	require.Positive(t, h.mergesRuns)
}

func TestRetirementTickBacksOffBlobsIndependently(t *testing.T) {
	h := newTickHarness(t)
	h.blobsFails = true

	h.tick(6)

	require.Equal(t, 6, h.blocksRuns)
	require.Less(t, h.blobsRuns, 6)
	require.Positive(t, h.blobsRuns)
}

// Success on one step must not clear the other's accumulated backoff.
func TestRetirementTickSuccessResetsOnlyItsOwnStep(t *testing.T) {
	h := newTickHarness(t)
	h.blobsFails = true
	h.tick(8)
	blobsAfterFailures := h.blobsRuns

	h.blocksFails = false
	h.tick(2)

	require.Equal(t, blobsAfterFailures, h.blobsRuns,
		"blocks succeeding must not reset the blobs backoff")
}

func TestRetirementTickRecoversAfterSuccess(t *testing.T) {
	h := newTickHarness(t)
	h.blobsFails = true
	h.tick(8)

	h.blobsFails = false
	// Enough ticks for the accumulated gap to elapse, then it must run every tick.
	h.tick(8)
	before := h.blobsRuns
	h.tick(3)

	require.Equal(t, before+3, h.blobsRuns)
}

// A success must clear the accumulated gap, not merely let the current one elapse:
// the next failure has to restart at the minimum width.
func TestRetirementTickSuccessClearsAccumulatedGap(t *testing.T) {
	h := newTickHarness(t)

	h.blobsFails = true
	for range 4 {
		h.ticksUntilBlobsRun(t)
	}
	require.Greater(t, h.ticksUntilBlobsRun(t), 1, "repeated failures must widen the gap")

	h.blobsFails = false
	h.ticksUntilBlobsRun(t)

	h.blobsFails = true
	h.ticksUntilBlobsRun(t)
	require.Equal(t, 1, h.ticksUntilBlobsRun(t),
		"after a success the next failure must restart at the minimum gap")
}

func TestRetirementTickSkipsBlobsBeforeDeneb(t *testing.T) {
	h := newTickHarness(t)
	h.a.cfg = &clparams.BeaconChainConfig{DenebForkEpoch: math.MaxUint64}

	h.tick(3)

	require.Equal(t, 3, h.blocksRuns)
	require.Zero(t, h.blobsRuns, "blobs must not be antiquated before Deneb")
}

func TestRetirementTickWaitsForBackfill(t *testing.T) {
	h := newTickHarness(t)
	h.a.backfilled.Store(false)
	h.tick(3)
	require.Zero(t, h.blocksRuns)
	require.Zero(t, h.blobsRuns)

	h.a.backfilled.Store(true)
	h.a.blobBackfilled.Store(false)
	h.tick(3)
	require.Equal(t, 3, h.blocksRuns)
	require.Zero(t, h.blobsRuns, "a node without a blob archive has pruned its blobs")

	h.a.blobs = true
	h.tick(3)
	require.Equal(t, 3, h.blobsRuns, "a blob archive still retires the complete segments below its lowest gap")
}

func TestRetirementTickStopsBlobsWhenCompletionIsRevoked(t *testing.T) {
	h := newTickHarness(t)
	h.a.NotifyBlobBackfilled(false)

	h.tick(3)

	require.Equal(t, 3, h.blocksRuns)
	require.Zero(t, h.blobsRuns)
}

// A failure during shutdown is not the step's fault, so it must not be counted.
func TestRetirementTickDoesNotBackOffOnShutdown(t *testing.T) {
	h := newTickHarness(t)
	h.blocksFails = true
	h.blobsFails = true
	h.cancel()

	h.tick(4)

	require.Equal(t, 4, h.blocksRuns)
	require.Equal(t, 4, h.blobsRuns)
}

func TestRetirementTickSkipsBlobsOnPrunedNode(t *testing.T) {
	h := newTickHarness(t)
	h.a.blocks = false
	h.tick(1)
	require.Equal(t, 1, h.blocksRuns)
	require.Zero(t, h.blobsRuns, "pruned node ran blob retirement")
}
