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
	"time"

	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/common"
)

func RunStallProbe(ctx context.Context, cfg *Cfg) {
	previousSlot := cfg.ethClock.GetCurrentSlot()
	previousHighestSeen := cfg.forkChoice.HighestSeen()
	var emptyPeer string

	for {
		nextSlot := cfg.ethClock.GetSlotTime(previousSlot + 1)
		if err := common.Sleep(ctx, time.Until(nextSlot)); err != nil {
			return
		}

		currentSlot := cfg.ethClock.GetCurrentSlot()
		highestSeen := cfg.forkChoice.HighestSeen()
		var previousEmptyPeer string
		if currentSlot == previousSlot+1 {
			previousEmptyPeer = emptyPeer
		}
		emptyPeer = ""
		if highestSeen == previousHighestSeen && !forkchoice.HeadSlotReady(highestSeen, currentSlot) && !cfg.syncedData.Syncing() {
			count := min(currentSlot-highestSeen, maxChainTipRequestCount)
			// The window ends at the clock, so after a long skip an empty reply still means no newer block.
			start := currentSlot - count + 1
			requestCtx, cancel := context.WithDeadline(ctx, cfg.ethClock.GetSlotTime(currentSlot+1))
			blocks, pid, err := cfg.rpc.SendBeaconBlocksByRangeReq(requestCtx, start, count)
			cancel()
			switch {
			case err != nil:
			case len(blocks) == 0:
				if previousEmptyPeer != "" && (previousEmptyPeer != pid || onlyPeer(cfg)) {
					cfg.forkChoice.MarkStallObserved(currentSlot, highestSeen)
				}
				emptyPeer = pid
			case slotsIncreasingWithin(blocks, start, start+count):
				cfg.forkChoice.ClearStallObserved()
			}
		}

		previousSlot = currentSlot
		previousHighestSeen = highestSeen
	}
}

// onlyPeer reports whether the node has at most one peer: it cannot sample a second one, so two empty
// replies in a row from that peer are the only stall evidence it can get.
func onlyPeer(cfg *Cfg) bool {
	n, err := cfg.rpc.Peers()
	return err == nil && n <= 1
}
