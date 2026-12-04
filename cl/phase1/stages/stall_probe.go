// Copyright 2026 The Erigon Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package stages

import (
	"context"
	"time"

	"github.com/erigontech/erigon/cl/phase1/forkchoice"
)

func RunStallProbe(ctx context.Context, cfg *Cfg) {
	var previousSlot uint64
	var previousHighestSeen uint64
	havePreviousSample := false

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		currentSlot := cfg.ethClock.GetCurrentSlot()
		highestSeen := cfg.forkChoice.HighestSeen()
		if havePreviousSample && currentSlot != previousSlot && highestSeen == previousHighestSeen && !forkchoice.HeadSlotReady(highestSeen, currentSlot) {
			count := min(currentSlot-highestSeen, maxChainTipRequestCount)
			requestCtx, cancel := context.WithDeadline(ctx, cfg.ethClock.GetSlotTime(currentSlot+1))
			blocks, _, err := cfg.rpc.SendBeaconBlocksByRangeReq(requestCtx, highestSeen+1, count)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
			} else {
				if len(blocks) == 0 {
					cfg.forkChoice.MarkStallObserved(currentSlot, highestSeen)
				} else {
					cfg.forkChoice.ClearStallObserved()
				}
			}
		}

		previousSlot = currentSlot
		previousHighestSeen = highestSeen
		havePreviousSample = true

		timer := time.NewTimer(time.Until(cfg.ethClock.GetSlotTime(currentSlot + 1)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
