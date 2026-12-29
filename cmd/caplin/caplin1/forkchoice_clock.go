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

package caplin1

import (
	"context"
	"time"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
)

func nextForkChoiceTick(now time.Time, clock eth_clock.EthereumClock, cfg *clparams.BeaconChainConfig) time.Time {
	next := now.Truncate(time.Second).Add(time.Second)
	if now.Before(clock.GetSlotTime(0)) {
		return next
	}
	slot := clock.GetSlotByTime(now)
	start := clock.GetSlotTime(slot)
	gloas := clock.GetEpochAtSlot(slot) >= cfg.GloasForkEpoch
	deadlines := []uint64{cfg.AttestationDueMs(gloas)}
	if gloas {
		deadlines = append(deadlines, cfg.PayloadAttestationDueMs())
	}
	for _, due := range deadlines {
		deadline := start.Add(time.Duration(due) * time.Millisecond)
		if deadline.After(now) && deadline.Before(next) {
			next = deadline
		}
	}
	return next
}

func runForkChoiceClock(ctx context.Context, clock eth_clock.EthereumClock, cfg *clparams.BeaconChainConfig, onTick, onFastConfirmation func(uint64)) {
	if onFastConfirmation == nil {
		var next time.Time
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				now := clock.Now()
				if !now.Before(next) {
					onTick(uint64(now.UnixMilli()))
					next = nextForkChoiceTick(now, clock, cfg)
				}
				timer.Reset(min(next.Sub(clock.Now()), 100*time.Millisecond))
			}
		}
	}
	confirmationTicks := make(chan struct{})
	go func() {
		for ctx.Err() == nil {
			select {
			case <-confirmationTicks:
				onFastConfirmation(uint64(time.Now().UnixMilli()))
			case <-ctx.Done():
				return
			}
		}
	}()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			nowMs := uint64(time.Now().UnixMilli())
			onTick(nowMs)
			select {
			case confirmationTicks <- struct{}{}:
			default:
			}
		case <-ctx.Done():
			return
		}
	}
}
