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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
)

func TestForkChoiceClockIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var ticks atomic.Uint64
		cfg := clparams.MainnetBeaconConfig
		clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), [32]byte{}, &cfg)
		go runForkChoiceClock(ctx, clock, &cfg, func(uint64) { ticks.Add(1) }, nil)
		time.Sleep(999 * time.Millisecond)
		synctest.Wait()
		require.EqualValues(t, 1, ticks.Load())
	})
}

func TestForkChoiceClockStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := clparams.MainnetBeaconConfig
		start := time.Now()
		clock := eth_clock.NewEthereumClockWithNow(uint64(start.Unix()), [32]byte{}, &cfg, func() time.Time {
			if time.Since(start) >= 10*time.Millisecond {
				return time.Now().Add(time.Second)
			}
			return time.Now()
		})
		var last atomic.Uint64
		go runForkChoiceClock(ctx, clock, &cfg, last.Store, nil)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		require.GreaterOrEqual(t, last.Load(), uint64(start.Add(time.Second).UnixMilli()))
	})
}

func TestForkChoiceClockDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := clparams.BeaconChainConfig{
			SecondsPerSlot: 2, SlotsPerEpoch: 2, GloasForkEpoch: 1,
			AttestationDueBps: 3333, AttestationDueBpsGloas: 2222, PayloadAttestationDueBps: 7777,
		}
		start := time.Now()
		clock := eth_clock.NewEthereumClock(uint64(start.Unix()+1), [32]byte{}, &cfg)
		var ticks []uint64
		go runForkChoiceClock(ctx, clock, &cfg, func(ms uint64) {
			ticks = append(ticks, ms-uint64(start.UnixMilli()))
		}, nil)
		time.Sleep(7100 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, []uint64{0, 1000, 1667, 2000, 3000, 3667, 4000, 5000, 5444, 6000, 6555, 7000}, ticks)
	})
}

func TestForkChoiceClock(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "disabled"
		if enabled {
			name = "slow fast confirmation"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var ticks, confirmations atomic.Uint64
				var onFastConfirmation func(uint64)
				if enabled {
					onFastConfirmation = func(uint64) {
						confirmations.Add(1)
						<-ctx.Done()
					}
				}
				cfg := clparams.BeaconChainConfig{SecondsPerSlot: 1, SlotsPerEpoch: 8, AttestationDueBps: 200, GloasForkEpoch: 1}
				clock := eth_clock.NewEthereumClock(uint64(time.Now().Unix()), [32]byte{}, &cfg)
				go runForkChoiceClock(ctx, clock, &cfg, func(uint64) { ticks.Add(1) }, onFastConfirmation)
				time.Sleep(10 * time.Millisecond)
				synctest.Wait()
				before := ticks.Load()
				time.Sleep(20 * time.Millisecond)
				synctest.Wait()
				require.Greater(t, ticks.Load(), before, "fast confirmation must not stop clock updates")
				if enabled {
					require.EqualValues(t, 1, confirmations.Load(), "slow calculations must not overlap")
				}
				cancel()
				synctest.Wait()
				stopped := ticks.Load()
				time.Sleep(20 * time.Millisecond)
				require.Equal(t, stopped, ticks.Load())
			})
		})
	}
}
