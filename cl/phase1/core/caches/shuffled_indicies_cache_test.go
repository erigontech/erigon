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

package caches_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/common"
)

func useFreshCaches(t *testing.T) {
	t.Helper()
	prevMain := caches.ShuffledIndiciesCacheGlobal
	prevLookahead := caches.LookaheadShuffledIndiciesCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	caches.LookaheadShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("lookahead_shuffled_indicies", caches.MaxLookaheadShuffledIndiciesCacheSize)
	t.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = prevMain
		caches.LookaheadShuffledIndiciesCacheGlobal = prevLookahead
	})
}

func TestGetShuffledIndicies(t *testing.T) {
	blockRoot := common.Hash{0x01}
	stateRoot := common.Hash{0x02}
	mainShuffle := []uint32{1, 2, 3}
	lookaheadShuffle := []uint32{3, 2, 1}

	t.Run("skips when MinSeedLookahead or MaxSeedLookahead is zero", func(t *testing.T) {
		cases := []struct {
			name string
			min  uint64
			max  uint64
		}{
			{name: "MinSeedLookahead zero", min: 0, max: clparams.MainnetBeaconConfig.MaxSeedLookahead},
			{name: "MaxSeedLookahead zero", min: 1, max: 0},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				useFreshCaches(t)
				cfg := clparams.MainnetBeaconConfig
				cfg.MinSeedLookahead = tc.min
				cfg.MaxSeedLookahead = tc.max
				caches.ShuffledIndiciesCacheGlobal.Put(2, blockRoot, mainShuffle)
				caches.LookaheadShuffledIndiciesCacheGlobal.Put(2, stateRoot, lookaheadShuffle)

				called := false
				got, ok := caches.GetShuffledIndicies(&cfg, 2, func(uint64) (common.Hash, common.Hash, bool) {
					called = true
					return blockRoot, stateRoot, true
				})
				require.False(t, ok)
				require.Nil(t, got)
				require.False(t, called)
			})
		}
	})

	t.Run("rejects epoch below two and nil config", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		for _, epoch := range []uint64{0, 1} {
			caches.ShuffledIndiciesCacheGlobal.Put(epoch, blockRoot, mainShuffle)
			got, ok := caches.GetShuffledIndicies(&cfg, epoch, func(uint64) (common.Hash, common.Hash, bool) {
				t.Fatal("callback must not run")
				return common.Hash{}, common.Hash{}, false
			})
			require.False(t, ok)
			require.Nil(t, got)
		}

		got, ok := caches.GetShuffledIndicies(nil, 2, func(uint64) (common.Hash, common.Hash, bool) {
			t.Fatal("callback must not run")
			return common.Hash{}, common.Hash{}, false
		})
		require.False(t, ok)
		require.Nil(t, got)
	})

	t.Run("uses expected key slot and prefers main over lookahead", func(t *testing.T) {
		for _, lookahead := range []uint64{1, 2} {
			useFreshCaches(t)
			cfg := clparams.MainnetBeaconConfig
			cfg.MinSeedLookahead = lookahead
			caches.ShuffledIndiciesCacheGlobal.Put(3, blockRoot, mainShuffle)
			caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, lookaheadShuffle)

			var gotSlot uint64
			got, ok := caches.GetShuffledIndicies(&cfg, 3, func(slot uint64) (common.Hash, common.Hash, bool) {
				gotSlot = slot
				return blockRoot, stateRoot, true
			})
			require.True(t, ok)
			require.Equal(t, 2*cfg.SlotsPerEpoch-1, gotSlot)
			require.Equal(t, mainShuffle, got)
		}
	})

	t.Run("falls back to lookahead cache", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, lookaheadShuffle)

		got, ok := caches.GetShuffledIndicies(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.Equal(t, lookaheadShuffle, got)
	})
}
