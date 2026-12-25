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
	prevActive := caches.ActiveValidatorsCacheGlobal
	prevLookaheadActive := caches.LookaheadActiveValidatorsCacheGlobal
	caches.ShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("shuffled_indicies", caches.MaxShuffledIndiciesCacheSize)
	caches.LookaheadShuffledIndiciesCacheGlobal = caches.NewShuffledIndiciesCache("lookahead_shuffled_indicies", caches.MaxLookaheadShuffledIndiciesCacheSize)
	caches.ActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("active_validators", caches.MaxActiveValidatorsCacheSize)
	caches.LookaheadActiveValidatorsCacheGlobal = caches.NewActiveValidatorsCache("lookahead_active_validators", caches.MaxLookaheadActiveValidatorsCacheSize)
	t.Cleanup(func() {
		caches.ShuffledIndiciesCacheGlobal = prevMain
		caches.LookaheadShuffledIndiciesCacheGlobal = prevLookahead
		caches.ActiveValidatorsCacheGlobal = prevActive
		caches.LookaheadActiveValidatorsCacheGlobal = prevLookaheadActive
	})
}

func TestGetShuffledIndicies(t *testing.T) {
	blockRoot := common.Hash{0x01}
	stateRoot := common.Hash{0x02}
	mainShuffle := []uint32{1, 2, 3}
	lookaheadShuffle := []uint32{3, 2, 1}

	t.Run("rejects lookahead zero and epoch below two", func(t *testing.T) {
		minZeroCfg := clparams.MainnetBeaconConfig
		minZeroCfg.MinSeedLookahead = 0
		maxZeroCfg := clparams.MainnetBeaconConfig
		maxZeroCfg.MaxSeedLookahead = 0
		validCfg := clparams.MainnetBeaconConfig

		cases := []struct {
			name   string
			config *clparams.BeaconChainConfig
			epoch  uint64
		}{
			{name: "MinSeedLookahead zero", config: &minZeroCfg, epoch: 2},
			{name: "MaxSeedLookahead zero", config: &maxZeroCfg, epoch: 2},
			{name: "epoch zero", config: &validCfg, epoch: 0},
			{name: "epoch one", config: &validCfg, epoch: 1},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, root, ok := caches.GetShuffledIndicies(tc.config, tc.epoch, func(uint64) (common.Hash, common.Hash, bool) {
					t.Fatal("callback must not run")
					return common.Hash{}, common.Hash{}, false
				})
				require.False(t, ok)
				require.Nil(t, got)
				require.Equal(t, common.Hash{}, root)
			})
		}
	})

	t.Run("uses expected key slot and prefers main over lookahead", func(t *testing.T) {
		for _, lookahead := range []uint64{1, 2} {
			useFreshCaches(t)
			cfg := clparams.MainnetBeaconConfig
			cfg.MinSeedLookahead = lookahead
			caches.ShuffledIndiciesCacheGlobal.Put(3, blockRoot, mainShuffle)
			caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, lookaheadShuffle)

			var gotSlot uint64
			got, root, ok := caches.GetShuffledIndicies(&cfg, 3, func(slot uint64) (common.Hash, common.Hash, bool) {
				gotSlot = slot
				return blockRoot, stateRoot, true
			})
			require.True(t, ok)
			require.Equal(t, 2*cfg.SlotsPerEpoch-1, gotSlot)
			require.Equal(t, mainShuffle, got)
			require.Equal(t, stateRoot, root)
		}
	})

	t.Run("falls back to lookahead cache", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, lookaheadShuffle)

		got, root, ok := caches.GetShuffledIndicies(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.Equal(t, lookaheadShuffle, got)
		require.Equal(t, stateRoot, root)
	})
	t.Run("ignores zero block root", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.ShuffledIndiciesCacheGlobal.Put(3, common.Hash{}, mainShuffle)

		got, root, ok := caches.GetShuffledIndicies(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return common.Hash{}, common.Hash{}, true
		})
		require.False(t, ok)
		require.Nil(t, got)
		require.Equal(t, common.Hash{}, root)
	})
	t.Run("returns cached empty shuffle", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.ShuffledIndiciesCacheGlobal.Put(3, blockRoot, []uint32{})
		caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, lookaheadShuffle)

		got, root, ok := caches.GetShuffledIndicies(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.NotNil(t, got)
		require.Empty(t, got)
		require.Equal(t, stateRoot, root)
	})
	t.Run("returns cached empty lookahead shuffle", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.LookaheadShuffledIndiciesCacheGlobal.Put(3, stateRoot, []uint32{})

		got, root, ok := caches.GetShuffledIndicies(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.NotNil(t, got)
		require.Empty(t, got)
		require.Equal(t, stateRoot, root)
	})
}

func TestGetActiveValidators(t *testing.T) {
	blockRoot := common.Hash{0x01}
	stateRoot := common.Hash{0x02}
	active := []uint32{1, 2, 3}

	t.Run("returns main cache hit and decision state root", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.ActiveValidatorsCacheGlobal.Put(3, blockRoot, active)

		got, root, ok := caches.GetActiveValidators(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.Equal(t, active, got)
		require.Equal(t, stateRoot, root)
	})

	t.Run("returns lookahead cache hit and decision state root", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		caches.LookaheadActiveValidatorsCacheGlobal.Put(3, stateRoot, active)

		got, root, ok := caches.GetActiveValidators(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.True(t, ok)
		require.Equal(t, active, got)
		require.Equal(t, stateRoot, root)
	})

	t.Run("returns decision state root on miss", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig

		got, root, ok := caches.GetActiveValidators(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			return blockRoot, stateRoot, true
		})
		require.False(t, ok)
		require.Nil(t, got)
		require.Equal(t, stateRoot, root)
	})

	t.Run("returns zero root when MaxSeedLookahead is zero", func(t *testing.T) {
		useFreshCaches(t)
		cfg := clparams.MainnetBeaconConfig
		cfg.MaxSeedLookahead = 0

		got, root, ok := caches.GetActiveValidators(&cfg, 3, func(uint64) (common.Hash, common.Hash, bool) {
			t.Fatal("callback must not run")
			return common.Hash{}, common.Hash{}, false
		})
		require.False(t, ok)
		require.Nil(t, got)
		require.Equal(t, common.Hash{}, root)
	})
}

func TestDecisionRootCachesMissAcrossTheIzarUpgrade(t *testing.T) {
	useFreshCaches(t)
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 10
	blockRoot := common.Hash{0x01}
	roots := func(uint64) (common.Hash, common.Hash, bool) { return blockRoot, common.Hash{}, true }
	for epoch := uint64(8); epoch <= 13; epoch++ {
		caches.ActiveValidatorsCacheGlobal.Put(epoch, blockRoot, []uint32{uint32(epoch)})
		caches.ShuffledIndiciesCacheGlobal.Put(epoch, blockRoot, []uint32{uint32(epoch)})
	}

	for epoch, wantHit := range map[uint64]bool{8: true, 9: true, 10: false, 11: false, 12: false, 13: false} {
		_, _, ok := caches.GetActiveValidators(&cfg, epoch, roots)
		require.Equal(t, wantHit, ok, "active validators of epoch %d", epoch)
		_, _, ok = caches.GetShuffledIndicies(&cfg, epoch, roots)
		require.Equal(t, wantHit, ok, "shuffled indices of epoch %d", epoch)
	}
	require.True(t, caches.CrossesIzarUpgrade(&cfg, 10))
	require.True(t, caches.CrossesIzarUpgrade(&cfg, 11))
	require.False(t, caches.CrossesIzarUpgrade(&cfg, 12))
	require.False(t, caches.CrossesIzarUpgrade(&clparams.MainnetBeaconConfig, 10))
}
