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

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/common"
)

func newCrossForkTestState(t *testing.T, cfg *clparams.BeaconChainConfig, version clparams.StateVersion) *state.CachingBeaconState {
	t.Helper()
	s := state.New(cfg)
	v := solid.NewValidator()
	v.SetEffectiveBalance(32_000_000_000)
	v.SetActivationEpoch(0)
	v.SetExitEpoch(cfg.FarFutureEpoch)
	require.NoError(t, s.AddValidator(v, 32_000_000_000))
	require.NoError(t, s.InitBeaconState())
	s.SetVersion(version)
	return s
}

// A destination recycled from another fork keeps fields that CopyInto from the source fork does
// not write, so copyCurrentStateLocked must copy into a new state instead.
func TestCopyCurrentStateReplacesCrossForkReuse(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	tests := []struct {
		name    string
		source  clparams.StateVersion
		reuse   clparams.StateVersion
		prepare func(t *testing.T, reuse *state.CachingBeaconState)
	}{
		{
			name:   "Gloas destination, Fulu source",
			source: clparams.FuluVersion,
			reuse:  clparams.GloasVersion,
			prepare: func(t *testing.T, reuse *state.CachingBeaconState) {
				reuse.SetLatestBlockHash(common.Hash{0xbe, 0xef})
				reuse.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{BlockHash: common.Hash{0xbe, 0xef}})
			},
		},
		{
			name:   "hashed Altair destination, Phase0 source",
			source: clparams.Phase0Version,
			reuse:  clparams.AltairVersion,
			prepare: func(t *testing.T, reuse *state.CachingBeaconState) {
				_, err := reuse.HashSSZ()
				require.NoError(t, err)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := common.Hash{0x01}
			store := &ForkChoiceStore{
				forkGraph: &getFinalizedExecutionHashForkGraph{
					states:           map[common.Hash]*state.CachingBeaconState{root: newCrossForkTestState(t, cfg, tt.source)},
					currentStateRoot: root,
				},
				beaconCfg:        cfg,
				copyDestinations: make(chan *state.CachingBeaconState, copyDestinationsSize),
			}
			reuse := newCrossForkTestState(t, cfg, tt.reuse)
			tt.prepare(t, reuse)

			copied, isCurrent, err := store.copyCurrentState(root, reuse)
			require.NoError(t, err)
			require.True(t, isCurrent)
			fresh, _, err := store.copyCurrentState(root, nil)
			require.NoError(t, err)

			require.Equal(t, fresh.GetLatestBlockHash(), copied.GetLatestBlockHash())
			require.Equal(t, fresh.GetLatestExecutionPayloadBid(), copied.GetLatestExecutionPayloadBid())
			copiedRoot, err := copied.HashSSZ()
			require.NoError(t, err)
			freshRoot, err := fresh.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, freshRoot, copiedRoot)
		})
	}
}

// A replayed historical state is foreign to the reservation — it is never used as the pooled copy
// destination, so releasing it must drop it to GC rather than accumulate full states in the
// channel. Copy reads of the current root, by contrast, recycle one warm destination in place.
func TestReservationHoldsOnlyCopyDestinations(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig

	current := newCrossForkTestState(t, cfg, clparams.FuluVersion)
	historical := newCrossForkTestState(t, cfg, clparams.FuluVersion)
	currentRoot := common.Hash{0x01}
	histRoot := common.Hash{0x02}

	store := &ForkChoiceStore{
		forkGraph: &getFinalizedExecutionHashForkGraph{
			states:           map[common.Hash]*state.CachingBeaconState{currentRoot: current, histRoot: historical},
			currentStateRoot: currentRoot,
		},
		beaconCfg:        cfg,
		copyDestinations: make(chan *state.CachingBeaconState, copyDestinationsSize),
	}

	// Replay reads of a historical root must not fill the reservation with replayed states.
	for range 10 {
		st, release, err := store.GetPooledStateAtBlockRoot(histRoot)
		require.NoError(t, err)
		require.NotNil(t, st)
		release()
	}
	require.Empty(t, store.copyDestinations, "replay reads must not enter the reservation")

	// Copy reads of the current root recycle one warm destination.
	for range 10 {
		st, release, err := store.GetPooledStateAtBlockRoot(currentRoot)
		require.NoError(t, err)
		require.NotNil(t, st)
		release()
	}
	require.Len(t, store.copyDestinations, 1, "copy reads keep exactly one warm destination")
}

// A checkpoint state copies what it needs out of its base state, so the next checkpoint build
// can reuse the same destination.
func TestCheckpointStateSurvivesReuseOfItsBaseState(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	first, second := common.Hash{0x01}, common.Hash{0x02}
	newState := func(balance uint64, mix common.Hash) *state.CachingBeaconState {
		s := newCrossForkTestState(t, cfg, clparams.FuluVersion)
		require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(0, balance))
		require.NoError(t, s.SetRandaoMixAt(0, mix))
		return s
	}
	graph := &getFinalizedExecutionHashForkGraph{
		states: map[common.Hash]*state.CachingBeaconState{
			first:  newState(31_000_000_000, common.Hash{0xaa}),
			second: newState(17_000_000_000, common.Hash{0xbb}),
		},
		currentStateRoot: first,
	}
	store := &ForkChoiceStore{
		forkGraph:          graph,
		beaconCfg:          cfg,
		publicKeysRegistry: public_keys_registry.NewInMemoryPublicKeysRegistry(),
		copyDestinations:   make(chan *state.CachingBeaconState, copyDestinationsSize),
	}
	store.justifiedCheckpoint.Store(solid.Checkpoint{})

	firstCheckpoint, err := store.getCheckpointState(solid.Checkpoint{Root: first})
	require.NoError(t, err)
	require.Len(t, store.copyDestinations, 1, "the build returns its base state")
	destination := <-store.copyDestinations
	store.copyDestinations <- destination

	graph.currentStateRoot = second
	_, err = store.getCheckpointState(solid.Checkpoint{Root: second})
	require.NoError(t, err)
	require.Same(t, destination, <-store.copyDestinations, "the second build reuses the destination")

	require.Equal(t, []uint64{31_000_000_000}, firstCheckpoint.balances)
	require.Equal(t, common.Hash{0xaa}, firstCheckpoint.randaoMixes.Get(0))
}
