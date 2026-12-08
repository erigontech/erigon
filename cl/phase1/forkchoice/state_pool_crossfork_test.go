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
				beaconCfg:            cfg,
				checkpointBaseStates: make(chan *state.CachingBeaconState, checkpointBaseStatePoolSize),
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
		beaconCfg:            cfg,
		checkpointBaseStates: make(chan *state.CachingBeaconState, checkpointBaseStatePoolSize),
	}

	// Replay reads of a historical root must not fill the reservation with replayed states.
	for range 10 {
		st, err := store.GetPooledStateAtBlockRoot(histRoot)
		require.NoError(t, err)
		require.NotNil(t, st)
		store.ReleaseOwnedState(st)
	}
	require.LessOrEqual(t, len(store.checkpointBaseStates), 1, "replay reads must not accumulate in the reservation")
	for len(store.checkpointBaseStates) > 0 {
		parked := <-store.checkpointBaseStates
		require.NotSame(t, historical, parked, "a replayed historical state must never enter the reservation")
	}

	// Copy reads of the current root recycle one warm destination.
	for range 10 {
		st, err := store.GetPooledStateAtBlockRoot(currentRoot)
		require.NoError(t, err)
		require.NotNil(t, st)
		store.ReleaseOwnedState(st)
	}
	require.Equal(t, 1, len(store.checkpointBaseStates), "copy reads keep exactly one warm destination")
}
