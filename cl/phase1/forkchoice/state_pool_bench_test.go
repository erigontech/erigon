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
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

// buildStateCopyBenchStore builds a fork-choice store whose current state carries `validators`
// validators, so the beacon-state copy destination (dominated by the validator buffer) is
// substantial — the allocation this change pools away.
func buildStateCopyBenchStore(b *testing.B, validators int) (*ForkChoiceStore, common.Hash) {
	b.Helper()
	cfg := &clparams.MainnetBeaconConfig
	current := state.New(cfg)
	for i := 0; i < validators; i++ {
		v := solid.NewValidator()
		v.SetEffectiveBalance(32_000_000_000)
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		require.NoError(b, current.AddValidator(v, 32_000_000_000))
	}
	require.NoError(b, current.InitBeaconState())
	root := common.Hash{0x01}
	graph := &getFinalizedExecutionHashForkGraph{
		states:           map[common.Hash]*state.CachingBeaconState{root: current},
		currentStateRoot: root,
	}
	store := &ForkChoiceStore{
		forkGraph:            graph,
		beaconCfg:            cfg,
		checkpointBaseStates: make(chan *state.CachingBeaconState, checkpointBaseStatePoolSize),
	}
	return store, root
}

// BenchmarkCurrentStateCopyFresh measures the un-pooled read: each GetStateAtBlockRoot allocates a
// fresh copy destination (the pre-change behavior of the converted gossip-validation readers).
func BenchmarkCurrentStateCopyFresh(b *testing.B) {
	store, root := buildStateCopyBenchStore(b, 50_000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, err := store.GetStateAtBlockRoot(root)
		if err != nil {
			b.Fatal(err)
		}
		runtimeKeepAlive(st)
	}
}

// BenchmarkCurrentStateCopyPooled measures the pooled read: the copy destination is drawn from the
// base-state pool and released, so the validator buffer is reused across reads.
func BenchmarkCurrentStateCopyPooled(b *testing.B) {
	store, root := buildStateCopyBenchStore(b, 50_000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st, err := store.GetPooledStateAtBlockRoot(root)
		if err != nil {
			b.Fatal(err)
		}
		runtimeKeepAlive(st)
		store.ReleaseOwnedState(st)
	}
}

//go:noinline
func runtimeKeepAlive(*state.CachingBeaconState) {}
