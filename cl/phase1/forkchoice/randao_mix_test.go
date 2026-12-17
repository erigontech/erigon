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
	"math"
	"testing"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

type randaoChain struct {
	cfg   clparams.BeaconChainConfig
	graph *getFinalizedExecutionHashForkGraph
	store *ForkChoiceStore
}

func newRandaoChain(t *testing.T) *randaoChain {
	cfg := clparams.MainnetBeaconConfig
	clparams.ApplyMinimalPreset(&cfg)
	graph := &getFinalizedExecutionHashForkGraph{headers: map[common.Hash]*cltypes.BeaconBlockHeader{}}
	mixes, err := lru.New[common.Hash, []byte](allowedCachedStates)
	require.NoError(t, err)
	deltas, err := lru.New[common.Hash, randaoDelta](checkpointsPerCache)
	require.NoError(t, err)
	store := &ForkChoiceStore{beaconCfg: &cfg, forkGraph: graph, randaoMixesLists: mixes, randaoDeltas: deltas}
	return &randaoChain{cfg: cfg, graph: graph, store: store}
}

func randaoRoot(slot uint64, tag byte) common.Hash {
	return common.Hash{byte(slot >> 8), byte(slot), tag, 0xaa}
}

func baseMix(index uint64) common.Hash { return common.Hash{0xb0, byte(index)} }

func deltaMix(slot uint64, tag byte) common.Hash {
	return common.Hash{0xd0, byte(slot >> 8), byte(slot), tag}
}

func (c *randaoChain) baseVector() []byte {
	vec := make([]byte, c.cfg.EpochsPerHistoricalVector*length.Hash)
	for i := range c.cfg.EpochsPerHistoricalVector {
		mix := baseMix(i)
		copy(vec[i*length.Hash:], mix[:])
	}
	return vec
}

func (c *randaoChain) addVector(slot uint64, parent common.Hash) common.Hash {
	root := randaoRoot(slot, 0)
	c.graph.headers[root] = &cltypes.BeaconBlockHeader{Slot: slot, ParentRoot: parent}
	c.store.randaoMixesLists.Add(root, c.baseVector())
	return root
}

func (c *randaoChain) addDelta(slot uint64, parent common.Hash, tag byte) common.Hash {
	root := randaoRoot(slot, tag)
	c.graph.headers[root] = &cltypes.BeaconBlockHeader{Slot: slot, ParentRoot: parent}
	c.store.randaoDeltas.Add(root, randaoDelta{epoch: slot / c.cfg.SlotsPerEpoch, delta: deltaMix(slot, tag)})
	return root
}

func (c *randaoChain) case1() map[uint64]common.Hash {
	roots := map[uint64]common.Hash{80: c.addVector(80, common.Hash{})}
	for slot := uint64(81); slot <= 87; slot++ {
		roots[slot] = c.addDelta(slot, roots[slot-1], 0)
	}
	return roots
}

func (c *randaoChain) pressureVectors(n int, tag byte) {
	for i := range n {
		c.store.randaoMixesLists.Add(common.Hash{0xe0, tag, byte(i >> 8), byte(i)}, c.baseVector())
	}
}

func (c *randaoChain) pressureDeltas(n int, tag byte) {
	for i := range n {
		c.store.randaoDeltas.Add(common.Hash{0xf0, tag, byte(i >> 8), byte(i)}, randaoDelta{})
	}
}

func requireMix(t *testing.T, c *randaoChain, root common.Hash, epoch uint64, want common.Hash) {
	t.Helper()
	got, ok := c.store.RandaoMix(root, epoch)
	require.True(t, ok)
	require.Equal(t, want, got)
}

func requireNoMix(t *testing.T, c *randaoChain, root common.Hash, epoch uint64) {
	t.Helper()
	got, ok := c.store.RandaoMix(root, epoch)
	require.False(t, ok)
	require.Equal(t, common.Hash{}, got)
}

func TestRandaoMixAvailabilityAtCacheBoundaries(t *testing.T) {
	t.Run("nearest_delta_wins", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		requireMix(t, c, r[87], 10, deltaMix(87, 0))
		requireMix(t, c, r[84], 10, deltaMix(84, 0))
	})
	t.Run("no_delta_for_epoch", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		requireMix(t, c, r[87], 9, baseMix(9))
	})
	t.Run("skipped_epoch_first_slot", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		parent := r[87]
		var tip common.Hash
		for slot := uint64(89); slot <= 92; slot++ {
			tip = c.addDelta(slot, parent, 0)
			parent = tip
		}
		requireMix(t, c, tip, 11, deltaMix(92, 0))
		requireMix(t, c, tip, 10, deltaMix(87, 0))
	})
	t.Run("base_evicted", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		c.pressureVectors(allowedCachedStates, 1)
		requireNoMix(t, c, r[87], 10)
	})
	t.Run("nine_vector_boundaries", func(t *testing.T) {
		c := newRandaoChain(t)
		roots := map[uint64]common.Hash{0: c.addVector(0, common.Hash{})}
		for slot := uint64(0); slot < 64; slot += 8 {
			roots[slot+1] = c.addDelta(slot+1, roots[slot], 0)
			roots[slot+8] = c.addVector(slot+8, roots[slot+1])
		}
		roots[65] = c.addDelta(65, roots[64], 0)
		requireNoMix(t, c, roots[1], 0)
		requireMix(t, c, roots[9], 1, deltaMix(9, 0))
	})
	t.Run("read_vector_survives_pressure", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		c.pressureVectors(allowedCachedStates-1, 1)
		requireMix(t, c, r[80], 10, baseMix(10))
		c.pressureVectors(1, 2)
		require.True(t, c.store.randaoMixesLists.Contains(r[80]))
		requireMix(t, c, r[80], 10, baseMix(10))
	})
	t.Run("delta_evicted", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		c.pressureDeltas(checkpointsPerCache, 1)
		require.True(t, c.store.randaoMixesLists.Contains(r[80]))
		requireNoMix(t, c, r[87], 10)
	})
	t.Run("side_branches", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		left := c.addDelta(89, r[87], 1)
		right := c.addDelta(89, r[87], 2)
		requireMix(t, c, left, 11, deltaMix(89, 1))
		requireMix(t, c, right, 11, deltaMix(89, 2))
	})
	t.Run("missing_headers", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		requireNoMix(t, c, common.Hash{0x99}, 10)
		delete(c.graph.headers, r[83])
		requireNoMix(t, c, r[87], 10)
	})
	t.Run("cached_vector_without_header", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		delete(c.graph.headers, r[80])
		require.True(t, c.store.randaoMixesLists.Contains(r[80]))
		requireNoMix(t, c, r[80], 10)
		requireNoMix(t, c, r[87], 10)
	})
	t.Run("delta_recency", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		c.pressureDeltas(checkpointsPerCache-7, 1)
		requireMix(t, c, r[87], 10, deltaMix(87, 0))
		c.pressureDeltas(7, 2)
		requireMix(t, c, r[87], 10, deltaMix(87, 0))
	})
	t.Run("dead_delta_not_promoted", func(t *testing.T) {
		c := newRandaoChain(t)
		x := common.Hash{0xde, 0xad}
		c.store.randaoDeltas.Add(x, randaoDelta{epoch: 10, delta: common.Hash{0xdd}})
		r := c.case1()
		c.pressureDeltas(checkpointsPerCache-8, 1)
		requireNoMix(t, c, x, 10)
		c.pressureDeltas(1, 2)
		require.False(t, c.store.randaoDeltas.Contains(x))
		require.True(t, c.store.randaoDeltas.Contains(r[81]))
		requireMix(t, c, r[87], 10, deltaMix(87, 0))
	})
}

func TestRandaoMixOutsideStateRange(t *testing.T) {
	t.Run("future_epoch", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		requireNoMix(t, c, r[87], 11)
		requireNoMix(t, c, r[87], math.MaxUint64)
	})
	t.Run("epoch_before_vector_window", func(t *testing.T) {
		c := newRandaoChain(t)
		v := c.addVector(70*c.cfg.SlotsPerEpoch, common.Hash{})
		requireNoMix(t, c, v, 6)
		requireMix(t, c, v, 7, baseMix(7))
	})
}

func TestRandaoMixEmptyEpochKeepsPreviousMix(t *testing.T) {
	t.Run("one_empty_epoch", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		tip := c.addDelta(97, r[87], 0)
		requireMix(t, c, tip, 11, deltaMix(87, 0))
	})
	t.Run("two_empty_epochs", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		tip := c.addDelta(105, r[87], 0)
		requireMix(t, c, tip, 11, deltaMix(87, 0))
		requireMix(t, c, tip, 12, deltaMix(87, 0))
		requireMix(t, c, tip, 13, deltaMix(105, 0))
	})
	t.Run("epoch_equals_first_block_epoch", func(t *testing.T) {
		c := newRandaoChain(t)
		r := c.case1()
		tip := c.addDelta(97, r[87], 0)
		requireMix(t, c, tip, 12, deltaMix(97, 0))
		requireMix(t, c, tip, 10, deltaMix(87, 0))
	})
	t.Run("empty_epoch_after_vector_block", func(t *testing.T) {
		c := newRandaoChain(t)
		v := c.addVector(80, common.Hash{})
		tip := c.addDelta(97, v, 0)
		requireMix(t, c, tip, 11, baseMix(10))
	})
}

func TestRandaoMixNearestDeltaWinsAcrossVectorWrap(t *testing.T) {
	c := newRandaoChain(t)
	r0 := c.addVector(0, common.Hash{})
	r9 := c.addDelta(9, r0, 0)
	r521 := c.addDelta(521, r9, 0)

	requireMix(t, c, r521, 2, deltaMix(9, 0))
	requireMix(t, c, r521, 64, deltaMix(9, 0))
	requireMix(t, c, r521, 65, deltaMix(521, 0))
	requireMix(t, c, r9, 1, deltaMix(9, 0))
}

func TestPreparedRandaoVectorDoesNotAliasState(t *testing.T) {
	_, anchor, _ := tests.GetBellatrixRandom()
	st, err := anchor.Copy()
	require.NoError(t, err)
	cfg := st.BeaconConfig()
	require.NoError(t, st.SetSlot((st.Slot()/cfg.SlotsPerEpoch+1)*cfg.SlotsPerEpoch))
	block := cltypes.NewBeaconBlock(cfg, st.Version())

	prepared := preparePostState(st, block)
	size := int(cfg.EpochsPerHistoricalVector) * length.Hash
	require.Equal(t, size, len(prepared.randaoMixes))
	require.Equal(t, size, cap(prepared.randaoMixes))

	epochIndex := int((st.Slot() / cfg.SlotsPerEpoch) % cfg.EpochsPerHistoricalVector)
	want0, wantEpoch := preparedMix(prepared, 0), preparedMix(prepared, epochIndex)
	poison := common.Hash{0xff, 0xff, 0xff}
	require.NoError(t, st.SetRandaoMixAt(0, poison))
	require.NoError(t, st.SetRandaoMixAt(epochIndex, poison))

	require.Equal(t, want0, preparedMix(prepared, 0))
	require.Equal(t, wantEpoch, preparedMix(prepared, epochIndex))
}

func TestRandaoAnchorVectorDoesNotAliasState(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	anchor := state.New(&cfg)
	require.NoError(t, anchor.SetRandaoMixAt(0, common.Hash{0x01}))
	require.NoError(t, anchor.SetRandaoMixAt(1, common.Hash{0x02}))
	root, err := anchor.BlockRoot()
	require.NoError(t, err)
	store, err := NewForkChoiceStore(nil, anchor, nil, pool.OperationsPool{}, nil, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
	require.NoError(t, err)
	cached, ok := store.randaoMixesLists.Peek(root)
	require.True(t, ok)
	size := int(cfg.EpochsPerHistoricalVector) * length.Hash
	require.Equal(t, size, len(cached))
	require.Equal(t, size, cap(cached))
	require.Equal(t, anchor.RandaoMixes().Bytes(), cached)

	poison := common.Hash{0xff, 0xff, 0xff}
	require.NoError(t, anchor.SetRandaoMixAt(0, poison))
	require.NoError(t, anchor.SetRandaoMixAt(1, poison))

	require.Equal(t, common.Hash{0x01}, common.Hash(cached[:length.Hash]))
	require.Equal(t, common.Hash{0x02}, common.Hash(cached[length.Hash:]))
}

func preparedMix(prepared *preparedPostState, i int) common.Hash {
	return common.Hash(prepared.randaoMixes[i*length.Hash : (i+1)*length.Hash])
}
