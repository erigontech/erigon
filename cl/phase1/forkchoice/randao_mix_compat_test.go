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
	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func newRandaoStore(cfg *clparams.BeaconChainConfig, graph *getFinalizedExecutionHashForkGraph) *ForkChoiceStore {
	mixes, err := lru.New[common.Hash, solid.HashListSSZ](allowedCachedStates)
	if err != nil {
		panic(err)
	}
	deltas, err := lru.New[common.Hash, randaoDelta](checkpointsPerCache)
	if err != nil {
		panic(err)
	}
	return &ForkChoiceStore{beaconCfg: cfg, forkGraph: graph, randaoMixesLists: mixes, randaoDeltas: deltas}
}

func putVector(store *ForkChoiceStore, root common.Hash, vec []byte) {
	v := solid.NewHashVector(len(vec) / 32)
	if err := v.DecodeSSZ(vec, 0); err != nil {
		panic(err)
	}
	store.randaoMixesLists.Add(root, v)
}

func mixAt(store *ForkChoiceStore, root common.Hash, epoch uint64) (common.Hash, bool) {
	n := store.beaconCfg.EpochsPerHistoricalVector
	out := solid.NewHashVector(int(n))
	if !store.RandaoMixes(root, out) {
		return common.Hash{}, false
	}
	return out.Get(int(epoch % n)), true
}

func cachedMix(store *ForkChoiceStore, root common.Hash, i int) common.Hash {
	v, ok := store.randaoMixesLists.Peek(root)
	if !ok {
		panic("randao vector not cached")
	}
	return v.Get(i)
}

func preparedMix(prepared *preparedPostState, i int) common.Hash {
	return prepared.randaoMixes.Get(i)
}
