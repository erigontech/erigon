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
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
)

func newRandaoStore(cfg *clparams.BeaconChainConfig, graph *getFinalizedExecutionHashForkGraph) *ForkChoiceStore {
	mixes, err := lru.New[common.Hash, []byte](allowedCachedStates)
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
	store.randaoMixesLists.Add(root, vec)
}

func mixAt(store *ForkChoiceStore, root common.Hash, epoch uint64) (common.Hash, bool) {
	return store.RandaoMix(root, epoch)
}

func cachedMix(store *ForkChoiceStore, root common.Hash, i int) common.Hash {
	v, ok := store.randaoMixesLists.Peek(root)
	if !ok {
		panic("randao vector not cached")
	}
	return common.Hash(v[i*length.Hash : (i+1)*length.Hash])
}

func preparedMix(prepared *preparedPostState, i int) common.Hash {
	return common.Hash(prepared.randaoMixes[i*length.Hash : (i+1)*length.Hash])
}
