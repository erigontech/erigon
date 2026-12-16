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

package stages

import (
	"slices"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/devgenesis"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/cl/phase1/core/caches"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/public_keys_registry"
	"github.com/erigontech/erigon/cl/pool"
	"github.com/erigontech/erigon/cl/transition"
	"github.com/erigontech/erigon/cl/transition/machine"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
)

func TestCheckpointShuffleAfterSkippedEpoch(t *testing.T) {
	for _, tc := range []struct {
		name         string
		lookahead    uint64
		maxLookahead uint64
		hit          bool
	}{{"preset", 1, 4, true}, {"zero_lookahead", 0, 4, false}, {"zero_max_lookahead", 1, 0, false}} {
		t.Run(tc.name, func(t *testing.T) {
			useFreshPrecacheValidatorCaches(t)
			cfg := clparams.MainnetBeaconConfig
			clparams.ApplyMinimalPreset(&cfg)
			cfg.MinSeedLookahead = tc.lookahead
			cfg.MaxSeedLookahead = tc.maxLookahead
			genesis, keys, err := devgenesis.BuildGenesisState("checkpoint", 64, &cfg, 0, common.Hash{})
			require.NoError(t, err)
			root, err := genesis.BlockRoot()
			require.NoError(t, err)
			graph, err := fork_graph.NewForkGraphDisk(genesis, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
			require.NoError(t, err)
			committee := func() []uint32 {
				store, err := forkchoice.NewForkChoiceStore(nil, genesis, nil, pool.OperationsPool{}, graph, nil, nil, nil, public_keys_registry.NewInMemoryPublicKeysRegistry(), nil, false, nil)
				require.NoError(t, err)
				result, _, err := store.TargetBeaconCommittee(solid.Checkpoint{Epoch: 2, Root: root}, 2*cfg.SlotsPerEpoch, 0, nil)
				require.NoError(t, err)
				require.NotEmpty(t, result)
				return result
			}
			eager := committee()

			signedBlockAt := func(slot uint64) *cltypes.SignedBeaconBlock {
				epoch := slot / cfg.SlotsPerEpoch
				proposal, err := genesis.Copy()
				require.NoError(t, err)
				require.NoError(t, transition.DefaultMachine.ProcessSlots(proposal, slot))
				signed := cltypes.NewSignedBeaconBlock(&cfg, clparams.Phase0Version)
				block := signed.Block
				block.Slot = slot
				block.ParentRoot = root
				block.ProposerIndex, err = proposal.GetBeaconProposerIndex()
				require.NoError(t, err)
				key := keys[block.ProposerIndex]
				domain, err := proposal.GetDomain(cfg.DomainRandao, epoch)
				require.NoError(t, err)
				epochRoot := merkle_tree.Uint64Root(epoch)
				signingRoot := crypto.Sha256(epochRoot[:], domain)
				copy(block.Body.RandaoReveal[:], key.Sign(signingRoot[:]).Bytes())
				require.NoError(t, machine.ProcessBlock(transition.ValidatingMachine, proposal, block))
				block.StateRoot, err = proposal.HashSSZ()
				require.NoError(t, err)
				domain, err = proposal.GetDomain(cfg.DomainBeaconProposer, epoch)
				require.NoError(t, err)
				signingRoot, err = fork.ComputeSigningRoot(block, domain)
				require.NoError(t, err)
				copy(signed.Signature[:], key.Sign(signingRoot[:]).Bytes())

				return signed
			}
			head, status, err := graph.AddChainSegment(signedBlockAt(cfg.SlotsPerEpoch), true)
			require.NoError(t, err)
			require.Equal(t, fork_graph.Success, status)
			var cached []uint32
			var hit bool
			if tc.hit {
				input, ok := shuffleInputForEpoch(log.Root(), &cfg, head, 2)
				require.True(t, ok)
				preCacheShuffledSet(input)
				cached, hit = caches.ShuffledIndiciesCacheGlobal.Get(2, input.blockRoot)
				require.True(t, hit)
			} else {
				cacheRoot, err := head.GetBlockRootAtSlot(cfg.SlotsPerEpoch - 1)
				require.NoError(t, err)
				otherFork := slices.Clone(head.GetActiveValidatorsIndices(2))
				slices.Reverse(otherFork)
				require.Len(t, otherFork, 64)
				require.NotEqual(t, eager, otherFork[:len(eager)])
				caches.ShuffledIndiciesCacheGlobal.Put(2, cacheRoot, otherFork)
				cached, hit = caches.ShuffledIndiciesCacheGlobal.Get(2, cacheRoot)
				require.True(t, hit)
				require.Equal(t, otherFork, cached)
			}
			side, status, err := graph.AddChainSegment(signedBlockAt(2*cfg.SlotsPerEpoch+1), true)
			require.NoError(t, err)
			require.Equal(t, fork_graph.Success, status)
			checkpointRoot, err := side.GetBlockRootAtSlot(2 * cfg.SlotsPerEpoch)
			require.NoError(t, err)
			require.Equal(t, common.Hash(root), checkpointRoot)
			got := committee()
			require.Equal(t, eager, got, "epoch 2, first committee after skipping epoch 1")
			require.Equal(t, tc.hit, &got[0] == &cached[0])
		})
	}
}
