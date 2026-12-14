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

package aura

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/types"
)

func TestEpochReaderWithMemoryWrites(t *testing.T) {
	stored := newEpochReader(mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, stored.PutEpoch(common.Hash{1}, 1, []byte{1}))
	require.NoError(t, stored.PutEpoch(common.Hash{3}, 3, []byte{3}))
	require.NoError(t, stored.PutPendingEpoch(common.Hash{3}, 3, []byte{3}))
	require.NoError(t, stored.PutEpoch(common.Hash{5}, 5, []byte{5}))

	mem := stored.withMemoryWrites()
	require.NoError(t, mem.PutEpoch(common.Hash{2}, 2, []byte{2}))
	require.NoError(t, mem.PutEpoch(common.Hash{4}, 3, []byte{4}))
	require.NoError(t, mem.PutPendingEpoch(common.Hash{2}, 2, []byte{2}))

	requireEpoch := func(t *testing.T, r *NonTransactionalEpochReader, hash common.Hash, number uint64, epoch, pending []byte) {
		t.Helper()
		v, err := r.GetEpoch(hash, number)
		require.NoError(t, err)
		require.Equal(t, epoch, v)
		v, err = r.GetPendingEpoch(hash, number)
		require.NoError(t, err)
		require.Equal(t, pending, v)
	}
	requireFind := func(t *testing.T, r *NonTransactionalEpochReader, number uint64, wantHash common.Hash) {
		t.Helper()
		_, hash, _, err := r.FindBeforeOrEqualNumber(number)
		require.NoError(t, err)
		require.Equal(t, wantHash, hash)
	}

	// The writes of the memory reader stay out of the database.
	requireEpoch(t, stored, common.Hash{2}, 2, nil, nil)
	requireEpoch(t, stored, common.Hash{4}, 3, nil, nil)
	requireFind(t, stored, 4, common.Hash{3})

	// The memory reader sees its own writes and the stored epochs. Its own writes are found by number, as the hash of a
	// block being built changes once its state root is set, so at the same number its own epoch wins.
	requireEpoch(t, mem, common.Hash{2}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{9}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{3}, 3, []byte{4}, []byte{3})
	requireEpoch(t, mem, common.Hash{5}, 5, []byte{5}, nil)
	requireFind(t, mem, 1, common.Hash{1})
	requireFind(t, mem, 2, common.Hash{2})
	requireFind(t, mem, 4, common.Hash{4})
	requireFind(t, mem, 9, common.Hash{5})
}

// TestCheckEpochData walks a node's epoch store through the Gnosis validator sets: a list from genesis, then
// validator contracts from blocks 1300 and 9186425.
func TestCheckEpochData(t *testing.T) {
	node, err := NewAuRa(chainspec.Gnosis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	check := func(parent uint64) error { return node.ForSimulation().(*AuRa).checkEpochData(parent) }
	require.ErrorIs(t, check(1), errNoEpochData)

	// The genesis epoch alone, which an RPC call on block 1 also stores, covers the list but not a contract.
	require.NoError(t, node.e.PutEpoch(common.Hash{}, 0, []byte{0}))
	require.NoError(t, check(1299))
	require.ErrorIs(t, check(1300), errNoEpochData)

	// The first block of a contract stores a pending epoch: one at another number does not count, the copy's own and
	// the stored one do.
	require.NoError(t, node.e.PutPendingEpoch(common.Hash{1}, 1301, []byte{1}))
	require.ErrorIs(t, check(1300), errNoEpochData)
	sim := node.ForSimulation().(*AuRa)
	require.NoError(t, sim.e.PutPendingEpoch(common.Hash{2}, 1300, []byte{2}))
	require.NoError(t, sim.checkEpochData(1300))
	require.NoError(t, node.e.PutPendingEpoch(common.Hash{3}, 1300, []byte{3}))
	require.NoError(t, check(1300))

	// It covers the contract until the next one starts.
	require.NoError(t, check(9186424))
	require.ErrorIs(t, check(9186425), errNoEpochData)

	// A contract from genesis has no pending epoch, as genesis is never finalized, so the genesis epoch is enough.
	spec := *chainspec.Gnosis.Config.Aura
	validators := *spec.Validators
	validators.Multi = map[uint64]*chain.ValidatorSetJson{0: spec.Validators.Multi[1300]}
	spec.Validators = &validators
	fromGenesis, err := NewAuRa(&spec, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	require.ErrorIs(t, fromGenesis.ForSimulation().(*AuRa).checkEpochData(5), errNoEpochData)
	require.NoError(t, fromGenesis.e.PutEpoch(common.Hash{}, 0, []byte{0}))
	require.NoError(t, fromGenesis.ForSimulation().(*AuRa).checkEpochData(5))
}

// headerChain serves headers by number and hash, as the simulation's chain reader does.
type headerChain struct {
	rules.ChainHeaderReader
	headers []*types.Header
}

func (c headerChain) GetHeaderByNumber(number uint64) *types.Header {
	for _, header := range c.headers {
		if header.Number.Uint64() == number {
			return header
		}
	}
	return nil
}

func (c headerChain) GetHeaderByHash(hash common.Hash) *types.Header {
	for _, header := range c.headers {
		if header.Hash() == hash {
			return header
		}
	}
	return nil
}

// TestEpochTransitionForSimulatedEpoch checks the hash finality tracking stops at: a stored epoch keeps its own, and an
// epoch a simulation stored under its block's hash from before the state root was set gets the block's hash.
func TestEpochTransitionForSimulatedEpoch(t *testing.T) {
	stored := newEpochReader(mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, stored.PutEpoch(common.Hash{1}, 1, []byte{1}))
	headers := []*types.Header{{Number: *uint256.NewInt(1)}, {Number: *uint256.NewInt(2), Extra: []byte{2}}, {Number: *uint256.NewInt(3)}}
	chain := headerChain{headers: headers}

	transition, ok := epochTransitionFor(chain, stored, headers[2].Hash())
	require.True(t, ok)
	require.Equal(t, EpochTransition{BlockNumber: 1, BlockHash: common.Hash{1}, ProofRlp: []byte{1}}, transition)

	sim := stored.withMemoryWrites()
	require.NoError(t, sim.PutEpoch(common.Hash{9}, 2, []byte{2}))
	transition, ok = epochTransitionFor(chain, sim, headers[2].Hash())
	require.True(t, ok)
	require.Equal(t, EpochTransition{BlockNumber: 2, BlockHash: headers[1].Hash(), ProofRlp: []byte{2}}, transition)
}
