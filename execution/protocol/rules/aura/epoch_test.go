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
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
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

	require.NoError(t, stored.PutPendingEpoch(common.Hash{5}, 5, []byte{5}))
	mem := stored.withMemoryWrites(4)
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

	// The memory reader sees its own writes and the stored epochs up to its base, 4. Its own writes are found by
	// number, as the hash of a block being built changes once its state root is set, so at the same number its own
	// epoch wins. Stored epochs above the base belong to other chains.
	requireEpoch(t, mem, common.Hash{2}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{9}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{3}, 3, []byte{4}, []byte{3})
	requireEpoch(t, mem, common.Hash{5}, 5, nil, nil)
	requireFind(t, mem, 1, common.Hash{1})
	requireFind(t, mem, 2, common.Hash{2})
	requireFind(t, mem, 4, common.Hash{4})
	requireFind(t, mem, 9, common.Hash{4})
	requireEpoch(t, stored, common.Hash{5}, 5, []byte{5}, []byte{5})
	requireFind(t, stored, 9, common.Hash{5})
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

func (c headerChain) GetHeader(hash common.Hash, number uint64) *types.Header {
	if header := c.GetHeaderByHash(hash); header != nil && header.Number.Uint64() == number {
		return header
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

	sim := stored.withMemoryWrites(1)
	require.NoError(t, sim.PutEpoch(common.Hash{9}, 2, []byte{2}))
	transition, ok = epochTransitionFor(chain, sim, headers[2].Hash())
	require.True(t, ok)
	require.Equal(t, EpochTransition{BlockNumber: 2, BlockHash: headers[1].Hash(), ProofRlp: []byte{2}}, transition)
}

// TestChangesBetween checks the validator set changes found without the epoch rows: the first block of a contract set
// and the change events of the contract in force, which count only with their block's parent hash as their topic. As
// in the engine, a block is in the set that starts at the block after it at the latest.
func TestChangesBetween(t *testing.T) {
	node, err := NewAuRa(chainspec.Gnosis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	safeContract, contract := *chainspec.Gnosis.Config.Aura.Validators.Multi[1300].SafeContract, *chainspec.Gnosis.Config.Aura.Validators.Multi[9186425].Contract
	header := &types.Header{Number: *uint256.NewInt(1302), ParentHash: common.Hash{1}}
	start := &types.Header{Number: *uint256.NewInt(1300), ParentHash: common.Hash{2}}
	chain := headerChain{headers: []*types.Header{header, start}}
	type query struct {
		contract common.Address
		from, to uint64
	}
	var queries []query
	var logs types.Logs
	sim := node.ForSimulation(math.MaxUint64, ChainHistory{Logs: func(contract common.Address, topic common.Hash, from, to uint64) (types.Logs, error) {
		require.Equal(t, EVENT_NAME_HASH, topic)
		queries = append(queries, query{contract, from, to})
		return logs, nil
	}}).(*AuRa)
	changes := func(from, to uint64) []uint64 {
		queries = nil
		changes, _, err := sim.changesBetween(chain, from, to)
		require.NoError(t, err)
		return changes
	}

	// A list needs no logs. The block before a contract starts is in it, and its first block is a change.
	require.Empty(t, changes(1, 1298))
	require.Empty(t, queries)
	require.Empty(t, changes(1, 1299))
	require.Equal(t, []query{{safeContract, 1299, 1299}}, queries)
	require.Equal(t, []uint64{1300}, changes(1, 1300))
	require.Equal(t, []query{{safeContract, 1299, 1300}}, queries)

	// Up to the block before the next contract starts, whose events that block already counts.
	require.Empty(t, changes(1301, 9186423))
	require.Equal(t, []query{{safeContract, 1301, 9186423}}, queries)
	require.Equal(t, []uint64{9186425}, changes(9186420, 9186430))
	require.Equal(t, []query{{safeContract, 9186420, 9186423}, {contract, 9186424, 9186430}}, queries)

	// An event counts with its block's parent hash as its second topic only.
	event := func(block *types.Header, topics ...common.Hash) types.Logs {
		return types.Logs{{Address: safeContract, BlockNumber: hexutil.Uint64(block.Number.Uint64()), BlockHash: block.Hash(), Topics: append([]common.Hash{EVENT_NAME_HASH}, topics...)}}
	}
	logs = event(header, common.Hash{2})
	require.Empty(t, changes(1301, 1310))
	logs = event(header, common.Hash{1}, common.Hash{1})
	require.Empty(t, changes(1301, 1310))
	logs = event(header, common.Hash{1})
	require.Equal(t, []uint64{1302}, changes(1301, 1310))

	// The event of an event block is the first one of the last transaction with one, as the engine reads it.
	second := event(header, common.Hash{1})[0]
	logs = types.Logs{logs[0], second, {Address: safeContract, BlockNumber: 1302, TxIndex: 1, Topics: second.Topics}}
	second.Index = 1
	_, events, err := sim.changesBetween(chain, 1301, 1310)
	require.NoError(t, err)
	require.Same(t, logs[2], events[1302])

	// A log of a block the chain does not have fails.
	logs = types.Logs{{Address: safeContract, BlockNumber: 1305, Topics: second.Topics}}
	_, _, err = sim.changesBetween(chain, 1301, 1310)
	require.ErrorIs(t, err, errNoEpochData)

	// The first block of a set signals without an event, so one there adds nothing.
	logs = event(start, common.Hash{2})
	require.Equal(t, []uint64{1300}, changes(1300, 1300))
}

// TestChangeEvent checks that the event read from a block's receipts is the one extractFromEvent takes: the first change
// event of the contract with the block's parent hash as its topic, in the last receipt that has one.
func TestChangeEvent(t *testing.T) {
	contract, parent := common.Address{0xaa}, common.Hash{1}
	header := &types.Header{Number: *uint256.NewInt(5), ParentHash: parent}
	event := func(address common.Address, topic common.Hash, data byte) *types.Log {
		return &types.Log{Address: address, Topics: []common.Hash{EVENT_NAME_HASH, topic}, Data: []byte{data}}
	}
	other, stale := event(common.Address{0xbb}, parent, 9), event(contract, common.Hash{2}, 8)
	want := event(contract, parent, 2)
	receipts := types.Receipts{{Logs: types.Logs{event(contract, parent, 1)}}, {Logs: types.Logs{other, stale, want, event(contract, parent, 3)}}, {}}
	require.Same(t, want, changeEvent(header, receipts, contract))
	require.Nil(t, changeEvent(header, types.Receipts{{Logs: types.Logs{other, stale}}}, contract))
}
