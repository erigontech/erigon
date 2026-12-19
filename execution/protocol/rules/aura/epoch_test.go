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
	"errors"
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
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestMemoryEpochReader(t *testing.T) {
	stored := newEpochReader(mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, stored.PutEpoch(common.Hash{1}, 1, []byte{1}))
	require.NoError(t, stored.PutEpoch(common.Hash{3}, 3, []byte{3}))
	require.NoError(t, stored.PutPendingEpoch(common.Hash{3}, 3, []byte{3}))
	mem := newMemoryEpochReader()
	_, _, proof, err := mem.FindBeforeOrEqualNumber(9)
	require.NoError(t, err)
	require.Nil(t, proof)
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
	requireFind := func(t *testing.T, r *NonTransactionalEpochReader, number, wantNumber uint64, wantHash common.Hash) {
		t.Helper()
		n, hash, _, err := r.FindBeforeOrEqualNumber(number)
		require.NoError(t, err)
		require.Equal(t, wantNumber, n)
		require.Equal(t, wantHash, hash)
	}

	// The memory reader neither writes nor reads the database's epochs.
	requireEpoch(t, stored, common.Hash{2}, 2, nil, nil)
	requireFind(t, stored, 9, 3, common.Hash{3})
	requireEpoch(t, mem, common.Hash{1}, 1, nil, nil)

	// It finds its epochs by number and keeps no hash, as the hash of a block being built changes once its state root
	// is set.
	requireEpoch(t, mem, common.Hash{2}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{9}, 2, []byte{2}, []byte{2})
	requireEpoch(t, mem, common.Hash{3}, 3, []byte{4}, nil)
	requireFind(t, mem, 2, 2, common.Hash{})
	requireFind(t, mem, 9, 3, common.Hash{})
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

	sim := newMemoryEpochReader()
	require.NoError(t, sim.PutEpoch(common.Hash{1}, 1, []byte{1}))
	require.NoError(t, sim.PutEpoch(common.Hash{9}, 2, []byte{2}))
	transition, ok = epochTransitionFor(chain, sim, headers[2].Hash())
	require.True(t, ok)
	require.Equal(t, EpochTransition{BlockNumber: 2, BlockHash: headers[1].Hash(), ProofRlp: []byte{2}}, transition)
}

// TestChangesUpTo checks the blocks that can signal a validator set change, found without the epoch rows: the first
// block of a contract set and the blocks with a change event of the contract in force, whose logs it groups into a
// receipt per transaction. As in the engine, a block is in the set that starts at the block after it at the latest.
func TestChangesUpTo(t *testing.T) {
	node, err := NewAuRa(chainspec.Gnosis.Config.Aura, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	safeContract, contract := *chainspec.Gnosis.Config.Aura.Validators.Multi[1300].SafeContract, *chainspec.Gnosis.Config.Aura.Validators.Multi[9186425].Contract
	type query struct {
		contract common.Address
		from, to uint64
	}
	var queries []query
	var logs types.Logs
	sim := node.ForSimulation(ChainHistory{Logs: func(contract common.Address, topic common.Hash, from, to uint64) (types.Logs, error) {
		require.Equal(t, EVENT_NAME_HASH, topic)
		queries = append(queries, query{contract, from, to})
		return logs, nil
	}}).(*AuRa)
	changes := func(to uint64) map[uint64]types.Receipts {
		queries = nil
		changes, err := sim.changesUpTo(to)
		require.NoError(t, err)
		return changes
	}

	// A list needs no logs. The block before a contract starts is in it, and its first block is a change.
	require.Empty(t, changes(1298))
	require.Empty(t, queries)
	require.Empty(t, changes(1299))
	require.Equal(t, []query{{safeContract, 1299, 1299}}, queries)
	require.Equal(t, map[uint64]types.Receipts{1300: nil}, changes(1300))
	require.Equal(t, []query{{safeContract, 1299, 1300}}, queries)

	// Up to the block before the next contract starts, whose events that block already counts.
	require.Equal(t, map[uint64]types.Receipts{1300: nil}, changes(9186423))
	require.Equal(t, []query{{safeContract, 1299, 9186423}}, queries)
	require.Equal(t, map[uint64]types.Receipts{1300: nil, 9186425: nil}, changes(9186430))
	require.Equal(t, []query{{safeContract, 1299, 9186423}, {contract, 9186424, 9186430}}, queries)

	// The logs of a block become a receipt per transaction, in order. Which event counts is left to signalEpochEnd.
	topics := []common.Hash{EVENT_NAME_HASH, {1}}
	logs = types.Logs{{BlockNumber: 1302, Topics: topics}, {BlockNumber: 1302, Index: 1, Topics: topics}, {BlockNumber: 1302, TxIndex: 1, Index: 2, Topics: topics}, {BlockNumber: 1305, Topics: topics}}
	require.Equal(t, map[uint64]types.Receipts{
		1300: nil,
		1302: {{Logs: logs[:2]}, {TransactionIndex: 1, Logs: logs[2:3]}},
		1305: {{Logs: logs[3:]}},
	}, changes(1310))

	// The first block of a set keeps its events, which signalEpochEnd does not read there.
	logs = types.Logs{{BlockNumber: 1300, Topics: topics}}
	require.Equal(t, map[uint64]types.Receipts{1300: {{Logs: logs}}}, changes(1300))
}

// TestChangesUpToNestedMulti checks that a multi set inside another fails once it is in range, as changesUpTo does
// not read the changes of its sets.
func TestChangesUpToNestedMulti(t *testing.T) {
	cfg, contract := *chainspec.Gnosis.Config.Aura, common.Address{1}
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0:  {List: []common.Address{{2}}},
		10: {Multi: map[uint64]*chain.ValidatorSetJson{0: {List: []common.Address{{3}}}, 20: {SafeContract: &contract}}},
	}}
	node, err := NewAuRa(&cfg, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	sim := node.ForSimulation(ChainHistory{}).(*AuRa)
	_, err = sim.changesUpTo(8)
	require.NoError(t, err)
	_, err = sim.changesUpTo(30)
	require.ErrorIs(t, err, errNestedMulti)
}

// TestChangesUpToSetAtBlockOne checks that a contract set followed by another set at block 1 covers no block, so its
// events are not read.
func TestChangesUpToSetAtBlockOne(t *testing.T) {
	cfg, contract := *chainspec.Gnosis.Config.Aura, common.Address{1}
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {SafeContract: &contract},
		1: {List: []common.Address{{2}}},
	}}
	node, err := NewAuRa(&cfg, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
	require.NoError(t, err)
	sim := node.ForSimulation(ChainHistory{Logs: func(common.Address, common.Hash, uint64, uint64) (types.Logs, error) {
		t.Fatal("logs read")
		return nil, nil
	}}).(*AuRa)
	changes, err := sim.changesUpTo(10)
	require.NoError(t, err)
	require.Empty(t, changes)
}

// TestAllHeadersUntilSelf checks that a block that finalizes itself gets no headers, without reading the chain.
func TestAllHeadersUntilSelf(t *testing.T) {
	header := &types.Header{Number: *uint256.NewInt(5)}
	require.Empty(t, allHeadersUntil(nil, header, header.Hash()))
}

// TestReplayEpochsCallError checks that a validator set call that fails while the epochs are rebuilt fails the
// simulation, both when finalizing a change and when loading the set of the newest epoch for the first simulated block.
func TestReplayEpochsCallError(t *testing.T) {
	a, first, second := common.Address{1}, common.Address{0xaa}, common.Address{0xbb}
	reverted := errors.New("execution reverted")
	list, err := NewValidatorSafeContract(first, nil).abi.Methods["getValidators"].Outputs.Pack([]common.Address{a})
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		sets map[uint64]*chain.ValidatorSetJson
		base uint64
	}{
		{"finalizing a change", map[uint64]*chain.ValidatorSetJson{0: {List: []common.Address{a}}, 2: {SafeContract: &first}, 4: {SafeContract: &second}}, 5},
		{"set after the newest epoch", map[uint64]*chain.ValidatorSetJson{0: {List: []common.Address{a}}, 2: {SafeContract: &first}}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			cfg := *chainspec.Gnosis.Config.Aura
			cfg.Validators = &chain.ValidatorSetJson{Multi: tc.sets}
			node, err := NewAuRa(&cfg, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
			require.NoError(t, err)
			sim := node.ForSimulation(ChainHistory{
				Logs: func(common.Address, common.Hash, uint64, uint64) (types.Logs, error) { return nil, nil },
				// Only the first call fails, so a failure that is dropped lets the rebuild go on and succeed.
				SystemCall: func(uint64) rules.SystemCall {
					return func(accounts.Address, []byte) ([]byte, error) {
						if calls++; calls == 1 {
							return nil, reverted
						}
						return list, nil
					}
				},
			}).(*AuRa)
			headers := []*types.Header{{Coinbase: a}}
			for n := uint64(1); n <= tc.base; n++ {
				headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: a})
			}
			err = sim.replayEpochs(headerChain{headers: headers}, headers[tc.base].Hash(), tc.base)
			require.ErrorIs(t, err, reverted)
		})
	}
}
