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
	"maps"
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
	headers   []*types.Header
	canonical []*types.Header // the canonical chain where it is not headers
	hidden    common.Hash     // a header that is not found by hash
}

func (c headerChain) CanonicalHash(number uint64) (common.Hash, bool) {
	canonical := c.canonical
	if canonical == nil {
		canonical = c.headers
	}
	if number >= uint64(len(canonical)) {
		return common.Hash{}, false
	}
	return canonical[number].Hash(), true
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
		if header.Hash() == hash && hash != c.hidden {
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
	sim := node.ForReplay(ChainHistory{Logs: func(contract common.Address, topic common.Hash, from, to uint64) (types.Logs, error) {
		require.Equal(t, EVENT_NAME_HASH, topic)
		queries = append(queries, query{contract, from, to})
		return logs, nil
	}}).(*AuRa)
	changes := func(to uint64) map[uint64]types.Receipts {
		queries = nil
		changes, err := sim.changesUpTo(1, to)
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
	sim := node.ForReplay(ChainHistory{}).(*AuRa)
	_, err = sim.changesUpTo(1, 8)
	require.NoError(t, err)
	_, err = sim.changesUpTo(1, 30)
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
	sim := node.ForReplay(ChainHistory{Logs: func(common.Address, common.Hash, uint64, uint64) (types.Logs, error) {
		t.Fatal("logs read")
		return nil, nil
	}}).(*AuRa)
	changes, err := sim.changesUpTo(1, 10)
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
			sim := node.ForReplay(ChainHistory{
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
				CanonicalHash: func(uint64) (common.Hash, bool) { return common.Hash{}, false },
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

// TestReplayEpochsShared checks a copy that starts from the epochs another copy of its engine rebuilt: for a base at,
// above and below the other copy's, it ends with what a copy of a new engine rebuilds from block 1, and reads only the
// history after the epoch it starts from. Epochs of another chain, and a base that is not canonical, are not shared.
func TestReplayEpochsShared(t *testing.T) {
	a, first, second, third := common.Address{1}, common.Address{0xaa}, common.Address{0xbb}, common.Address{0xcc}
	list, err := NewValidatorSafeContract(first, nil).abi.Methods["getValidators"].Outputs.Pack([]common.Address{a})
	require.NoError(t, err)
	cfg := *chainspec.Gnosis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{a}}, 2: {SafeContract: &first}, 4: {SafeContract: &second}, 7: {SafeContract: &third},
	}}
	newNode := func() *AuRa {
		node, err := NewAuRa(&cfg, mdbxtest.NewTestDB(t, dbcfg.ConsensusDB))
		require.NoError(t, err)
		return node
	}
	const head = 9
	newChain := func(time uint64) headerChain {
		headers := []*types.Header{{Coinbase: a, Time: time}}
		for n := uint64(1); n <= head; n++ {
			headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: a})
		}
		return headerChain{headers: headers}
	}
	// replay returns the copy, the first block of each log query and the number of system calls it asked for.
	var replayErr error
	replay := func(node *AuRa, chain headerChain, baseHash common.Hash, base uint64) (*AuRa, []uint64, int) {
		var from []uint64
		calls := 0
		sim := node.ForReplay(ChainHistory{
			Logs: func(_ common.Address, _ common.Hash, first, _ uint64) (types.Logs, error) {
				from = append(from, first)
				return nil, nil
			},
			SystemCall: func(uint64) rules.SystemCall {
				calls++
				return func(accounts.Address, []byte) ([]byte, error) { return list, nil }
			},
			CanonicalHash: chain.CanonicalHash,
		}).(*AuRa)
		require.ErrorIs(t, sim.replayEpochs(chain, baseHash, base), replayErr)
		return sim, from, calls
	}
	requireSame := func(chain headerChain, base uint64, got *AuRa) {
		want, _, _ := replay(newNode(), chain, chain.headers[base].Hash(), base)
		require.Equal(t, want.e, got.e, "base %d", base)
		require.Equal(t, want.EpochManager, got.EpochManager, "base %d", base)
	}
	main, other, node := newChain(0), newChain(1), newNode()

	// A header that is not found is an error, and shares nothing: the finality walk reads it as nothing finalized.
	replayErr = rules.ErrUnknownAncestor
	replay(node, headerChain{headers: main.headers, hidden: main.headers[1].Hash()}, main.headers[5].Hash(), 5)
	require.Nil(t, node.replayed.Load())
	replayErr = nil

	sim, from, calls := replay(node, main, main.headers[5].Hash(), 5)
	require.Equal(t, []uint64{0, 2, 4}, common.SortedKeys(sim.e.epochs))
	require.Equal(t, uint64(1), from[0])
	require.Greater(t, calls, 1)
	shared := node.replayed.Load()
	require.Equal(t, uint64(5), shared.base)

	// What the copy stores later does not reach the shared epochs.
	epochs, pending := maps.Clone(shared.epochs), maps.Clone(shared.pendingEpochs)
	require.NoError(t, sim.e.PutEpoch(common.Hash{}, head+1, nil))
	require.NoError(t, sim.e.PutPendingEpoch(common.Hash{}, head+1, nil))
	require.Equal(t, epochs, shared.epochs)
	require.Equal(t, pending, shared.pendingEpochs)

	// The same base again: no finality walk, and the shared epochs stay as they are.
	sim, from, calls = replay(node, main, main.headers[5].Hash(), 5)
	requireSame(main, 5, sim)
	require.Equal(t, []uint64{5}, from)
	require.Equal(t, 1, calls)
	require.Same(t, shared, node.replayed.Load())

	// A base above continues after the newest epoch, and its epochs are shared from then on.
	sim, from, _ = replay(node, main, main.headers[head].Hash(), head)
	requireSame(main, head, sim)
	require.Equal(t, []uint64{5, 6}, from)
	shared = node.replayed.Load()
	require.Equal(t, uint64(head), shared.base)

	// A base below takes only the epochs up to it and the pending epochs up to the newest of them.
	for base := uint64(head); base >= 1; base-- {
		sim, _, calls = replay(node, main, main.headers[base].Hash(), base)
		requireSame(main, base, sim)
		require.LessOrEqual(t, calls, 1, "base %d", base)
		require.Same(t, shared, node.replayed.Load())
	}

	// A base that is not canonical rebuilds from block 1 and shares nothing.
	_, from, _ = replay(node, headerChain{headers: other.headers, canonical: main.headers}, other.headers[5].Hash(), 5)
	require.Equal(t, uint64(1), from[0])
	require.Same(t, shared, node.replayed.Load())

	// Another chain does not use these epochs, and replaces them with its own.
	sim, from, _ = replay(node, other, other.headers[5].Hash(), 5)
	requireSame(other, 5, sim)
	require.Equal(t, uint64(1), from[0])
	require.Equal(t, other.headers[5].Hash(), node.replayed.Load().baseHash)

	// A chain that ends below the shared epochs' block does not use them, is not missing a header for it, and shares its own.
	sim, from, _ = replay(node, headerChain{headers: other.headers[:4]}, other.headers[3].Hash(), 3)
	requireSame(other, 3, sim)
	require.Equal(t, uint64(1), from[0])
	require.Equal(t, uint64(3), node.replayed.Load().base)
}
