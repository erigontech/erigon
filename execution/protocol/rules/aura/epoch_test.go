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
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	failing   map[uint64]error
	ctx       context.Context     // the request's, the test's if not set
	read      func(number uint64) // called before a header is read by number
	readHash  func()              // called before a header is read by hash
	asked     func(number uint64) // called before a canonical hash is read
	unread    uint64              // a header that is not found by number
}

func (c headerChain) CanonicalHash(number uint64) (common.Hash, bool, error) {
	if c.asked != nil {
		c.asked(number)
	}
	if err := c.failing[number]; err != nil {
		return common.Hash{}, false, err
	}
	canonical := c.canonical
	if canonical == nil {
		canonical = c.headers
	}
	if number >= uint64(len(canonical)) {
		return common.Hash{}, false, nil
	}
	return canonical[number].Hash(), true, nil
}

func (c headerChain) GetHeaderByNumber(number uint64) *types.Header {
	if c.read != nil {
		c.read(number)
	}
	for _, header := range c.headers {
		if header.Number.Uint64() == number && (c.unread == 0 || number != c.unread) {
			return header
		}
	}
	return nil
}

func (c headerChain) GetHeader(hash common.Hash, _ uint64) *types.Header {
	return c.GetHeaderByHash(hash)
}

func (c headerChain) GetHeaderByHash(hash common.Hash) *types.Header {
	if c.readHash != nil {
		c.readHash()
	}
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
	headers, err := allHeadersUntil(nil, header, header.Hash())
	require.NoError(t, err)
	require.Empty(t, headers)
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
			headers := []*types.Header{{Coinbase: a}}
			for n := uint64(1); n <= tc.base; n++ {
				headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: a})
			}
			view := headerChain{headers: headers}
			sim := node.ForReplay(ChainHistory{
				Ctx:  t.Context(),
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
				CanonicalHash: view.CanonicalHash,
			}).(*AuRa)
			err = sim.replayEpochs(view, headers[tc.base].Hash(), tc.base)
			require.ErrorIs(t, err, reverted)
		})
	}
}

// replayFixture is an engine with contract sets at blocks 2, 4 and 7, and what its copies replay.
type replayFixture struct {
	t    *testing.T
	cfg  chain.AuRaConfig
	list []byte // the validators every set call returns
}

const replayHead = 9

func newReplayFixture(t *testing.T) *replayFixture {
	a, first, second, third := common.Address{1}, common.Address{0xaa}, common.Address{0xbb}, common.Address{0xcc}
	list, err := NewValidatorSafeContract(first, nil).abi.Methods["getValidators"].Outputs.Pack([]common.Address{a})
	require.NoError(t, err)
	cfg := *chainspec.Gnosis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{
		0: {List: []common.Address{a}}, 2: {SafeContract: &first}, 4: {SafeContract: &second}, 7: {SafeContract: &third},
	}}
	return &replayFixture{t: t, cfg: cfg, list: list}
}

func (f *replayFixture) node() *AuRa {
	node, err := NewAuRa(&f.cfg, mdbxtest.NewTestDB(f.t, dbcfg.ConsensusDB))
	require.NoError(f.t, err)
	return node
}

// chain returns a chain of replayHead blocks, another one for each time.
func (f *replayFixture) chain(time uint64) headerChain {
	a := f.cfg.Validators.Multi[0].List[0]
	headers := []*types.Header{{Coinbase: a, Time: time}}
	for n := uint64(1); n <= replayHead; n++ {
		headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: a})
	}
	return headerChain{headers: headers}
}

// await returns what arrives on c, and fails the test if nothing does, so that a copy that fails early does not hang it.
func await[T any](t *testing.T, c <-chan T) (got T) {
	t.Helper()
	select {
	case got = <-c:
	case <-time.After(10 * time.Second):
		t.Fatal("nothing arrived in time")
	}
	return got
}

// replay replays chain up to base on a copy of node and returns the copy, the first block of each log query and the
// number of system calls it made. logs, if set, gives each log query its error.
func (f *replayFixture) replay(node *AuRa, chain headerChain, base uint64, logs func(first uint64) error) (sim *AuRa, from []uint64, calls int, err error) {
	ctx := chain.ctx
	if ctx == nil {
		ctx = f.t.Context()
	}
	sim = node.ForReplay(ChainHistory{
		Ctx: ctx,
		Logs: func(_ common.Address, _ common.Hash, first, _ uint64) (types.Logs, error) {
			from = append(from, first)
			if logs != nil {
				return nil, logs(first)
			}
			return nil, nil
		},
		SystemCall: func(uint64) rules.SystemCall {
			return func(accounts.Address, []byte) ([]byte, error) {
				calls++
				return f.list, nil
			}
		},
		CanonicalHash: chain.CanonicalHash,
	}).(*AuRa)
	err = sim.replayEpochs(chain, chain.headers[base].Hash(), base)
	return sim, from, calls, err
}

// requireRebuilt checks that got ends with what a copy of a new engine rebuilds from block 1.
func (f *replayFixture) requireRebuilt(chain headerChain, base uint64, got *AuRa) {
	want, _, _, err := f.replay(f.node(), chain, base, nil)
	require.NoError(f.t, err)
	require.Equal(f.t, want.e, got.e, "base %d", base)
	require.Equal(f.t, want.EpochManager, got.EpochManager, "base %d", base)
}

// TestReplayEpochsShared checks a copy that starts from the epochs another copy of its engine rebuilt: for a base at,
// above and below the other copy's, it ends with what a copy of a new engine rebuilds from block 1, and reads only the
// history after the epoch it starts from. Epochs of another chain, and a base that is not canonical, are not shared.
func TestReplayEpochsShared(t *testing.T) {
	f := newReplayFixture(t)
	const head = replayHead
	replay := func(node *AuRa, chain headerChain, base uint64) (*AuRa, []uint64, int) {
		sim, from, calls, err := f.replay(node, chain, base, nil)
		require.NoError(t, err)
		return sim, from, calls
	}
	main, other, node := f.chain(0), f.chain(1), f.node()

	// A header that is not found is an error, and shares nothing: the finality walk reads it as nothing finalized.
	_, _, _, err := f.replay(node, headerChain{headers: main.headers, hidden: main.headers[1].Hash()}, 5, nil)
	require.ErrorIs(t, err, rules.ErrUnknownAncestor)
	require.Nil(t, node.shared.last.Load().epochs)

	// So is a canonical hash that is not read: of the base, or of the shared epochs' block.
	unread := errors.New("canonical hash not read")
	_, _, _, err = f.replay(node, headerChain{headers: main.headers, failing: map[uint64]error{5: unread}}, 5, nil)
	require.ErrorIs(t, err, unread)
	require.Nil(t, node.shared.last.Load().epochs)

	sim, from, calls := replay(node, main, 5)
	require.Equal(t, []uint64{0, 2, 4}, common.SortedKeys(sim.e.epochs))
	require.Equal(t, uint64(1), from[0])
	require.Greater(t, calls, 1)
	shared := node.shared.last.Load()
	require.Equal(t, uint64(5), shared.base)

	_, from, _, err = f.replay(node, headerChain{headers: main.headers, failing: map[uint64]error{5: unread}}, head, nil)
	require.ErrorIs(t, err, unread)
	require.Empty(t, from)
	require.Same(t, shared, node.shared.last.Load())

	// What the copy stores later does not reach the shared epochs.
	epochs, pending := maps.Clone(shared.epochs), maps.Clone(shared.pendingEpochs)
	require.NoError(t, sim.e.PutEpoch(common.Hash{}, head+1, nil))
	require.NoError(t, sim.e.PutPendingEpoch(common.Hash{}, head+1, nil))
	require.Equal(t, epochs, shared.epochs)
	require.Equal(t, pending, shared.pendingEpochs)

	// The same base again: no finality walk, and the shared epochs stay as they are.
	sim, from, calls = replay(node, main, 5)
	f.requireRebuilt(main, 5, sim)
	require.Equal(t, []uint64{5}, from)
	require.Equal(t, 1, calls)
	require.Same(t, shared, node.shared.last.Load())

	// It fails if the header of the newest shared epoch is not found by number.
	_, _, _, err = f.replay(node, headerChain{headers: main.headers, unread: 4}, 5, nil)
	require.ErrorIs(t, err, rules.ErrUnknownAncestor)

	// A base above continues after the newest epoch, and its epochs are shared from then on.
	sim, from, _ = replay(node, main, head)
	f.requireRebuilt(main, head, sim)
	require.Equal(t, []uint64{5, 6}, from)
	shared = node.shared.last.Load()
	require.Equal(t, uint64(head), shared.base)

	// A base below takes only the epochs up to it and the pending epochs up to the newest of them.
	for base := uint64(head); base >= 1; base-- {
		sim, _, calls = replay(node, main, base)
		f.requireRebuilt(main, base, sim)
		require.LessOrEqual(t, calls, 1, "base %d", base)
		require.Same(t, shared, node.shared.last.Load())
	}

	// A base that is not canonical is refused before any log query: the history is the canonical chain's.
	_, from, _, err = f.replay(node, headerChain{headers: other.headers, canonical: main.headers}, 5, nil)
	require.ErrorContains(t, err, "is not canonical")
	require.Empty(t, from)
	require.Same(t, shared, node.shared.last.Load())

	// Another chain does not use these epochs, and replaces them with its own.
	sim, from, _ = replay(node, other, 5)
	f.requireRebuilt(other, 5, sim)
	require.Equal(t, uint64(1), from[0])
	shared = node.shared.last.Load()
	require.Equal(t, other.headers[5].Hash(), shared.baseHash)

	// A chain that ends below the shared epochs' block does not use them, is not missing a header for it, and leaves
	// them for the next copy that has that block.
	sim, from, _ = replay(node, headerChain{headers: other.headers[:4]}, 3)
	f.requireRebuilt(other, 3, sim)
	require.Equal(t, uint64(1), from[0])
	require.Same(t, shared, node.shared.last.Load())
	sim, from, calls = replay(node, other, 5)
	f.requireRebuilt(other, 5, sim)
	require.Equal(t, []uint64{5}, from)
	require.Equal(t, 1, calls)
}

// TestReplayEpochsLateFinality checks a copy that starts from epochs shared for a block between two changes and the
// block where the first one is final: it does not take the pending epoch of the second change, which a rebuild from
// block 1 skips once the first one is final.
func TestReplayEpochsLateFinality(t *testing.T) {
	a, b, first, second := common.Address{1}, common.Address{2}, common.Address{0xaa}, common.Address{0xbb}
	ab := []common.Address{a, b}
	list, err := NewValidatorSafeContract(first, nil).abi.Methods["getValidators"].Outputs.Pack(ab)
	require.NoError(t, err)
	cfg := *chainspec.Gnosis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{0: {List: ab}, 4: {SafeContract: &first}, 6: {SafeContract: &second}}}
	f := &replayFixture{t: t, cfg: cfg, list: list}
	// Only block 8 has the second signer, so the change of block 4 is final there.
	headers := []*types.Header{{Coinbase: a}}
	for n := uint64(1); n <= replayHead; n++ {
		signer := a
		if n == 8 {
			signer = b
		}
		headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: signer})
	}
	view, node := headerChain{headers: headers}, f.node()
	sim, _, _, err := f.replay(node, view, 7, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{4, 6}, common.SortedKeys(sim.e.pendingEpochs))
	sim, _, _, err = f.replay(node, view, replayHead, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 8}, common.SortedKeys(sim.e.epochs))
	f.requireRebuilt(view, replayHead, sim)

	// A header between the change and the block that finalizes it is read again for the epoch's proof.
	_, _, _, err = f.replay(f.node(), headerChain{headers: headers, hidden: headers[5].Hash()}, replayHead, nil)
	require.ErrorIs(t, err, rules.ErrUnknownAncestor)
}

// TestReplayEpochsOneRebuild checks copies of one engine that replay at the same time above the shared epochs' block,
// or with none shared: one replays from there and the others wait and start from its epochs, also when the first one
// fails. A copy at or below the shared epochs' block, or one that shares none, does not wait.
func TestReplayEpochsOneRebuild(t *testing.T) {
	f := newReplayFixture(t)
	main := f.chain(0)
	const copies = 16
	failed := errors.New("logs not read")
	for _, tc := range []struct {
		name   string
		base   func(i int) uint64
		fail   bool   // the first rebuild fails
		shared uint64 // the block epochs are shared for before the copies start, if not 0
	}{
		{"same base", func(int) uint64 { return replayHead }, false, 0},
		{"different bases", func(i int) uint64 { return 3 + uint64(i)%(replayHead-2) }, false, 0},
		{"first rebuild fails", func(int) uint64 { return replayHead }, true, 0},
		{"epochs shared for block 1", func(int) uint64 { return replayHead }, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newReplayFixture(t)
			node := f.node()
			if tc.shared != 0 {
				_, _, _, err := f.replay(node, main, tc.shared, nil)
				require.NoError(t, err)
			}
			var started, done sync.WaitGroup
			var rebuilds, failures atomic.Int32
			sims := make([]*AuRa, copies)
			started.Add(copies)
			for i := range copies {
				done.Go(func() {
					started.Done()
					var err error
					sims[i], _, _, err = f.replay(node, main, tc.base(i), func(first uint64) error {
						// Only a rebuild from block 1 asks for the logs of block 1 here: every base is past the first epoch.
						if first != 1 {
							return nil
						}
						rebuild := rebuilds.Add(1)
						started.Wait()
						time.Sleep(50 * time.Millisecond) // lets the other copies reach their own rebuild, if nothing holds them
						if tc.fail && rebuild == 1 {
							return failed
						}
						return nil
					})
					if err != nil {
						sims[i] = nil
						failures.Add(1)
					}
				})
			}
			done.Wait()
			want := int32(1)
			if tc.fail {
				want = 2
			}
			require.Equal(t, want, rebuilds.Load())
			require.Equal(t, want-1, failures.Load())
			for i, sim := range sims {
				if sim != nil {
					f.requireRebuilt(main, tc.base(i), sim)
				}
			}
		})
	}

	// With the slot held by another copy, these do not wait: a base at and below the shared epochs' block, and a
	// chain that ends below it.
	t.Run("no wait", func(t *testing.T) {
		f := newReplayFixture(t)
		node := f.node()
		_, _, _, err := f.replay(node, main, 5, nil)
		require.NoError(t, err)
		node.shared.slot <- struct{}{}
		defer func() { <-node.shared.slot }()
		replayed := make(chan error)
		go func() {
			for _, base := range []uint64{5, 4} {
				_, _, _, err := f.replay(node, main, base, nil)
				replayed <- err
			}
			_, _, _, err := f.replay(node, headerChain{headers: main.headers[:4]}, 3, nil)
			replayed <- err
		}()
		for range 3 {
			select {
			case err := <-replayed:
				require.NoError(t, err)
			case <-time.After(10 * time.Second):
				t.Fatal("a copy waited for the rebuild")
			}
		}
	})

	// A copy that waited fails if it cannot read the canonical hash of the block the first one shared its epochs for. Its
	// first look is at the epochs of block 3, so the error is from a look after the wait.
	t.Run("canonical hash not read after the wait", func(t *testing.T) {
		f := newReplayFixture(t)
		node := f.node()
		_, _, _, err := f.replay(node, main, 3, nil)
		require.NoError(t, err)
		rebuilding, looked, rebuilt, waited := make(chan struct{}), make(chan struct{}), make(chan error, 1), make(chan error, 1)
		go func() {
			_, _, _, err := f.replay(node, main, 5, func(first uint64) error {
				if first == 3 {
					close(rebuilding)
					<-looked
				}
				return nil
			})
			rebuilt <- err
		}()
		await(t, rebuilding)
		unread := errors.New("canonical hash not read")
		look := sync.OnceFunc(func() { close(looked) })
		defer look()
		go func() {
			view := headerChain{headers: main.headers, failing: map[uint64]error{5: unread}}
			view.asked = func(number uint64) {
				if number == 3 {
					look()
				}
			}
			_, _, _, err := f.replay(node, view, replayHead, nil)
			waited <- err
		}()
		require.NoError(t, await(t, rebuilt))
		require.ErrorIs(t, await(t, waited), unread)
		require.Equal(t, uint64(5), node.shared.last.Load().base)
	})

	// What a copy shares on the way equals a rebuild up to that block, and is enough for a copy that needs no more.
	for name, prior := range map[string]*headerChain{"epochs shared on the way": nil, "epochs shared on the way, after another chain": new(f.chain(1))} {
		t.Run(name, func(t *testing.T) {
			f := newReplayFixture(t)
			node := f.node()
			if prior != nil {
				_, _, _, err := f.replay(node, *prior, replayHead, nil)
				require.NoError(t, err)
			}
			started, hold, looked, rebuilt := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan error, 1)
			reached := map[uint64]chan struct{}{4: make(chan struct{}), 7: make(chan struct{})}
			release := map[uint64]chan struct{}{4: make(chan struct{}), 7: make(chan struct{})}
			stops := map[uint64]func(){}
			for number := range reached {
				stops[number] = sync.OnceFunc(func() { close(reached[number]); <-release[number] })
			}
			first := main
			first.read = func(number uint64) {
				if stop := stops[number]; stop != nil {
					stop()
				}
			}
			go func() {
				_, _, _, err := f.replay(node, first, replayHead, func(first uint64) error {
					if first == 1 {
						close(started)
						<-hold
					}
					return nil
				})
				rebuilt <- err
			}()
			await(t, started)
			replayed := map[uint64]chan *AuRa{2: make(chan *AuRa, 2), 4: make(chan *AuRa, 1)}
			replay := func(base uint64, view headerChain) {
				sim, _, _, err := f.replay(node, view, base, nil)
				if err != nil {
					sim = nil
				}
				replayed[base] <- sim
			}
			requireShared := func(base uint64) {
				shared := node.shared.last.Load()
				require.Equal(t, base, shared.base)
				want, _, _, err := f.replay(f.node(), main, base, nil)
				require.NoError(t, err)
				require.Equal(t, want.e.epochs, shared.epochs)
				require.Equal(t, want.e.pendingEpochs, shared.pendingEpochs)
			}
			requireReplayed := func(base uint64) {
				select {
				case sim := <-replayed[base]:
					require.NotNil(t, sim)
					f.requireRebuilt(main, base, sim)
				case <-time.After(10 * time.Second):
					t.Fatalf("the copy at base %d waited for more than the epochs it needs", base)
				}
			}
			seen := sync.OnceFunc(func() { close(looked) })
			above := main
			above.asked = func(number uint64) {
				if number == 2 {
					seen()
				}
			}
			go replay(2, main)
			go replay(4, above)
			time.Sleep(50 * time.Millisecond) // lets the two copies reach the wait
			close(hold)
			await(t, reached[4])
			requireShared(2)
			requireReplayed(2)
			go replay(2, main)
			requireReplayed(2)
			await(t, looked) // the copy at base 4 has seen the epochs of block 2, and waits on
			close(release[4])
			await(t, reached[7])
			requireShared(4)
			requireReplayed(4)
			close(release[7])
			require.NoError(t, await(t, rebuilt))
			require.Equal(t, uint64(replayHead), node.shared.last.Load().base)
		})
	}

	// A copy that gets the slot after another one shared the epochs it needs gives the slot back before its own log
	// queries, and replaces nothing. With the slot free and the epochs shared it takes either way out of the wait, so
	// the case is repeated.
	t.Run("slot given back", func(t *testing.T) {
		f := newReplayFixture(t)
		for range 20 {
			node := f.node()
			_, _, _, err := f.replay(node, main, 5, nil)
			require.NoError(t, err)
			shareAbove := sync.OnceFunc(func() {
				_, _, _, err := f.replay(node, main, replayHead, nil)
				require.NoError(t, err)
			})
			// The epochs of the head are shared while the copy looks at those of block 5, so it goes to wait.
			view := main
			view.asked = func(number uint64) {
				if number == 5 {
					shareAbove()
				}
			}
			held := 0
			sim, _, _, err := f.replay(node, view, 8, func(uint64) error {
				select {
				case node.shared.slot <- struct{}{}:
					<-node.shared.slot
				default:
					held++
				}
				return nil
			})
			require.NoError(t, err)
			require.Zero(t, held)
			f.requireRebuilt(main, 8, sim)
			require.Equal(t, uint64(replayHead), node.shared.last.Load().base)
		}
	})

	// A copy whose request ends stops at its next block, also inside the walk of a change that is not finalized, here
	// by signers outside the set, and the next copy goes on from the epochs it shared.
	t.Run("the first copy's request ends", func(t *testing.T) {
		f := newReplayFixture(t)
		node := f.node()
		headers := slices.Clone(main.headers[:3])
		for n := uint64(3); n <= 6; n++ {
			headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: common.Address{0xee}})
		}
		ctx, cancel := context.WithCancel(t.Context())
		view := headerChain{headers: headers, ctx: ctx}
		view.read = func(number uint64) {
			if number == 5 {
				cancel()
			}
		}
		_, _, _, err := f.replay(node, view, 6, nil)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, uint64(2), node.shared.last.Load().base)
		_, _, _, err = f.replay(node, headerChain{headers: headers, ctx: ctx}, 2, nil) // it has no change to walk
		require.ErrorIs(t, err, context.Canceled)
		view = headerChain{headers: headers}
		sim, from, _, err := f.replay(node, view, 6, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(3), from[0])
		f.requireRebuilt(view, 6, sim)
	})
}

// TestReplayEpochsRequestEndsAtAnyRead ends the request before each read of a header by hash in turn, with a change at
// block 4 that two validators finalize at block 7: the copy returns the context's error, reads no further header and
// shares no epoch that a later copy does not rebuild the same.
func TestReplayEpochsRequestEndsAtAnyRead(t *testing.T) {
	a, b, contract := common.Address{1}, common.Address{2}, common.Address{0xaa}
	validators := []common.Address{a, b}
	list, err := NewValidatorSafeContract(contract, nil).abi.Methods["getValidators"].Outputs.Pack(validators)
	require.NoError(t, err)
	cfg := *chainspec.Gnosis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{0: {List: validators}, 4: {SafeContract: &contract}}}
	f := &replayFixture{t: t, cfg: cfg, list: list}
	headers := []*types.Header{{Coinbase: a}}
	for n := uint64(1); n <= replayHead; n++ {
		signer := a
		if n >= 7 {
			signer = validators[n%2] // b signs block 7, which finalizes the change of block 4
		}
		headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: signer})
	}
	want, _, _, err := f.replay(f.node(), headerChain{headers: headers}, replayHead, nil)
	require.NoError(t, err)
	total := 0
	_, _, _, err = f.replay(f.node(), headerChain{headers: headers, readHash: func() { total++ }}, replayHead, nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 7}, slices.Sorted(maps.Keys(want.e.epochs)), "block 7 finalizes the change")
	for end := 1; end <= total; end++ {
		ctx, cancel := context.WithCancel(t.Context())
		node, read := f.node(), 0
		_, _, _, err := f.replay(node, headerChain{headers: headers, ctx: ctx, readHash: func() {
			if read++; read == end {
				cancel()
			}
		}}, replayHead, nil)
		require.ErrorIs(t, err, context.Canceled, "read %d", end)
		require.Equal(t, end, read, "headers read after the request ended")
		got, _, _, err := f.replay(node, headerChain{headers: headers}, replayHead, nil)
		require.NoError(t, err)
		require.Equal(t, want.e.epochs, got.e.epochs, "read %d", end)
	}
}

// TestReplayEpochsSharesNoEpochAfterAnEndedRead checks a block that finalizes itself: with one validator, and the block
// before the change signed by someone else, the change is not final. If the request ends at the read of that block, the
// walk stops there and the change's block finalizes itself, so the epoch found is not shared.
func TestReplayEpochsSharesNoEpochAfterAnEndedRead(t *testing.T) {
	a, contract := common.Address{1}, common.Address{0xaa}
	list, err := NewValidatorSafeContract(contract, nil).abi.Methods["getValidators"].Outputs.Pack([]common.Address{a})
	require.NoError(t, err)
	cfg := *chainspec.Gnosis.Config.Aura
	cfg.Validators = &chain.ValidatorSetJson{Multi: map[uint64]*chain.ValidatorSetJson{0: {List: []common.Address{a}}, 2: {SafeContract: &contract}}}
	f := &replayFixture{t: t, cfg: cfg, list: list}
	headers := []*types.Header{{Coinbase: a}}
	for n := uint64(1); n <= 5; n++ {
		signer := a
		if n == 1 {
			signer = common.Address{0xee}
		}
		headers = append(headers, &types.Header{Number: *uint256.NewInt(n), ParentHash: headers[n-1].Hash(), Coinbase: signer})
	}
	want, _, _, err := f.replay(f.node(), headerChain{headers: headers}, 5, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	node, read := f.node(), 0
	_, _, _, err = f.replay(node, headerChain{headers: headers, ctx: ctx, readHash: func() {
		if read++; read == 2 {
			cancel()
		}
	}}, 5, nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, node.shared.last.Load().epochs)
	got, _, _, err := f.replay(node, headerChain{headers: headers}, 5, nil)
	require.NoError(t, err)
	require.Equal(t, want.e.epochs, got.e.epochs)
}
