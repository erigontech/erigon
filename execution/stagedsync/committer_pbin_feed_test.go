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

package stagedsync

import (
	"fmt"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtstate"
)

type calcPBinReader struct {
	commitmentdb.StateReader
	values map[kv.Domain][]byte
}

func (r calcPBinReader) Read(domain kv.Domain, key []byte, _ uint64) ([]byte, kv.Step, error) {
	return r.values[domain], 0, nil
}

type calcPBinTrieContext struct {
	commitmenttest.MapBranchStore
}

func (*calcPBinTrieContext) Account([]byte) (*commitment.Update, error) {
	return nil, fmt.Errorf("unexpected account read")
}

func (*calcPBinTrieContext) Storage([]byte) (*commitment.Update, error) {
	return nil, fmt.Errorf("unexpected storage read")
}

func newPBinTestCalculator() *commitmentCalculator {
	return &commitmentCalculator{binOnly: true, binFeed: new(commitment.PBinFeed), balBlock: true, branchPrefetch: newPrefetchRecords()}
}

func pbinFeedFromWrites(t *testing.T, writes *state.WriteSet) *commitment.PBinFeed {
	t.Helper()
	vm := state.NewVersionMap(nil)
	vm.FlushWrites(writes, true)
	cc := newPBinTestCalculator()
	cc.accumulateTouched(writes, nil)
	require.NoError(t, cc.emit(vm.ViewAtTxIndex(1, nil), nil))
	return cc.binFeed
}

func pbinFeedFromBAL(t *testing.T, changes types.BlockAccessList, base state.StateReader) *commitment.PBinFeed {
	t.Helper()
	vm := state.NewVersionMap(changes)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
	cc := newPBinTestCalculator()
	cc.accumulateBAL(changes, -1, math.MaxUint32)
	require.NoError(t, cc.emit(vm.ViewAtTxIndex(1, base), nil))
	return cc.binFeed
}

func TestPBinFeedFirstNoncePreservesStorage(t *testing.T) {
	address := common.Address{0xc0, 0xff, 0xee}
	addr := accounts.InternAddress(address)
	value := *uint256.NewInt(7)
	base := &cachedAccountReader{StateReader: state.NewNoopReader(), accounts: map[accounts.Address]*accounts.Account{addr: {Balance: value, Incarnation: 1, CodeHash: accounts.EmptyCodeHash}}}
	for _, changeBalance := range []bool{true, false} {
		changes := nonceBAL(address, 1)
		if changeBalance {
			changes[0].BalanceChanges = []*types.BalanceChange{{Value: value}}
		}
		feed := pbinFeedFromBAL(t, changes, base)
		require.Len(t, feed.Accounts, 1)
		require.False(t, feed.Accounts[0].Wiped)
		require.Equal(t, value, feed.Accounts[0].Balance)
	}
}

func TestPBinFeedSourcesMatchGeneratedCreateOverStorage(t *testing.T) {
	addr := common.Address{0xc0, 0xff, 0xee}
	address := accounts.InternAddress(addr)
	v := state.Version{}
	balance := *uint256.NewInt(7)
	initial := newWS().bal(address, v, balance)
	slots := make(map[string][]byte, 192)
	for i := range 192 {
		key := common.Hash{31: byte(i)}
		initial.stor(address, accounts.InternKey(key), v, *uint256.NewInt(1))
		slots[string(key[:])] = []byte{1}
	}
	initialFeed := pbinFeedFromWrites(t, initial.build())
	require.Len(t, initialFeed.Accounts[0].Slots, len(slots))
	writes := newWS().createContract(address, v, true).nonce(address, v, 1).bal(address, v, balance).build()
	calcFeed := pbinFeedFromWrites(t, writes)
	require.True(t, calcFeed.Accounts[0].Wiped)
	finalReader := calcPBinReader{values: map[kv.Domain][]byte{kv.AccountsDomain: accounts.SerialiseV3(&accounts.Account{Nonce: 1, Balance: balance, CodeHash: accounts.EmptyCodeHash})}}
	keys := map[string]struct{}{string(addr[:]): {}}
	sharedFeed, err := commitmentdb.BinFeedFromState(keys, nil, keys, finalReader)
	require.NoError(t, err)
	want := pbtfixtures.StateRoot(pbtstate.EmbedState([][]pbtstate.State{
		{{Address: addr[:], Balance: balance, Slots: slots}},
		{{Address: addr[:], Deleted: true}},
		{{Address: addr[:], Balance: balance, Nonce: 1}},
	}))
	var records map[string][]byte
	for _, feed := range []*commitment.PBinFeed{calcFeed, sharedFeed} {
		ctx := &calcPBinTrieContext{MapBranchStore: commitmenttest.NewMapBranchStore()}
		trie := pbt.NewTrie(ctx)
		_, err := trie.ProcessFeed(initialFeed)
		require.NoError(t, err)
		got, err := trie.ProcessFeed(feed)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.NoError(t, pbt.NewTrie(ctx).Verify())
		if records != nil {
			require.Equal(t, records, ctx.Records)
		}
		records = ctx.Records
	}
}

func TestPBinFeedSourcesMatchReferenceAcrossBlocks(t *testing.T) {
	address := common.Address{7}
	addr := accounts.InternAddress(address)
	states := [][]pbtstate.State{
		{{Address: address[:], Nonce: 1, Balance: *uint256.NewInt(9), Code: []byte{0x60, 0x01}}},
		{{Address: address[:], Deleted: true}},
		{{Address: address[:], Nonce: 3, Balance: *uint256.NewInt(11), Code: []byte{0x60, 0x02}}},
	}
	keys := map[string]struct{}{string(address[:]): {}}
	var contexts [3]*calcPBinTrieContext
	for i := range contexts {
		contexts[i] = &calcPBinTrieContext{MapBranchStore: commitmenttest.NewMapBranchStore()}
	}
	for i, batch := range states {
		value := batch[0]
		v := state.Version{}
		code := accounts.NewCode(value.Code)
		writes := newWS()
		reader := calcPBinReader{values: map[kv.Domain][]byte{}}
		changes := types.BlockAccessList{{Address: address, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: value.Balance}}, NonceChanges: []*types.NonceChange{{Index: 1, Value: value.Nonce}}}}
		var codeKeys map[string]struct{}
		if value.Deleted {
			writes.selfDestruct(addr, v, true).emptyRemoval(addr, v)
		} else {
			writes.bal(addr, v, value.Balance).nonce(addr, v, value.Nonce).code(addr, v, code).codeHash(addr, v, code.Hash)
			changes[0].CodeChanges = []*types.CodeChange{{Index: 1, Bytecode: value.Code}}
			reader.values[kv.AccountsDomain] = accounts.SerialiseV3(&accounts.Account{Nonce: value.Nonce, Balance: value.Balance, CodeHash: code.Hash})
			reader.values[kv.CodeDomain] = value.Code
			codeKeys = keys
		}
		shared, err := commitmentdb.BinFeedFromState(keys, codeKeys, nil, reader)
		require.NoError(t, err)
		want := pbtfixtures.StateRoot(pbtstate.EmbedState(states[:i+1]))
		for j, feed := range []*commitment.PBinFeed{pbinFeedFromWrites(t, writes.build()), pbinFeedFromBAL(t, changes, state.NewNoopReader()), shared} {
			got, err := pbt.NewTrie(contexts[j]).ProcessFeed(feed)
			require.NoError(t, err)
			require.Equal(t, want, got, "block %d feed %d", i, j)
			require.NoError(t, pbt.NewTrie(contexts[j]).Verify())
			require.Equal(t, contexts[0].Records, contexts[j].Records)
		}
	}
}
