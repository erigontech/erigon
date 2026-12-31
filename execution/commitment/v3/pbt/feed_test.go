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

package pbt

import (
	"bytes"
	"sort"
	"testing"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtfixtures"
	"github.com/erigontech/erigon/internal/commitmenttest/pbtstate"
)

func TestTranslateFeedBuildsBasicData(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000001")
	feed := &commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{{
		Address: address,
		Exists:  true,
		Nonce:   7,
		Balance: *uint256.NewInt(9),
	}}}

	ops, err := TranslateFeed(feed)
	require.NoError(t, err)
	require.Len(t, ops, 2)
	require.Equal(t, eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey), ops[0].Key)
	require.Equal(t, eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey), ops[1].Key)
}

func TestInsertWithMergeReportsMissingZeroBasicAsNew(t *testing.T) {
	key := eip8297.TreeKeyAccount(common.Hex2Bytes("0000000000000000000000000000000000000001"), eip8297.BasicDataLeafKey)
	existing, err := NewTrie(newTrieTestContext()).insertWithMerge(key, [eip8297.ValueLength]byte{}, &feedMerge{kind: mergeBasicData})
	require.NoError(t, err)
	require.False(t, existing)
}

func TestTranslateFeedMergeOperationsCanBeProcessedInSingleOperationBatches(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000001")
	feed := &commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{{
		Address: address,
		Exists:  true,
		Nonce:   7,
		Balance: *uint256.NewInt(9),
	}}}
	ops, err := TranslateFeed(feed)
	require.NoError(t, err)
	incremental := NewTrie(newTrieTestContext())
	for i := range ops {
		_, err := incremental.Process([]Op{ops[i]})
		require.NoError(t, err)
	}
	fresh := NewTrie(newTrieTestContext())
	want, err := fresh.Process(ops)
	require.NoError(t, err)
	got, err := incremental.RootHash()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestProcessFeedExistingMergeSplitAcrossParallelCallsPreservesDelegation(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000011")
	firstOps, updateOps := delegationMergeOps(t, address)
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	_, err := trie.Process(firstOps)
	require.NoError(t, err)
	_, err = trie.ProcessParallelContext(t.Context(), []Op{updateOps[0]}, 2)
	require.NoError(t, err)
	got, err := trie.ProcessParallelContext(t.Context(), []Op{updateOps[1]}, 2)
	require.NoError(t, err)
	freshCtx := newTrieTestContext()
	fresh := NewTrie(freshCtx)
	_, err = fresh.Process(firstOps)
	require.NoError(t, err)
	want, err := fresh.Process(updateOps)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, freshCtx.records, ctx.records)
}

func TestProcessFeedExistingMergeSplitAtParallelBatchBoundary(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000011")
	firstOps, updateOps := delegationMergeOps(t, address)
	other := feedAccount(common.Hex2Bytes("0000000000000000000000000000000000000010"))
	otherOps, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{other}})
	require.NoError(t, err)
	batch := append(append([]Op{}, otherOps...), updateOps[0])
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	_, err = trie.Process(firstOps)
	require.NoError(t, err)
	_, err = trie.ProcessParallelContext(t.Context(), batch, 2)
	require.NoError(t, err)
	got, err := trie.ProcessParallelContext(t.Context(), []Op{updateOps[1]}, 2)
	require.NoError(t, err)
	freshCtx := newTrieTestContext()
	fresh := NewTrie(freshCtx)
	_, err = fresh.Process(firstOps)
	require.NoError(t, err)
	_, err = fresh.Process(batch)
	require.NoError(t, err)
	want, err := fresh.Process([]Op{updateOps[1]})
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, freshCtx.records, ctx.records)
}

func delegationMergeOps(t *testing.T, address []byte) ([]Op, []Op) {
	t.Helper()
	delegation := append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x07}, 20)...)
	first := feedAccount(address)
	first.CodeWritten = true
	first.Code = delegation
	first.CodeHash = feedCode(delegation)
	update := feedAccount(address)
	update.Nonce = 2
	update.CodeHash = first.CodeHash
	firstOps, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{first}})
	require.NoError(t, err)
	updateOps, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{update}})
	require.NoError(t, err)
	return firstOps, updateOps
}

func TestProcessFeedMergeSplitsExistingCodeHashLeaf(t *testing.T) {
	first := feedAccount(common.Hex2Bytes("0000000000000000000000000000000000000001"))
	first.CodeWritten = true
	first.Code = []byte{}
	first.CodeHash = empty.CodeHash
	second := feedAccount(common.Hex2Bytes("0000000000000000000000000000000000000002"))
	second.CodeWritten = true
	second.Code = []byte{}
	second.CodeHash = empty.CodeHash
	updated := feedAccount(first.Address)
	updated.Nonce = 7
	updated.Code = []byte{}
	updated.CodeHash = empty.CodeHash

	assertFeedState(t,
		[]commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first, second}}, {Accounts: []commitment.PBinFeedAccount{updated, second}}},
		[][]pbtstate.State{{feedState(first), feedState(second)}, {feedState(updated), feedState(second)}},
	)
}

func TestProcessFeedZeroMergeAbsentLeafIsNoOp(t *testing.T) {
	first := feedAccount(common.Hex2Bytes("0000000000000000000000000000000000000001"))
	first.Code = []byte{}
	first.CodeHash = empty.CodeHash
	second := feedAccount(common.Hex2Bytes("0000000000000000000000000000000000000002"))
	second.Code = []byte{}
	second.CodeHash = empty.CodeHash
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first, second}}}, [][]pbtstate.State{{feedState(first), feedState(second)}})
}

func TestProcessFeedZeroMergeBranchPathDeletesBasicData(t *testing.T) {
	pbinUseBlake3(t)
	makeAccount := func(last byte) commitment.PBinFeedAccount {
		address := make([]byte, 20)
		address[len(address)-1] = last
		account := feedAccount(address)
		account.CodeHash = empty.CodeHash
		account.Slots = []commitment.PBinFeedSlot{{Key: []byte{0}, Value: []byte{1}}, {Key: []byte{1, 0}, Value: []byte{2}}}
		return account
	}
	first := makeAccount(0)
	second := makeAccount(1)
	for _, accounts := range [][]commitment.PBinFeedAccount{{first, second}, {second, first}} {
		assertFeedState(t,
			[]commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{accounts[0]}}, {Accounts: []commitment.PBinFeedAccount{accounts[1]}}},
			[][]pbtstate.State{{feedState(accounts[0])}, {feedState(accounts[1])}},
		)
		ctx := newTrieTestContext()
		trie := NewTrie(ctx)
		_, err := trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{accounts[0]}})
		require.NoError(t, err)
		_, err = trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{accounts[1]}})
		require.NoError(t, err)
		for _, account := range accounts {
			_, found := findTestLeaf(ctx, eip8297.TreeKeyAccount(account.Address, eip8297.BasicDataLeafKey))
			require.False(t, found, "zero BASIC_DATA must not be inserted for %x", account.Address)
		}
	}
}

func TestTranslateFeedRejectsNil(t *testing.T) {
	_, err := TranslateFeed(nil)
	require.ErrorContains(t, err, "nil feed")
}

func TestTranslateFeedRejectsShortAddress(t *testing.T) {
	account := feedAccount([]byte{1})
	_, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.ErrorContains(t, err, "address has length")
}

func TestTranslateFeedRejectsOversizedSlot(t *testing.T) {
	account := feedAccount(bytes.Repeat([]byte{1}, 20))
	account.Slots = []commitment.PBinFeedSlot{{Key: make([]byte, 33)}}
	_, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.ErrorContains(t, err, "slot key or value is too long")
}

func TestTranslateFeedRejectsDuplicateAccount(t *testing.T) {
	account := feedAccount(bytes.Repeat([]byte{1}, 20))
	_, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account, account}})
	require.ErrorContains(t, err, "duplicate operation key")
}

func feedAccount(address []byte) commitment.PBinFeedAccount {
	return commitment.PBinFeedAccount{Address: bytes.Clone(address), Exists: true}
}

func feedCode(code []byte) common.Hash {
	return common.Hash(keccak.Sum256(code))
}

func feedState(account commitment.PBinFeedAccount) pbtstate.State {
	state := pbtstate.State{
		Address: bytes.Clone(account.Address),
		Nonce:   account.Nonce,
		Balance: account.Balance,
		Code:    bytes.Clone(account.Code),
		Slots:   make(map[string][]byte),
		Deleted: !account.Exists,
	}
	for _, slot := range account.Slots {
		state.Slots[string(slot.Key)] = bytes.Clone(slot.Value)
	}
	return state
}

func entriesOps(entries []pbtfixtures.Entry) []Op {
	entries = append([]pbtfixtures.Entry(nil), entries...)
	sort.Slice(entries, func(i, j int) bool { return bytes.Compare(entries[i].Key, entries[j].Key) < 0 })
	ops := make([]Op, len(entries))
	for i, entry := range entries {
		var value [eip8297.ValueLength]byte
		copy(value[:], entry.Value)
		ops[i] = Op{Key: bytes.Clone(entry.Key), Value: value}
	}
	return ops
}

func assertFeedState(t *testing.T, feeds []commitment.PBinFeed, states [][]pbtstate.State) {
	t.Helper()
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	for _, feed := range feeds {
		_, err := trie.ProcessFeed(&feed)
		require.NoError(t, err)
	}
	entries := pbtstate.EmbedState(states)
	wantRoot := pbtfixtures.StateRootWithHash(entries, eip8297.SelectedHash())
	gotRoot, err := NewTrie(ctx).Process(nil)
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
	fresh := newTrieTestContext()
	freshRoot, err := NewTrie(fresh).Process(entriesOps(entries))
	require.NoError(t, err)
	require.Equal(t, wantRoot, freshRoot)
	require.Equal(t, fresh.records, ctx.records)
	require.NoError(t, NewTrie(ctx).Verify())
}

func TestProcessFeedCodelessAccountMatchesReference(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000001")
	account := feedAccount(address)
	account.Nonce = 7
	account.Balance = *uint256.NewInt(9)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{account}}}, [][]pbtstate.State{{feedState(account)}})
}

func TestProcessFeedKeepsCodeSizeFromExistingBasicData(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000002")
	code := []byte{0x60, 0x01, 0x60, 0x00}
	first := feedAccount(address)
	first.CodeWritten = true
	first.Code = code
	first.CodeHash = feedCode(code)
	second := feedAccount(address)
	second.Nonce = 2
	second.CodeHash = first.CodeHash
	secondState := feedState(second)
	secondState.Code = bytes.Clone(code)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first}}, {Accounts: []commitment.PBinFeedAccount{second}}}, [][]pbtstate.State{{feedState(first)}, {secondState}})
}

func TestProcessFeedRejectsMissingCodeSize(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000003")
	account := feedAccount(address)
	account.CodeHash = common.Hash{1}
	_, err := NewTrie(newTrieTestContext()).ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.ErrorContains(t, err, "code size unavailable")
}

func TestProcessFeedDroppedBasicDataDoesNotProvideCodeSize(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000004")
	code := []byte{0x60, 0x01, 0x60, 0x00}
	first := feedAccount(address)
	first.CodeWritten = true
	first.Code = code
	first.CodeHash = feedCode(code)
	second := feedAccount(address)
	second.Wiped = true
	second.CodeHash = first.CodeHash
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	_, err := trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{first}})
	require.NoError(t, err)
	_, err = trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{second}})
	require.ErrorContains(t, err, "code size unavailable")
}

func TestTranslateFeedDeduplicatesSharedCodeChunks(t *testing.T) {
	code := bytes.Repeat([]byte{0x60, 0x01}, 20)
	hash := feedCode(code)
	a := feedAccount(bytes.Repeat([]byte{1}, 20))
	a.CodeWritten, a.Code, a.CodeHash = true, code, hash
	b := feedAccount(bytes.Repeat([]byte{2}, 20))
	b.CodeWritten, b.Code, b.CodeHash = true, code, hash
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{b, a}})
	require.NoError(t, err)
	chunkKeys := make(map[string]struct{})
	for _, op := range ops {
		if len(op.Key) == eip8297.CodeKeyLength && op.Key[0] == eip8297.CodeZone {
			chunkKeys[string(op.Key)] = struct{}{}
		}
	}
	require.Len(t, chunkKeys, len(eip8297.ChunkifyCode(code)))
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{a, b}}}, [][]pbtstate.State{{feedState(a), feedState(b)}})
}

func TestProcessFeedDelegationAndClear(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000005")
	delegation := append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x09}, 20)...)
	set := feedAccount(address)
	set.CodeWritten, set.Code, set.CodeHash = true, delegation, feedCode(delegation)
	clear := feedAccount(address)
	clear.CodeWritten = true
	clear.Code = []byte{}
	clear.CodeHash = empty.CodeHash
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{set}}, {Accounts: []commitment.PBinFeedAccount{clear}}}, [][]pbtstate.State{{feedState(set)}, {feedState(clear)}})
}

func TestProcessFeedDelegationReplacementAndAccountUpdate(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000d")
	delegationA := append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x01}, 20)...)
	delegationB := append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x02}, 20)...)
	set := feedAccount(address)
	set.Nonce = 1
	set.CodeWritten = true
	set.Code = delegationA
	set.CodeHash = feedCode(delegationA)
	replace := feedAccount(address)
	replace.Nonce = 2
	replace.CodeWritten = true
	replace.Code = delegationB
	replace.CodeHash = feedCode(delegationB)
	update := feedAccount(address)
	update.Nonce = 3
	assertFeedState(t,
		[]commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{set}}, {Accounts: []commitment.PBinFeedAccount{replace}}, {Accounts: []commitment.PBinFeedAccount{update}}},
		[][]pbtstate.State{{{Address: address, Nonce: 1, Code: delegationA}}, {{Address: address, Nonce: 2, Code: delegationB}}, {{Address: address, Nonce: 3, Code: delegationB}}},
	)
}

func TestTranslateFeedSortsDropsBeforeWrites(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000006")
	account := feedAccount(address)
	account.Wiped = true
	account.Nonce = 1
	account.Slots = []commitment.PBinFeedSlot{{Key: []byte{64}, Value: []byte{3}}}
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	for i := 1; i < len(ops); i++ {
		previous := ops[i-1].Key
		current := ops[i].Key
		if len(ops[i-1].Drop) != 0 {
			previous = ops[i-1].Drop
		}
		if len(ops[i].Drop) != 0 {
			current = ops[i].Drop
		}
		require.Less(t, bytes.Compare(previous, current), 0)
	}
	require.Equal(t, new(eip8297.DigestCache).AccountHeaderStem(address), ops[0].Drop)
}

func TestProcessFeedRoutesHeaderAndOverflowSlots(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000007")
	account := feedAccount(address)
	account.Nonce = 1
	account.Slots = []commitment.PBinFeedSlot{
		{Key: []byte{63}, Value: []byte{1}},
		{Key: []byte{64}, Value: []byte{2}},
		{Key: []byte{65}, Value: make([]byte, 32)},
	}
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	keys := make(map[string]Op)
	for _, op := range ops {
		if len(op.Key) != 0 {
			keys[string(op.Key)] = op
		}
	}
	require.Contains(t, keys, string(eip8297.TreeKeyAccount(address, eip8297.HeaderStorageOffset+63)))
	require.Contains(t, keys, string(eip8297.TreeKeyStorage(address, []byte{64})))
	require.Contains(t, keys, string(eip8297.TreeKeyStorage(address, []byte{65})))
	require.Equal(t, [eip8297.ValueLength]byte{}, keys[string(eip8297.TreeKeyStorage(address, []byte{65}))].Value)
}

func TestProcessFeedWipeAndRewriteMatchesReference(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000008")
	code := []byte{0x60, 0x01, 0x60, 0x00}
	first := feedAccount(address)
	first.Nonce = 1
	first.CodeWritten, first.Code, first.CodeHash = true, code, feedCode(code)
	first.Slots = []commitment.PBinFeedSlot{{Key: []byte{64}, Value: []byte{9}}}
	second := feedAccount(address)
	second.Wiped = true
	second.Nonce = 2
	second.CodeWritten = true
	second.Code = []byte{0x60, 0x02}
	second.CodeHash = feedCode(second.Code)
	second.Slots = []commitment.PBinFeedSlot{{Key: []byte{64}, Value: []byte{8}}}
	firstState := feedState(first)
	secondState := feedState(second)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first}}, {Accounts: []commitment.PBinFeedAccount{second}}}, [][]pbtstate.State{{firstState}, {secondState}})
}

func TestProcessParallelFeedWipeAndRewriteMatchesReference(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000e")
	first := feedAccount(address)
	first.Nonce = 1
	first.Slots = []commitment.PBinFeedSlot{{Key: []byte{63}, Value: []byte{9}}, {Key: []byte{64}, Value: []byte{10}}}
	code := []byte{0x60, 0x02}
	second := feedAccount(address)
	second.Nonce = 2
	second.Wiped = true
	second.CodeWritten = true
	second.Code = code
	second.CodeHash = feedCode(code)
	second.Slots = []commitment.PBinFeedSlot{{Key: []byte{63}, Value: []byte{11}}, {Key: []byte{64}, Value: []byte{12}}}
	firstOps, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{first}})
	require.NoError(t, err)
	secondOps, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{second}})
	require.NoError(t, err)
	wantRoot := pbtfixtures.StateRoot(pbtstate.EmbedState([][]pbtstate.State{{feedState(first)}, {feedState(second)}}))
	for _, workers := range []int{1, 2, 8} {
		ctx := newTrieTestContext()
		_, err = NewTrie(ctx).Process(firstOps)
		require.NoError(t, err)
		root, err := NewTrie(ctx).ProcessParallelContext(t.Context(), secondOps, workers)
		require.NoError(t, err)
		require.Equal(t, wantRoot, root)
		require.NoError(t, NewTrie(ctx).Verify())

		fresh := newTrieTestContext()
		freshRoot, err := NewTrie(fresh).Process(secondOps)
		require.NoError(t, err)
		require.Equal(t, freshRoot, root)
		require.Equal(t, fresh.records, ctx.records)
	}
}

func TestProcessFeedAbsentDropsOnly(t *testing.T) {
	address := common.Hex2Bytes("0000000000000000000000000000000000000009")
	first := feedAccount(address)
	first.Nonce = 1
	first.Slots = []commitment.PBinFeedSlot{{Key: []byte{64}, Value: []byte{4}}}
	gone := commitment.PBinFeedAccount{Address: address, Wiped: true}
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	_, err := trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{first}})
	require.NoError(t, err)
	_, err = trie.ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{gone}})
	require.NoError(t, err)
	require.Empty(t, ctx.records)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first}}, {Accounts: []commitment.PBinFeedAccount{gone}}}, [][]pbtstate.State{{feedState(first)}, {feedState(gone)}})
}

func TestProcessFeedEmptyCodeWriteLeavesCodeHash(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000a")
	account := feedAccount(address)
	account.CodeWritten = true
	account.Code = []byte{}
	account.CodeHash = empty.CodeHash
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	codeHashKey := string(eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey))
	var found bool
	var deletedBasic bool
	for _, op := range ops {
		if string(op.Key) == codeHashKey {
			found = true
			require.Equal(t, [eip8297.ValueLength]byte(empty.CodeHash), op.Value)
		}
		if bytes.Equal(op.Key, eip8297.TreeKeyAccount(address, eip8297.BasicDataLeafKey)) && op.Value == ([eip8297.ValueLength]byte{}) {
			deletedBasic = true
		}
	}
	require.True(t, found)
	require.True(t, deletedBasic)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{account}}}, [][]pbtstate.State{{feedState(account)}})
}

func TestProcessFeedEmptyAccountStorageMatchesReference(t *testing.T) {
	pbinUseBlake3(t)
	address := common.Hex2Bytes("000000000000000000000000000000000000000e")
	account := feedAccount(address)
	account.CodeWritten = true
	account.Code = []byte{}
	account.CodeHash = empty.CodeHash
	account.Slots = []commitment.PBinFeedSlot{{Key: []byte{0}, Value: []byte{0x01}}, {Key: []byte{1, 0}, Value: []byte{0x02}}}
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{account}}}, [][]pbtstate.State{{feedState(account)}})
}

func TestProcessFeedEmptyAccountStorageMatchesReferenceWithoutCodeWritten(t *testing.T) {
	pbinUseBlake3(t)
	address := common.Hex2Bytes("000000000000000000000000000000000000000e")
	account := feedAccount(address)
	account.CodeHash = empty.CodeHash
	account.Slots = []commitment.PBinFeedSlot{{Key: []byte{0}, Value: []byte{0x01}}, {Key: []byte{1, 0}, Value: []byte{0x02}}}
	ctx := newTrieTestContext()
	_, err := NewTrie(ctx).ProcessFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	codeHash, found := findTestLeaf(ctx, eip8297.TreeKeyAccount(address, eip8297.CodeHashLeafKey))
	require.True(t, found, "an empty account with storage must carry its code-hash leaf")
	require.Equal(t, eip8297.CodeHashValue(empty.CodeHash), codeHash.Value, "an empty account with storage must carry its code-hash leaf")
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{account}}}, [][]pbtstate.State{{feedState(account)}})
}

func findTestLeaf(ctx *trieTestContext, key []byte) (Cell, bool) {
	for recordKey, data := range ctx.records {
		record, err := DecodeRecord([]byte(recordKey), data)
		if err != nil {
			continue
		}
		for slot := range record.Cells {
			cell := record.Cells[slot]
			if cell.Kind == LeafCell && bytes.Equal(cell.Key, key) {
				return cell, true
			}
		}
	}
	return Cell{}, false
}

func TestProcessFeedZeroMergeDeletesExistingBasicDataForCodeWrittenVariants(t *testing.T) {
	pbinUseBlake3(t)
	address := common.Hex2Bytes("000000000000000000000000000000000000000f")
	for _, codeWritten := range []bool{false, true} {
		first := feedAccount(address)
		first.Balance = *uint256.NewInt(9)
		first.CodeWritten = codeWritten
		requireZeroMergeDeletesBasicData(t, first)
	}
}

func TestProcessFeedZeroMergeDeletesExistingBasicData(t *testing.T) {
	first := feedAccount(common.Hex2Bytes("000000000000000000000000000000000000000f"))
	first.CodeWritten = true
	first.Nonce = 1
	requireZeroMergeDeletesBasicData(t, first)
}

func requireZeroMergeDeletesBasicData(t *testing.T, first commitment.PBinFeedAccount) {
	t.Helper()
	if first.CodeWritten {
		first.Code = []byte{}
	}
	first.CodeHash = empty.CodeHash
	second := feedAccount(first.Address)
	second.CodeHash = empty.CodeHash
	ctx := newTrieTestContext()
	trie := NewTrie(ctx)
	for _, batch := range [][]commitment.PBinFeedAccount{{first}, {second}} {
		_, err := trie.ProcessFeed(&commitment.PBinFeed{Accounts: batch})
		require.NoError(t, err)
	}
	got, err := NewTrie(ctx).Process(nil)
	require.NoError(t, err)
	codeHashValue := eip8297.CodeHashValue(empty.CodeHash)
	want, err := NewTrie(newTrieTestContext()).Process([]Op{{Key: eip8297.TreeKeyAccount(first.Address, eip8297.CodeHashLeafKey), Value: codeHashValue}})
	require.NoError(t, err)
	require.Equal(t, want, got, "zero BASIC_DATA merge must delete the leaf for CodeWritten=%t", first.CodeWritten)
}

func TestTranslateFeedIgnoresClearedDelegationResidue(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000d")
	account := feedAccount(address)
	account.CodeWritten = true
	account.Code = append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x08}, 20)...)
	account.CodeHash = empty.CodeHash
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	for _, op := range ops {
		require.NotEqual(t, eip8297.CodeZone, op.Key[0])
		if bytes.Equal(eip8297.TreeKeyAccount(address, eip8297.DelegationLeafKey), op.Key) {
			require.Empty(t, op.Value)
		}
	}
}

func TestTranslateFeedRejectsCodeHashMismatch(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000b")
	account := feedAccount(address)
	account.CodeWritten = true
	account.Code = []byte{1}
	account.CodeHash = common.Hash{2}
	_, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.ErrorContains(t, err, "code hash mismatch")
	require.ErrorContains(t, err, "address")
	require.ErrorContains(t, err, "account")
	require.ErrorContains(t, err, "code")
}

func TestTranslateFeedRejectsDelegationCodeHash(t *testing.T) {
	account := feedAccount(bytes.Repeat([]byte{2}, 20))
	account.CodeWritten = true
	account.Code = append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x08}, 20)...)
	account.CodeHash = common.Hash{1}
	_, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.ErrorContains(t, err, "code hash mismatch")
}

func TestProcessFeedZeroCodeChunkIsDeleted(t *testing.T) {
	address := common.Hex2Bytes("000000000000000000000000000000000000000c")
	account := feedAccount(address)
	account.CodeWritten = true
	account.Code = make([]byte, eip8297.ChunkDataLen)
	account.CodeHash = feedCode(account.Code)
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{account}}}, [][]pbtstate.State{{feedState(account)}})
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{account}})
	require.NoError(t, err)
	for _, op := range ops {
		if len(op.Key) == eip8297.CodeKeyLength && op.Key[0] == eip8297.CodeZone {
			require.Equal(t, [eip8297.ValueLength]byte{}, op.Value)
		}
	}
}

func TestTranslateFeedSharesDelegationWithoutChunks(t *testing.T) {
	delegation := append([]byte{0xef, 0x01, 0x00}, bytes.Repeat([]byte{0x07}, 20)...)
	first := feedAccount(bytes.Repeat([]byte{3}, 20))
	first.CodeWritten, first.Code, first.CodeHash = true, delegation, feedCode(delegation)
	second := feedAccount(bytes.Repeat([]byte{4}, 20))
	second.CodeWritten, second.Code, second.CodeHash = true, delegation, feedCode(delegation)
	ops, err := TranslateFeed(&commitment.PBinFeed{Accounts: []commitment.PBinFeedAccount{first, second}})
	require.NoError(t, err)
	for _, op := range ops {
		if len(op.Key) != 0 {
			require.NotEqual(t, eip8297.CodeZone, op.Key[0])
		}
	}
	assertFeedState(t, []commitment.PBinFeed{{Accounts: []commitment.PBinFeedAccount{first, second}}}, [][]pbtstate.State{{feedState(first), feedState(second)}})
}
