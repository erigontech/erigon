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
	"bytes"
	"context"
	"encoding/binary"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	keccak "github.com/erigontech/fastkeccak"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
)

func TestBranchPrefetchBudgetChargesCompleteLeafRefs(t *testing.T) {
	ctx := &calcPBinTrieContext{MapBranchStore: commitmenttest.NewMapBranchStore()}
	ops := make([]pbt.Op, 16)
	for i := range ops {
		position := [32]byte{byte(i << 4)}
		ops[i].Key = eip8297.TreeKey(eip8297.CodeZone, position[:], 1)
		ops[i].Value[31] = byte(i + 1)
	}
	_, err := pbt.NewTrie(ctx).Process(ops)
	require.NoError(t, err)
	p := newPrefetchRecords()
	for k, data := range ctx.Records {
		refs := pbt.ComputeLeafRefs([]byte(k), data)
		if refs == nil || len(refs.PBinInternal) == 0 {
			continue
		}
		p.put([]byte(k), data, 1, nil)
		want := len(k) + len(data) + 32*len(refs.Refs)
		for _, prefix := range refs.Prefixes {
			want += len(prefix)
		}
		for i := range refs.PBinInternal {
			want += 3*2 + 3*32 + len(refs.PBinInternal[i].Prefix)
		}
		require.Equal(t, int64(want), p.bytes.Load())
		_, tx, doms := setupStepTest(t)
		reader := commitmentdb.NewTrieContextRo(&asOfStateReader{sd: doms, roTx: tx, prefetched: p}, 16)
		raw, _, err := reader.Branch([]byte(k))
		require.NoError(t, err)
		require.Equal(t, data, raw)
		require.Equal(t, refs, reader.LeafRefs([]byte(k), raw))
		raw[len(raw)-1] ^= 1
		require.Nil(t, reader.LeafRefs([]byte(k), raw))
		return
	}
	t.Fatal("no internal references in binary records")
}

func TestDualPrefetchSharesBudget(t *testing.T) {
	db, _, doms := dualCalculatorTest(t)
	cc, _ := newAheadCalculator(t, doms, db, ^uint64(0))
	p := cc.branchPrefetch
	p.bin.bytes.Store(branchPrefetchMaxBytes)
	p.put([]byte("overflow"), []byte("dropped"), 0, &pathLeafRefs{})
	_, _, ok := p.get([]byte("overflow"))
	require.False(t, ok)
}

func TestBinaryPrefetchVisitsFullKeys(t *testing.T) {
	defer func(prev bool) { dbg.IgnoreBAL = prev }(dbg.IgnoreBAL)
	dbg.IgnoreBAL = false
	address, slot, code := common.Address{1}, common.Hash{31: 80}, []byte{1}
	p := &branchPrefetcher{work: make(chan prefetchItem, 8)}
	cc := &commitmentCalculator{
		binOnly: true, binFeed: new(commitment.PBinFeed), branchPrefetch: p,
		signalCtx: t.Context(), pending: map[uint64]*pendingBlock{},
		hasFirstBlock: true, firstBlockNum: 4,
	}
	cc.handleBlockRequest(t.Context(), &blockRequest{blockNum: 5, bal: types.BlockAccessList{{
		Address:        address,
		CodeChanges:    []*types.CodeChange{{Bytecode: code}},
		StorageChanges: []types.SlotChanges{{Slot: accounts.InternKey(slot), Changes: []*types.StorageChange{{Value: *uint256.NewInt(1)}}}},
	}}})
	var want, got [][]byte
	for _, key := range [][]byte{
		eip8297.TreeKeyAccount(address[:], eip8297.BasicDataLeafKey),
		eip8297.TreeKeyAccount(address[:], eip8297.CodeHashLeafKey),
		eip8297.TreeKeyAccount(address[:], eip8297.DelegationLeafKey),
		eip8297.TreeKeyCodeChunk(keccak.Sum256(code), 0),
		eip8297.TreeKeyStorage(address[:], slot[:]),
	} {
		path := eip8297.PathFromBits(key, int16(len(key)*8))
		row, err := pbt.EncodeRowKey(&path)
		require.NoError(t, err)
		want = append(want, row)
	}
	for len(p.work) > 0 {
		it := <-p.work
		var last []byte
		it.touch(nil, func(k []byte) []byte {
			last = k
			return nil
		})
		got = append(got, last)
	}
	require.ElementsMatch(t, want, got)
}

func TestPrefetchedBranchesYieldToMemBatch(t *testing.T) {
	_, tx, doms := setupStepTest(t)
	p := newPrefetchRecords()
	r := &asOfStateReader{sd: doms, roTx: tx, prefetched: p}

	flushed, untouched, absent := []byte{0x40, 0x12, 0x02}, []byte{0x40, 0x34, 0x02}, []byte{0x40, 0x56, 0x02}
	p.put(flushed, []byte("prefetched-flushed"), 3, &pathLeafRefs{})
	p.put(untouched, []byte("prefetched-untouched"), 3, &pathLeafRefs{})
	require.NoError(t, doms.DomainPut(kv.CommitmentDomain, tx, flushed, []byte("mem-flushed"), 5, nil))

	got, _, err := r.Read(kv.CommitmentDomain, flushed, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("mem-flushed"), got)

	got, step, err := r.Read(kv.CommitmentDomain, untouched, 16)
	require.NoError(t, err)
	require.Equal(t, []byte("prefetched-untouched"), got)
	require.Equal(t, kv.Step(3), step)

	got, _, err = r.Read(kv.CommitmentDomain, absent, 16)
	require.NoError(t, err)
	require.Empty(t, got)

	outside := []byte{0x40, 0x78, 0x02}
	var unwound [kv.DomainLen][]kv.DomainEntryDiff
	unwound[kv.CommitmentDomain] = []kv.DomainEntryDiff{{Key: string(outside) + string(binary.BigEndian.AppendUint64(nil, ^uint64(2)))}}
	doms.Unwind(32, &unwound)
	p.put(outside, []byte("prefetched-past-unwind"), 3, &pathLeafRefs{})
	_, maxStep, inMem := doms.GetLatestFromMemory(kv.CommitmentDomain, outside)
	require.False(t, inMem)
	require.NotEqual(t, kv.NoStepBound, maxStep)
	got, _, err = r.Read(kv.CommitmentDomain, outside, 16)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestBranchPrefetcherStopsAtByteCap(t *testing.T) {
	p := newPrefetchRecords()
	p.put([]byte("kept"), []byte("value"), 0, &pathLeafRefs{})
	p.bytes.Store(branchPrefetchMaxBytes)
	p.put([]byte("overflow"), []byte("dropped"), 0, &pathLeafRefs{})
	_, _, ok := p.get([]byte("overflow"))
	require.False(t, ok)
	value, _, ok := p.get([]byte("kept"))
	require.True(t, ok)
	require.Equal(t, []byte("value"), value)
}

func TestBranchPrefetcherLeafRefsOnlyForTheStoredRecord(t *testing.T) {
	p := newPrefetchRecords()
	key, data, refs := []byte{0x42, 0x00}, []byte{1, 2, 3}, &commitment.LeafRefs{Mask: 1}
	p.shard(key).records[string(key)] = prefetchedRecord{data: data, refs: refs}
	require.Same(t, refs, p.leafRefs(key, data))
	require.Nil(t, p.leafRefs(key, bytes.Clone(data)))
}

func TestBranchPrefetcherCountsDropped(t *testing.T) {
	p := &branchPrefetcher{work: make(chan prefetchItem, 1)}
	p.add(prefetchKey(make([]byte, 32), nil))
	p.add(prefetchKey(make([]byte, 32), nil))
	require.Equal(t, uint64(1), p.dropped.Load(), "an item that finds the queue full is dropped")
}

func TestParentRecordsOnlyForOneVerifiedChildOfTheReadHead(t *testing.T) {
	t.Cleanup(func() { commitmentdb.PublishParentRecords(nil) })
	p := newPrefetchRecords()
	p.put([]byte{0x12}, []byte("parent-record"), 4, &pathLeafRefs{})
	head := common.Hash{9}
	child := commitTarget{blockNum: 10, blockHash: common.Hash{10}, parentHash: head}
	calc := func() *commitmentCalculator {
		return &commitmentCalculator{branchPrefetch: p, readAtNum: 9, readAtHash: head}
	}

	cc := calc()
	require.Nil(t, cc.parentRecords(), "nothing verified")
	cc.noteVerified(child)
	r := cc.parentRecords()
	require.NotNil(t, r)
	require.Equal(t, child.blockHash, r.BlockHash)
	data, step, ok := r.Get([]byte{0x12})
	require.True(t, ok)
	require.Equal(t, []byte("parent-record"), data)
	require.Equal(t, kv.Step(4), step)

	cc = calc()
	cc.noteVerified(commitTarget{blockNum: 10, blockHash: common.Hash{10}, parentHash: common.Hash{8}})
	require.Nil(t, cc.parentRecords(), "a block whose parent is not the head the records were read at")

	cc = calc()
	cc.noteVerified(child)
	cc.noteVerified(commitTarget{blockNum: 11, blockHash: common.Hash{11}, parentHash: child.blockHash})
	require.Nil(t, cc.parentRecords(), "a calculator that verified two blocks")

	t.Cleanup(statecfg.SetCommitmentV3(true))
	previous := commitmentdb.ParentReadsWanted()
	commitmentdb.WantParentReads(true)
	t.Cleanup(func() { commitmentdb.WantParentReads(previous) })
	ctx := t.Context()
	db, _, doms := setupStepTest(t)
	out := make(chan commitmentResult, 1)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 0, make(chan applyResult), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil, nil)
	require.NoError(t, err)
	defer cc.Stop()
	cc.readAtNum, cc.readAtHash = 9, head
	child.stateRoot = common.Hash{0xde, 0xad}
	doms.SavePastChangesetAccumulator(child.blockHash, child.blockNum, &changeset.StateChangeSet{})
	cc.compute(ctx, child, computeMode{checkRoot: true})
	require.ErrorIs(t, (<-out).err, ErrWrongTrieRoot)
	require.Nil(t, cc.parentRecords(), "a wrong root is never verified")
}

func TestStopDoesNotPublishParentRecordsWhenNotWanted(t *testing.T) {
	previous := commitmentdb.ParentReadsWanted()
	commitmentdb.WantParentReads(false)
	t.Cleanup(func() { commitmentdb.WantParentReads(previous) })
	p := newPrefetchRecords()
	p.work = make(chan prefetchItem, 1)
	cc := &commitmentCalculator{
		branchPrefetch: p,
		done:           make(chan struct{}),
		readAtNum:      9,
		readAtHash:     common.Hash{9},
		logger:         log.New(),
		handoff:        &commitTarget{blockNum: 10, blockHash: common.Hash{10}, parentHash: common.Hash{9}},
	}

	cc.Stop()
	require.Nil(t, commitmentdb.ParentRecordsFor(10, common.Hash{10}, common.Hash{9}))
}

func TestHandleBlockRequestQueuesBALWrites(t *testing.T) {
	defer func(prev bool) { dbg.IgnoreBAL = prev }(dbg.IgnoreBAL)
	dbg.IgnoreBAL = false

	p := &branchPrefetcher{work: make(chan prefetchItem, 16)}
	cc := &commitmentCalculator{
		branchPrefetch: p,
		balBlock:       true,
		signalCtx:      context.Background(),
		pending:        map[uint64]*pendingBlock{},
		computedAhead:  map[uint64]bool{},
		balRoots:       map[uint64][]byte{},
		hasFirstBlock:  true,
		firstBlockNum:  100,
	}
	sender, storageOnly, readOnly, storageToo := common.Address{19: 1}, common.Address{19: 2}, common.Address{19: 3}, common.Address{19: 4}
	slotA, slotB, slotC := accounts.InternKey(common.Hash{31: 1}), accounts.InternKey(common.Hash{31: 2}), accounts.InternKey(common.Hash{31: 3})
	change := []*types.StorageChange{{Index: 1, Value: *uint256.NewInt(7)}}
	bal := types.BlockAccessList{
		{Address: sender, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}, NonceChanges: []*types.NonceChange{{Index: 1, Value: 2}}},
		{Address: storageOnly, StorageChanges: []types.SlotChanges{{Changes: change}, {Slot: slotA, Changes: change}, {Slot: slotB, Changes: change}}},
		{Address: readOnly, StorageReads: []common.Hash{slotA.Value()}},
		{Address: storageToo, StorageChanges: []types.SlotChanges{{Slot: slotC, Changes: change}}},
	}

	cc.handleBlockRequest(context.Background(), &blockRequest{blockNum: 5, bal: bal})

	hash := keccak.Sum256
	zero, sa, sb, sc := accounts.NilKey.Value(), slotA.Value(), slotB.Value(), slotC.Value()
	account, storage := hash(sender[:]), hash(storageOnly[:])
	storageTooHash := hash(storageToo[:])
	z, a, b, c := hash(zero[:]), hash(sa[:]), hash(sb[:]), hash(sc[:])
	want := []prefetchItem{
		prefetchKey(account[:], nil),
		prefetchKey(storage[:], nil),
		prefetchKey(storage[:], z[:]),
		prefetchKey(storage[:], a[:]),
		prefetchKey(storage[:], b[:]),
		prefetchKey(storageTooHash[:], nil),
		prefetchKey(storageTooHash[:], c[:]),
	}
	var got []prefetchItem
	for len(p.work) > 0 {
		got = append(got, <-p.work)
	}
	require.ElementsMatch(t, want, got, "BAL writes queue their account and slot walks at the request, whatever block came before; storage-only accounts get the account walk, read-only accounts get nothing")
}

func TestComputeAheadReadsPrefetchedBranches(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	t.Cleanup(statecfg.SetCommitmentV3(true))
	defer func(v bool) { dbg.BALDrivenCommitment = v }(dbg.BALDrivenCommitment)
	defer func(v bool) { dbg.IgnoreBAL = v }(dbg.IgnoreBAL)
	dbg.BALDrivenCommitment, dbg.IgnoreBAL = true, false

	ctx := context.Background()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	db, tx, doms := setupStepTest(t)
	in := make(chan applyResult, 64)
	out := make(chan commitmentResult, 64)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", logger, false, 1<<62, in, nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil, nil)
	require.NoError(t, err)
	defer cc.Stop()
	p := cc.branchPrefetch
	require.NotNil(t, p)
	cc.hasFirstBlock, cc.firstBlockNum = true, 1

	addr := common.Address{19: 1}
	acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(5), CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&acc), 1, nil))
	p.put([]byte{0x40, 0x00}, []byte{0x0f}, 0, &pathLeafRefs{})
	cc.handleBlockRequest(ctx, &blockRequest{
		blockNum:   1,
		firstTxNum: 1,
		lastTxNum:  2,
		stateRoot:  common.Hash{0xde, 0xad},
		bal: types.BlockAccessList{{
			Address:        addr,
			BalanceChanges: []*types.BalanceChange{{Index: 0, Value: *uint256.NewInt(5)}},
			NonceChanges:   []*types.NonceChange{{Index: 0, Value: 1}},
		}},
	})

	require.Len(t, out, 1)
	require.ErrorIs(t, (<-out).err, v3.ErrRecordFormat, "compute-ahead must read commitment records through the prefetch map")
}

func TestBranchPrefetcherKeepsTheFirstRecordOfAKey(t *testing.T) {
	p := newPrefetchRecords()
	key := []byte{0x42, 0x00}
	first := p.put(key, []byte{1, 2, 3}, 4, &pathLeafRefs{})
	size := p.bytes.Load()
	second := p.put(key, []byte{1, 2, 3}, 4, &pathLeafRefs{})
	require.Same(t, &first[0], &second[0], "a second read of a key must not replace the record a fold may already hold")
	got, _, ok := p.get(key)
	require.True(t, ok)
	require.Same(t, &first[0], &got[0])
	require.Equal(t, size, p.bytes.Load())
}

// storageLeafRecord is a depth-1 storage record with two long leaves of value v.
func storageLeafRecord(v byte) []byte {
	suffix := v3.PackPath(bytes.Repeat([]byte{1}, 62), nil)
	value := bytes.Repeat([]byte{v}, 32)
	return commitmenttest.Record(&commitmenttest.RecordSpec{
		ChildMask: 0x000a, LeafMask: 0x000a,
		Leaves: [16]commitmenttest.Leaf{1: {Suffix: suffix, Value: value}, 3: {Suffix: suffix, Value: value}},
	})
}

func TestBranchPrefetcherSetsLeafRefsAfterThePath(t *testing.T) {
	keys := [][]byte{v3.StorageNodeKey([32]byte{1}, []byte{5}, nil), v3.StorageNodeKey([32]byte{1}, []byte{6}, nil)}
	records := [][]byte{storageLeafRecord(7), storageLeafRecord(9)}
	p := newPrefetchRecords()
	var refs pathLeafRefs
	stored := make([][]byte, 2)
	for i := range keys {
		stored[i] = p.put(keys[i], records[i], 0, &refs)
		require.Nil(t, p.leafRefs(keys[i], stored[i]), "refs are set once the path is walked")
	}
	require.Equal(t, int64(len(keys[0])+len(records[0])+64)*2, p.bytes.Load(), "the queued hashes are charged at once")
	p.put(keys[0], records[0], 0, &refs)
	require.Len(t, refs.refs, 2, "a record another put stored first is not hashed again")
	size := p.bytes.Load()
	refs.set(p)
	for i := range keys {
		want, err := v3.ComputeLeafRefs(keys[i], records[i])
		require.NoError(t, err)
		require.Len(t, want.Refs, 2)
		require.Equal(t, want, p.leafRefs(keys[i], stored[i]), "key %x", keys[i])
	}
	require.Equal(t, size, p.bytes.Load())
	require.Empty(t, refs.refs)
}

func TestBranchPrefetcherCapCountsQueuedLeafRefs(t *testing.T) {
	key, data := v3.StorageNodeKey([32]byte{1}, []byte{5}, nil), storageLeafRecord(7)
	p := newPrefetchRecords()
	var refs pathLeafRefs
	p.bytes.Store(branchPrefetchMaxBytes - int64(len(key)+len(data)) - 1)
	p.put(key, data, 0, &refs)
	other := v3.StorageNodeKey([32]byte{2}, []byte{5}, nil)
	p.put(other, data, 0, &refs)
	_, _, ok := p.get(other)
	require.False(t, ok, "the first record's two queued hashes take the cache over its cap")
}

// walkChunk sets the refs of each path before it walks the next one, and each record gets its own refs.
func TestBranchPrefetcherSetsLeafRefsPerPath(t *testing.T) {
	p := newPrefetchRecords()
	p.work = make(chan prefetchItem, 1)
	root := commitmenttest.Record(&commitmenttest.RecordSpec{ChildMask: 0x000a}) // hash children at nibbles 1 and 3
	var keys []string
	stored := map[string][]byte{}
	var refs pathLeafRefs
	read := func(key []byte) []byte {
		if data, _, ok := p.get(key); ok {
			return data
		}
		data := root
		if key[len(key)-1] != 0 {
			if len(keys) == 1 {
				require.NotNil(t, p.leafRefs([]byte(keys[0]), stored[keys[0]]), "the first path's refs are set before the second path starts")
			}
			data = storageLeafRecord(byte(7 + 2*len(keys)))
			keys = append(keys, string(key))
		}
		data = p.put(key, data, 0, &refs)
		stored[string(key)] = data
		return data
	}
	account, a, b := common.Hash{1}, common.Hash{0x10}, common.Hash{0x30}
	p.work <- prefetchKey(account[:], b[:])
	p.walkChunk(prefetchKey(account[:], a[:]), read, nil, &refs)
	require.Len(t, keys, 2)
	var got []*commitment.LeafRefs
	for _, k := range keys {
		want, err := v3.ComputeLeafRefs([]byte(k), stored[k])
		require.NoError(t, err)
		require.Len(t, want.Refs, 2)
		got = append(got, p.leafRefs([]byte(k), stored[k]))
		require.Equal(t, want, got[len(got)-1], "key %x", k)
	}
	require.NotEqual(t, got[0].Refs, got[1].Refs)
}

func TestBranchPrefetcherQueueIsLocalToSynctestBubble(t *testing.T) {
	for range 3 {
		synctest.Test(t, func(t *testing.T) {
			spare := NewExecWorkerCache().spareQueue
			var queue chan prefetchItem
			for range 3 {
				p := newBranchPrefetcher(t.Context(), nil, spare)
				p.close()
				if queue != nil {
					require.Equal(t, queue, p.work)
				}
				queue = p.work
			}
		})
	}
}

func TestBranchPrefetcherDoesNotCacheSmallQueue(t *testing.T) {
	p := newPrefetchRecords()
	p.work = make(chan prefetchItem, 1)
	p.spareQueue = NewExecWorkerCache().spareQueue
	p.close()
	require.Empty(t, p.spareQueue)
}

func TestBranchPrefetcherReusesTheQueueOfAClosedOne(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	spareQueue := make(chan chan prefetchItem, 1)
	first := newBranchPrefetcher(context.Background(), nil, spareQueue)
	queue := first.work
	first.close()

	other := newBranchPrefetcher(context.Background(), nil, make(chan chan prefetchItem, 1))
	defer other.close()
	require.NotEqual(t, queue, other.work, "a different execution stage must not take the queue")

	second := newBranchPrefetcher(context.Background(), nil, spareQueue)
	defer second.close()
	require.True(t, queue == second.work, "a new prefetcher must take the queue of a closed one instead of allocating a new one")
}

type blockingPrefetchDB struct {
	kv.TemporalRoDB
	started chan struct{}
	release chan struct{}
}

func (db *blockingPrefetchDB) BeginTemporalRo(context.Context) (kv.TemporalTx, error) {
	db.started <- struct{}{}
	<-db.release
	return nil, context.Canceled
}

func TestBranchPrefetcherHandsOffItsQueueOnlyAfterItsWorkersStop(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	spareQueue := make(chan chan prefetchItem, 1)
	db := &blockingPrefetchDB{started: make(chan struct{}), release: make(chan struct{})}
	p := newBranchPrefetcher(context.Background(), db, spareQueue)
	for i := range 2 * v3.BranchPrefetchWorkers() {
		account := common.Hash{byte(i)}
		p.add(prefetchKey(account[:], nil))
	}
	for range v3.BranchPrefetchWorkers() {
		<-db.started
	}
	closed := make(chan struct{})
	go func() { p.close(); close(closed) }()
	require.Never(t, func() bool { return len(spareQueue) > 0 }, 100*time.Millisecond, time.Millisecond,
		"the queue must not reach the next prefetcher while a worker of the closed one can still read it")
	close(db.release)
	<-closed
	queue := <-spareQueue
	require.Zero(t, len(queue), "the handed-off queue must be drained")
}

func TestBranchPrefetcherStartsNoWorkerWithOneP(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	db := &blockingPrefetchDB{started: make(chan struct{}, 1), release: make(chan struct{})}
	p := newBranchPrefetcher(context.Background(), db, make(chan chan prefetchItem, 1))
	account := common.Hash{1}
	p.add(prefetchKey(account[:], nil))
	require.Never(t, func() bool { return len(db.started) > 0 }, 50*time.Millisecond, time.Millisecond,
		"with one P a prefetch cannot overlap the fold, so no worker may read")
	close(db.release)
	p.close()
}

func TestBranchPrefetchQueuesAndReadsNothingWithOneP(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	t.Cleanup(statecfg.SetCommitmentV3(true))
	ctx := t.Context()
	db, _, doms := setupStepTest(t)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 0, make(chan applyResult), nil, make(chan commitmentResult, 1), state.NewLayeredDomainReader(doms, nil, nil), nil, nil)
	require.NoError(t, err)
	defer cc.Stop()
	require.NotNil(t, cc.branchPrefetch, "the fold still takes the feed")

	cc.queueBranch(make([]byte, 32), nil)
	require.Zero(t, len(cc.branchPrefetch.work), "nothing drains the queue")
	require.Zero(t, cc.branchPrefetch.dropped.Load())
	require.Nil(t, cc.asOfReader.prefetched, "a branch read must not look up records nobody fills")
}
