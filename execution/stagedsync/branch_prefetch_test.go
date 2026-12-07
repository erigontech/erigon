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
	"sync"
	"testing"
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
	v3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/commitmenttest"
)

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
	p.add(prefetchItem{account: common.Hash{1}})
	p.add(prefetchItem{account: common.Hash{2}})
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
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 0, make(chan applyResult), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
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
	balanceOnly, storageOnly, readOnly := common.Address{19: 1}, common.Address{19: 2}, common.Address{19: 3}
	slotA, slotB := accounts.InternKey(common.Hash{31: 1}), accounts.InternKey(common.Hash{31: 2})
	change := []*types.StorageChange{{Index: 1, Value: *uint256.NewInt(7)}}
	bal := types.BlockAccessList{
		{Address: balanceOnly, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}},
		{Address: storageOnly, StorageChanges: []types.SlotChanges{{Slot: slotA, Changes: change}, {Slot: slotB, Changes: change}}},
		{Address: readOnly, StorageReads: []common.Hash{slotA.Value()}},
	}

	cc.handleBlockRequest(context.Background(), &blockRequest{blockNum: 5, bal: bal})

	hash := keccak.Sum256
	sa, sb := slotA.Value(), slotB.Value()
	want := []prefetchItem{
		{account: hash(balanceOnly[:])},
		{account: hash(storageOnly[:])},
		{account: hash(storageOnly[:]), slot: hash(sa[:]), storage: true},
		{account: hash(storageOnly[:]), slot: hash(sb[:]), storage: true},
	}
	var got []prefetchItem
	for len(p.work) > 0 {
		got = append(got, <-p.work)
	}
	require.ElementsMatch(t, want, got, "BAL writes queue their account and slot walks at the request, whatever block came before; storage-only accounts get the account walk, read-only accounts get nothing")
}

func TestComputeAheadReadsPrefetchedBranches(t *testing.T) {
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
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", logger, false, 1<<62, in, nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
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
	p.work <- prefetchItem{account: common.Hash{1}, slot: common.Hash{0x30}, storage: true}
	p.walkChunk(prefetchItem{account: common.Hash{1}, slot: common.Hash{0x10}, storage: true}, read, &refs)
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

func TestBranchPrefetcherReusesTheQueueOfAClosedOne(t *testing.T) {
	first := newBranchPrefetcher(context.Background(), nil)
	queue := first.work
	first.close()
	second := newBranchPrefetcher(context.Background(), nil)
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
	select {
	case <-spareQueue:
	default:
	}
	db := &blockingPrefetchDB{started: make(chan struct{}), release: make(chan struct{})}
	p := newBranchPrefetcher(context.Background(), db)
	for i := range 2 * v3.BranchPrefetchWorkers() {
		p.add(prefetchItem{account: common.Hash{byte(i)}})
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

func TestBranchPrefetcherNeverServesRecordsAfterTheHandOver(t *testing.T) {
	select {
	case <-spareRecords:
	default:
	}
	// Every prefetcher has its own shard seed, so many keys make each handed-over map hold some of them.
	keys := make([][]byte, 1024)
	old := newPrefetchRecords()
	for i := range keys {
		keys[i] = binary.BigEndian.AppendUint16(nil, uint16(i))
		old.put(keys[i], []byte("old-block"), 4, &pathLeafRefs{})
	}
	old.close()
	old.recycle()
	next := newPrefetchRecords()
	for _, k := range keys {
		_, _, ok := old.get(k)
		require.False(t, ok, "a reader still holding the closed prefetcher must miss")
		_, _, ok = next.get(k)
		require.False(t, ok, "the next block must not see the previous block's record")
	}

	key := keys[0]
	next.put(key, []byte("next-block"), 5, &pathLeafRefs{})
	data, step, ok := next.get(key)
	require.True(t, ok)
	require.Equal(t, []byte("next-block"), data)
	require.Equal(t, kv.Step(5), step)
	_, _, ok = old.get(key)
	require.False(t, ok)
}

func TestBranchPrefetcherHandOverWhileReading(t *testing.T) {
	keys := make([][]byte, 256)
	old := newPrefetchRecords()
	for i := range keys {
		keys[i] = []byte{byte(i), 0x01}
		old.put(keys[i], []byte{byte(i)}, 0, &pathLeafRefs{})
	}
	old.close()
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				for _, k := range keys {
					if data, _, ok := old.get(k); ok && !bytes.Equal(data, k[:1]) {
						t.Errorf("key %x served %x", k, data)
					}
				}
			}
		})
	}
	held := make([][]byte, len(keys))
	for i, k := range keys {
		held[i], _, _ = old.get(k)
	}
	old.recycle()
	next := newPrefetchRecords()
	for i, k := range keys {
		next.put(k, []byte{byte(i), 0xff}, 0, &pathLeafRefs{})
	}
	close(stop)
	readers.Wait()
	for i, data := range held {
		require.Equal(t, []byte{byte(i)}, data, "a record read before the hand-over keeps its bytes")
	}
}

func TestStopKeepsPublishedParentRecords(t *testing.T) {
	t.Cleanup(func() { commitmentdb.PublishParentRecords(nil) })
	previous := commitmentdb.ParentReadsWanted()
	commitmentdb.WantParentReads(true)
	t.Cleanup(func() { commitmentdb.WantParentReads(previous) })
	p := newPrefetchRecords()
	p.put([]byte{0x12}, []byte("parent-record"), 4, &pathLeafRefs{})
	cc := &commitmentCalculator{
		branchPrefetch: p,
		done:           make(chan struct{}),
		readAtNum:      9,
		readAtHash:     common.Hash{9},
		logger:         log.New(),
		handoff:        &commitTarget{blockNum: 10, blockHash: common.Hash{10}, parentHash: common.Hash{9}},
	}

	cc.Stop()
	newPrefetchRecords().put([]byte{0x12}, []byte("next-block"), 5, &pathLeafRefs{})
	r := commitmentdb.ParentRecordsFor(10, common.Hash{10}, common.Hash{9})
	require.NotNil(t, r)
	data, _, ok := r.Get([]byte{0x12})
	require.True(t, ok)
	require.Equal(t, []byte("parent-record"), data)
}

func TestBranchPrefetcherAllocatesPerChunkNotPerRecord(t *testing.T) {
	keys := make([][]byte, 4096)
	for i := range keys {
		keys[i] = binary.BigEndian.AppendUint32(make([]byte, 36, 40), uint32(i)) // storage branch keys are longer than 32 bytes
	}
	data := []byte("branch-record")
	block := func() {
		p := newPrefetchRecords()
		for _, k := range keys {
			p.put(k, data, 0, &pathLeafRefs{})
		}
		p.close()
		p.recycle()
	}
	block()
	require.Less(t, testing.AllocsPerRun(5, block), float64(len(keys)/8))
}
