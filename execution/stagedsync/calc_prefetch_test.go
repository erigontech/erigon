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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/v2/branchcache"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestAccumulateTouchedPrefetchesFirstTouchPerBlock(t *testing.T) {
	var got [][]byte
	cc := &commitmentCalculator{updates: newTestUpdates(), prefetchFn: func(plainKey []byte) { got = append(got, plainKey) }}
	payer, contract := common.Address{19: 1}, common.Address{19: 2}
	slot := accounts.InternKey(common.Hash{31: 9})
	writes := func(v uint64) *state.WriteSet {
		ws := nonceBalanceWrites(accounts.InternAddress(payer), v, *uint256.NewInt(v))
		ws.SetStorage(accounts.InternAddress(contract), slot, &state.VersionedWrite[uint256.Int]{
			WriteHeader: state.WriteHeader{Address: accounts.InternAddress(contract), Path: state.StoragePath, Key: slot},
			Val:         *uint256.NewInt(v),
		})
		return ws
	}
	slotValue := slot.Value()
	want := [][]byte{payer[:], contract[:], append(contract[:], slotValue[:]...)}

	cc.accumulateTouched(writes(1), nil)
	cc.accumulateTouched(writes(2), nil)
	require.ElementsMatch(t, want, got, "a key touched twice in one block is prefetched once")

	got = nil
	cc.clearTouched()
	cc.accumulateTouched(writes(3), nil)
	require.ElementsMatch(t, want, got, "the next block prefetches the key again")
}

// The BAL compute-ahead of a batch's first block skips the branch prefetch, as the
// BAL blocks folded from tx results do.
func TestComputeAhead_FirstBlockSkipsBranchPrefetch(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	defer func(balDriven, ignoreBAL, readAhead bool, workers int) {
		dbg.BALDrivenCommitment, dbg.IgnoreBAL, dbg.ReadAhead, dbg.TrieBALWarmupers = balDriven, ignoreBAL, readAhead, workers
	}(dbg.BALDrivenCommitment, dbg.IgnoreBAL, dbg.ReadAhead, dbg.TrieBALWarmupers)
	dbg.BALDrivenCommitment, dbg.IgnoreBAL, dbg.ReadAhead, dbg.TrieBALWarmupers = true, false, true, 2

	ctx := context.Background()
	db, _, doms := setupStepTest(t)
	out := make(chan commitmentResult, 4)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", log.New(), false, 1<<62, make(chan applyResult, 4), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
	require.NoError(t, err)
	defer cc.Stop()
	cc.hasFirstBlock = true
	cc.firstBlockNum = 2

	prefetch := cc.prefetchFn
	require.NotNil(t, prefetch)
	called, started := false, false
	cc.prefetchFn = func(plainKey []byte) {
		prefetch(plainKey)
		called = true
		started = started || cc.prefetch != nil
	}
	bal := types.BlockAccessList{{Address: [20]byte{19: 1}, BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(1)}}}}
	cc.handleBlockRequest(ctx, &blockRequest{blockNum: 2, firstTxNum: 11, lastTxNum: 12, stateRoot: common.Hash{0xde, 0xad}, bal: bal})
	require.True(t, called, "precondition: the compute-ahead fold reaches the prefetch hook")
	require.False(t, started)
}

type leafRead struct {
	domain kv.Domain
	key    string
}

type leafReadCountingDB struct {
	kv.TemporalRoDB
	mu    sync.Mutex
	reads map[leafRead]struct{}
}

func (db *leafReadCountingDB) readKeys(domain kv.Domain) []string {
	db.mu.Lock()
	defer db.mu.Unlock()
	var keys []string
	for r := range db.reads {
		if r.domain == domain {
			keys = append(keys, r.key)
		}
	}
	return keys
}

func (db *leafReadCountingDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // The caller owns the returned transaction.
	if err != nil {
		return nil, err
	}
	return &leafReadCountingTx{TemporalTx: tx, db: db}, nil
}

type leafReadCountingTx struct {
	kv.TemporalTx
	db *leafReadCountingDB
}

func (tx *leafReadCountingTx) GetLatest(domain kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.AccountsDomain || domain == kv.StorageDomain {
		tx.db.mu.Lock()
		tx.db.reads[leafRead{domain: domain, key: string(k)}] = struct{}{}
		tx.db.mu.Unlock()
	}
	return tx.TemporalTx.GetLatest(domain, k, opts)
}

func TestCalculatorRootUnchangedByBranchPrefetch(t *testing.T) {
	b := newHPHPrefetchBed(t, 256)
	ctx, logger, db, addrs := b.ctx, b.logger, b.db, b.addrs
	newAddrs := make([]common.Address, 32)
	for i := range newAddrs {
		newAddrs[i] = common.Address{0: 0xfe, 1: byte(i * 53), 19: byte(i + 1)}
	}

	root := func(prefetch, amsterdam bool) ([]byte, []string, []string) {
		defer func(readAhead bool, workers int) {
			dbg.ReadAhead, dbg.TrieBALWarmupers = readAhead, workers
		}(dbg.ReadAhead, dbg.TrieBALWarmupers)
		dbg.ReadAhead, dbg.TrieBALWarmupers = true, 0
		if prefetch {
			dbg.TrieBALWarmupers = 2
		}

		tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
		require.NoError(t, err)
		defer tx.Rollback()
		doms, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer doms.Close()
		doms.SetDisableInlineTouchKey(true)

		countingDB := &leafReadCountingDB{TemporalRoDB: db, reads: map[leafRead]struct{}{}}
		in := make(chan applyResult, 128)
		out := make(chan commitmentResult, 128)
		cc, err := newCommitmentCalculator(ctx, ctx, doms, countingDB, &chain.Config{}, "test", logger, true, 1<<62, in, nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
		require.NoError(t, err)

		vm := newRawViewVM(2)
		txNum := uint64(1)
		for _, addr := range addrs[:64] {
			txNum++
			b.putAccount(t, doms, tx, addr, 2, txNum)
			cc.handleMessage(ctx, recordTx(vm, 2, common.Hash{0x02}, txNum, &chain.Rules{IsAmsterdam: amsterdam}, nonceBalanceWrites(accounts.InternAddress(addr), 2, *uint256.NewInt(20))))
		}
		for _, addr := range newAddrs {
			txNum++
			b.putAccount(t, doms, tx, addr, 1, txNum)
			cc.handleMessage(ctx, recordTx(vm, 2, common.Hash{0x02}, txNum, &chain.Rules{IsAmsterdam: amsterdam}, nonceBalanceWrites(accounts.InternAddress(addr), 1, *uint256.NewInt(10))))
		}
		started := cc.prefetch != nil
		if cc.prefetch != nil {
			require.NoError(t, cc.prefetch.WaitBufferFree(0))
		}
		cc.handleMessage(ctx, newTestBlockResult(2, common.Hash{0x02}, txNum, false))
		running := cc.prefetch != nil
		cc.Stop()
		require.Equal(t, prefetch && !amsterdam, started, "the first touched key starts the prefetch, except on BAL blocks the read-ahead covers")
		require.Equal(t, started, running, "the pool keeps running through the fold")
		return (<-out).rootHash, countingDB.readKeys(kv.AccountsDomain), countingDB.readKeys(kv.StorageDomain)
	}

	seed := make(map[string]struct{}, len(addrs))
	for _, a := range addrs {
		seed[string(a[:])] = struct{}{}
	}
	want, offReads, offStorage := root(false, false)
	require.NotEmpty(t, want, "computeAndCheck publishes the root with the header mismatch")
	require.Empty(t, offReads)
	require.Empty(t, offStorage)
	got, onReads, onStorage := root(true, false)
	require.Equal(t, want, got, "prefetched branches and leaf values must yield the same root as direct reads")
	require.Empty(t, onStorage, "the bed holds only accounts, so the prefetch reads no storage leaf")
	require.NotEmpty(t, onReads, "new accounts landing in occupied slots make the prefetch read the leaves there")
	touched := make(map[string]struct{}, 64)
	for _, a := range addrs[:64] {
		touched[string(a[:])] = struct{}{}
	}
	displaced := 0
	for _, k := range onReads {
		require.Contains(t, seed, k, "the prefetch reads only leaves that existed before the block, %x is not one", k)
		if _, ok := touched[k]; !ok {
			displaced++
		}
	}
	require.Positive(t, displaced, "the prefetch reads a leaf the block did not touch, displaced by a new account")
	balRoot, balReads, balStorage := root(true, true)
	require.Equal(t, want, balRoot, "a BAL block yields the same root")
	require.Empty(t, balReads, "a BAL block starts no prefetch, so it reads no leaf")
	require.Empty(t, balStorage)
}

// The first-touch base cache must not change a root. Block 3 writes only balances, so
// its fold takes each nonce block 2 committed from the base; both blocks straddle step
// edges. Per-block mode (base cached at first touch) must give batch mode's root (base
// read at the fold).
func TestCalculatorRootSameWithFirstTouchBaseCache(t *testing.T) {
	defer func(p bool) { dbg.BatchCommitments = p }(dbg.BatchCommitments)
	dbg.BatchCommitments = true
	ctx := context.Background()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))

	addrs := make([]common.Address, 32)
	for i := range addrs {
		addrs[i] = common.Address{0: byte(i * 37), 19: byte(i + 1)}
	}
	putAccount := func(doms *execctx.SharedDomains, tx kv.TemporalTx, addr common.Address, nonce, bal, txNum uint64) {
		acc := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(bal), CodeHash: accounts.EmptyCodeHash}
		require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&acc), txNum, nil))
	}
	func() {
		tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
		require.NoError(t, err)
		defer tx.Rollback()
		doms, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer doms.Close()
		for _, addr := range addrs {
			putAccount(doms, tx, addr, 1, 10, 1)
		}
		_, err = doms.ComputeCommitment(ctx, tx, true, 0, 1, "", nil)
		require.NoError(t, err)
		require.NoError(t, doms.Flush(ctx, tx))
		require.NoError(t, tx.Commit())
	}()

	root := func(perBlock bool) []byte {
		tx, err := db.BeginTemporalRw(ctx) //nolint:gocritic
		require.NoError(t, err)
		defer tx.Rollback()
		doms, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer doms.Close()
		doms.SetDisableInlineTouchKey(true)

		out := make(chan commitmentResult, 64)
		cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", logger, perBlock, 1<<62, make(chan applyResult, 64), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
		require.NoError(t, err)

		txNum := uint64(1)
		for blockNum := uint64(2); blockNum <= 3; blockNum++ {
			vm := newRawViewVM(txNum + 1)
			for _, addr := range addrs {
				txNum++
				a := accounts.InternAddress(addr)
				ws := &state.WriteSet{}
				ws.SetBalance(a, &state.VersionedWrite[uint256.Int]{WriteHeader: state.WriteHeader{Address: a, Path: state.BalancePath}, Val: *uint256.NewInt(txNum)})
				if blockNum == 2 {
					ws.SetNonce(a, &state.VersionedWrite[uint64]{WriteHeader: state.WriteHeader{Address: a, Path: state.NoncePath}, Val: 2})
				}
				putAccount(doms, tx, addr, 2, txNum, txNum)
				cc.handleMessage(ctx, recordTx(vm, blockNum, common.Hash{byte(blockNum)}, txNum, &chain.Rules{}, ws))
			}
			cc.handleMessage(ctx, newTestBlockResult(blockNum, common.Hash{byte(blockNum)}, txNum, false))
		}
		if !perBlock {
			cc.handleMessage(ctx, &commitComputeRequest{})
		}
		cc.Stop()
		var last []byte
		for len(out) > 0 {
			last = (<-out).rootHash
		}
		return last
	}

	want := root(false)
	require.NotEmpty(t, want)
	require.Equal(t, want, root(true))
}

type blockingBranchPrefetchDB struct {
	kv.TemporalRoDB
	readStarted chan struct{}
	startOnce   sync.Once
	release     chan struct{}
	releaseOnce sync.Once
	openTxs     atomic.Int64
	readsMu     sync.Mutex
	reads       map[string][]byte
}

func newBlockingBranchPrefetchDB(db kv.TemporalRoDB) *blockingBranchPrefetchDB {
	return &blockingBranchPrefetchDB{
		TemporalRoDB: db,
		readStarted:  make(chan struct{}),
		release:      make(chan struct{}),
		reads:        map[string][]byte{},
	}
}

func (db *blockingBranchPrefetchDB) releaseReads() {
	db.releaseOnce.Do(func() { close(db.release) })
}

func (db *blockingBranchPrefetchDB) waitRead(t *testing.T) {
	t.Helper()
	select {
	case <-db.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("prefetch worker did not start reading")
	}
}

func (db *blockingBranchPrefetchDB) computeWithin(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		db.releaseReads()
		<-done
		t.Fatal(what + " must return while queued prefetch reads are still blocked")
	}
}

func (db *blockingBranchPrefetchDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic // The caller owns the returned transaction.
	if err != nil {
		return nil, err
	}
	db.openTxs.Add(1)
	return &blockingBranchPrefetchTx{TemporalTx: tx, db: db, ctx: ctx}, nil
}

type blockingBranchPrefetchTx struct {
	kv.TemporalTx
	db  *blockingBranchPrefetchDB
	ctx context.Context
}

func (tx *blockingBranchPrefetchTx) GetLatest(domain kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.CommitmentDomain {
		tx.db.startOnce.Do(func() { close(tx.db.readStarted) })
		select {
		case <-tx.db.release:
		case <-tx.ctx.Done():
			return nil, 0, tx.ctx.Err()
		}
	}
	v, step, err := tx.TemporalTx.GetLatest(domain, k, opts)
	if domain == kv.CommitmentDomain && err == nil {
		tx.db.readsMu.Lock()
		tx.db.reads[string(k)] = bytes.Clone(v)
		tx.db.readsMu.Unlock()
	}
	return v, step, err
}

func (tx *blockingBranchPrefetchTx) Rollback() {
	tx.db.openTxs.Add(-1)
	tx.TemporalTx.Rollback()
}

type hphPrefetchBed struct {
	ctx    context.Context
	logger log.Logger
	db     kv.TemporalRwDB
	addrs  []common.Address
}

func newHPHPrefetchBed(t *testing.T, accountCount int) *hphPrefetchBed {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	readAhead, workers := dbg.ReadAhead, dbg.TrieBALWarmupers
	t.Cleanup(func() { dbg.ReadAhead, dbg.TrieBALWarmupers = readAhead, workers })

	b := &hphPrefetchBed{ctx: context.Background(), logger: log.New()}
	b.logger.SetHandler(log.DiscardHandler())
	b.db = temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	b.addrs = make([]common.Address, accountCount)
	for i := range b.addrs {
		b.addrs[i] = common.Address{0: byte(i * 37), 19: byte(i + 1)}
	}

	tx, err := b.db.BeginTemporalRw(b.ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	doms, err := execctx.NewSharedDomains(b.ctx, tx, b.logger, execctx.WithParaTrieDB(b.db))
	require.NoError(t, err)
	defer doms.Close()
	for _, addr := range b.addrs {
		b.putAccount(t, doms, tx, addr, 1, 1)
	}
	_, err = doms.ComputeCommitment(b.ctx, tx, true, 0, 1, "", nil)
	require.NoError(t, err)
	require.NoError(t, doms.Flush(b.ctx, tx))
	require.NoError(t, tx.Commit())
	return b
}

func (b *hphPrefetchBed) putAccount(t *testing.T, doms *execctx.SharedDomains, tx kv.TemporalTx, addr common.Address, nonce, txNum uint64) {
	acc := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(nonce * 10), CodeHash: accounts.EmptyCodeHash}
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&acc), txNum, nil))
}

func (b *hphPrefetchBed) feedBlock(t *testing.T, cc *commitmentCalculator, doms *execctx.SharedDomains, tx kv.TemporalTx, blockNum uint64) uint64 {
	firstTxNum := 2 + (blockNum-2)*8
	vm := newRawViewVM(firstTxNum)
	for i, addr := range b.addrs[:8] {
		txNum := firstTxNum + uint64(i)
		b.putAccount(t, doms, tx, addr, blockNum, txNum)
		cc.handleMessage(b.ctx, recordTx(vm, blockNum, common.Hash{byte(blockNum)}, txNum, &chain.Rules{}, nonceBalanceWrites(accounts.InternAddress(addr), blockNum, *uint256.NewInt(blockNum * 10))))
	}
	return firstTxNum + 7
}

func (b *hphPrefetchBed) blockingCalculator(t *testing.T, ctx context.Context) (*commitmentCalculator, *blockingBranchPrefetchDB, *execctx.SharedDomains, kv.TemporalRwTx, chan commitmentResult) {
	dbg.ReadAhead, dbg.TrieBALWarmupers = true, 2
	tx, err := b.db.BeginTemporalRw(b.ctx)
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	doms, err := execctx.NewSharedDomains(b.ctx, tx, b.logger, execctx.WithParaTrieDB(b.db))
	require.NoError(t, err)
	t.Cleanup(doms.Close)
	require.Equal(t, commitment.VariantParallelHexPatricia, doms.GetCommitmentContext().Trie().Variant())
	doms.SetDisableInlineTouchKey(true)

	blockingDB := newBlockingBranchPrefetchDB(b.db)
	out := make(chan commitmentResult, 8)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, blockingDB, &chain.Config{}, "test", b.logger, true, 1<<62, make(chan applyResult, 8), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
	require.NoError(t, err)
	return cc, blockingDB, doms, tx, out
}

func TestHPHBranchPrefetchStopCancelsBlockedReads(t *testing.T) {
	b := newHPHPrefetchBed(t, 32)
	cc, blockingDB, doms, tx, _ := b.blockingCalculator(t, b.ctx)
	var stopOnce sync.Once
	stopCalc := func() { stopOnce.Do(cc.Stop) }
	defer stopCalc()
	defer blockingDB.releaseReads()

	lastTxNum := b.feedBlock(t, cc, doms, tx, 2)
	blockingDB.waitRead(t)
	blockingDB.computeWithin(t, "compute", func() {
		cc.handleMessage(b.ctx, newTestBlockResult(2, common.Hash{2}, lastTxNum, false))
	})
	require.NotNil(t, cc.prefetch, "the pool keeps running through the fold")
	require.Positive(t, blockingDB.openTxs.Load())

	blockingDB.computeWithin(t, "Stop", stopCalc)
	require.Equal(t, int64(0), blockingDB.openTxs.Load(), "Stop cancels the pool and releases its read txs")
}

func TestHPHBranchPrefetchCancelledWorkCtxReleasesReads(t *testing.T) {
	b := newHPHPrefetchBed(t, 32)
	workCtx, cancel := context.WithCancel(b.ctx)
	defer cancel()
	cc, blockingDB, doms, tx, _ := b.blockingCalculator(t, workCtx)
	defer cc.Stop()
	defer blockingDB.releaseReads()

	b.feedBlock(t, cc, doms, tx, 2)
	blockingDB.waitRead(t)
	require.Positive(t, blockingDB.openTxs.Load())
	cancel()
	require.Eventually(t, func() bool { return blockingDB.openTxs.Load() == 0 }, 10*time.Second, time.Millisecond,
		"a cancelled work context ends the blocked prefetch reads and releases their read txs before Stop")
}

func TestHPHBranchPrefetchDoesNotBlockFold(t *testing.T) {
	b := newHPHPrefetchBed(t, 32)
	ctx, logger, db := b.ctx, b.logger, b.db
	blockEnd := func(blockNum, lastTxNum uint64, root common.Hash) *blockResult {
		r := newTestBlockResult(blockNum, common.Hash{byte(blockNum)}, lastTxNum, false)
		r.StateRoot = root
		return r
	}

	mismatchRoot := func(roots []common.Hash) common.Hash {
		dbg.ReadAhead, dbg.TrieBALWarmupers = false, 0
		tx, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		doms, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer doms.Close()
		doms.SetDisableInlineTouchKey(true)
		out := make(chan commitmentResult, 8)
		cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", logger, true, 1<<62, make(chan applyResult, 8), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
		require.NoError(t, err)
		defer cc.Stop()
		for i, root := range roots {
			blockNum := uint64(2 + i)
			cc.handleMessage(ctx, blockEnd(blockNum, b.feedBlock(t, cc, doms, tx, blockNum), root))
		}
		require.Len(t, out, 1, "only the last block, submitted with a zero root, reports a mismatch")
		got := <-out
		require.Equal(t, uint64(1+len(roots)), got.blockNum)
		require.Len(t, got.rootHash, 32)
		return common.BytesToHash(got.rootHash)
	}
	root2 := mismatchRoot([]common.Hash{{}})
	root3 := mismatchRoot([]common.Hash{root2, {}})
	require.NotEqual(t, root2, root3)

	cc, blockingDB, doms, tx, out := b.blockingCalculator(t, b.ctx)
	provider, ok := tx.AggTx().(branchcache.BranchCacheProvider)
	require.True(t, ok)
	cache := provider.BranchCache()
	require.NotNil(t, cache, "the late-fill check needs the shared branch cache")
	cache.Clear()
	defer cc.Stop()
	defer blockingDB.releaseReads()

	lastTxNum := b.feedBlock(t, cc, doms, tx, 2)
	blockingDB.waitRead(t)
	blockingDB.computeWithin(t, "compute", func() { cc.handleMessage(ctx, blockEnd(2, lastTxNum, root2)) })
	require.Empty(t, out, "block 2 matches its header root")
	require.NoError(t, cc.computeErr)

	pool := cc.prefetch
	require.NotNil(t, pool)
	lastTxNum = b.feedBlock(t, cc, doms, tx, 3)
	require.Same(t, pool, cc.prefetch, "keys touched after a fold go to the running pool")

	cache.Clear()
	blockingDB.releaseReads()
	require.NoError(t, pool.WaitBufferFree(0))

	staleFills := 0
	blockingDB.readsMu.Lock()
	for k, old := range blockingDB.reads {
		cached, _, hit := cache.Get([]byte(k))
		if !hit || !bytes.Equal(cached, old) {
			continue
		}
		cur, _, err := doms.GetLatest(kv.CommitmentDomain, tx, []byte(k))
		require.NoError(t, err)
		if !bytes.Equal(cur, old) {
			staleFills++
		}
	}
	blockingDB.readsMu.Unlock()
	require.Positive(t, staleFills, "a late prefetch fill left a pre-block-2 branch in the shared cache")

	cc.handleMessage(ctx, blockEnd(3, lastTxNum, root3))
	require.Empty(t, out, "block 3 matches its header root although the cache holds stale fills")
	require.NoError(t, cc.computeErr)
}
