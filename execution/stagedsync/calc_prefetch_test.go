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

func TestCalculatorRootUnchangedByBranchPrefetch(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	ctx := context.Background()
	logger := log.New()
	logger.SetHandler(log.DiscardHandler())
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))

	addrs := make([]common.Address, 256)
	for i := range addrs {
		addrs[i] = common.Address{0: byte(i * 37), 19: byte(i + 1)}
	}
	putAccount := func(doms *execctx.SharedDomains, tx kv.TemporalTx, addr common.Address, nonce uint64, txNum uint64) {
		acc := accounts.Account{Nonce: nonce, Balance: *uint256.NewInt(nonce * 10), CodeHash: accounts.EmptyCodeHash}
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
			putAccount(doms, tx, addr, 1, 1)
		}
		_, err = doms.ComputeCommitment(ctx, tx, true, 0, 1, "", nil)
		require.NoError(t, err)
		require.NoError(t, doms.Flush(ctx, tx))
		require.NoError(t, tx.Commit())
	}()

	root := func(prefetch, amsterdam bool) []byte {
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

		in := make(chan applyResult, 64)
		out := make(chan commitmentResult, 64)
		cc, err := newCommitmentCalculator(ctx, ctx, doms, db, &chain.Config{}, "test", logger, true, 1<<62, in, nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
		require.NoError(t, err)

		const lastTxNum = 1 + 64
		vm := newRawViewVM(2)
		for i, addr := range addrs[:64] {
			txNum := uint64(2 + i)
			putAccount(doms, tx, addr, 2, txNum)
			cc.handleMessage(ctx, recordTx(vm, 2, common.Hash{0x02}, txNum, &chain.Rules{IsAmsterdam: amsterdam}, nonceBalanceWrites(accounts.InternAddress(addr), 2, *uint256.NewInt(20))))
		}
		started := cc.prefetch != nil
		cc.handleMessage(ctx, newTestBlockResult(2, common.Hash{0x02}, lastTxNum, false))
		handedOff := cc.prefetch == nil
		cc.Stop()
		require.Equal(t, prefetch && !amsterdam, started, "the first touched key starts the prefetch, except on BAL blocks the read-ahead covers")
		require.True(t, handedOff, "the round hands the prefetch off before it computes")
		return (<-out).rootHash
	}

	want := root(false, false)
	require.NotEmpty(t, want, "computeAndCheck publishes the root with the header mismatch")
	require.Equal(t, want, root(true, false), "prefetched branches must yield the same root as direct reads")
	root(true, true)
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
	openTxs     atomic.Int64
	readsMu     sync.Mutex
	reads       map[string][]byte
}

func (db *blockingBranchPrefetchDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	return db.wrap(db.TemporalRoDB.BeginTemporalRo(ctx))
}

func (db *blockingBranchPrefetchDB) wrap(tx kv.TemporalTx, err error) (kv.Tx, error) {
	if err != nil {
		return nil, err
	}
	db.openTxs.Add(1)
	return &blockingBranchPrefetchTx{TemporalTx: tx, db: db}, nil
}

type blockingBranchPrefetchTx struct {
	kv.TemporalTx
	db         *blockingBranchPrefetchDB
	rolledBack atomic.Bool
}

func (tx *blockingBranchPrefetchTx) GetLatest(domain kv.Domain, k []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.CommitmentDomain {
		tx.db.startOnce.Do(func() { close(tx.db.readStarted) })
		<-tx.db.release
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
	if tx.rolledBack.CompareAndSwap(false, true) {
		tx.db.openTxs.Add(-1)
	}
	tx.TemporalTx.Rollback()
}

type hphPrefetchBed struct {
	ctx    context.Context
	logger log.Logger
	db     kv.TemporalRwDB
	addrs  []common.Address
}

func newHPHPrefetchBed(t *testing.T) *hphPrefetchBed {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	readAhead, workers := dbg.ReadAhead, dbg.TrieBALWarmupers
	t.Cleanup(func() { dbg.ReadAhead, dbg.TrieBALWarmupers = readAhead, workers })

	b := &hphPrefetchBed{ctx: context.Background(), logger: log.New()}
	b.logger.SetHandler(log.DiscardHandler())
	b.db = temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	b.addrs = make([]common.Address, 32)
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

func newBlockingBranchPrefetchDB(db kv.TemporalRoDB) *blockingBranchPrefetchDB {
	return &blockingBranchPrefetchDB{
		TemporalRoDB: db,
		readStarted:  make(chan struct{}),
		release:      make(chan struct{}),
		reads:        map[string][]byte{},
	}
}

func TestHPHBranchPrefetchStopWaitsForHandedOffPool(t *testing.T) {
	b := newHPHPrefetchBed(t)
	ctx := b.ctx
	dbg.ReadAhead, dbg.TrieBALWarmupers = true, 2
	tx, err := b.db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	doms, err := execctx.NewSharedDomains(ctx, tx, b.logger, execctx.WithParaTrieDB(b.db))
	require.NoError(t, err)
	defer doms.Close()
	doms.SetDisableInlineTouchKey(true)

	blockingDB := newBlockingBranchPrefetchDB(b.db)
	var releaseOnce sync.Once
	releasePrefetch := func() { releaseOnce.Do(func() { close(blockingDB.release) }) }
	defer releasePrefetch()

	cc, err := newCommitmentCalculator(ctx, ctx, doms, blockingDB, &chain.Config{}, "test", b.logger, true, 1<<62, make(chan applyResult, 8), nil, make(chan commitmentResult, 8), state.NewLayeredDomainReader(doms, nil, nil), nil)
	require.NoError(t, err)

	lastTxNum := b.feedBlock(t, cc, doms, tx, 2)
	select {
	case <-blockingDB.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("prefetch worker did not start reading")
	}
	cc.handleMessage(ctx, newTestBlockResult(2, common.Hash{2}, lastTxNum, false))
	require.Nil(t, cc.prefetch, "the round hands the prefetch off before it computes")
	require.Positive(t, blockingDB.openTxs.Load())

	time.AfterFunc(50*time.Millisecond, releasePrefetch)
	cc.Stop()
	require.Equal(t, int64(0), blockingDB.openTxs.Load(), "Stop returns only after the handed-off pool releases its read txs")
}

func TestHPHBranchPrefetchDoesNotBlockFold(t *testing.T) {
	b := newHPHPrefetchBed(t)
	ctx, logger, db := b.ctx, b.logger, b.db
	feedBlock := func(cc *commitmentCalculator, doms *execctx.SharedDomains, tx kv.TemporalTx, blockNum uint64) uint64 {
		return b.feedBlock(t, cc, doms, tx, blockNum)
	}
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
			cc.handleMessage(ctx, blockEnd(blockNum, feedBlock(cc, doms, tx, blockNum), root))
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

	dbg.ReadAhead, dbg.TrieBALWarmupers = true, 2
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	provider, ok := tx.AggTx().(branchcache.BranchCacheProvider)
	require.True(t, ok)
	cache := provider.BranchCache()
	require.NotNil(t, cache, "the late-fill check needs the shared branch cache")
	cache.Clear()
	doms, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer doms.Close()
	require.Equal(t, commitment.VariantParallelHexPatricia, doms.GetCommitmentContext().Trie().Variant())
	doms.SetDisableInlineTouchKey(true)

	blockingDB := newBlockingBranchPrefetchDB(db)
	var releaseOnce sync.Once
	releasePrefetch := func() { releaseOnce.Do(func() { close(blockingDB.release) }) }
	defer releasePrefetch()

	out := make(chan commitmentResult, 8)
	cc, err := newCommitmentCalculator(ctx, ctx, doms, blockingDB, &chain.Config{}, "test", logger, true, 1<<62, make(chan applyResult, 8), nil, out, state.NewLayeredDomainReader(doms, nil, nil), nil)
	require.NoError(t, err)
	var stopOnce sync.Once
	stopCalc := func() {
		releasePrefetch()
		stopOnce.Do(cc.Stop)
	}
	defer stopCalc()

	lastTxNum := feedBlock(cc, doms, tx, 2)
	select {
	case <-blockingDB.readStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("prefetch worker did not start reading")
	}

	computeDone := make(chan struct{})
	go func() {
		defer close(computeDone)
		cc.handleMessage(ctx, blockEnd(2, lastTxNum, root2))
	}()
	var computeReturned bool
	select {
	case <-computeDone:
		computeReturned = true
	case <-time.After(10 * time.Second):
		releasePrefetch()
		<-computeDone
	}
	require.True(t, computeReturned, "compute must return while queued prefetch reads are still blocked")
	require.Empty(t, out, "block 2 matches its header root")
	require.NoError(t, cc.computeErr)

	lastTxNum = feedBlock(cc, doms, tx, 3)
	require.Nil(t, cc.prefetch, "no new prefetch pool starts while the handed-off one still runs")
	require.LessOrEqual(t, blockingDB.openTxs.Load(), int64(dbg.TrieBALWarmupers))

	cache.Clear()
	releasePrefetch()
	require.Eventually(t, func() bool { return blockingDB.openTxs.Load() == 0 }, 5*time.Second, time.Millisecond,
		"the handed-off prefetch finishes its blocked reads and releases its read txs")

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

	stopCalc()
	require.Equal(t, int64(0), blockingDB.openTxs.Load())
}
