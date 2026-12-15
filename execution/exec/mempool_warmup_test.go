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

package exec

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mapset "github.com/deckarep/golang-set/v2"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	commitmentv3 "github.com/erigontech/erigon/execution/commitment/v3"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestMempoolWarmupReadsContractAndDropsWrites(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	previousCache := dbg.UseStateCache
	dbg.SetUseStateCache(true)
	t.Cleanup(func() { dbg.SetUseStateCache(previousCache) })
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	config := chain.TestChainOsakaConfig
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000, Coinbase: common.Address{19: 1}, BaseFee: uint256.NewInt(1000)}
	child := mempoolWarmupChild(header)
	child.BaseFee = uint256.NewInt(875)
	child.ExcessBlobGas = new(uint64)
	to := common.Address{19: 2, 18: 1}
	from := common.Address{19: 3}
	bytecode := []byte{0x60, 0, 0x54, 0x60, 1, 0x01, 0x60, 0, 0x55, 0x00}
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000_000_000)})
	contract := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(bytecode))})
	slot := make([]byte, 52)
	copy(slot, to[:])
	secondSlot := bytes.Clone(slot)
	secondSlot[len(secondSlot)-1] = 1
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, from[:], sender, 10, nil))
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, to[:], contract, 10, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, to[:], bytecode, 10, nil))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, slot, []byte{1}, 10, nil))
	require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, secondSlot, []byte{2}, 10, nil))
	_, err := domains.ComputeCommitment(ctx, rwTx, true, header.Number.Uint64(), 10, "", nil)
	require.NoError(t, err)
	rawdb.WriteHeadBlockHash(rwTx, header.Hash())
	require.NoError(t, stages.SaveStageProgress(rwTx, stages.Execution, header.Number.Uint64()))
	require.NoError(t, domains.Commit(ctx, rwTx))
	stateCache.Applier().Clear()

	txn := types.NewTransaction(0, to, new(uint256.Int), 60_000, uint256.NewInt(900), nil)
	txn.SetSender(accounts.InternAddress(from))
	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.WarmMempool(ctx, db, nil, config, nil, child, offerOnce(cancel, txn), log.New())

	for _, read := range []struct {
		domain     kv.Domain
		key, value []byte
	}{
		{kv.AccountsDomain, from[:], sender},
		{kv.AccountsDomain, to[:], contract},
		{kv.CodeDomain, to[:], bytecode},
		{kv.StorageDomain, slot, []byte{1}},
	} {
		cached, ok := stateCache.View(nil).Get(read.domain, read.key)
		require.True(t, ok, "the pass must read %s", read.domain)
		require.Equal(t, read.value, cached)
		require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
			durable, _, err := tx.GetLatest(read.domain, read.key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.Equal(t, read.value, durable)
			return nil
		}))
	}
}

func TestMempoolWarmupRunsLateTransactions(t *testing.T) {
	first := common.Address{18: 1}
	late := common.Address{18: 2}
	output, stateCache := runMempoolWarmupTest(t, func(round int, txn func(uint64, common.Address) types.Transaction) types.Transactions {
		switch round {
		case 1:
			return types.Transactions{txn(0, first)}
		case 2:
			return types.Transactions{txn(1, late)}
		default:
			return nil
		}
	})
	_, warmed := stateCache.View(nil).Get(kv.AccountsDomain, late[:])
	require.True(t, warmed, "transaction added after round one should warm its recipient")
	require.Contains(t, output, "txs=2")
}

func TestMempoolWarmupRunsHashOncePerHead(t *testing.T) {
	to := common.Address{18: 1}
	output, _ := runMempoolWarmupTest(t, func(round int, txn func(uint64, common.Address) types.Transaction) types.Transactions {
		if round <= 2 {
			return types.Transactions{txn(0, to)}
		}
		return nil
	})
	require.Contains(t, output, "rounds=3", "the provider should run again on the same head")
	require.Contains(t, output, "txs=1 ", "only one execution should count for a repeated hash")
	require.Contains(t, output, "accounts=3 ", "a repeated hash should not repeat account reads")
}

func TestMempoolWarmupStopsAtHeadCap(t *testing.T) {
	const expectedCap = 20_000
	last, excluded := common.Address{18: 2}, common.Address{18: 3}
	db, head := newMempoolWarmupContract(t, []byte{byte(vm.STOP)}, nil)
	var lastRead, excludedRead atomic.Bool
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, onRead: func(key []byte, _ kv.GetLatestOptions) {
		switch common.BytesToAddress(key) {
		case last:
			lastRead.Store(true)
		case excluded:
			excludedRead.Store(true)
		}
	}}
	txns := make(types.Transactions, expectedCap+1)
	for i := range txns {
		to := common.Address{18: 1}
		switch i {
		case expectedCap - 1:
			to = last
		case expectedCap:
			to = excluded
		}
		txns[i] = types.NewTransaction(uint64(i), to, new(uint256.Int), 21_000, new(uint256.Int), nil)
		txns[i].SetSender(accounts.InternAddress(common.Address{17: 1, 18: byte(i >> 8), 19: byte(i)}))
	}
	_, output := warmSenderBatches(t, dbg.MempoolWarmupSenderChains, tracked, chain.TestChainBerlinConfig, mempoolWarmupChild(head), txns[:expectedCap/2], txns[expectedCap/2:])
	require.True(t, lastRead.Load(), "the last admitted transaction must execute")
	require.False(t, excludedRead.Load(), "the first excluded transaction must not execute")
	require.Contains(t, output, "txs=20000 ", "the cap should apply across rounds")
	require.Contains(t, output, "rounds=2")
	require.Contains(t, output, "cancelled=false")
}

func runMempoolWarmupTest(t *testing.T, candidates func(round int, txn func(uint64, common.Address) types.Transaction) types.Transactions) (string, *cache.StateCache) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, bra, head, from, stateCache := newMempoolWarmupTestState(t)

	var output bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))
	var round int
	bra.WarmMempool(ctx, db, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		round++
		txns := candidates(round, func(nonce uint64, to common.Address) types.Transaction {
			txn := types.NewTransaction(nonce, to, new(uint256.Int), 21_000, uint256.NewInt(1), nil)
			txn.SetSender(accounts.InternAddress(from))
			return txn
		})
		if len(txns) == 0 {
			cancel()
		}
		return txns, nil
	}, logger)
	require.Equal(t, 1, bytes.Count(output.Bytes(), []byte("[mempool warmup]")), "log one summary per head")
	return output.String(), stateCache
}

func newMempoolWarmupTestState(t *testing.T) (kv.TemporalRoDB, *BlockReadAheader, *types.Header, common.Address, *cache.StateCache) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	head := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000_000}
	from := common.Address{19: 1}
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000)})
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, from[:], sender, 10, nil))
	rawdb.WriteHeadBlockHash(rwTx, head.Hash())
	require.NoError(t, stages.SaveStageProgress(rwTx, stages.Execution, head.Number.Uint64()))
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	stateCache.Applier().Clear()
	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	return db, bra, head, from, stateCache
}

type mempoolWarmupReadDB struct {
	kv.TemporalRoDB
	domain  kv.Domain
	onRead  func([]byte, kv.GetLatestOptions)
	readErr error
	errKey  []byte // when set, readErr applies only to this key
	headErr error
	open    atomic.Int64
	maxTxs  int64 // when set, later read transactions fail with kv.ErrReadTxLimitExceeded
	begun   atomic.Int64
}

func (db *mempoolWarmupReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if db.maxTxs > 0 && db.begun.Add(1) > db.maxTxs {
		return nil, kv.ErrReadTxLimitExceeded
	}
	return db.wrap(db.TemporalRoDB.BeginTemporalRo(ctx))
}

func (db *mempoolWarmupReadDB) wrap(tx kv.TemporalTx, err error) (kv.TemporalTx, error) {
	if err != nil {
		return nil, err
	}
	db.open.Add(1)
	return &mempoolWarmupReadTx{TemporalTx: tx, db: db}, nil
}

type mempoolWarmupReadTx struct {
	kv.TemporalTx
	db     *mempoolWarmupReadDB
	closed sync.Once
}

func (tx *mempoolWarmupReadTx) Rollback() {
	tx.closed.Do(func() { tx.db.open.Add(-1) })
	tx.TemporalTx.Rollback()
}

func (tx *mempoolWarmupReadTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.HeadBlockKey && tx.db.headErr != nil {
		return nil, tx.db.headErr
	}
	return tx.TemporalTx.GetOne(table, key)
}

func (tx *mempoolWarmupReadTx) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == tx.db.domain {
		tx.db.onRead(key, opts)
		if tx.db.readErr != nil && (tx.db.errKey == nil || bytes.Equal(key, tx.db.errKey)) {
			return nil, 0, tx.db.readErr
		}
	}
	return tx.TemporalTx.GetLatest(domain, key, opts)
}

func TestMempoolWarmupWalksV3AccountAndSlot(t *testing.T) {
	db, head, txn, accountNode, storageNode := newMempoolV3Contract(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	reads := make(map[string]int)
	var branchCacheUsed bool
	var mu sync.Mutex
	counted := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain, onRead: func(key []byte, opts kv.GetLatestOptions) {
		mu.Lock()
		defer mu.Unlock()
		reads[string(key)]++
		branchCacheUsed = branchCacheUsed || opts.BranchCache()
	}}
	NewBlockReadAheader().WarmMempool(ctx, counted, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), offerOnce(cancel, txn), log.New())

	require.Positive(t, reads[string(accountNode)], "the pass must read the touched account's v3 branch")
	require.Positive(t, reads[string(storageNode)], "the pass must read the touched slot's v3 branch")
	require.False(t, branchCacheUsed)
}

func TestMempoolWarmupWaitsForV3WalkOnCancel(t *testing.T) {
	db, head, txn, _, _ := newMempoolV3Contract(t)
	ctx, cancel := context.WithCancel(t.Context())
	started, release, passDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	allowReadToFinish := sync.OnceFunc(func() { close(release) })
	defer func() {
		cancel()
		allowReadToFinish()
		<-passDone
	}()
	var startRead sync.Once
	var reads atomic.Int64
	blocking := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain, onRead: func([]byte, kv.GetLatestOptions) {
		reads.Add(1)
		startRead.Do(func() { close(started) })
		<-release
	}}
	go func() {
		defer close(passDone)
		NewBlockReadAheader().WarmMempool(ctx, blocking, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			return types.Transactions{txn}, nil
		}, log.New())
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("the pass did not start a v3 branch read")
	}
	cancel()
	select {
	case <-passDone:
		t.Fatal("the pass returned before its v3 branch read finished")
	case <-time.After(25 * time.Millisecond):
	}
	allowReadToFinish()
	select {
	case <-passDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the pass did not stop after its v3 branch read finished")
	}
	require.Equal(t, int64(1), reads.Load(), "cancellation must stop the walk before its next branch read")
}

func newMempoolV3Contract(t *testing.T) (kv.TemporalRoDB, *types.Header, types.Transaction, []byte, []byte) {
	t.Helper()
	t.Cleanup(statecfg.SetCommitmentV3(true))
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	head := &types.Header{Number: *uint256.NewInt(1), GasLimit: 1_000_000, Coinbase: common.Address{19: 4}}
	from, to := common.Address{19: 1}, common.Address{18: 1}
	slotKey := make([]byte, 52)
	copy(slotKey, to[:])
	accountPath := commitment.KeyToHexNibbleHash(from[:])
	storagePath := commitment.KeyToHexNibbleHash(slotKey)
	accountNodes := commitmentv3.PathNodeKeys(nil, accountPath, 1)
	storageNodes := commitmentv3.PathNodeKeys(nil, storagePath, 1)
	accountNode, storageNode := accountNodes[len(accountNodes)-1], storageNodes[len(storageNodes)-1]

	accountSibling := common.Address{18: 0xff}
	for id := range 256 {
		accountSibling[19] = byte(id)
		path := commitment.KeyToHexNibbleHash(accountSibling[:])
		if path[0] == accountPath[0] && path[1] != accountPath[1] {
			break
		}
	}
	slotSibling := bytes.Clone(slotKey)
	for id := 1; id < 256; id++ {
		slotSibling[len(slotSibling)-1] = byte(id)
		path := commitment.KeyToHexNibbleHash(slotSibling)
		if path[64] == storagePath[64] && path[65] != storagePath[65] {
			break
		}
	}

	code := []byte{0x60, 0, 0x54, 0x00}
	funded := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000)})
	contract := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))})
	ctx := t.Context()
	rw, sd := temporaltest.NewTestTxSD(t, db)
	sd.SetTxNum(10)
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, from[:], funded, 10, nil))
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, accountSibling[:], funded, 10, nil))
	require.NoError(t, sd.DomainPut(kv.AccountsDomain, rw, to[:], contract, 10, nil))
	require.NoError(t, sd.DomainPut(kv.CodeDomain, rw, to[:], code, 10, nil))
	require.NoError(t, sd.DomainPut(kv.StorageDomain, rw, slotKey, []byte{1}, 10, nil))
	require.NoError(t, sd.DomainPut(kv.StorageDomain, rw, slotSibling, []byte{2}, 10, nil))
	_, err := sd.ComputeCommitment(ctx, rw, true, head.Number.Uint64(), 10, "", nil)
	require.NoError(t, err)
	rawdb.WriteHeadBlockHash(rw, head.Hash())
	require.NoError(t, stages.SaveStageProgress(rw, stages.Execution, head.Number.Uint64()))
	require.NoError(t, sd.Commit(ctx, rw))
	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		for _, key := range [][]byte{accountNode, storageNode} {
			data, _, err := tx.GetLatest(kv.CommitmentDomain, key, kv.GetLatestOptions{})
			require.NoError(t, err)
			require.NotEmpty(t, data, "fixture must have a v3 branch at %x", key)
		}
		return nil
	}))

	txn := types.NewTransaction(0, to, new(uint256.Int), 60_000, uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(from))
	return db, head, txn, accountNode, storageNode
}

func mempoolWarmupChild(parent *types.Header) *types.Header {
	child := &types.Header{ParentHash: parent.Hash(), GasLimit: parent.GasLimit, Coinbase: parent.Coinbase, Time: parent.Time + 12}
	child.Number.AddUint64(&parent.Number, 1)
	return child
}

func TestWalkMempoolV3BranchesClaimsEachKeyOnce(t *testing.T) {
	db, _, _, _, _ := newMempoolV3Contract(t)
	from := common.Address{19: 1}
	paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	walk := func(ctx context.Context, onRead func([]byte, kv.GetLatestOptions)) (mempoolWarmupStats, error) {
		tx, err := (&mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain, onRead: onRead}).BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		stats := mempoolWarmupStats{branchPaths: map[string]struct{}{string(from[:]): {}}}
		err = walkMempoolV3Branches(ctx, tx, &stats, paths)
		return stats, err
	}

	ctx, cancel := context.WithCancel(t.Context())
	_, err := walk(ctx, func([]byte, kv.GetLatestOptions) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, paths.walked.Contains(string(from[:])), "an interrupted walk must keep its place under the cap")
	require.True(t, paths.retry.Contains(string(from[:])), "an interrupted walk must leave its path for the next walk")

	stats, err := walk(t.Context(), func([]byte, kv.GetLatestOptions) {})
	require.NoError(t, err)
	require.Positive(t, stats.branchReads)
	stats, err = walk(t.Context(), func([]byte, kv.GetLatestOptions) {})
	require.NoError(t, err)
	require.Zero(t, stats.branchReads, "a key another worker walked must not be read again")
}

func TestMempoolWarmupCancelStopsRunningTransaction(t *testing.T) {
	db, _, head, from, _ := newMempoolWarmupTestState(t)
	child := mempoolWarmupChild(head)
	child.GasLimit = 1 << 40
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	created := types.CreateAddress(from, 0)
	var started atomic.Bool
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, onRead: func(key []byte, _ kv.GetLatestOptions) {
		if bytes.Equal(key, created[:]) {
			started.Store(true)
			cancel()
		}
	}}
	loop := []byte{0x5b, 0x60, 0, 0x56}
	txn := types.NewContractCreation(0, new(uint256.Int), child.GasLimit, new(uint256.Int), loop)
	txn.SetSender(accounts.InternAddress(from))

	passDone := make(chan struct{})
	go func() {
		defer close(passDone)
		NewBlockReadAheader().WarmMempool(ctx, tracked, nil, chain.TestChainBerlinConfig, nil, child, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
			return types.Transactions{txn}, nil
		}, log.New())
	}()
	select {
	case <-passDone:
	case <-time.After(5 * time.Second):
		t.Fatal("cancellation did not stop a transaction that runs until its gas is gone")
	}
	require.True(t, started.Load(), "the transaction must start before the cancellation")
	require.Zero(t, tracked.open.Load(), "every worker must release its read transaction")
}

func TestMempoolWarmupEndsWhenHeadMoved(t *testing.T) {
	db, bra, head, from, _ := newMempoolWarmupTestState(t)
	stale := mempoolWarmupChild(&types.Header{Number: head.Number, GasLimit: head.GasLimit, Extra: []byte("fork")})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var rounds int
	txn := types.NewTransaction(0, common.Address{18: 1}, new(uint256.Int), 21_000, uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(from))
	bra.WarmMempool(ctx, db, nil, chain.TestChainBerlinConfig, nil, stale, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		rounds++
		return types.Transactions{txn}, nil
	}, log.New())
	require.NoError(t, ctx.Err(), "a pass on a replaced head must end by itself")
	require.Equal(t, 1, rounds)
}

func TestMempoolWarmupMarksUnsupportedTransactionSeen(t *testing.T) {
	db, bra, head, from, _ := newMempoolWarmupTestState(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	txn := types.NewEIP1559Transaction(*uint256.NewInt(1), 0, common.Address{18: 1}, new(uint256.Int), 21_000, uint256.NewInt(1), uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(from))
	var rounds int
	var seenAfterRound bool
	bra.WarmMempool(ctx, db, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), func(_ context.Context, _ common.Hash, _, _ uint64, _ int, seen mapset.Set[[32]byte]) (types.Transactions, error) {
		if rounds++; rounds == 2 {
			seenAfterRound = seen.Contains(txn.Hash())
			cancel()
			return nil, nil
		}
		return types.Transactions{txn}, nil
	}, log.New())
	require.True(t, seenAfterRound, "a transaction that cannot become a message must not be offered again")
}

func offerOnce(cancel context.CancelFunc, txn types.Transaction) MempoolTransactions {
	offered := false
	return func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		if offered {
			cancel()
			return nil, nil
		}
		offered = true
		return types.Transactions{txn}, nil
	}
}

type mempoolWarmupServiceEngine struct {
	rules.EngineReader
	asked atomic.Bool
}

func (e *mempoolWarmupServiceEngine) IsServiceTransaction(accounts.Address, rules.SystemCall) bool {
	e.asked.Store(true)
	return false
}

func TestMempoolWarmupSkipsServiceTransactionCheck(t *testing.T) {
	db, bra, head, from, _ := newMempoolWarmupTestState(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	txn := types.NewTransaction(0, common.Address{18: 1}, new(uint256.Int), 21_000, new(uint256.Int), nil)
	txn.SetSender(accounts.InternAddress(from))
	engine := &mempoolWarmupServiceEngine{EngineReader: ethash.NewFaker()}
	bra.WarmMempool(ctx, db, nil, chain.TestChainBerlinConfig, engine, mempoolWarmupChild(head), offerOnce(cancel, txn), log.New())
	require.False(t, engine.asked.Load(), "the service-transaction check runs a system call that cancellation cannot stop")
}

func TestMempoolWarmupBoundsPrecompileCall(t *testing.T) {
	db, bra, head, from, _ := newMempoolWarmupTestState(t)
	child := mempoolWarmupChild(head)
	child.GasLimit = 1 << 40
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	input := make([]byte, 213)
	input[0] = 1 << 6
	txn := types.NewTransaction(0, common.Address{19: 9}, new(uint256.Int), child.GasLimit, new(uint256.Int), input)
	txn.SetSender(accounts.InternAddress(from))
	start := time.Now()
	bra.WarmMempool(ctx, db, nil, chain.TestChainBerlinConfig, nil, child, offerOnce(cancel, txn), log.New())
	require.Less(t, time.Since(start), 2*time.Second, "cancellation cannot stop a precompile, so the warmup must not give it a long run")
}

func TestMempoolWarmupRunsFrameOnItsOwnLimits(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	head := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000}
	child := mempoolWarmupChild(head)
	from := common.Address{17: 1}
	marker := common.Address{18: 2}
	// Read the marker balance only if the frame starts with more than 500,000 gas.
	code := []byte{0x62, 0x07, 0xa1, 0x20, 0x5a, 0x11, 0x60, 0x0a, 0x57, 0x00, 0x5b, 0x61, 0x02, 0x00, 0x31, 0x00}
	account := accounts.SerialiseV3(&accounts.Account{
		Balance:  *uint256.NewInt(1_000_000),
		CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code)),
	})
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.SetTxNum(10)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, from[:], account, 10, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, from[:], code, 10, nil))
	rawdb.WriteHeadBlockHash(rwTx, head.Hash())
	require.NoError(t, stages.SaveStageProgress(rwTx, stages.Execution, head.Number.Uint64()))
	require.NoError(t, domains.Commit(t.Context(), rwTx))

	txn := &types.FrameTransaction{
		ChainID: *config.ChainID, SenderAddress: from,
		Frames: []types.Frame{{Mode: types.FrameVerify, Limits: mdgas.MdGas{Execution: 600_000}}},
	}
	require.NoError(t, txn.Validate())
	var reads atomic.Int64
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, onRead: func(key []byte, _ kv.GetLatestOptions) {
		if bytes.Equal(key, marker[:]) {
			reads.Add(1)
		}
	}}
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, config, nil, child, head.Hash(), types.Transactions{txn}, mapset.NewSet[[32]byte](), nil, new(mempoolWarmupStats))
	require.NoError(t, err)
	require.EqualValues(t, 1, reads.Load(), "the frame must run on its own limits")
}

var mempoolWarmupFrom, mempoolWarmupTo = common.Address{19: 1}, common.Address{18: 1, 19: 2}

func newMempoolWarmupContract(t *testing.T, code []byte, slots [][]byte) (kv.TemporalRoDB, *types.Header) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	head := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000}
	sender := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(1_000_000_000_000_000)})
	contract := accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))})
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.SetTxNum(10)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, mempoolWarmupFrom[:], sender, 10, nil))
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, mempoolWarmupTo[:], contract, 10, nil))
	require.NoError(t, domains.DomainPut(kv.CodeDomain, rwTx, mempoolWarmupTo[:], code, 10, nil))
	for _, slot := range slots {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, append(mempoolWarmupTo[:], slot...), []byte{1}, 10, nil))
	}
	rawdb.WriteHeadBlockHash(rwTx, head.Hash())
	require.NoError(t, stages.SaveStageProgress(rwTx, stages.Execution, head.Number.Uint64()))
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	return db, head
}

func warmMempoolReads(t *testing.T, db kv.TemporalRoDB, head *types.Header, domain kv.Domain, config *chain.Config, gas uint64, input []byte) map[string]struct{} {
	t.Helper()
	child := mempoolWarmupChild(head)
	child.BaseFee, child.ExcessBlobGas = uint256.NewInt(1), new(uint64)
	txn := types.NewTransaction(0, mempoolWarmupTo, new(uint256.Int), gas, uint256.NewInt(1), input)
	txn.SetSender(accounts.InternAddress(mempoolWarmupFrom))
	var mu sync.Mutex
	read := map[string]struct{}{}
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: domain, onRead: func(key []byte, _ kv.GetLatestOptions) {
		mu.Lock()
		read[string(key)] = struct{}{}
		mu.Unlock()
	}}
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, config, nil, child, head.Hash(), types.Transactions{txn}, mapset.NewSet[[32]byte](), nil, new(mempoolWarmupStats))
	require.NoError(t, err)
	return read
}

func mempoolWarmupSlot(n byte) []byte {
	slot := make([]byte, 32)
	slot[31] = n
	return slot
}

func warmSenderRounds(t *testing.T, chains bool, code []byte, rounds ...types.Transactions) (cache.ReadView, string) {
	t.Helper()
	db, head := newMempoolWarmupContract(t, code, [][]byte{mempoolWarmupSlot(0), mempoolWarmupSlot(1), mempoolWarmupSlot(2)})
	return warmSenderBatches(t, chains, db, chain.TestChainBerlinConfig, mempoolWarmupChild(head), rounds...)
}

func warmSenderBatches(t *testing.T, chains bool, db kv.TemporalRoDB, config *chain.Config, child *types.Header, rounds ...types.Transactions) (cache.ReadView, string) {
	t.Helper()
	previous := dbg.MempoolWarmupSenderChains
	dbg.MempoolWarmupSenderChains = chains
	t.Cleanup(func() { dbg.MempoolWarmupSenderChains = previous })
	sc := newTestStateCache()
	t.Cleanup(sc.Close)
	require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		version, err := rawdb.GetStateVersion(tx)
		sc.Applier().Initialize(version)
		return err
	}))
	bra := NewBlockReadAheader()
	bra.SetStateCache(sc)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var output bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))
	bra.WarmMempool(ctx, db, nil, config, nil, child, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		if len(rounds) == 0 {
			cancel()
			return nil, nil
		}
		txns := rounds[0]
		rounds = rounds[1:]
		return txns, nil
	}, logger)
	return sc.View(nil), output.String()
}

func warmupCall(nonce uint64, to common.Address, data ...byte) types.Transaction {
	tx := types.NewTransaction(nonce, to, new(uint256.Int), 200_000, uint256.NewInt(1), data)
	tx.SetSender(accounts.InternAddress(mempoolWarmupFrom))
	return tx
}

func warmupSlotKey(slot byte) []byte {
	return append(mempoolWarmupTo[:], mempoolWarmupSlot(slot)...)
}

func dependentSlotCode() []byte {
	return program.New().Push(0).Op(vm.SLOAD, vm.SLOAD, vm.CALLDATASIZE).Push(0).Op(vm.SSTORE).Bytes()
}

func TestMempoolWarmupSenderChainsDependentSlot(t *testing.T) {
	for _, chains := range []bool{true, false} {
		t.Run(strconv.FormatBool(chains), func(t *testing.T) {
			txns := types.Transactions{warmupCall(1, mempoolWarmupTo), warmupCall(0, mempoolWarmupTo, 1, 2)}
			view, output := warmSenderRounds(t, chains, dependentSlotCode(), txns)
			_, first := view.Get(kv.StorageDomain, warmupSlotKey(1))
			require.True(t, first)
			_, dependent := view.Get(kv.StorageDomain, warmupSlotKey(2))
			require.Equal(t, chains, dependent, "slot 2")
			value, ok := view.Get(kv.StorageDomain, warmupSlotKey(0))
			require.True(t, ok)
			require.Equal(t, []byte{1}, value)
			if chains {
				require.Contains(t, output, "senders=1 chains=1 chainedTxs=2 orphanSucc=0")
				if statecfg.ExperimentalCommitmentV3 {
					require.Contains(t, output, "branchPathsWalked=6 ", "three accounts and three slots")
				}
			} else {
				require.Contains(t, output, "senders=1 chains=0 chainedTxs=0 orphanSucc=0")
			}
		})
	}
}

func TestMempoolWarmupSenderChainsCacheOnlyHead(t *testing.T) {
	code := program.New().Push(mempoolWarmupTo).Op(vm.BALANCE).Bytes()
	create := types.NewContractCreation(0, new(uint256.Int), 200_000, uint256.NewInt(1), program.New().ReturnData(code).Bytes())
	create.SetSender(accounts.InternAddress(mempoolWarmupFrom))
	created := types.CreateAddress(mempoolWarmupFrom, 0)
	view, _ := warmSenderRounds(t, true, []byte{byte(vm.STOP)}, types.Transactions{create, warmupCall(1, created)})
	_, called := view.Get(kv.AccountsDomain, mempoolWarmupTo[:])
	require.True(t, called, "the second transaction must run the new code")
	account, _ := view.Get(kv.AccountsDomain, created[:])
	require.Empty(t, account)
	cached, _ := view.Get(kv.CodeDomain, created[:])
	require.Empty(t, cached)
}

func TestMempoolWarmupSenderChainsFirstTxReverts(t *testing.T) {
	code := program.New().Push(0).Op(vm.SLOAD, vm.COINBASE, vm.BALANCE, vm.ISZERO, vm.ADD, vm.SLOAD).
		Sstore(0, 3).Push(0).Push(0).Op(vm.REVERT).Bytes()
	view, _ := warmSenderRounds(t, true, code, types.Transactions{warmupCall(0, mempoolWarmupTo), warmupCall(1, mempoolWarmupTo)})
	_, first := view.Get(kv.StorageDomain, warmupSlotKey(2))
	require.True(t, first)
	_, second := view.Get(kv.StorageDomain, warmupSlotKey(1))
	require.True(t, second, "the revert keeps the miner fee and drops the storage write")
}

func newWarmupNonceState(t *testing.T, from common.Address, code []byte) (kv.TemporalRoDB, *types.Header) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	head := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000}
	tx, domains := temporaltest.NewTestTxSD(t, db)
	domains.SetTxNum(10)
	for addr, data := range map[common.Address][]byte{from: nil, types.FrameNonceManager: common.FromHex("60006000fd"), mempoolWarmupTo: code} {
		acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(100_000_000)}
		if len(data) > 0 {
			acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(data))
			require.NoError(t, domains.DomainPut(kv.CodeDomain, tx, addr[:], data, 10, nil))
		}
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(&acc), 10, nil))
	}
	require.NoError(t, domains.DomainPut(kv.StorageDomain, tx, warmupSlotKey(0), []byte{1}, 10, nil))
	rawdb.WriteHeadBlockHash(tx, head.Hash())
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, head.Number.Uint64()))
	require.NoError(t, domains.Commit(t.Context(), tx))
	child := mempoolWarmupChild(head)
	child.BaseFee = uint256.NewInt(1)
	child.ExcessBlobGas = new(uint64)
	return db, child
}

func TestMempoolWarmupSenderChainsRejectedTx(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	config := chain.TestChainOsakaConfig
	code := program.New().Append(dependentSlotCode()).Op(vm.CALLER, vm.EXTCODESIZE, vm.SLOAD).Bytes()
	db, child := newWarmupNonceState(t, from, code)
	first := warmupCall(1, mempoolWarmupTo, 1, 2)
	rejected := types.NewContractCreation(5, new(uint256.Int), 20_000, uint256.NewInt(1), nil)
	auth, err := types.SignAuthorization(key, *config.ChainID, mempoolWarmupTo, 3)
	require.NoError(t, err)
	next := &types.SetCodeTransaction{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 6, GasLimit: 200_000, To: &mempoolWarmupTo},
			ChainID:  *config.ChainID, FeeCap: *uint256.NewInt(2),
		},
		Authorizations: []types.Authorization{auth},
	}
	txns := types.Transactions{first, rejected, next}
	for _, txn := range txns {
		txn.SetSender(accounts.InternAddress(from))
	}
	view, _ := warmSenderBatches(t, true, db, config, child, txns)
	_, dependent := view.Get(kv.StorageDomain, warmupSlotKey(2))
	require.True(t, dependent, "a rejection must preserve earlier writes")
	_, delegated := view.Get(kv.StorageDomain, warmupSlotKey(types.DelegateDesignationCodeSize))
	require.True(t, delegated, "the sender must authorize at nonce 3 after the rejected creation")
}

func TestMempoolWarmupKeyedFrame(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	from := crypto.PubkeyToAddress(key.PublicKey)
	frame := &types.FrameTransaction{
		NonceKeys: []uint256.Int{{1}}, ChainID: *config.ChainID, SenderAddress: from,
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000, State: params.StateGasPerStorageSet}},
			{Mode: types.FrameSender, Target: &mempoolWarmupTo, Limits: mdgas.MdGas{Execution: 100_000, State: params.StateGasPerStorageSet}, Data: []byte{1, 2}},
		},
		Fees:       types.FrameFees{MaxFee: uint256.Int{1_000_000}, TipCap: uint256.Int{1}},
		Signatures: []types.FrameSignature{{Scheme: types.FrameSignatureSecp256k1, Signature: make([]byte, 65)}},
	}
	hash := frame.SigningHash(nil)
	sig, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	frame.Signatures[0].Signature = append([]byte{sig[64]}, sig[:64]...)
	require.NoError(t, frame.Validate())
	ordinary := warmupCall(1, mempoolWarmupTo)
	ordinary.SetSender(accounts.InternAddress(from))
	db, child := newWarmupNonceState(t, from, program.New().Op(vm.CALLDATASIZE, vm.SLOAD).Bytes())
	for _, chains := range []bool{true, false} {
		t.Run(strconv.FormatBool(chains), func(t *testing.T) {
			view, output := warmSenderBatches(t, chains, db, config, child, types.Transactions{frame}, types.Transactions{ordinary})
			_, ran := view.Get(kv.StorageDomain, warmupSlotKey(2))
			require.True(t, ran, "the keyed frame must execute")
			require.Contains(t, output, "txs=2 senders=1 chains=0 chainedTxs=0 orphanSucc=0")
		})
	}
	_, output := warmSenderBatches(t, true, db, config, child, types.Transactions{frame, ordinary})
	require.Contains(t, output, "txs=2 senders=1 chains=0 chainedTxs=0 orphanSucc=0")
}

func warmupSlotBatch(count, slots int, gas uint64) ([]byte, types.Transactions) {
	p := program.New().Push(slots)
	_, loop := p.Jumpdest()
	p.Push(1).Op(vm.SWAP1, vm.SUB, vm.DUP1).Push(0).Op(vm.CALLDATALOAD, vm.ADD, vm.SLOAD, vm.POP).
		Op(vm.DUP1).Push(loop).Op(vm.JUMPI)
	batch := make(types.Transactions, count)
	for i := range batch {
		base := uint256.NewInt(uint64(i * slots)).Bytes32()
		batch[i] = types.NewTransaction(uint64(i), mempoolWarmupTo, new(uint256.Int), gas, uint256.NewInt(1), base[:])
		batch[i].SetSender(accounts.InternAddress(mempoolWarmupFrom))
	}
	return p.Bytes(), batch
}

func TestMempoolWarmupSenderChainBranchBudget(t *testing.T) {
	code, batch := warmupSlotBatch(4, 4_000, 9_000_000)
	for _, chains := range []bool{false, true} {
		t.Run(strconv.FormatBool(chains), func(t *testing.T) {
			_, output := warmSenderRounds(t, chains, code, batch)
			require.Contains(t, output, "slots=16000 ")
			if statecfg.ExperimentalCommitmentV3 {
				require.Contains(t, output, "branchPathsWalked=16003 ")
			} else {
				require.Contains(t, output, "branchPathsWalked=0 ")
			}
		})
	}
}

func TestMempoolWarmupBranchBudgetChainsOff(t *testing.T) {
	code, batch := warmupSlotBatch(5, 7_000, 15_500_000)
	_, output := warmSenderRounds(t, false, code, slices.Collect(slices.Chunk(batch, 1))...)
	require.Contains(t, output, "slots=35000 ")
	if statecfg.ExperimentalCommitmentV3 {
		require.Contains(t, output, "branchPathsWalked=33502 branchReads=33502 ")
	} else {
		require.Contains(t, output, "branchPathsWalked=0 branchReads=0 ")
	}
}

func TestMempoolWarmupFullSenderChain(t *testing.T) {
	db, head := newMempoolWarmupContract(t, []byte{byte(vm.STOP)}, nil)
	var order []byte
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, maxTxs: 1, onRead: func(key []byte, _ kv.GetLatestOptions) {
		if key[18] == 55 {
			order = append(order, key[19])
		}
	}}
	batch := make(types.Transactions, 16)
	for i := range batch {
		batch[len(batch)-1-i] = warmupCall(uint64(i), common.Address{18: 55, 19: byte(i)})
	}
	_, output := warmSenderBatches(t, true, tracked, chain.TestChainBerlinConfig, mempoolWarmupChild(head), batch)
	require.Equal(t, []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}, order)
	require.Contains(t, output, "txs=16 senders=1 chains=1 chainedTxs=16 orphanSucc=0")
}

func TestMempoolWarmupSenderChainsAcrossRounds(t *testing.T) {
	other := types.NewTransaction(0, mempoolWarmupTo, new(uint256.Int), 100_000, new(uint256.Int), nil)
	other.SetSender(accounts.InternAddress(common.Address{19: 9}))
	view, output := warmSenderRounds(t, true, dependentSlotCode(),
		types.Transactions{warmupCall(0, mempoolWarmupTo, 1, 2), other},
		types.Transactions{warmupCall(1, mempoolWarmupTo), warmupCall(3, mempoolWarmupTo)})
	_, dependent := view.Get(kv.StorageDomain, warmupSlotKey(2))
	require.False(t, dependent)
	require.Contains(t, output, "txs=4 senders=2 chains=1 chainedTxs=2 orphanSucc=1")
}

func TestMempoolWarmupRunsTransactionWithItsOwnGas(t *testing.T) {
	const slots = 400
	code := []byte{0x61, slots >> 8, slots & 0xff, 0x5b, 0x80, 0x15, 0x60, 0x13, 0x57, 0x60, 0x01, 0x90, 0x03, 0x80, 0x54, 0x50, 0x60, 0x03, 0x56, 0x5b, 0x00}
	keys := make([][]byte, slots)
	for i := range keys {
		keys[i] = make([]byte, 32)
		keys[i][30], keys[i][31] = byte(i>>8), byte(i)
	}
	db, head := newMempoolWarmupContract(t, code, keys)
	read := warmMempoolReads(t, db, head, kv.StorageDomain, chain.TestChainBerlinConfig, 2_000_000, nil)
	require.Len(t, read, slots, "the warmup must run a pending transaction with all of its gas")
}

func TestMempoolWarmupRunsPrecompileBelowBound(t *testing.T) {
	code := program.New().
		Mstore([]byte{0xab}, 0).
		StaticCall(uint256.NewInt(100_000), 0x04, 0, 1, 32, 1).
		Push(32).Op(vm.MLOAD).Push(248).Op(vm.SHR).Push(0xab).Op(vm.EQ, vm.AND).
		Push(0x42).Op(vm.MUL, vm.SLOAD, vm.POP, vm.STOP).Bytes()
	marker := mempoolWarmupSlot(0x42)
	db, head := newMempoolWarmupContract(t, code, [][]byte{marker})
	read := warmMempoolReads(t, db, head, kv.StorageDomain, chain.TestChainBerlinConfig, 200_000, nil)
	require.Contains(t, read, string(append(mempoolWarmupTo[:], marker...)), "a precompile call below the bound must run and return its output")
}

func TestMempoolWarmupPrecompileBoundIncludesItsGas(t *testing.T) {
	for _, tc := range []struct {
		rounds uint64
		runs   bool
	}{{mempoolWarmupPrecompileGas, true}, {mempoolWarmupPrecompileGas + 1, false}} {
		t.Run(strconv.FormatUint(tc.rounds, 10), func(t *testing.T) {
			code := program.New().
				Push(tc.rounds).Push(224).Op(vm.SHL).Push(0).Op(vm.MSTORE).
				StaticCall(uint256.NewInt(600_000), 0x09, 0, 213, 0, 64).
				Push(0x42).Op(vm.MUL, vm.SLOAD, vm.POP, vm.STOP).Bytes()
			marker, failed := mempoolWarmupSlot(0x42), mempoolWarmupSlot(0)
			db, head := newMempoolWarmupContract(t, code, [][]byte{marker})
			read := warmMempoolReads(t, db, head, kv.StorageDomain, chain.TestChainBerlinConfig, 1_000_000, nil)
			want, other := marker, failed
			if !tc.runs {
				want, other = failed, marker
			}
			require.Contains(t, read, string(append(mempoolWarmupTo[:], want...)), "a BLAKE2F call of %d rounds against the %d gas bound", tc.rounds, mempoolWarmupPrecompileGas)
			require.NotContains(t, read, string(append(mempoolWarmupTo[:], other...)))
		})
	}
}

func TestMempoolWarmupKeepsStatefulPrecompileStep(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = common.NewUint64(0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := crypto.PubkeyToAddress(key.PublicKey)
	hash := crypto.Keccak256([]byte("mempool warmup"))
	sig, err := crypto.Sign(hash, key)
	require.NoError(t, err)
	input := make([]byte, 128)
	copy(input, hash)
	input[63] = sig[64] + 27
	copy(input[64:], sig[:64])
	code := []byte{0x60, 0x80, 0x60, 0, 0x60, 0, 0x37, 0x60, 0x20, 0x60, 0x80, 0x60, 0x80, 0x60, 0, 0x60, 0x01, 0x62, 0x01, 0x86, 0xa0, 0xfa, 0x00}
	db, head := newMempoolWarmupContract(t, code, nil)
	read := warmMempoolReads(t, db, head, kv.AccountsDomain, config, 200_000, input)
	require.Contains(t, read, string(signer[:]), "the stateful precompile step must run and read the signer")
}

func TestMempoolWarmupRetriesAfterStateReadError(t *testing.T) {
	db, _, head, from, _ := newMempoolWarmupTestState(t)
	child := mempoolWarmupChild(head)
	txn := types.NewContractCreation(0, new(uint256.Int), 100_000, new(uint256.Int), []byte{0x00})
	txn.SetSender(accounts.InternAddress(from))
	readErr := errors.New("temporary state read error")
	tracked := &mempoolWarmupReadDB{
		TemporalRoDB: db,
		domain:       kv.AccountsDomain,
		onRead:       func([]byte, kv.GetLatestOptions) {},
		readErr:      readErr,
	}
	seen := mapset.NewSet[[32]byte]()
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), types.Transactions{txn}, seen, nil, new(mempoolWarmupStats))
	require.ErrorIs(t, err, readErr)
	require.Zero(t, tracked.open.Load())
	require.False(t, seen.Contains(txn.Hash()), "a read error must leave the transaction eligible for the next round")
}

func TestMempoolWarmupKeepsFinishedTransactionsAfterReadError(t *testing.T) {
	db, _, head, from, _ := newMempoolWarmupTestState(t)
	failing := common.Address{18: 0xff}
	readErr := errors.New("state read error")
	// One read transaction makes one worker run the txns in order.
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.AccountsDomain, onRead: func([]byte, kv.GetLatestOptions) {}, readErr: readErr, errKey: failing[:], maxTxs: 1}
	var txns types.Transactions
	for i, to := range []common.Address{{18: 1}, {18: 2}, failing} {
		txn := types.NewTransaction(uint64(i), to, new(uint256.Int), 21_000, uint256.NewInt(1), nil)
		txn.SetSender(accounts.InternAddress(from))
		txns = append(txns, txn)
	}
	seen := mapset.NewSet[[32]byte]()
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), head.Hash(), txns, seen, nil, new(mempoolWarmupStats))
	require.ErrorIs(t, err, readErr)
	require.True(t, seen.Contains(txns[0].Hash()), "a finished transaction must not run again")
	require.True(t, seen.Contains(txns[1].Hash()), "a finished transaction must not run again")
	require.False(t, seen.Contains(txns[2].Hash()), "the failed transaction must stay eligible for the next round")
}

func TestMempoolWarmupRetriesAfterHeadReadError(t *testing.T) {
	db, bra, head, from, _ := newMempoolWarmupTestState(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, onRead: func([]byte, kv.GetLatestOptions) {}, headErr: errors.New("temporary head read error")}
	txn := types.NewTransaction(0, common.Address{18: 1}, new(uint256.Int), 21_000, uint256.NewInt(1), nil)
	txn.SetSender(accounts.InternAddress(from))
	var rounds int
	bra.WarmMempool(ctx, tracked, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		if rounds++; rounds == 2 {
			cancel()
		}
		return types.Transactions{txn}, nil
	}, log.New())
	require.Equal(t, 2, rounds, "a failed head read must not end the pass as a head change")
}

func TestMempoolWarmupRetriesCommitmentRead(t *testing.T) {
	db, head, txn, _, storageNode := newMempoolV3Contract(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	readErr := errors.New("temporary commitment read error")
	var storageRead bool
	var failedReads int
	tracked := &mempoolWarmupReadDB{
		TemporalRoDB: db,
		domain:       kv.CommitmentDomain,
		readErr:      readErr,
	}
	tracked.onRead = func(key []byte, _ kv.GetLatestOptions) {
		if tracked.readErr != nil {
			failedReads++
			return
		}
		storageRead = storageRead || bytes.Equal(storageNode, key)
	}
	rounds := 0
	NewBlockReadAheader().WarmMempool(ctx, tracked, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), func(_ context.Context, _ common.Hash, _, _ uint64, _ int, seen mapset.Set[[32]byte]) (types.Transactions, error) {
		rounds++
		if rounds == 2 {
			tracked.readErr = nil
		}
		if rounds == 3 {
			cancel()
			return nil, nil
		}
		if seen.Contains(txn.Hash()) {
			return nil, nil
		}
		return types.Transactions{txn}, nil
	}, log.New())
	require.Equal(t, 3, rounds)
	require.Positive(t, failedReads)
	require.True(t, storageRead, "the round after a temporary commitment read error must reach the storage branch")
}

func TestMempoolWarmupSharesBranchPathBudget(t *testing.T) {
	db, _, _, _, _ := newMempoolV3Contract(t)
	ctx := t.Context()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	for _, n := range []int{1, 2, 4} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
			for i := range mempoolWarmupMaxBranchPaths - 3*n {
				paths.walked.Add(strconv.Itoa(i))
			}
			getters := make([]mempoolWarmupGetter, n)
			for w := range getters {
				getters[w] = mempoolWarmupGetter{
					StateGetter:   readAheadGetter(tx, nil, false),
					ctx:           ctx,
					stats:         &mempoolWarmupStats{branchPaths: make(map[string]struct{})},
					v3Paths:       paths,
					branchWorkers: n,
				}
			}
			read := func(c byte) {
				for w := range getters {
					address := common.Address{17: byte(w + 1), 18: c}
					_, _, err := getters[w].GetLatest(kv.AccountsDomain, address[:], kv.GetLatestOptions{})
					require.NoError(t, err)
				}
			}
			read(1)
			read(2)
			for w := range getters {
				address := common.Address{18: 99, 19: byte(w)}
				paths.walked.Add(string(address[:]))
				paths.retry.Add(string(address[:]))
			}
			read(3)
			var walked uint64
			for _, getter := range getters {
				require.Len(t, getter.stats.branchPaths, 2, "live reservations must reduce the available budget")
				require.NoError(t, walkMempoolV3Branches(ctx, tx, getter.stats, paths))
				walked += getter.stats.branchPathsWalked
			}
			require.Equal(t, mempoolWarmupMaxBranchPaths, paths.walked.Cardinality())
			require.Zero(t, paths.retry.Cardinality())
			require.EqualValues(t, 3*n, walked)
		})
	}
}

func TestMempoolWarmupRetriesV3PathAtCap(t *testing.T) {
	previous := dbg.MempoolWarmupSenderChains
	dbg.MempoolWarmupSenderChains = true
	t.Cleanup(func() { dbg.MempoolWarmupSenderChains = previous })
	db, head, txn, _, _ := newMempoolV3Contract(t)
	child := mempoolWarmupChild(head)
	for _, n := range []int{1, 2, 4} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			txns := types.Transactions{txn}
			for i := 1; i < n; i++ {
				other := warmupCall(0, common.Address{18: 44, 19: byte(i)})
				other.SetSender(accounts.InternAddress(common.Address{18: 34, 19: byte(i)}))
				txns = append(txns, other)
			}
			tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain, maxTxs: 1, onRead: func([]byte, kv.GetLatestOptions) {}, readErr: errors.New("temporary commitment read error")}
			paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
			// One worker may queue one path.
			for i := range mempoolWarmupMaxBranchPaths - n {
				paths.walked.Add(strconv.Itoa(i))
			}
			seen := mapset.NewSet[[32]byte]()
			var stats mempoolWarmupStats
			round := func(batch types.Transactions) error {
				tracked.begun.Store(0)
				return NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), batch, seen, paths, &stats)
			}
			require.ErrorIs(t, round(txns), tracked.readErr)
			require.True(t, seen.Contains(txn.Hash()), "a failed walk must not run the transaction again")
			require.Equal(t, n, seen.Cardinality())
			require.Equal(t, 1, paths.retry.Cardinality())
			require.Equal(t, mempoolWarmupMaxBranchPaths-n+1, paths.walked.Cardinality())
			tracked.readErr = nil
			require.NoError(t, round(nil))
			require.Equal(t, uint64(1), stats.branchPathsWalked, "the next round must walk the failed path")
			require.Zero(t, paths.retry.Cardinality())
			require.Equal(t, mempoolWarmupMaxBranchPaths-n+1, paths.walked.Cardinality())
		})
	}
}
