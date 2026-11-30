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
	"math"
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
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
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
	to := common.Address{18: 1}
	output, _ := runMempoolWarmupTest(t, func(round int, txn func(uint64, common.Address) types.Transaction) types.Transactions {
		if round > 2 {
			return nil
		}
		txns := make(types.Transactions, expectedCap/2+1)
		for i := range txns {
			txns[i] = txn(uint64((round-1)*len(txns)+i), to)
		}
		return txns
	})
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

func mempoolWarmupChild(parent *types.Header) *types.Header {
	child := &types.Header{ParentHash: parent.Hash(), GasLimit: parent.GasLimit, Coinbase: parent.Coinbase, Time: parent.Time + 12}
	child.Number.AddUint64(&parent.Number, 1)
	return child
}

func TestMempoolWarmupCancelStopsRunningTransaction(t *testing.T) {
	previousTxGas := mempoolWarmupTxGas
	mempoolWarmupTxGas = math.MaxUint64
	t.Cleanup(func() { mempoolWarmupTxGas = previousTxGas })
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

func TestMempoolWarmupCapsFrameGas(t *testing.T) {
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
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, config, nil, child, head.Hash(), types.Transactions{txn}, mapset.NewSet[[32]byte](), new(mempoolWarmupStats))
	require.NoError(t, err)
	require.Zero(t, reads.Load(), "the frame must not reach a read that requires more than the warmup gas cap")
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
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), types.Transactions{txn}, seen, new(mempoolWarmupStats))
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
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), head.Hash(), txns, seen, new(mempoolWarmupStats))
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
