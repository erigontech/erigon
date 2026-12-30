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
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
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

type systemContracts int

const (
	systemContractsWithCode systemContracts = iota
	systemContractsWithoutCode
	systemContractsAbsent
)

func newSystemCallSlotsDB(t *testing.T, child *types.Header, contracts systemContracts) (kv.TemporalRwDB, *cache.StateCache, [][]byte) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	slot := func(addr accounts.Address, index uint64) []byte {
		return dbutils.GenerateStoragePlainKey(addr.Value(), uint256.NewInt(index).Bytes32())
	}
	slots := [][]byte{
		slot(params.BeaconRootsAddress, child.Time%8191),
		slot(params.BeaconRootsAddress, child.Time%8191+8191),
		slot(params.HistoryStorageAddress, (child.Number.Uint64()-1)%8191),
	}
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	if contracts != systemContractsAbsent {
		contract := accounts.SerialiseV3(&accounts.Account{Nonce: 1})
		if contracts == systemContractsWithCode {
			contract = accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0}))})
		}
		for _, addr := range []accounts.Address{params.BeaconRootsAddress, params.HistoryStorageAddress} {
			address := addr.Value()
			require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, address[:], contract, 10, nil))
		}
	}
	for i, slot := range slots {
		require.NoError(t, domains.DomainPut(kv.StorageDomain, rwTx, slot, []byte{byte(i + 1)}, 10, nil))
	}
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	stateCache.Applier().Clear()
	return db, stateCache, slots
}

func enableSystemCallWarmup(t *testing.T) {
	previous, previousWarmupers := dbg.ReadAhead, dbg.TrieBALWarmupers
	dbg.SetReadAhead(true)
	dbg.TrieBALWarmupers = 2
	t.Cleanup(func() {
		dbg.SetReadAhead(previous)
		dbg.TrieBALWarmupers = previousWarmupers
	})
}

// mempoolWarmupBALReadDB also wraps BeginRo, which the BAL warmup uses.
type mempoolWarmupBALReadDB struct{ *mempoolWarmupReadDB }

func (db mempoolWarmupBALReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	return db.BeginTemporalRo(ctx)
}

type warmupReads struct{ branchReads, blockingBegins atomic.Int64 }

// countWarmupReads wraps db to count trie branch reads and read transactions that wait for a read permit.
func countWarmupReads(db kv.TemporalRoDB) (mempoolWarmupBALReadDB, *warmupReads) {
	reads := new(warmupReads)
	return mempoolWarmupBALReadDB{&mempoolWarmupReadDB{
		TemporalRoDB: db,
		domain:       kv.CommitmentDomain,
		onRead:       func([]byte, kv.GetLatestOptions) { reads.branchReads.Add(1) },
		onBegin: func(ctx context.Context) error {
			if !kv.IsNonBlockingAcquire(ctx) {
				reads.blockingBegins.Add(1)
			}
			return nil
		},
	}}, reads
}

func TestMempoolWarmupWarmsSystemCallSlotsAndBranches(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
	db, stateCache, slots := newSystemCallSlotsDB(t, child, systemContractsWithCode)
	tracked, reads := countWarmupReads(db)
	warmed := func() bool {
		for i, slot := range slots {
			if cached, ok := stateCache.View(nil).Get(kv.StorageDomain, slot); !ok || !bytes.Equal(cached, []byte{byte(i + 1)}) {
				return false
			}
		}
		return reads.branchReads.Load() > 0
	}

	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.WarmMempool(ctx, tracked, nil, chain.TestChainOsakaConfig, nil, child, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		if warmed() {
			cancel()
		}
		return nil, nil
	}, log.New())

	require.True(t, warmed(), "the pass must read the system call slots and walk their trie branches")
	require.Zero(t, reads.blockingBegins.Load(), "the system call warmup must not wait for a read transaction")
}

func TestMempoolWarmupRunsRoundsBesideSystemCallSlots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(false))
		enableSystemCallWarmup(t)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
		release := make(chan struct{})
		held := mempoolWarmupBALReadDB{&mempoolWarmupReadDB{TemporalRoDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir())), onBegin: func(ctx context.Context) error {
			<-ctx.Done()
			<-release
			return ctx.Err()
		}}}
		var provided, passEnded atomic.Bool

		go func() {
			NewBlockReadAheader().WarmMempool(ctx, held, nil, chain.TestChainOsakaConfig, nil, child, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
				provided.Store(true)
				cancel()
				return nil, nil
			}, log.New())
			passEnded.Store(true)
		}()
		synctest.Wait()
		endedBeforeRelease := passEnded.Load()
		close(release)
		synctest.Wait()

		require.True(t, provided.Load(), "the first mempool round must not wait for the system call warmup")
		require.False(t, endedBeforeRelease, "the pass must not end while the system call warmup runs")
		require.True(t, passEnded.Load(), "the pass must end after the system call warmup")
	})
}

func TestWarmSystemCallsSkipsSlots(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
	preCancun := *chain.TestChainOsakaConfig
	preCancun.CancunTime, preCancun.PragueTime, preCancun.OsakaTime = common.NewUint64(child.Time+1), common.NewUint64(child.Time+1), common.NewUint64(child.Time+1)
	for _, test := range []struct {
		name         string
		contracts    systemContracts
		config       *chain.Config
		accountReads int64
	}{
		{name: "contracts without code", contracts: systemContractsWithoutCode, config: chain.TestChainOsakaConfig, accountReads: 2},
		{name: "absent contracts", contracts: systemContractsAbsent, config: chain.TestChainOsakaConfig, accountReads: 2},
		{name: "before Cancun", contracts: systemContractsWithCode, config: &preCancun},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, stateCache, slots := newSystemCallSlotsDB(t, child, test.contracts)
			var begins, accountReads atomic.Int64
			tracked := mempoolWarmupBALReadDB{&mempoolWarmupReadDB{
				TemporalRoDB: db,
				domain:       kv.AccountsDomain,
				onRead:       func([]byte, kv.GetLatestOptions) { accountReads.Add(1) },
				onBegin: func(context.Context) error {
					begins.Add(1)
					return nil
				},
			}}

			bra := NewBlockReadAheader()
			bra.SetStateCache(stateCache)
			require.NoError(t, bra.warmSystemCalls(t.Context(), tracked, test.config, child))

			for i, slot := range slots {
				_, ok := stateCache.View(nil).Get(kv.StorageDomain, slot)
				require.False(t, ok, "the pass must not read system call slot %d", i)
			}
			require.Equal(t, test.accountReads, accountReads.Load())
			require.Equal(t, min(test.accountReads, 1), begins.Load(), "read transactions opened")
		})
	}
}

func TestMempoolWarmupSkipsSystemCallSlotsWithReadAheadOff(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	dbg.SetReadAhead(false)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
	var begins atomic.Int64
	tracked := mempoolWarmupBALReadDB{&mempoolWarmupReadDB{TemporalRoDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir())), onBegin: func(context.Context) error {
		begins.Add(1)
		return nil
	}}}

	NewBlockReadAheader().WarmMempool(ctx, tracked, nil, chain.TestChainOsakaConfig, nil, child, offerOnce(cancel), log.New())

	require.Zero(t, begins.Load(), "read transactions opened")
}

func TestWarmSystemCallsStopsBeforeNextAccount(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
	var accountReads atomic.Int64
	tracked := mempoolWarmupBALReadDB{&mempoolWarmupReadDB{TemporalRoDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir())), domain: kv.AccountsDomain, onRead: func([]byte, kv.GetLatestOptions) {
		accountReads.Add(1)
		cancel()
	}}}

	err := NewBlockReadAheader().warmSystemCalls(ctx, tracked, chain.TestChainOsakaConfig, child)

	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, int64(1), accountReads.Load(), "a cancel must stop the pass before the next account read")
}

func TestMempoolWarmupKeepsSystemCallReadErrorAfterCancel(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000, GasLimit: 1_000_000})
	readFailed := make(chan struct{})
	failing := mempoolWarmupBALReadDB{&mempoolWarmupReadDB{
		TemporalRoDB: temporaltest.NewTestDB(t, datadir.New(t.TempDir())),
		domain:       kv.AccountsDomain,
		readErr:      errors.New("system account read failed"),
		onRead:       func([]byte, kv.GetLatestOptions) { close(readFailed) },
	}}
	var output bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))

	NewBlockReadAheader().WarmMempool(ctx, failing, nil, chain.TestChainOsakaConfig, nil, child, func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		select {
		case <-readFailed:
		case <-ctx.Done():
		}
		cancel()
		return nil, context.Canceled
	}, logger)

	require.Contains(t, output.String(), "system account read failed")
}

func TestSystemCallWritesFollowForkTimes(t *testing.T) {
	child := mempoolWarmupChild(&types.Header{Number: *uint256.NewInt(9000), Time: 20_000})
	for _, test := range []struct {
		pragueTime uint64
		want       []common.Address
	}{
		{pragueTime: child.Time + 1, want: []common.Address{params.BeaconRootsAddress.Value()}},
		{pragueTime: child.Time, want: []common.Address{params.BeaconRootsAddress.Value(), params.HistoryStorageAddress.Value()}},
	} {
		config := &chain.Config{CancunTime: common.NewUint64(child.Time - 1), PragueTime: common.NewUint64(test.pragueTime)}
		var got []common.Address
		for _, account := range systemCallWrites(config, child) {
			got = append(got, account.Address)
		}
		require.Equal(t, test.want, got, "Prague at %d", test.pragueTime)
	}
}

func TestMempoolWarmupRunsLateTransactions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
	})
}

func TestMempoolWarmupRunsHashOncePerHead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
	})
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
	onBegin func(context.Context) error
	onRead  func([]byte, kv.GetLatestOptions)
	readErr error
	errKey  []byte // when set, readErr applies only to this key
	headErr error
	open    atomic.Int64
	maxTxs  int64 // when set, later read transactions fail with kv.ErrReadTxLimitExceeded
	begun   atomic.Int64
}

func (db *mempoolWarmupReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if db.onBegin != nil {
		if err := db.onBegin(ctx); err != nil {
			return nil, err
		}
	}
	if db.maxTxs > 0 && db.begun.Add(1) > db.maxTxs {
		return nil, kv.ErrReadTxLimitExceeded
	}
	return db.wrap(db.TemporalRoDB.BeginTemporalRo(ctx))
}

func (db *mempoolWarmupReadDB) ViewTemporal(ctx context.Context, f func(tx kv.TemporalTx) error) error {
	tx, err := db.BeginTemporalRo(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return f(tx)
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
		if tx.db.onRead != nil {
			tx.db.onRead(key, opts)
		}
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

func TestMempoolWarmupCancelDropsQueuedPaths(t *testing.T) {
	db, head, txn, _, _ := newMempoolV3Contract(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.StorageDomain, onRead: func([]byte, kv.GetLatestOptions) {
		cancel()
	}}
	paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	var stats mempoolWarmupStats
	err := NewBlockReadAheader().warmMempoolTxns(ctx, tracked, nil, chain.TestChainBerlinConfig, nil, mempoolWarmupChild(head), head.Hash(), types.Transactions{txn}, mapset.NewSet[[32]byte](), paths, &stats)
	require.ErrorIs(t, err, context.Canceled)
	require.Positive(t, stats.slots)
	require.Zero(t, paths.retry.Cardinality())
}

func TestMempoolWarmupRetriesPathsAfterSiblingError(t *testing.T) {
	db, head, txn, _, _ := newMempoolV3Contract(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	walking := make(chan struct{})
	readErr := errors.New("temporary read failure")
	var first atomic.Bool
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain}
	tracked.onBegin = func(workerCtx context.Context) error {
		if first.CompareAndSwap(false, true) {
			tracked.onRead = func([]byte, kv.GetLatestOptions) {
				close(walking)
				<-workerCtx.Done()
			}
			return nil
		}
		select {
		case <-walking:
			return readErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	seen := mapset.NewSet[[32]byte]()
	bra := NewBlockReadAheader()
	child := mempoolWarmupChild(head)
	err := bra.warmMempoolTxns(ctx, tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), types.Transactions{txn, txn}, seen, paths, new(mempoolWarmupStats))
	require.ErrorIs(t, err, readErr)
	require.True(t, seen.ContainsOne(txn.Hash()))
	queued := paths.retry.Cardinality()
	require.Greater(t, queued, 1, "retry both the interrupted path and the queued paths")
	var stats mempoolWarmupStats
	require.NoError(t, bra.warmMempoolTxns(ctx, db, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), nil, seen, paths, &stats))
	require.Equal(t, uint64(queued), stats.branchPathsWalked)
	require.Zero(t, paths.retry.Cardinality())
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

func offerOnce(cancel context.CancelFunc, txns ...types.Transaction) MempoolTransactions {
	offered := false
	return func(context.Context, common.Hash, uint64, uint64, int, mapset.Set[[32]byte]) (types.Transactions, error) {
		if offered {
			cancel()
			return nil, nil
		}
		offered = true
		return txns, nil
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
	t.Cleanup(statecfg.SetCommitmentV3(false))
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
	synctest.Test(t, func(t *testing.T) {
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
	})
}

func TestMempoolWarmupSharesBranchPathBudget(t *testing.T) {
	db, _, _, _, _ := newMempoolV3Contract(t)
	ctx := t.Context()
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	const free, candidates = 2 * mempoolWarmupWorkers, 3
	paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	for i := range mempoolWarmupMaxBranchPaths - free {
		paths.walked.Add(strconv.Itoa(i))
	}
	var workers [mempoolWarmupWorkers]mempoolWarmupStats
	for w := range workers {
		workers[w].branchPaths = make(map[string]struct{})
		getter := &mempoolWarmupGetter{
			StateGetter: readAheadGetter(tx, nil, false),
			ctx:         ctx,
			stats:       &workers[w],
			v3Paths:     paths,
		}
		for c := range candidates {
			address := common.Address{17: byte(w + 1), 18: byte(c + 1)}
			_, _, err := getter.GetLatest(kv.AccountsDomain, address[:], kv.GetLatestOptions{})
			require.NoError(t, err)
		}
		require.Len(t, workers[w].branchPaths, free/mempoolWarmupWorkers, "a worker must queue only its share of the free budget")
	}
	for w := range workers {
		require.NoError(t, walkMempoolV3Branches(ctx, tx, &workers[w], paths))
		require.Equal(t, uint64(free/mempoolWarmupWorkers), workers[w].branchPathsWalked)
	}
	require.Equal(t, mempoolWarmupMaxBranchPaths, paths.walked.Cardinality())
}

func TestMempoolWarmupRetriesV3PathAtCap(t *testing.T) {
	db, head, txn, _, _ := newMempoolV3Contract(t)
	child := mempoolWarmupChild(head)
	tracked := &mempoolWarmupReadDB{TemporalRoDB: db, domain: kv.CommitmentDomain, onRead: func([]byte, kv.GetLatestOptions) {}, readErr: errors.New("temporary commitment read error")}
	paths := &mempoolV3Paths{walked: mapset.NewSet[string](), retry: mapset.NewSet[string]()}
	// One worker may queue one path.
	for i := range mempoolWarmupMaxBranchPaths - mempoolWarmupWorkers {
		paths.walked.Add(strconv.Itoa(i))
	}
	seen := mapset.NewSet[[32]byte]()
	err := NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), types.Transactions{txn}, seen, paths, new(mempoolWarmupStats))
	require.ErrorIs(t, err, tracked.readErr)
	require.True(t, seen.Contains(txn.Hash()), "a failed walk must not run the transaction again")
	require.Equal(t, 1, paths.retry.Cardinality())

	tracked.readErr = nil
	var stats mempoolWarmupStats
	require.NoError(t, NewBlockReadAheader().warmMempoolTxns(t.Context(), tracked, nil, chain.TestChainBerlinConfig, nil, child, head.Hash(), nil, seen, paths, &stats))
	require.Equal(t, uint64(1), stats.branchPathsWalked, "the next round must walk the failed path, although the cap admits no new path")
	require.Zero(t, paths.retry.Cardinality())
}
