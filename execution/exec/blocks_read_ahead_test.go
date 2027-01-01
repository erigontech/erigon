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
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/cache"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// stubTemporalGetter stands in for the committed-state read view a warmup
// goroutine reads: every GetLatest returns the same fixed value.
type stubTemporalGetter struct {
	v    []byte
	step kv.Step
}

type sharedCodeTemporalGetter struct {
	kv.TemporalTx
	account      []byte
	code         []byte
	accountReads int
	codeReads    int
}

type countingGetter struct {
	kv.Getter
	getOneCalls int
}

type singleTxRoDB struct {
	kv.RoDB
	tx kv.Tx
}

type firstAccountReadErrorTx struct {
	kv.TemporalTx
	accountReads int
}

type cancelOnReadTx struct {
	kv.TemporalTx
	cancel context.CancelFunc
	domain kv.Domain
	reads  int
}

func (tx *cancelOnReadTx) GetLatest(domain kv.Domain, _ []byte, _ kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == tx.domain {
		tx.reads++
		tx.cancel()
	}
	return nil, 0, nil
}

func TestBALWarmupStopsWithinStorageChunk(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	counted := &cancelOnReadTx{TemporalTx: tx, cancel: cancel, domain: kv.StorageDomain}
	bal := types.BlockAccessList{{Address: common.Address{19: 1}, StorageReads: make([]common.Hash, 64)}}
	for i := range bal[0].StorageReads {
		bal[0].StorageReads[i] = common.Hash{31: byte(i)}
	}
	tasks, workers := makeBALWarmupPlan(bal, 1)
	err = NewBlockReadAheader().warmBALState(ctx, &singleTxRoDB{tx: counted}, bal, tasks, balCodeWarmupNone, nil, workers)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, counted.reads, "cancellation must stop before the next storage read")
}

func (g *countingGetter) GetOne(string, []byte) ([]byte, error) {
	g.getOneCalls++
	return nil, nil
}

func (db *singleTxRoDB) BeginRo(context.Context) (kv.Tx, error) {
	return db.tx, nil
}

// Rollback is a no-op: singleTxRoDB hands this one tx to every warmup goroutine, and the test rolls back the base tx.
func (*firstAccountReadErrorTx) Rollback() {}

func (tx *firstAccountReadErrorTx) GetLatest(domain kv.Domain, _ []byte, _ kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.AccountsDomain {
		tx.accountReads++
		if tx.accountReads == 1 {
			return nil, 0, errors.New("transient account read failure")
		}
	}
	return nil, 0, nil
}

func (s stubTemporalGetter) GetLatest(kv.Domain, []byte, kv.GetLatestOptions) ([]byte, kv.Step, error) {
	return s.v, s.step, nil
}

func (s stubTemporalGetter) StepsInFiles(...kv.Domain) kv.Step { return 0 }

func (s *sharedCodeTemporalGetter) GetLatest(domain kv.Domain, _ []byte, _ kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.AccountsDomain {
		s.accountReads++
		return s.account, 0, nil
	}
	if domain == kv.CodeDomain {
		s.codeReads++
		return s.code, 0, nil
	}
	return nil, 0, nil
}

func (s *sharedCodeTemporalGetter) GetLatestValSize(domain kv.Domain, key []byte) (int, bool, error) {
	value, _, err := s.GetLatest(domain, key, kv.GetLatestOptions{})
	return len(value), len(value) > 0, err
}

func (s *sharedCodeTemporalGetter) StepsInFiles(...kv.Domain) kv.Step { return 0 }

func newTestStateCache() *cache.StateCache {
	b := 1 * datasize.MB
	return cache.NewStateCache(b, b, b, b)
}

func TestBlockReadAheaderWaitForWarmup(t *testing.T) {
	readAheader := NewBlockReadAheader()
	for range 2 {
		warmupStarted := make(chan struct{})
		finishWarmup := make(chan struct{})
		require.True(t, readAheader.startWarmup(func() {
			close(warmupStarted)
			<-finishWarmup
		}))
		<-warmupStarted
		done := make(chan struct{})
		go func() {
			readAheader.WaitForWarmup(t.Context())
			close(done)
		}()
		select {
		case <-done:
			t.Fatal("warmup wait returned before warmup completed")
		case <-time.After(50 * time.Millisecond):
		}
		close(finishWarmup)
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("warmup wait did not return after warmup completed")
		}
	}
}

func TestBlockReadAheaderIgnoresMissingHeaderOrBody(t *testing.T) {
	readAheader := NewBlockReadAheader()
	header := &types.Header{Number: *uint256.NewInt(1)}
	require.NotPanics(t, func() { readAheader.AddHeaderAndBody(t.Context(), nil, nil, nil, new(types.Body)) })
	require.NotPanics(t, func() { readAheader.AddHeaderAndBody(t.Context(), nil, nil, header, nil) })
	require.Zero(t, readAheader.headers.Len())
	require.Zero(t, readAheader.bodies.Len())
}

func TestBlockReadAheaderIgnoresNilGetter(t *testing.T) {
	oldReadAhead := dbg.ReadAhead
	dbg.SetReadAhead(true)
	t.Cleanup(func() { dbg.SetReadAhead(oldReadAhead) })
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	bal := types.BlockAccessList{{Address: common.Address{19: 1}}}
	balHash := bal.Hash()
	header := &types.Header{Number: *uint256.NewInt(1), BlockAccessListHash: &balHash}
	readAheader := NewBlockReadAheader()
	require.NotPanics(t, func() { readAheader.AddHeaderAndBody(t.Context(), db, nil, header, new(types.Body)) })
}

func TestMakeBALWarmupTasksSplitsStorageHeavyAccount(t *testing.T) {
	bal := types.BlockAccessList{{
		StorageChanges: make([]types.SlotChanges, 65),
		StorageReads:   make([]common.Hash, 3),
	}}
	tasks, workers := makeBALWarmupPlan(bal, 4)
	require.Equal(t, 2, workers)
	require.Equal(t, []balWarmupTask{
		{accountIndex: 0, slotFrom: 0, slotTo: 64},
		{accountIndex: 0, slotFrom: 64, slotTo: 68},
	}, tasks)
}

func TestBALCodeWarmupModeForFlags(t *testing.T) {
	tests := []struct {
		name        string
		warmBALCode bool
		warmTxCode  bool
		want        balCodeWarmupMode
	}{
		{name: "all BAL code", warmBALCode: true, want: balCodeWarmupAll},
		{name: "BAL code takes precedence", warmBALCode: true, warmTxCode: true, want: balCodeWarmupAll},
		{name: "transaction destinations", warmTxCode: true, want: balCodeWarmupTxnDestinations},
		{name: "no code", want: balCodeWarmupNone},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, balCodeWarmupModeForFlags(test.warmBALCode, test.warmTxCode))
		})
	}
}

func TestUniqueTransactionDestinations(t *testing.T) {
	destinationA := common.Address{19: 0xa1}
	destinationB := common.Address{19: 0xb2}
	txns := types.Transactions{
		types.NewTransaction(0, destinationA, nil, 0, nil, nil),
		types.NewTransaction(1, destinationA, nil, 0, nil, []byte{0x01}),
		types.NewContractCreation(2, nil, 0, nil, []byte{0x02}),
		types.NewTransaction(3, destinationB, nil, 0, nil, nil),
	}
	require.Equal(t, map[accounts.Address]struct{}{accounts.InternAddress(destinationA): {}, accounts.InternAddress(destinationB): {}}, uniqueTransactionDestinations(txns))
}

func TestWarmBALStateTaskLoadsSelectedCode(t *testing.T) {
	for _, test := range []struct {
		name          string
		mode          balCodeWarmupMode
		destination   bool
		contract      bool
		codeChanges   bool
		wantCodeReads int
	}{
		{name: "transaction destination contract", mode: balCodeWarmupTxnDestinations, destination: true, contract: true, wantCodeReads: 1},
		{name: "transaction non-destination contract", mode: balCodeWarmupTxnDestinations, contract: true},
		{name: "transaction destination EOA", mode: balCodeWarmupTxnDestinations, destination: true},
		{name: "all contract", mode: balCodeWarmupAll, contract: true, wantCodeReads: 1},
		{name: "all EOA", mode: balCodeWarmupAll},
		{name: "all forced code change", mode: balCodeWarmupAll, codeChanges: true, wantCodeReads: 1},
		{name: "none", destination: true, contract: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			code := []byte{0xaa, 0x01, 0x02, 0x03}
			account := accounts.NewAccount()
			if test.contract {
				account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
			}
			source := &sharedCodeTemporalGetter{account: accounts.SerialiseV3(&account), code: code}
			stateCache := newTestStateCache()
			t.Cleanup(stateCache.Close)
			frontier := cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })
			address := accounts.InternAddress(common.Address{19: 1})
			destinations := make(map[accounts.Address]struct{})
			if test.destination {
				destinations[address] = struct{}{}
			}
			accountChanges := &types.AccountChanges{Address: address.Value()}
			if test.codeChanges {
				accountChanges.CodeChanges = []*types.CodeChange{{Bytecode: code}}
			}
			getter := &cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(frontier), stepSize: 16}
			reader := state.NewReaderV3(getter)
			require.NoError(t, warmBALStateTask(t.Context(), reader, accountChanges, balWarmupTask{}, test.mode, destinations))
			require.Equal(t, 1, source.accountReads)
			require.Equal(t, test.wantCodeReads, source.codeReads)
		})
	}
}

func TestWarmBALStateTaskDoesNotRepeatCodeForLaterChunks(t *testing.T) {
	code := []byte{0xaa, 0x01, 0x02, 0x03}
	account := accounts.NewAccount()
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	source := &sharedCodeTemporalGetter{account: accounts.SerialiseV3(&account), code: code}
	address := accounts.InternAddress(common.Address{19: 1})
	accountChanges := &types.AccountChanges{Address: address.Value(), StorageReads: make([]common.Hash, 65)}
	reader := state.NewReaderV3(execctx.NewTemporalTxStateGetter(source))
	require.NoError(t, warmBALStateTask(t.Context(), reader, accountChanges, balWarmupTask{slotFrom: 64, slotTo: 65}, balCodeWarmupAll, nil))
	require.Zero(t, source.accountReads)
	require.Zero(t, source.codeReads)
}

func TestMakeBALWarmupTasksKeepsSmallAccountsTogether(t *testing.T) {
	bal := types.BlockAccessList{
		{StorageChanges: make([]types.SlotChanges, 1)},
		{StorageReads: make([]common.Hash, 1)},
	}
	tasks, workers := makeBALWarmupPlan(bal, 4)
	require.Equal(t, 2, workers)
	require.Equal(t, []balWarmupTask{
		{accountIndex: 0, slotFrom: 0, slotTo: 1},
		{accountIndex: 1, slotFrom: 0, slotTo: 1},
	}, tasks)
}

func TestWarmBALPropagatesWorkerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	bal := types.BlockAccessList{{Address: common.Address{19: 1}}}
	err := NewBlockReadAheader().warmBAL(ctx, db, bal, nil, balCodeWarmupNone, 1)
	require.ErrorIs(t, err, context.Canceled)
}

type prefetchRecordingTx struct {
	commitmentRecordingTx
	commitmentKeys   [][]byte
	commitmentReads  int // GetLatest calls on the commitment domain
	coldPagesPerCall int
}

func (tx *prefetchRecordingTx) AggTx() any { return tx }

func (tx *prefetchRecordingTx) GetLatest(domain kv.Domain, k []byte, o kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if domain == kv.CommitmentDomain {
		tx.mu.Lock()
		tx.commitmentReads++
		tx.mu.Unlock()
	}
	return tx.commitmentRecordingTx.GetLatest(domain, k, o)
}

func (tx *prefetchRecordingTx) PrefetchLatest(_ context.Context, domain kv.Domain, keys [][]byte) (int, error) {
	tx.mu.Lock()
	tx.domains = append(tx.domains, domain)
	if domain == kv.CommitmentDomain {
		tx.commitmentKeys = append(tx.commitmentKeys, keys...)
	}
	tx.mu.Unlock()
	return tx.coldPagesPerCall, nil
}

func TestWarmBALSkipsCommitmentWarmupOnV3(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	defer func(v int) { dbg.TrieBALWarmupers = v }(dbg.TrieBALWarmupers)
	dbg.TrieBALWarmupers = 2

	tx := new(prefetchRecordingTx)
	db := &singleTxRoDB{tx: tx}
	bal := types.BlockAccessList{{
		Address:        common.Address{19: 2},
		BalanceChanges: []*types.BalanceChange{{Value: *uint256.NewInt(1)}},
	}}
	require.NoError(t, NewBlockReadAheader().warmBAL(t.Context(), db, bal, nil, balCodeWarmupNone, 1))

	tx.mu.Lock()
	defer tx.mu.Unlock()
	v3Keys := map[string]struct{}{}
	for _, k := range v3TrieKeys(balCommitmentWarmupKeys(bal)) {
		v3Keys[string(k)] = struct{}{}
	}
	for _, k := range tx.commitmentKeys {
		require.Contains(t, v3Keys, string(k), "the HPH-keyed BAL commitment warmup finds nothing on a v3 trie")
	}
	require.Zero(t, tx.commitmentReads, "the hex-patricia BAL trie warmup is off on a v3 trie")
	if mmap.NewProbe() != nil {
		require.NotEmpty(t, tx.commitmentKeys, "the v3 trie paths get their own batch prefetch")
	}
}

func TestWarmBALContinuesAfterReadError(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	baseTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	tx := &firstAccountReadErrorTx{TemporalTx: baseTx}
	readDB := &singleTxRoDB{RoDB: db, tx: tx}
	bal := types.BlockAccessList{
		{Address: common.Address{19: 1}},
		{Address: common.Address{19: 2}},
	}
	require.NoError(t, NewBlockReadAheader().warmBAL(ctx, readDB, bal, nil, balCodeWarmupNone, 1))
	require.Equal(t, 2, tx.accountReads)
}

func oneWorkerBegins() *sync.WaitGroup {
	var begins sync.WaitGroup
	begins.Add(1)
	return &begins
}

func TestWarmTxnsContinuesAfterReadError(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	baseTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	tx := &firstAccountReadErrorTx{TemporalTx: baseTx}
	readDB := &singleTxRoDB{RoDB: db, tx: tx}
	txns := types.Transactions{
		types.NewTransaction(0, common.Address{19: 1}, nil, 0, nil, nil),
		types.NewTransaction(1, common.Address{19: 2}, nil, 0, nil, nil),
	}
	require.NoError(t, NewBlockReadAheader().warmTxns(ctx, readDB, txns, 1, oneWorkerBegins()))
	require.Equal(t, 2, tx.accountReads)
}

func TestWarmTxnsStopsWithinAccessListStorage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	counted := &cancelOnReadTx{TemporalTx: tx, cancel: cancel, domain: kv.StorageDomain}
	accessList := types.AccessList{{Address: common.Address{19: 1}, StorageKeys: make([]common.Hash, 64)}}
	for i := range accessList[0].StorageKeys {
		accessList[0].StorageKeys[i] = common.Hash{31: byte(i)}
	}
	txns := types.Transactions{&types.AccessListTx{AccessList: accessList}}

	err = NewBlockReadAheader().warmTxns(ctx, &singleTxRoDB{tx: counted}, txns, 1, oneWorkerBegins())
	require.Equal(t, 1, counted.reads, "cancellation must stop before the next storage read")
	require.ErrorIs(t, err, context.Canceled)
}

func TestWarmTxnsStopsWithinAccessListAccounts(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	counted := &cancelOnReadTx{TemporalTx: tx, cancel: cancel, domain: kv.AccountsDomain}
	accessList := types.AccessList{{Address: common.Address{19: 1}}, {Address: common.Address{19: 2}}}
	txns := types.Transactions{&types.AccessListTx{AccessList: accessList}}

	err = NewBlockReadAheader().warmTxns(ctx, &singleTxRoDB{tx: counted}, txns, 1, oneWorkerBegins())
	require.Equal(t, 1, counted.reads, "cancellation must stop before the next account read")
	require.ErrorIs(t, err, context.Canceled)
}

func TestBlockReadAheaderWarmsOverlayBlockAccessList(t *testing.T) {
	oldReadAhead := dbg.ReadAhead
	dbg.SetReadAhead(true)
	t.Cleanup(func() { dbg.SetReadAhead(oldReadAhead) })
	ctx := t.Context()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs)
	address := common.Address{19: 0x42}
	account := accounts.Account{
		Nonce:    1,
		Balance:  *uint256.NewInt(1),
		CodeHash: accounts.EmptyCodeHash,
	}
	accountBytes := accounts.SerialiseV3(&account)
	rwTx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	domains, err := execctx.NewSharedDomains(ctx, rwTx, log.New())
	require.NoError(t, err)
	domains.SetTxNum(1)
	require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, address[:], accountBytes, 1, nil))
	require.NoError(t, domains.Commit(ctx, rwTx))
	domains.Close()
	bal := types.BlockAccessList{{Address: address}}
	balBytes, err := types.EncodeBlockAccessListBytes(bal)
	require.NoError(t, err)
	balHash := bal.Hash()
	header := &types.Header{
		Number:              *uint256.NewInt(1),
		BlockAccessListHash: &balHash,
	}
	body := new(types.Body)
	baseTx, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer baseTx.Rollback()
	overlay, err := membatchwithdb.NewMemoryBatch(baseTx)
	require.NoError(t, err)
	require.NoError(t, rawdb.WriteBlockAccessListBytes(overlay, header.Hash(), header.Number.Uint64(), balBytes))
	// The regression requires the BAL to be present only in BlockOverlay.
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		stored, err := rawdb.ReadBlockAccessListBytes(tx, header.Hash(), header.Number.Uint64())
		require.NoError(t, err)
		require.Empty(t, stored)
		return nil
	}))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	stateVersion, err := rawdb.GetStateVersion(baseTx)
	require.NoError(t, err)
	stateCache.Applier().Initialize(stateVersion)
	readAheader := NewBlockReadAheader()
	readAheader.SetStateCache(stateCache)
	readAheader.AddHeaderAndBody(ctx, db, overlay, header, body)
	// AddHeaderAndBody must have copied the sidecar synchronously; its caller may
	// release the overlay before the asynchronous state warming completes.
	overlay.Close()
	baseTx.Rollback()
	readAheader.WaitForWarmup(ctx)
	got, ok := stateCache.View(nil).Get(kv.AccountsDomain, address[:])
	require.True(t, ok, "overlay-only BAL account was not warmed")
	require.Equal(t, accountBytes, got)
}

func TestBlockReadAheaderCarriesBlockAccessListSidecar(t *testing.T) {
	bra := NewBlockReadAheader()
	header := &types.Header{Number: *uint256.NewInt(1)}
	body := &types.Body{Transactions: []types.Transaction{types.NewTransaction(0, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil)}}
	blockHash := header.Hash()
	bal := types.BlockAccessList{}
	balSidecar := types.NewBlockAccessListSidecar(bal)
	body.Transactions[0].SetSender(accounts.InternAddress(common.Address{1}))
	bra.AddHeaderAndBody(context.Background(), nil, nil, header, body)
	bra.AddBlockAccessList(blockHash, balSidecar)
	block, ok := bra.ReadBlockWithSenders(blockHash)
	require.True(t, ok)
	require.Same(t, balSidecar, block.BlockAccessListSidecar())
	require.Equal(t, bal, block.BlockAccessList())
	require.NotNil(t, block.BlockAccessList())
}

func TestReadBlockWithSendersNeedsASenderOnEveryTx(t *testing.T) {
	bra := NewBlockReadAheader()
	header := &types.Header{Number: *uint256.NewInt(1)}
	txns := []types.Transaction{
		types.NewTransaction(0, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil),
		types.NewTransaction(1, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil),
	}
	blockHash := header.Hash()
	bra.AddHeaderAndBody(context.Background(), nil, nil, header, &types.Body{Transactions: txns})
	txns[0].SetSender(accounts.InternAddress(common.Address{1}))
	_, ok := bra.ReadBlockWithSenders(blockHash)
	require.False(t, ok, "a tx without a sender sends the block to the DB path")

	txns[1].SetSender(accounts.InternAddress(common.Address{2}))
	block, ok := bra.ReadBlockWithSenders(blockHash)
	require.True(t, ok)
	sender, ok := block.Transactions()[1].GetSender()
	require.True(t, ok)
	require.Equal(t, common.Address{2}, sender.Value())
}

func TestBlockReadAheaderPrefersCachedBlockAccessList(t *testing.T) {
	oldReadAhead := dbg.ReadAhead
	dbg.SetReadAhead(true)
	t.Cleanup(func() { dbg.SetReadAhead(oldReadAhead) })
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	bal := make(types.BlockAccessList, 0)
	balHash := bal.Hash()
	header := &types.Header{Number: *uint256.NewInt(1), BlockAccessListHash: &balHash}
	bra := NewBlockReadAheader()
	bra.AddBlockAccessList(header.Hash(), types.NewBlockAccessListSidecar(bal))
	getter := new(countingGetter)
	bra.AddHeaderAndBody(t.Context(), db, getter, header, new(types.Body))
	bra.WaitForWarmup(t.Context())
	require.Zero(t, getter.getOneCalls)
}

func TestBlockReadAheaderSkipsBlockAccessListReadWhenDisabledOrAbsent(t *testing.T) {
	oldReadAhead := dbg.ReadAhead
	dbg.SetReadAhead(false)
	t.Cleanup(func() { dbg.SetReadAhead(oldReadAhead) })
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	getter := new(countingGetter)
	bal := make(types.BlockAccessList, 0)
	balHash := bal.Hash()
	headerWithBAL := &types.Header{Number: *uint256.NewInt(1), BlockAccessListHash: &balHash}
	bra := NewBlockReadAheader()
	bra.AddHeaderAndBody(t.Context(), db, getter, headerWithBAL, new(types.Body))
	require.Zero(t, getter.getOneCalls, "READ_AHEAD=false must skip the BAL lookup")
	dbg.SetReadAhead(true)
	headerWithoutBAL := &types.Header{Number: *uint256.NewInt(2)}
	bra.AddHeaderAndBody(t.Context(), db, getter, headerWithoutBAL, new(types.Body))
	bra.WaitForWarmup(t.Context())
	require.Zero(t, getter.getOneCalls, "pre-Amsterdam blocks must skip the BAL lookup")
	emptyBAL := make(types.BlockAccessList, 0)
	emptyBALHash := emptyBAL.Hash()
	headerWithEmptyBAL := &types.Header{Number: *uint256.NewInt(3), BlockAccessListHash: &emptyBALHash}
	bra.AddHeaderAndBody(t.Context(), db, getter, headerWithEmptyBAL, new(types.Body))
	bra.WaitForWarmup(t.Context())
	require.Zero(t, getter.getOneCalls, "empty BAL commitments must skip the BAL lookup")
}

func TestBlockReadAheaderSuspendWarmupWaitsForActiveWarmup(t *testing.T) {
	bra := NewBlockReadAheader()
	warmupStarted := make(chan struct{})
	finishWarmup := make(chan struct{})
	warmupDone := make(chan struct{})
	require.True(t, bra.startWarmup(func() {
		close(warmupStarted)
		<-finishWarmup
		close(warmupDone)
	}))
	<-warmupStarted

	suspendStarted := make(chan struct{})
	type suspendResult struct {
		resume func()
		err    error
	}
	suspended := make(chan suspendResult)
	go func() {
		close(suspendStarted)
		resume, err := bra.SuspendWarmup(t.Context())
		suspended <- suspendResult{resume: resume, err: err}
	}()
	<-suspendStarted
	select {
	case result := <-suspended:
		require.NoError(t, result.err)
		result.resume()
		close(finishWarmup)
		<-warmupDone
		t.Fatal("SuspendWarmup returned while a warmup was active")
	case <-time.After(50 * time.Millisecond):
	}

	close(finishWarmup)
	result := <-suspended
	require.NoError(t, result.err)
	result.resume()
	<-warmupDone
}

func TestBlockReadAheaderSuspendWarmupCancelsActiveWarmup(t *testing.T) {
	bra := NewBlockReadAheader()
	warmupCtx, cancel := context.WithCancel(t.Context())
	bra.cancelWarmup = cancel
	defer func() {
		cancel()
		waitCtx, stopWaiting := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopWaiting()
		bra.WaitForWarmup(waitCtx)
		require.NoError(t, waitCtx.Err(), "warmup did not stop after cancellation")
	}()
	require.True(t, bra.startWarmup(func() { <-warmupCtx.Done() }))
	waitCtx, stopWaiting := context.WithTimeout(t.Context(), 5*time.Second)
	defer stopWaiting()

	resume, err := bra.SuspendWarmup(waitCtx)
	if resume != nil {
		defer resume()
	}
	require.NoError(t, err, "suspension must cancel active warmup before waiting for it")
	require.ErrorIs(t, warmupCtx.Err(), context.Canceled)
}

func TestBlockReadAheaderSuspendWarmupSkipsNewWarmup(t *testing.T) {
	bra := NewBlockReadAheader()
	resume, err := bra.SuspendWarmup(t.Context())
	require.NoError(t, err)

	warmupStarted := make(chan struct{})
	require.False(t, bra.startWarmup(func() { close(warmupStarted) }),
		"warmup must be skipped rather than queued behind the suspension")

	resume()
	select {
	case <-warmupStarted:
		t.Fatal("a skipped warmup started after suspension ended")
	default:
	}

	nextWarmupDone := make(chan struct{})
	require.True(t, bra.startWarmup(func() { close(nextWarmupDone) }))
	select {
	case <-nextWarmupDone:
	case <-time.After(time.Second):
		t.Fatal("a new warmup did not start after suspension ended")
	}
	bra.WaitForWarmup(t.Context())
}

func TestBlockReadAheaderSuspendWarmupHonorsContext(t *testing.T) {
	bra := NewBlockReadAheader()
	warmupStarted := make(chan struct{})
	finishWarmup := make(chan struct{})
	warmupDone := make(chan struct{})
	require.True(t, bra.startWarmup(func() {
		close(warmupStarted)
		<-finishWarmup
		close(warmupDone)
	}))
	<-warmupStarted

	ctx, cancel := context.WithCancel(t.Context())
	suspendStarted := make(chan struct{})
	suspendResult := make(chan error)
	go func() {
		close(suspendStarted)
		resume, err := bra.SuspendWarmup(ctx)
		if resume != nil {
			resume()
		}
		suspendResult <- err
	}()
	<-suspendStarted
	cancel()

	select {
	case err := <-suspendResult:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		close(finishWarmup)
		<-warmupDone
		<-suspendResult
		t.Fatal("SuspendWarmup did not return when its context was cancelled")
	}

	close(finishWarmup)
	<-warmupDone
	bra.WaitForWarmup(t.Context())
	nextWarmupDone := make(chan struct{})
	require.True(t, bra.startWarmup(func() { close(nextWarmupDone) }),
		"a cancelled suspension must not retain the warmup permit")
	<-nextWarmupDone
}

// seedFill places an entry with an exact txNum stamp through the public fill
// API without moving the applied frontier.
func seedFill(sc *cache.StateCache, domain kv.Domain, k, v []byte, txNum uint64) {
	sc.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return txNum + 1, true })).Fill(domain, k, v, txNum)
}

// A warmup read-through must never replace a fresher entry an authoritative
// writer (the FCU flush cache-apply) has already put: the warmup reads a
// pre-flush read view, so a laggard Put landing after the flush would pin
// stale state in the cache and corrupt the next block's execution.
func TestCachePopulatingGetterKeepsFresherEntry(t *testing.T) {
	key := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	fresh := []byte("account-record-nonce-5")
	stale := []byte("account-record-nonce-4")
	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
		sc := newTestStateCache()
		seedFill(sc, domain, key, fresh, 54)
		cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: stale}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 1_562_500}

		v, _, err := cpg.GetLatest(domain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Equal(t, stale, v, "read-through must still return the view's value")

		got, ok := sc.View(nil).Get(domain, key)
		require.True(t, ok, "domain %s", domain)
		require.Equal(t, fresh, got, "domain %s: warmup must not clobber the fresher entry", domain)
	}
}

func TestCachePopulatingGetterDoesNotCacheBoundedRead(t *testing.T) {
	addr := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	account := accounts.NewAccount()
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte("historical code")))
	value := accounts.SerialiseV3(&account)
	sc := newTestStateCache()
	t.Cleanup(sc.Close)
	cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: value}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 16}
	got, step, err := cpg.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{}.WithMaxStep(0))
	require.NoError(t, err)
	require.Equal(t, value, got)
	require.Zero(t, step)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, addr)
	require.False(t, ok)
	_, ok = sc.View(nil).GetAddrCodeHash(addr)
	require.False(t, ok)
}

func TestCachePopulatingGetterSkipsCodeHashSeedWithoutCodeReads(t *testing.T) {
	addr := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	account := accounts.NewAccount()
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash([]byte("code")))
	value := accounts.SerialiseV3(&account)
	sc := newTestStateCache()
	t.Cleanup(sc.Close)
	cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: value}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 16, skipCodeHashSeed: true}
	_, _, err := cpg.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, addr)
	require.True(t, ok)
	_, ok = sc.View(nil).GetAddrCodeHash(addr)
	require.False(t, ok)
}

// Same invariant for the code addr→code binding, which is rebound when an
// account's code changes and is therefore just as clobber-able as accounts.
func TestCachePopulatingGetterKeepsFresherCodeBinding(t *testing.T) {
	addr := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	freshCode := []byte{0xaa, 0x01, 0x02, 0x03}
	staleCode := []byte{0xbb, 0x04, 0x05, 0x06}
	sc := newTestStateCache()
	seedFill(sc, kv.CodeDomain, addr, freshCode, 54)
	cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: staleCode}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 1_562_500}

	_, _, err := cpg.GetLatest(kv.CodeDomain, addr, kv.GetLatestOptions{})
	require.NoError(t, err)

	got, ok := sc.View(nil).Get(kv.CodeDomain, addr)
	require.True(t, ok)
	require.Equal(t, freshCode, got, "warmup must not rebind addr to older code")
}

func TestCachePopulatingGetterReusesCodeByHashAcrossGetters(t *testing.T) {
	code := []byte{0xaa, 0x01, 0x02, 0x03}
	account := accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))}
	source := &sharedCodeTemporalGetter{account: accounts.SerialiseV3(&account), code: code}
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	frontier := cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })
	firstAddress := accounts.InternAddress(common.Address{19: 1})
	secondAddress := accounts.InternAddress(common.Address{19: 2})
	firstReader := state.NewReaderV3(&cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(frontier), stepSize: 16})
	gotAccount, err := firstReader.ReadAccountData(firstAddress)
	require.NoError(t, err)
	require.Equal(t, account.CodeHash, gotAccount.CodeHash)
	gotCode, err := firstReader.ReadAccountCode(firstAddress)
	require.NoError(t, err)
	require.Equal(t, code, gotCode)
	accountReader := state.NewReaderV3(&cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(frontier), stepSize: 16})
	gotAccount, err = accountReader.ReadAccountData(secondAddress)
	require.NoError(t, err)
	require.Equal(t, account.CodeHash, gotAccount.CodeHash)
	codeGetter := &cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(frontier), stepSize: 16}
	codeReader := state.NewReaderV3(codeGetter)
	gotCode, err = codeReader.ReadAccountCode(secondAddress)
	require.NoError(t, err)
	require.Equal(t, code, gotCode)
	require.Equal(t, 2, source.accountReads, "the code phase must reuse the account read from the state phase")
	require.Equal(t, 1, source.codeReads, "identical code must be loaded from the address-keyed domain only once")
	secondAddressValue := secondAddress.Value()
	boundCode, ok := stateCache.View(nil).Get(kv.CodeDomain, secondAddressValue[:])
	require.True(t, ok, "the code-hash fast path must bind code to the second address")
	require.Equal(t, code, boundCode)
}

// Cold keys must still be warmed — that is the prefetcher's purpose.
func TestCachePopulatingGetterWarmsColdKeys(t *testing.T) {
	key := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	val := []byte("account-record")
	code := []byte{0xaa, 0x01, 0x02, 0x03}

	for _, domain := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
		sc := newTestStateCache()
		cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: val}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 1_562_500}
		_, _, err := cpg.GetLatest(domain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		got, ok := sc.View(nil).Get(domain, key)
		require.True(t, ok, "domain %s", domain)
		require.Equal(t, val, got, "domain %s", domain)
	}

	sc := newTestStateCache()
	cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: code}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 1_562_500}
	_, _, err := cpg.GetLatest(kv.CodeDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	got, ok := sc.View(nil).Get(kv.CodeDomain, key)
	require.True(t, ok)
	require.Equal(t, code, got)
	got, ok = sc.View(nil).GetCodeByHash(crypto.Keccak256(code))
	require.True(t, ok)
	require.Equal(t, code, got)

	// Negative results (missing account, empty slot) are cached as nil hits.
	sc = newTestStateCache()
	cpg = &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: nil}, view: sc.View(cache.FrontierFunc(emptyVisibleEnd)), stepSize: 1_562_500}
	_, _, err = cpg.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	got, ok = sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok)
	require.Empty(t, got)
}

// An account without code leaves the address-to-code-hash cache alone: exec
// never resolves code for it through that cache.
func TestCachePopulatingGetterSkipsCodeHashSeedWithoutCode(t *testing.T) {
	addr := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	eoa := accounts.Account{Nonce: 1}
	frontier := cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })
	for _, value := range [][]byte{accounts.SerialiseV3(&eoa), nil} {
		sc := newTestStateCache()
		cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: value}, view: sc.View(frontier), stepSize: 16}
		_, _, err := cpg.GetLatest(kv.AccountsDomain, addr, kv.GetLatestOptions{})
		require.NoError(t, err)
		_, ok := sc.View(nil).GetAddrCodeHash(addr)
		require.False(t, ok)
		sc.Close()
	}
}

func TestReadAheadGetterCurrentStepFill(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	address := common.Address{19: 1}
	storageKey := make([]byte, 52)
	copy(storageKey, address[:])
	code := []byte{0x60, 0x01}
	account := accounts.SerialiseV3(&accounts.Account{
		Nonce: 1, CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code)),
	})
	cases := []struct {
		domain     kv.Domain
		key, value []byte
	}{
		{kv.AccountsDomain, address[:], account},
		{kv.StorageDomain, storageKey, []byte{1}},
		{kv.CodeDomain, address[:], code},
	}
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	for _, tc := range cases {
		require.NoError(t, domains.DomainPut(tc.domain, rwTx, tc.key, tc.value, 10, nil))
	}
	require.NoError(t, domains.Commit(t.Context(), rwTx))

	for _, writable := range []bool{false, true} {
		name := "read only"
		if writable {
			name = "writable"
		}
		t.Run(name, func(t *testing.T) {
			var tx kv.TemporalTx
			var err error
			if writable {
				tx, err = db.BeginTemporalRw(t.Context())
			} else {
				tx, err = db.BeginTemporalRo(t.Context())
			}
			require.NoError(t, err)
			defer tx.Rollback()
			for _, tc := range cases {
				t.Run(tc.domain.String(), func(t *testing.T) {
					stateCache.Applier().Clear()
					got, step, err := readAheadGetter(tx, stateCache, true).GetLatest(tc.domain, tc.key, kv.GetLatestOptions{})
					require.NoError(t, err)
					require.Equal(t, tc.value, got)
					cached, stamp, hit := stateCache.View(nil).GetWithTxNum(tc.domain, tc.key)
					require.True(t, hit)
					require.Equal(t, tc.value, cached)
					if writable {
						require.Equal(t, step.LastTxNum(16), stamp, "a writable view must keep the conservative step-end stamp")
						return
					}
					stateVersion, err := rawdb.GetStateVersion(tx)
					require.NoError(t, err)
					view := stateCache.View(cache.FrontierWithStateVersion(tx.Debug(), stateVersion))
					_, _, hit = view.GetVisible(tc.domain, tc.key)
					require.True(t, hit, "a prefetched current-step value must be visible on the same snapshot")
					end, ok := tx.Debug().DomainVisibleEnd(tc.domain)
					require.True(t, ok)
					require.Equal(t, end-1, stamp)
					stateCache.Applier().Unwind(end)
					_, hit = stateCache.View(nil).Get(tc.domain, tc.key)
					require.True(t, hit)
					if tc.domain == kv.AccountsDomain {
						codeHash, hit := stateCache.View(nil).GetAddrCodeHash(tc.key)
						require.True(t, hit, "the code-hash binding must survive the same unwind as the account")
						require.Equal(t, [32]byte(crypto.Keccak256Hash(code)), codeHash)
					}
					stateCache.Applier().Unwind(end - 1)
					_, hit = stateCache.View(nil).Get(tc.domain, tc.key)
					require.False(t, hit)
					if tc.domain == kv.AccountsDomain {
						_, hit = stateCache.View(nil).GetAddrCodeHash(tc.key)
						require.False(t, hit, "the derived code-hash binding must use the same stamp")
					}
				})
			}
		})
	}
}

func TestCachePopulatingGetterNegativeUsesLastVisibleTxNum(t *testing.T) {
	const visibleEnd = uint64(10_000_001)
	key := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	sc := newTestStateCache()
	cpg := &cachePopulatingGetter{
		TemporalGetter: stubTemporalGetter{v: nil}, stepSize: 1_562_500,
		view: sc.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return visibleEnd, true })),
	}
	_, _, err := cpg.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok)

	sc.Applier().Unwind(visibleEnd)
	_, ok = sc.View(nil).Get(kv.AccountsDomain, key)
	require.True(t, ok, "a negative observed before the unwind floor must remain cached")

	sc.Applier().Unwind(visibleEnd - 1)
	_, ok = sc.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "a negative observed at the unwind floor must be invalidated")
}

func TestCachePopulatingGetterUnavailableVisibleEndNeverFills(t *testing.T) {
	key := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	sc := newTestStateCache()
	cpg := &cachePopulatingGetter{
		TemporalGetter: stubTemporalGetter{v: nil}, stepSize: 1_562_500,
		view: sc.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 0, false })),
	}
	_, _, err := cpg.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok, "no exact frontier — nothing may be cached")
}

func TestCachePopulatingGetterStaleViewDoesNotFill(t *testing.T) {
	key := []byte("\x11\x22\x33\x44\x55\x66\x77\x88\x99\xaa\xbb\xcc\xdd\xee\xff\x00\x11\x22\x33\x44")
	sc := newTestStateCache()
	sc.Applier().Publish(0, 1, []cache.StateUpdate{{Domain: kv.AccountsDomain, Key: key, TxNum: 20}})
	cpg := &cachePopulatingGetter{
		TemporalGetter: stubTemporalGetter{v: []byte("pre-delete-record")},
		stepSize:       1_562_500,
		view: sc.View(cache.FrontierWithStateVersion(
			cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 11, true }), 1,
		)),
	}

	_, _, err := cpg.GetLatest(kv.AccountsDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := sc.View(nil).Get(kv.AccountsDomain, key)
	require.False(t, ok)
}

func emptyVisibleEnd(kv.Domain) (uint64, bool) { return 0, true }

func TestStartSendersRecovery(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	txns := make(types.Transactions, 64)
	want := make([]accounts.Address, 0, len(txns))
	for i := range txns {
		key, err := crypto.GenerateKey()
		require.NoError(t, err)
		txns[i], err = types.SignTx(&types.LegacyTx{
			CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 21_000},
			GasPrice: *uint256.NewInt(1),
		}, *signer, key)
		require.NoError(t, err)
		want = append(want, accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey)))
	}
	blockHash := common.HexToHash("0x01")
	bra := NewBlockReadAheader()
	bra.AddSendersRecovery(blockHash, StartSendersRecovery(context.Background(), nil, signer, txns))

	r, ok := bra.TakeSendersRecovery(blockHash)
	require.True(t, ok)
	senders, err := r.Wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, want, senders)
	_, ok = bra.TakeSendersRecovery(blockHash)
	require.False(t, ok, "a taken recovery is not kept as a second copy of the senders")
}

func TestSendersRecoveryIgnoresPresetSender(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	txn, err := types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}, *signer, key)
	require.NoError(t, err)
	txn.SetSender(accounts.InternAddress(common.Address{19: 1}))

	senders, err := StartSendersRecovery(context.Background(), types.NewSenderCache(), signer, types.Transactions{txn}).Wait(context.Background())
	require.NoError(t, err)
	require.Equal(t, []accounts.Address{accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))}, senders, "a sender set on a payload tx is not trusted")
}

func TestSendersRecoveryMissingOrInvalid(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	_, ok := NewBlockReadAheader().TakeSendersRecovery(common.HexToHash("0x01"))
	require.False(t, ok)

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signed, err := types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}, *signer, key)
	require.NoError(t, err)
	unsigned := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}
	r := StartSendersRecovery(context.Background(), nil, signer, types.Transactions{signed, unsigned})
	_, err = r.Wait(context.Background())
	require.ErrorIs(t, err, rules.ErrInvalidBlock)
	require.Equal(t, 1, r.FailedTx())
}

func TestStartSendersRecoveryCancelled(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	txn, err := types.SignTx(&types.LegacyTx{
		CommonTx: types.CommonTx{GasLimit: 21_000},
		GasPrice: *uint256.NewInt(1),
	}, *signer, key)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := StartSendersRecovery(ctx, nil, signer, types.Transactions{txn})
	_, err = r.Wait(context.Background())
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, -1, r.FailedTx())
}

// Validation suspends warmup before an unwind and then executes; waiting for a running warmup must not wait for that suspension.
func TestBlockReadAheaderWaitForRunningWarmup(t *testing.T) {
	bra := NewBlockReadAheader()
	warmupStarted := make(chan struct{})
	finishWarmup := make(chan struct{})
	require.True(t, bra.startWarmup(func() {
		close(warmupStarted)
		<-finishWarmup
	}))
	<-warmupStarted
	waited := make(chan struct{})
	go func() {
		bra.WaitForRunningWarmup(t.Context())
		close(waited)
	}()
	select {
	case <-waited:
		t.Fatal("returned while a warmup was running")
	case <-time.After(50 * time.Millisecond):
	}
	close(finishWarmup)
	<-waited

	resume, err := bra.SuspendWarmup(t.Context())
	require.NoError(t, err)
	defer resume()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	bra.WaitForRunningWarmup(ctx)
	require.NoError(t, ctx.Err(), "waited for the suspension")
}

type blockedBeginRoDB struct {
	kv.RoDB
	started chan struct{}
}

func (db *blockedBeginRoDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	select {
	case db.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestBlockReadAheaderWaitForRunningWarmupWaitsForBodyWarmup(t *testing.T) {
	oldReadAhead := dbg.ReadAhead
	dbg.SetReadAhead(true)
	t.Cleanup(func() { dbg.SetReadAhead(oldReadAhead) })
	db := &blockedBeginRoDB{started: make(chan struct{}, 1)}
	header := &types.Header{Number: *uint256.NewInt(1)}
	body := &types.Body{Transactions: types.Transactions{types.NewTransaction(0, common.Address{19: 1}, nil, 0, nil, nil)}}
	bra := NewBlockReadAheader()
	bra.AddHeaderAndBody(t.Context(), db, struct{ kv.Getter }{}, header, body)
	<-db.started

	waited := make(chan struct{})
	go func() {
		bra.WaitForRunningWarmup(t.Context())
		close(waited)
	}()
	select {
	case <-waited:
		t.Fatal("returned while the body warmup was running")
	case <-time.After(50 * time.Millisecond):
	}
	bra.CancelWarmup()
	<-waited
}

func TestBlockReadAheaderWarmsCoinbaseAndWithdrawals(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(false))
	enableSystemCallWarmup(t)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(16))
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	credited := []common.Address{{19: 1}, {19: 2}, {19: 3}}
	rwTx, domains := temporaltest.NewTestTxSD(t, db)
	domains.BindStateCache(stateCache)
	domains.SetTxNum(10)
	for i, address := range credited {
		account := accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(uint64(i + 1))})
		require.NoError(t, domains.DomainPut(kv.AccountsDomain, rwTx, address[:], account, 10, nil))
	}
	require.NoError(t, domains.Commit(t.Context(), rwTx))
	stateCache.Applier().Clear()
	tracked, reads := countWarmupReads(db)
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: credited[0], Difficulty: *uint256.NewInt(1)}
	body := &types.Body{Withdrawals: types.Withdrawals{{Address: credited[1]}, {Address: credited[2]}, {Address: credited[1]}}}

	bra := NewBlockReadAheader()
	bra.SetStateCache(stateCache)
	bra.AddHeaderAndBody(t.Context(), tracked, struct{ kv.Getter }{}, header, body)
	bra.WaitForRunningWarmup(t.Context())

	for i, address := range credited {
		cached, ok := stateCache.View(nil).Get(kv.AccountsDomain, address[:])
		require.True(t, ok, "the warmup must read credited account %d", i)
		require.Equal(t, accounts.SerialiseV3(&accounts.Account{Balance: *uint256.NewInt(uint64(i + 1))}), cached)
	}
	require.Positive(t, reads.branchReads.Load(), "the warmup must walk the trie branches of the credited accounts")
	require.Zero(t, reads.blockingBegins.Load(), "the credits pass must not ask for a read transaction that waits for a permit")
}

func TestBlockReadAheaderCreditsBeginAfterTxnWarmup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		enableSystemCallWarmup(t)
		creditsBegun := make(chan struct{})
		markCreditsBegun := sync.OnceFunc(func() { close(creditsBegun) })
		var txnBegins atomic.Int64
		var creditsFirst bool
		db := &commitmentBeginFuncDB{begin: func(ctx context.Context) (kv.Tx, error) {
			if kv.IsNonBlockingAcquire(ctx) {
				markCreditsBegun()
				return nil, kv.ErrReadTxLimitExceeded
			}
			if txnBegins.Add(1) == 2 {
				select {
				case <-creditsBegun:
					creditsFirst = true
				case <-time.After(time.Second):
				}
			}
			return new(commitmentRecordingTx), nil
		}}
		header := &types.Header{Number: *uint256.NewInt(1), Coinbase: common.Address{19: 1}}
		body := &types.Body{Transactions: types.Transactions{
			types.NewTransaction(0, common.Address{19: 2}, nil, 0, nil, nil),
			types.NewTransaction(1, common.Address{19: 3}, nil, 0, nil, nil),
		}}

		NewBlockReadAheader().warmBody(t.Context(), db, header, body, nil, 2)

		require.Equal(t, int64(2), txnBegins.Load(), "transaction warmup workers")
		require.False(t, creditsFirst, "the credits pass must not take a read transaction before the last transaction worker holds its own")
		select {
		case <-creditsBegun:
		default:
			t.Fatal("the credits pass must begin a read transaction")
		}
	})
}

// captureWarnings collects the warnings of the root logger, the first prefetch failure warning included.
func captureWarnings(t *testing.T) *bytes.Buffer {
	var logs bytes.Buffer
	oldHandler := log.Root().GetHandler()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlWarn, log.SyncHandler(log.StreamHandler(&logs, log.LogfmtFormat()))))
	warned := prefetchFailureWarned.Swap(false)
	t.Cleanup(func() {
		log.Root().SetHandler(oldHandler)
		prefetchFailureWarned.Store(warned)
	})
	return &logs
}

func warmCredits(t *testing.T, db kv.RoDB) {
	enableSystemCallWarmup(t)
	header := &types.Header{Number: *uint256.NewInt(1), Coinbase: common.Address{19: 1}, Difficulty: *uint256.NewInt(1)}
	NewBlockReadAheader().warmBody(t.Context(), db, header, &types.Body{}, nil, 1)
}

func TestBlockReadAheaderSkipsCreditsWithoutFreeReadTx(t *testing.T) {
	logs := captureWarnings(t)
	db := &commitmentBeginFuncDB{begin: func(context.Context) (kv.Tx, error) { return nil, kv.ErrReadTxLimitExceeded }}

	warmCredits(t, db)

	require.Positive(t, db.calls.Load(), "the credits pass must try to begin a read transaction")
	require.Empty(t, logs.String())
}

func TestBlockReadAheaderLogsCreditsErrorBesideFullReadPool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(false))
		defer func(prev bool) { mmap.BatchPrefetch = prev }(mmap.BatchPrefetch)
		mmap.BatchPrefetch = false
		logs := captureWarnings(t)
		var begins atomic.Int64
		db := &commitmentBeginFuncDB{begin: func(ctx context.Context) (kv.Tx, error) {
			if begins.Add(1) == 1 {
				return nil, kv.ErrReadTxLimitExceeded
			}
			time.Sleep(time.Second)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, errors.New("database read failed")
		}}

		warmCredits(t, db)

		require.Equal(t, int64(2), begins.Load(), "the trie and the state warmup each begin one read transaction")
		require.Regexp(t, `block credits failed.*database read failed`, logs.String())
	})
}

func TestWarmBALStateKeepsReadFailureOfASecondWorkerBesidePermitRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var begins atomic.Int64
		db := &commitmentBeginFuncDB{begin: func(ctx context.Context) (kv.Tx, error) {
			if begins.Add(1) == 1 {
				return nil, kv.ErrReadTxLimitExceeded
			}
			time.Sleep(time.Second)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, errors.New("database read failed")
		}}
		bal := threeAccountChanges()
		tasks, workers := makeBALWarmupPlan(bal, 2)

		err := NewBlockReadAheader().warmBALState(t.Context(), db, bal, tasks, balCodeWarmupNone, nil, workers)

		require.Equal(t, int64(2), begins.Load(), "each state worker begins one read transaction")
		require.EqualError(t, err, "database read failed")
	})
}

func TestWarmBodyLimitsWorkersToTransactions(t *testing.T) {
	enableSystemCallWarmup(t)
	tx := new(commitmentRecordingTx)
	var txnBegins atomic.Int64
	db := &commitmentBeginFuncDB{begin: func(ctx context.Context) (kv.Tx, error) {
		if kv.IsNonBlockingAcquire(ctx) {
			return nil, kv.ErrReadTxLimitExceeded
		}
		txnBegins.Add(1)
		return tx, nil
	}}
	txns := make(types.Transactions, 4)
	recipients := make([][]byte, len(txns))
	for i := range txns {
		recipient := common.Address{19: byte(i + 1)}
		txns[i] = types.NewTransaction(uint64(i), recipient, nil, 0, nil, nil)
		recipients[i] = recipient[:]
	}
	header := &types.Header{Number: *uint256.NewInt(1)}

	NewBlockReadAheader().warmBody(t.Context(), db, header, &types.Body{Transactions: txns}, nil, math.MaxInt)

	require.Equal(t, int64(len(txns)), txnBegins.Load(), "transaction warmup workers")
	require.Equal(t, slices.Repeat([]kv.Domain{kv.AccountsDomain}, len(txns)), tx.domains)
	require.ElementsMatch(t, recipients, tx.keys, "the warmup must read every transaction recipient once")
}

func TestBlockCredits(t *testing.T) {
	coinbase, recipient := common.Address{19: 1}, common.Address{19: 2}
	txns := types.Transactions{&types.LegacyTx{}}
	for _, test := range []struct {
		name        string
		difficulty  uint64
		txns        types.Transactions
		withdrawals types.Withdrawals
		want        []common.Address
	}{
		{name: "each account once", txns: txns, withdrawals: types.Withdrawals{{Address: recipient}, {Address: coinbase}, {Address: recipient}}, want: []common.Address{coinbase, recipient}},
		{name: "fees of a block after the merge", txns: txns, want: []common.Address{coinbase}},
		{name: "empty block after the merge", withdrawals: types.Withdrawals{{Address: recipient}}, want: []common.Address{recipient}},
		{name: "empty block before the merge", difficulty: 1, want: []common.Address{coinbase}},
		{name: "nothing to credit"},
	} {
		t.Run(test.name, func(t *testing.T) {
			header := &types.Header{Coinbase: coinbase, Difficulty: *uint256.NewInt(test.difficulty)}
			var got []common.Address
			for _, account := range blockCredits(header, &types.Body{Transactions: test.txns, Withdrawals: test.withdrawals}) {
				got = append(got, account.Address)
			}
			require.Equal(t, test.want, got)
		})
	}
}

func TestPerKeyWarmupKeepsSlotsTheBatchDidNotRead(t *testing.T) {
	bal := types.BlockAccessList{{Address: common.Address{19: 1}, StorageReads: []common.Hash{{}}}}
	warm, stripped := perKeyWarmupBAL(bal, coldState{storage: true}, true)
	require.True(t, stripped)
	require.Equal(t, balAccounts(bal), warm, "slots the batch read are dropped")
	warm, stripped = perKeyWarmupBAL(bal, coldState{storage: true}, false)
	require.False(t, stripped)
	require.Equal(t, bal, warm, "a failed storage batch leaves the slots to the per-key warmup")
	warm, stripped = perKeyWarmupBAL(bal, coldState{accounts: true}, false)
	require.False(t, stripped)
	require.Equal(t, bal, warm, "a warm storage domain keeps the slots")
}

func TestBALAccountsKeepsAccountChangesWithoutStorage(t *testing.T) {
	a1, a2 := common.Address{19: 1}, common.Address{19: 2}
	bal := types.BlockAccessList{
		{Address: a1, BalanceChanges: []*types.BalanceChange{{Index: 1}}, StorageChanges: []types.SlotChanges{{}}, StorageReads: []common.Hash{{}}},
		{Address: a2, StorageReads: []common.Hash{{}}},
	}
	got := balAccounts(bal)
	require.Equal(t, types.BlockAccessList{{Address: a1, BalanceChanges: bal[0].BalanceChanges}, {Address: a2}}, got)
	require.Len(t, bal[0].StorageChanges, 1, "the BAL itself is unchanged")
}

func TestCachePopulatingGetterSkipsKeysTheCacheHolds(t *testing.T) {
	account := accounts.SerialiseV3(&accounts.Account{Nonce: 1})
	source := &sharedCodeTemporalGetter{account: account}
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	existing, absent := common.Address{19: 1}, common.Address{19: 2}
	seedFill(stateCache, kv.AccountsDomain, existing[:], account, 5)
	seedFill(stateCache, kv.AccountsDomain, absent[:], nil, 5)
	cpg := &cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })), stepSize: 16}

	got, _, err := cpg.GetLatest(kv.AccountsDomain, existing[:], kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, account, got)
	got, _, err = cpg.GetLatest(kv.AccountsDomain, absent[:], kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Empty(t, got)
	require.Zero(t, source.accountReads, "a key an exec worker already cached must not be read again")
}

func TestCachePopulatingGetterSeedsCodeHashOnACachedAccount(t *testing.T) {
	code := []byte{0xaa, 0x01, 0x02, 0x03}
	account := accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))}
	source := &sharedCodeTemporalGetter{account: accounts.SerialiseV3(&account), code: code}
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	frontier := cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })
	cached, other := accounts.InternAddress(common.Address{19: 1}), accounts.InternAddress(common.Address{19: 2})
	otherValue := other.Value()
	seedFill(stateCache, kv.AccountsDomain, otherValue[:], source.account, 5)
	reader := state.NewReaderV3(&cachePopulatingGetter{TemporalGetter: source, view: stateCache.View(frontier), stepSize: 16})
	_, err := reader.ReadAccountCode(cached)
	require.NoError(t, err)

	_, err = reader.ReadAccountData(other)
	require.NoError(t, err)
	gotCode, err := reader.ReadAccountCode(other)
	require.NoError(t, err)
	require.Equal(t, code, gotCode)
	require.Equal(t, 1, source.codeReads, "a cached account must still map its address to the cached code")
}

func TestCachePopulatingGetterSeedsCodeHashAtReadFrontier(t *testing.T) {
	account := accounts.Account{Nonce: 1, CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0xaa, 0x01}))}
	value := accounts.SerialiseV3(&account)
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	addr := common.Address{19: 1}
	seedFill(stateCache, kv.AccountsDomain, addr[:], value, 5)
	cpg := &cachePopulatingGetter{TemporalGetter: &sharedCodeTemporalGetter{account: value}, view: stateCache.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })), stepSize: 16}
	_, _, err := cpg.GetLatest(kv.AccountsDomain, addr[:], kv.GetLatestOptions{})
	require.NoError(t, err)
	_, ok := stateCache.View(nil).GetAddrCodeHash(addr[:])
	require.True(t, ok)

	stateCache.Applier().Unwind(16)
	_, ok = stateCache.View(nil).GetAddrCodeHash(addr[:])
	require.True(t, ok, "an unwind after the observed state keeps the mapping")
	stateCache.Applier().Unwind(15)
	_, ok = stateCache.View(nil).GetAddrCodeHash(addr[:])
	require.False(t, ok, "an unwind into the observed state drops the mapping")
}

// A bounded read skips the cache, because the cached value can be newer than the bound.
func TestCachePopulatingGetterBoundedReadSkipsAVisibleEntry(t *testing.T) {
	addr := common.Address{19: 1}
	cached, historical := accounts.SerialiseV3(&accounts.Account{Nonce: 2}), accounts.SerialiseV3(&accounts.Account{Nonce: 1})
	stateCache := newTestStateCache()
	t.Cleanup(stateCache.Close)
	seedFill(stateCache, kv.AccountsDomain, addr[:], cached, 5)
	cpg := &cachePopulatingGetter{TemporalGetter: stubTemporalGetter{v: historical}, view: stateCache.View(cache.FrontierFunc(func(kv.Domain) (uint64, bool) { return 16, true })), stepSize: 16}
	got, _, err := cpg.GetLatest(kv.AccountsDomain, addr[:], kv.GetLatestOptions{}.WithMaxStep(0))
	require.NoError(t, err)
	require.Equal(t, historical, got)
}

func TestBALHexTrieWarmupsByVariant(t *testing.T) {
	require.True(t, balHexTrieWarmups(commitment.VariantParallelHexPatricia))
	require.True(t, balHexTrieWarmups(commitment.VariantHexPatriciaTrie))
	require.False(t, balHexTrieWarmups(commitment.VariantCommitmentV3))
}

func TestSendersRecoverySenderWaitsForItsTx(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		txns := types.Transactions{
			types.NewTransaction(0, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil),
			types.NewTransaction(1, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil),
		}
		r := newSendersRecovery(len(txns))
		got := make(chan accounts.Address, 1)
		go func() {
			sender, err := r.Sender(1)
			if err == nil {
				got <- sender
			}
			close(got)
		}()
		synctest.Wait()
		require.Empty(t, got)

		r.recovered(txns, 0, accounts.InternAddress(common.Address{1}))
		synctest.Wait()
		require.Empty(t, got, "a recovered tx does not release the waiters of another tx")

		want := accounts.InternAddress(common.Address{2})
		r.recovered(txns, 1, want)
		require.Equal(t, want, <-got)
		sender, ok := txns[1].GetSender()
		require.True(t, ok, "the recovery sets the sender on the tx before it releases the waiters")
		require.Equal(t, want, sender)
	})
}

func TestSendersRecoveryFailureReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newSendersRecovery(2)
		failed := make(chan error, 1)
		go func() {
			_, err := r.Sender(1)
			failed <- err
		}()
		synctest.Wait()
		require.Empty(t, failed)

		recoveryErr := errors.New("bad signature")
		r.finish(recoveryErr)
		require.ErrorIs(t, <-failed, recoveryErr)
	})
}

func TestSendersRecoverySendersAreVisibleToWaiters(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	want := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	txns := make(types.Transactions, 256)
	for i := range txns {
		txns[i], err = types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}, *signer, key)
		require.NoError(t, err)
	}
	r := StartSendersRecovery(context.Background(), nil, signer, txns)
	var wg sync.WaitGroup
	senders := make([]accounts.Address, len(txns))
	fromTx := make([]accounts.Address, len(txns))
	for i := len(txns) - 1; i >= 0; i-- {
		wg.Go(func() {
			sender, err := r.Sender(i)
			if err != nil {
				return
			}
			senders[i] = sender
			fromTx[i], _ = txns[i].GetSender()
		})
	}
	wg.Wait()
	for i := range txns {
		require.Equal(t, want, senders[i], "tx %d", i)
		require.Equal(t, want, fromTx[i], "tx %d", i)
	}
}

func TestSendersRecoverySenderReportsTheBadTx(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signed := func(nonce uint64) types.Transaction {
		txn, err := types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{Nonce: nonce, GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}, *signer, key)
		require.NoError(t, err)
		return txn
	}
	bad := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 1, GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}
	r := StartSendersRecovery(context.Background(), nil, signer, types.Transactions{signed(0), bad, signed(2)})
	_, err = r.Sender(1)
	require.ErrorIs(t, err, rules.ErrInvalidBlock)
	require.ErrorContains(t, err, bad.Hash().Hex()[2:])
}

func TestReadBlockWithSendersAcceptsTxsOfADeferredRecovery(t *testing.T) {
	bra := NewBlockReadAheader()
	header := &types.Header{Number: *uint256.NewInt(1)}
	txns := []types.Transaction{types.NewTransaction(0, common.Address{}, new(uint256.Int), 0, new(uint256.Int), nil)}
	blockHash := header.Hash()
	bra.AddHeaderAndBody(context.Background(), nil, nil, header, &types.Body{Transactions: txns})
	r := newSendersRecovery(len(txns))
	bra.DeferSenders(blockHash, r)

	_, ok := bra.ReadBlockWithSenders(blockHash)
	require.True(t, ok, "execution takes the senders from the recovery that fills them")
	require.Same(t, r, bra.DeferredSenders(blockHash))

	taken, ok := bra.TakeDeferredSenders(blockHash)
	require.True(t, ok)
	require.Same(t, r, taken)
	require.Nil(t, bra.DeferredSenders(blockHash))
}

func TestAddSendersRecoveryEvictsOnlyAFinishedRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		bra := NewBlockReadAheader()
		oldest := newSendersRecovery(1)
		bra.AddSendersRecovery(common.Hash{0}, oldest)
		for i := byte(1); i < 4; i++ {
			bra.AddSendersRecovery(common.Hash{i}, newSendersRecovery(1))
		}
		added := make(chan struct{})
		go func() {
			bra.AddSendersRecovery(common.Hash{4}, newSendersRecovery(1))
			close(added)
		}()
		synctest.Wait()
		select {
		case <-added:
			t.Fatal("a running recovery left the cache: it still sets senders on txs that the senders stage may recover again")
		default:
		}
		oldest.finish(nil)
		<-added
		_, ok := bra.TakeSendersRecovery(common.Hash{0})
		require.False(t, ok)
	})
}

func TestReadBlockWithSendersWaitsForARegisteredRecovery(t *testing.T) {
	signer := types.MakeSigner(chain.TestChainBerlinConfig, 1, 0)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	want := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	txns := make(types.Transactions, 256)
	for i := range txns {
		txns[i], err = types.SignTx(&types.LegacyTx{CommonTx: types.CommonTx{Nonce: uint64(i), GasLimit: 21_000}, GasPrice: *uint256.NewInt(1)}, *signer, key)
		require.NoError(t, err)
	}
	bra := NewBlockReadAheader()
	header := &types.Header{Number: *uint256.NewInt(1)}
	blockHash := header.Hash()
	bra.AddHeaderAndBody(context.Background(), nil, nil, header, &types.Body{Transactions: txns})
	bra.AddSendersRecovery(blockHash, StartSendersRecovery(context.Background(), nil, signer, txns))

	block, ok := bra.ReadBlockWithSenders(blockHash)
	require.True(t, ok, "a running recovery fills the senders of these txs")
	for i, txn := range block.Transactions() {
		sender, ok := txn.GetSender()
		require.True(t, ok, "tx %d", i)
		require.Equal(t, want, sender, "tx %d", i)
	}
}
