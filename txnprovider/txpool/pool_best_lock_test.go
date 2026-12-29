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

package txpool

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	mapset "github.com/deckarep/golang-set/v3"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
)

func TestBestReleasesTheLockWhenTheCallerGivesUpWaitingForABlock(t *testing.T) {
	p := &TxPool{logger: log.New()}

	// The requested block has not been seen, so the wait loop is entered, and the caller is already
	// gone by the time it checks.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := p.PeekBest(ctx, 1, &TxnsRlp{}, 1)
	require.ErrorIs(t, err, context.Canceled)

	// Returning with the lock still held blocks every later pool operation, including the block
	// updates that would have let this caller through, so nothing recovers on its own.
	require.True(t, p.lock.TryLock(), "best returned holding the pool lock")
	p.lock.Unlock()
}

func TestProvideTxnsHonorsCancellationAtCurrentHead(t *testing.T) {
	ctx, pool, _, _ := newTestPool(t)
	ctx, cancel := context.WithCancel(ctx)
	cancel()

	txns, err := pool.ProvideTxns(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, txns)
}

type provideTxnsResult struct {
	txns []types.Transaction
	err  error
}

func provideTxnsAsync(ctx context.Context, pool *TxPool, opts ...txnprovider.ProvideOption) <-chan provideTxnsResult {
	done := make(chan provideTxnsResult, 1)
	go func() {
		txns, err := pool.ProvideTxns(ctx, opts...)
		done <- provideTxnsResult{txns, err}
	}()
	return done
}

func TestSelectFlushedTransactionsWithoutDatabaseReader(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	readers := concurrent.NewSemaphore(1)
	opts := mdbx.New(dbcfg.TxPoolDB, log.New()).RoTxsLimiter(readers)
	pool.poolDB = mdbxtest.InMem(t, opts, t.TempDir()).MustOpen()
	t.Cleanup(pool.poolDB.Close)

	var slots TxnSlots
	var wantRlp [][]byte
	for nonce := range uint64(2) {
		slot := newTestSenderTxnSlot(t, sender, nonce)
		slots.Append(slot, sender[:], true)
		wantRlp = append(wantRlp, slot.Rlp)
	}
	// A local caller may supply the wire bytes without filling the size cache.
	slots.Txns[0].Size = 0
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)
	_, err = pool.flushNoFsync(ctx)
	require.NoError(t, err)
	for _, slot := range slots.Txns {
		require.Nil(t, slot.Rlp, "flush must release the in-memory encoding")
	}

	// Both callers must be able to select from the pool while all reader slots are in use.
	require.NoError(t, readers.Acquire(ctx))
	defer readers.Release()
	ctx = kv.WithNonBlockingAcquire(ctx)
	txns, err := pool.ProvideTxns(ctx, txnprovider.WithAvailableRlpSpace(len(wantRlp[0])))
	require.NoError(t, err)
	require.Equal(t, []types.Transaction{slots.Txns[0].Txn}, txns, "the second transaction exceeds the remaining byte budget")

	var pending TxnsRlp
	onTime, err := pool.PeekBest(ctx, 2, &pending, 0)
	require.NoError(t, err)
	require.True(t, onTime)
	require.Equal(t, wantRlp, pending.Txns)
	require.Equal(t, slots.Senders, pending.Senders)
	require.Equal(t, slots.IsLocal, pending.IsLocal)
}

func TestProvideTxnsInterruptsParentBlockWaitWhilePoolIsLocked(t *testing.T) {
	for _, tc := range []struct {
		name    string
		wantErr error
	}{
		{"cancel caller", context.Canceled},
		{"stop parent wait", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A waiter stuck on a mutex cannot advance synctest's clock.
			timeout := time.After(5 * time.Second)
			synctest.Test(t, func(t *testing.T) {
				_, p, _, _ := newTestPool(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				stop := make(chan struct{})
				done := provideTxnsAsync(ctx, p, txnprovider.WithParentBlockNum(1), txnprovider.WithParentBlockWaitStop(stop))
				synctest.Wait()
				p.lock.Lock()
				defer p.lock.Unlock()
				if tc.wantErr != nil {
					cancel()
				} else {
					close(stop)
				}
				select {
				case got := <-done:
					require.Empty(t, got.txns)
					require.ErrorIs(t, got.err, tc.wantErr)
				case <-timeout:
					t.Fatal("interrupted parent block wait needed the pool lock to return")
				}
			})
		})
	}
}

func TestPeekBestWakesAtRequestedBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, pool, _, _ := newTestPool(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		type result struct {
			height uint64
			onTime bool
			err    error
		}
		done := make(chan result, 2)
		for _, height := range []uint64{1, 2} {
			go func() {
				onTime, err := pool.PeekBest(ctx, 0, &TxnsRlp{}, height)
				done <- result{height, onTime, err}
			}()
		}
		synctest.Wait()
		for _, height := range []uint64{1, 2} {
			change := newBlockChangeForAccounts(common.Hash{}, 0)
			change.ChangeBatch[0].BlockHeight = height
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			synctest.Wait()
			require.Len(t, done, 1)
			require.Equal(t, result{height: height, onTime: true}, <-done)
		}
	})
}

type pauseOnErrContext struct {
	context.Context
	resume <-chan struct{}
}

func (c pauseOnErrContext) Err() error {
	<-c.resume
	return c.Context.Err()
}

func TestProvideTxnsRechecksParentAfterUnwind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, pool, _, _ := newTestPool(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		sender := common.Address{1}
		update := func(height uint64, direction remoteproto.Direction) error {
			change := newBlockChangeForAccounts(common.Hash{byte(height)}, 0, sender)
			change.ChangeBatch[0].BlockHeight = height
			change.ChangeBatch[0].Direction = direction
			return pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{})
		}
		require.NoError(t, update(1, remoteproto.Direction_FORWARD))
		var slots TxnSlots
		slots.Append(newTestSenderTxnSlot(t, sender, 0), sender[:], true)
		_, err := pool.AddLocalTxns(ctx, slots)
		require.NoError(t, err)

		// Selection checks ctx.Err after seeing the parent and before taking the pool lock.
		// Pause both builders there so the unwind makes them wait again before yielding any transactions.
		resume := make(chan struct{})
		selectionCtx := pauseOnErrContext{Context: ctx, resume: resume}
		stop := make(chan struct{})
		stopped := provideTxnsAsync(selectionCtx, pool, txnprovider.WithParentBlockNum(1), txnprovider.WithParentBlockWaitStop(stop))
		waiting := provideTxnsAsync(selectionCtx, pool, txnprovider.WithParentBlockNum(1))
		synctest.Wait()
		err = update(0, remoteproto.Direction_UNWIND)
		close(resume)
		require.NoError(t, err)
		synctest.Wait()
		close(stop)
		got := <-stopped
		require.NoError(t, got.err)
		require.Empty(t, got.txns, "stopped builder selected transactions below its requested parent")
		require.Empty(t, waiting, "selection returned before the pool reached the parent again")

		require.NoError(t, update(1, remoteproto.Direction_FORWARD))
		got = <-waiting
		require.NoError(t, got.err)
		require.Len(t, got.txns, 1)
	})
}

func TestProvideTxnsReturnsWhileTheStartupReloadHoldsTheLock(t *testing.T) {
	p := new(TxPool)
	require.False(t, p.Started())

	p.lock.Lock()
	t.Cleanup(p.lock.Unlock)

	returned := provideTxnsAsync(t.Context(), p, txnprovider.WithParentBlockNum(1))

	select {
	case got := <-returned:
		require.NoError(t, got.err)
		require.Empty(t, got.txns)
	case <-time.After(5 * time.Second):
		t.Fatal("ProvideTxns waited for the lock that the startup reload holds")
	}
}

func TestProvideTxnsReportsACancelledCallerBeforeStartup(t *testing.T) {
	p := new(TxPool)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := p.ProvideTxns(ctx, txnprovider.WithParentBlockNum(1))
	require.ErrorIs(t, err, context.Canceled)
}

func TestProvideTxnsReportsCancellationWhenTheParentBlockWaitIsAlsoStopped(t *testing.T) {
	p := &TxPool{logger: log.New()}
	p.started.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stop := make(chan struct{})
	close(stop)

	for range 100 {
		_, err := p.ProvideTxns(ctx, txnprovider.WithParentBlockNum(1), txnprovider.WithParentBlockWaitStop(stop))
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestWarmupTxnsSelectsPrivateCopiesWithinGasBudget(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	var slots TxnSlots
	for nonce := range uint64(2) {
		slots.Append(newTestSenderTxnSlot(t, sender, nonce), sender[:], true)
	}
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	txns, err := pool.WarmupTxns(ctx, common.Hash{}, 0, 150_000, 10, nil)
	require.NoError(t, err)
	require.Len(t, txns, 1, "the budget fits only one transaction's declared gas limit")
	require.Equal(t, slots.Txns[0].Txn.Hash(), txns[0].Hash())
	require.NotSame(t, slots.Txns[0].Txn, txns[0])
	gotSender, ok := txns[0].GetSender()
	require.True(t, ok)
	require.Equal(t, sender, gotSender.Value())

	pool.lock.Lock()
	defer pool.lock.Unlock()
	txns, err = pool.WarmupTxns(ctx, common.Hash{}, 0, 150_000, 10, nil)
	require.NoError(t, err)
	require.Empty(t, txns, "a pass should give up if the pool lock is busy")
}

func TestWarmupTxnsExcludesWarmHashesBeforeGasBudget(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	first := newTestSenderTxnSlot(t, sender, 0)
	var slots TxnSlots
	slots.Append(first, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	txns, err := pool.WarmupTxns(ctx, common.Hash{}, 0, 100_000, 1, nil)
	require.NoError(t, err)
	require.Len(t, txns, 1)
	seen := mapset.NewSet[[32]byte](txns[0].Hash())
	late := newTestSenderTxnSlot(t, sender, 1)
	var lateSlots TxnSlots
	lateSlots.Append(late, sender[:], true)
	reasons, err = pool.AddLocalTxns(ctx, lateSlots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	txns, err = pool.WarmupTxns(ctx, common.Hash{}, 0, 100_000, 1, seen)
	require.NoError(t, err)
	require.Len(t, txns, 1)
	require.Equal(t, late.Txn.Hash(), txns[0].Hash(), "a warm hash must not use the round's gas budget")
	require.Equal(t, 1, seen.Cardinality(), "selection must leave execution tracking to the caller")
}

func TestWarmupTxnsReturnsBlobTxnWithoutSidecar(t *testing.T) {
	ctx, pool, slot, txns := newPoolWithBlobTxn(t, "Osaka")
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)

	warmed, err := pool.WarmupTxns(ctx, common.Hash{}, 0, 30_000_000, 10, nil)
	require.NoError(t, err)
	require.Len(t, warmed, 1)
	require.Equal(t, common.Hash(slot.IDHash), warmed[0].Hash(), "the caller tracks a warm transaction by the pool id")
	require.NotSame(t, slot.Txn, warmed[0])
	require.NotEmpty(t, slot.Rlp, "the warmup must not release the wrapper")

	warmed, err = pool.WarmupTxns(ctx, common.Hash{}, 0, 30_000_000, 10, mapset.NewSet[[32]byte](slot.IDHash))
	require.NoError(t, err)
	require.Empty(t, warmed)
}

func TestWarmupTxnsFindsCandidateAfterSkippedPrefix(t *testing.T) {
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash)
	first := newTestSenderTxnSlot(t, sender, 0)
	second := newTestTxnSlot(1, 0, 1, 2, 50_000)
	second.Txn.SetSender(accounts.InternAddress(sender))
	second = encodeRemoteTxn(t, second)
	var slots TxnSlots
	slots.Append(first, sender[:], true)
	slots.Append(second, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, slots)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success, txpoolcfg.Success}, reasons)

	txns, err := pool.WarmupTxns(ctx, common.Hash{}, 0, 50_000, 1, nil)
	require.NoError(t, err)
	require.Len(t, txns, 1)
	require.Equal(t, common.Hash(second.IDHash), txns[0].Hash())

	txns, err = pool.WarmupTxns(ctx, common.Hash{}, 0, 50_000, 1, mapset.NewSet[[32]byte]())
	require.NoError(t, err)
	require.Len(t, txns, 1, "an empty seen set must still allow selection after a skipped candidate")
	require.Equal(t, common.Hash(second.IDHash), txns[0].Hash())
}
