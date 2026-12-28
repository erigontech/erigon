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

package services

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beaconevents"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/fork"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/utils/bls"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

type blockDBError struct {
	kv.RwDB
	viewErr      error
	updateErr    error
	failUpdateAt int
	views        int
	updates      int
	beforeView   func()
	beforeUpdate func()
}

func (db *blockDBError) View(ctx context.Context, f func(kv.Tx) error) error {
	db.views++
	if db.beforeView != nil {
		db.beforeView()
	}
	if db.viewErr != nil {
		return db.viewErr
	}
	return db.RwDB.View(ctx, f)
}

func (db *blockDBError) Update(ctx context.Context, f func(kv.RwTx) error) error {
	db.updates++
	if db.beforeUpdate != nil {
		db.beforeUpdate()
	}
	if db.updateErr != nil && (db.failUpdateAt == 0 || db.updates == db.failUpdateAt) {
		return db.updateErr
	}
	return db.RwDB.Update(ctx, f)
}

func TestPendingGossipRetainsCanceledDatabaseAttempt(t *testing.T) {
	for _, operation := range []string{"read", "write"} {
		t.Run(operation, func(t *testing.T) {
			api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
			service := api.(*blockService)
			processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
			service.forkchoiceStore = processing
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			db := &blockDBError{RwDB: service.db}
			if operation == "read" {
				db.beforeView = cancel
			} else {
				db.beforeUpdate = cancel
			}
			service.db = db

			err := service.ProcessMessage(ctx, nil, block)
			if operation == "write" {
				require.NoError(t, err, "an accepted block can propagate while its write is retried")
			} else {
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorIs(t, err, context.Canceled)
				require.NotErrorIs(t, err, errBlockStorage)
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			job := serviceJob(t, service, root)
			if operation == "write" {
				require.Equal(t, int32(1), processing.calls.Load())
			} else {
				require.Zero(t, processing.calls.Load())
			}

			service.processScheduledBlock(ctx, root, job, time.Now())
			require.ErrorIs(t, job.lastAttempt.err, context.Canceled)
			require.NotErrorIs(t, job.lastAttempt.err, errBlockStorage)
			require.True(t, job.retryAfter.IsZero())
			require.Zero(t, job.retryDelay)
			require.False(t, job.terminal)

			db.beforeView, db.beforeUpdate = nil, nil
			service.processScheduledBlock(t.Context(), root, job, time.Now())
			require.Equal(t, int32(1), processing.calls.Load())
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
		})
	}
}

func TestPendingGossipRetainsInitialDatabaseFailure(t *testing.T) {
	for _, tc := range []struct {
		name             string
		writeFailure     bool
		interveningError error
	}{
		{name: "read"},
		{name: "write", writeFailure: true},
		{name: "read with missing data", interveningError: forkchoice.ErrEIP4844DataNotAvailable},
		{name: "read with missing segment", interveningError: forkchoice.ErrMissingSegment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
			service := api.(*blockService)
			processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
			service.forkchoiceStore = processing
			failure := errors.New("database unavailable")
			service.emitter = beaconevents.NewEventEmitter()
			indicesChanged := service.emitter.BlockIndicesChanged()
			db := &blockDBError{RwDB: service.db}
			if tc.writeFailure {
				db.updateErr = failure
			} else {
				db.viewErr = failure
			}
			service.db = db

			err := service.ProcessMessage(t.Context(), nil, block)
			if tc.writeFailure {
				require.NoError(t, err, "an accepted block can propagate while its write is retried")
			} else {
				require.ErrorIs(t, err, ErrIgnore)
				require.ErrorIs(t, err, failure)
			}
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			job := serviceJob(t, service, root)
			if tc.writeFailure {
				require.Equal(t, int32(1), processing.calls.Load())
			} else {
				require.Zero(t, processing.calls.Load())
			}

			now := time.Now()
			service.processScheduledBlock(t.Context(), root, job, now)
			require.ErrorIs(t, job.lastAttempt.err, failure)
			require.ErrorIs(t, job.lastAttempt.err, errBlockStorage)
			if tc.interveningError != nil {
				db.viewErr = nil
				processing.err = tc.interveningError
				service.processScheduledBlock(t.Context(), root, job, now)
				require.ErrorIs(t, job.lastAttempt.err, tc.interveningError)
				processing.err = nil
				now = now.Add(blockRetryMaxDelay)
			}
			select {
			case <-indicesChanged:
				t.Fatal("failed writes must not notify index readers")
			default:
			}
			db.viewErr, db.updateErr = nil, nil
			callsBefore := processing.calls.Load()
			service.processScheduledBlock(t.Context(), root, job, now)
			require.NoError(t, job.lastAttempt.err)
			select {
			case <-indicesChanged:
			default:
				t.Fatal("the successful retry must notify index readers")
			}
			if tc.writeFailure {
				require.Equal(t, callsBefore, processing.calls.Load())
			} else {
				require.Equal(t, callsBefore+1, processing.calls.Load())
			}
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
		})
	}
}

func TestPendingGossipBlockLeavesHighestFinalizedToForkChoice(t *testing.T) {
	api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
	fcu.FinalizedSlotVal = 64
	service := api.(*blockService)
	processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
	service.forkchoiceStore = processing
	db := &blockDBError{RwDB: service.db}
	service.db = db
	service.emitter = beaconevents.NewEventEmitter()
	indicesChanged := service.emitter.BlockIndicesChanged()

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	select {
	case <-indicesChanged:
	default:
		t.Fatal("the committed block indices must notify readers")
	}
	require.Equal(t, int32(1), processing.calls.Load())
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		highestFinalized, err := beacon_indicies.ReadHighestFinalized(tx)
		require.NoError(t, err)
		require.Zero(t, highestFinalized, "only the transaction that writes the canonical index may advance the finalized slot")
		return nil
	}))
	require.Equal(t, 1, db.updates)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
}

func TestPendingGossipRetriesAcceptedScheduledBlockAfterExpiry(t *testing.T) {
	api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
	service := api.(*blockService)
	processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
	service.forkchoiceStore = processing
	failure := errors.New("database unavailable")
	db := &blockDBError{RwDB: service.db, updateErr: failure}
	service.db = db

	service.ScheduleBlockForLaterProcessing(block)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	job := serviceJob(t, service, root)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.ErrorIs(t, job.lastAttempt.err, errBlockStorage)
	require.ErrorIs(t, job.lastAttempt.err, failure)
	_, accepted := processing.GetHeader(root)
	require.True(t, accepted)

	processing.headers.Delete(common.Hash(root))
	_, accepted = processing.GetHeader(root)
	require.False(t, accepted, "the retry must run without the accepted header")

	db.updateErr = nil
	service.processScheduledBlock(t.Context(), root, job, job.creationTime.Add(blockJobExpiry+time.Second))

	require.NoError(t, job.lastAttempt.err)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		require.NoError(t, err)
		require.NotNil(t, slot, "an accepted block must still be persisted after the validation retry window")
		require.Equal(t, block.Block.Slot, *slot)
		storedRoot, err := beacon_indicies.ReadBlockRootByStateRoot(tx, block.Block.StateRoot)
		require.NoError(t, err)
		require.Equal(t, common.Hash(root), storedRoot)
		return nil
	}))
	require.Equal(t, int32(1), processing.calls.Load(), "storage recovery must not reimport the block")
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
}

func TestPendingGossipWriteKeepsAcceptedBlockOnJobReuse(t *testing.T) {
	api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
	service := api.(*blockService)
	service.forkchoiceStore = &onBlockErrorStore{ForkChoiceStorage: fcu}
	db := &blockDBError{RwDB: service.db, updateErr: errors.New("database unavailable")}
	service.db = db
	deferred := *block
	deferred.Signature[0] ^= 1
	job := scheduleOrphan(t, service, &deferred)

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.Same(t, job, serviceJob(t, service, root))
	db.updateErr = nil
	service.processScheduledBlock(t.Context(), root, job, job.creationTime.Add(blockJobExpiry+time.Second))

	require.NoError(t, job.lastAttempt.err)
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		header, _, err := beacon_indicies.ReadSignedHeaderByBlockRoot(tx, root)
		require.NoError(t, err)
		require.NotNil(t, header)
		require.Equal(t, block.Signature, header.Signature, "retry the accepted copy, not an earlier unvalidated copy with the same block root")
		return nil
	}))
}

func TestPendingGossipWriteSurvivesStoreCompletion(t *testing.T) {
	for _, tc := range []struct {
		name     string
		storeErr error
	}{
		{name: "callback succeeds"},
		{name: "callback rejects block", storeErr: forkchoice.ErrBlockInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
			service := api.(*blockService)
			processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
			service.forkchoiceStore = processing
			db := &blockDBError{RwDB: service.db, updateErr: errors.New("database unavailable")}
			service.db = db
			calls := 0
			service.SchedulePublishedBlockForLaterProcessing(block, func(ctx context.Context) error {
				calls++
				if calls == 1 {
					require.NoError(t, service.ProcessMessage(ctx, nil, block))
				}
				return tc.storeErr
			})
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			job := serviceJob(t, service, root)
			service.processScheduledBlock(t.Context(), root, job, time.Now())
			require.Same(t, job, serviceJob(t, service, root), "a running callback must not discard a new storage retry")

			db.updateErr = nil
			service.processScheduledBlock(t.Context(), root, job, job.creationTime.Add(blockJobExpiry+time.Second))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
				require.NoError(t, err)
				require.NotNil(t, slot)
				return nil
			}))
			require.Equal(t, int32(1), processing.calls.Load())
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
		})
	}
}

func TestPublishedBlockRetainsAcceptedWriteAfterExpiry(t *testing.T) {
	api, block, fcu, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
	service := api.(*blockService)
	processing := &onBlockErrorStore{ForkChoiceStorage: fcu}
	service.forkchoiceStore = processing
	failure := errors.New("database unavailable")
	db := &blockDBError{RwDB: service.db, updateErr: failure}
	service.db = db
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	handle := service.SchedulePublishedBlockForLaterProcessing(block, func(ctx context.Context) error {
		if _, known := processing.GetHeader(root); !known {
			if err := processing.OnBlock(ctx, block, true, true, false); err != nil {
				return err
			}
		}
		if err := db.Update(ctx, func(tx kv.RwTx) error {
			return beacon_indicies.WriteBeaconBlockAndIndicies(tx, block, false)
		}); err != nil {
			return &AcceptedBlockWriteError{Block: block, Err: err}
		}
		return nil
	})
	job := serviceJob(t, service, root)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.ErrorIs(t, job.lastAttempt.err, failure)
	require.ErrorIs(t, job.lastAttempt.err, errBlockStorage)
	_, accepted := processing.GetHeader(root)
	require.True(t, accepted)

	now := job.creationTime.Add(blockJobExpiry + time.Second)
	service.processScheduledBlock(t.Context(), root, job, now)
	require.False(t, job.terminal, "an accepted block's write must survive job expiry")
	require.ErrorIs(t, job.lastAttempt.err, failure)

	db.updateErr = nil
	service.processScheduledBlock(t.Context(), root, job, now.Add(time.Second))
	require.True(t, job.terminal)
	require.NoError(t, handle.Wait(t.Context()))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		require.NoError(t, err)
		require.NotNil(t, slot)
		require.Equal(t, block.Block.Slot, *slot)
		return nil
	}))
	require.Equal(t, int32(1), processing.calls.Load())
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
}

type blockWriteOutageDB struct {
	kv.RwDB
	failing  atomic.Bool
	attempts atomic.Int32
}

func (db *blockWriteOutageDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	db.attempts.Add(1)
	if db.failing.Load() {
		return errors.New("database unavailable")
	}
	return db.RwDB.Update(ctx, f)
}

func TestBlockServiceSharesStorageBackoffAcrossPendingWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &blockWriteOutageDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		db.failing.Store(true)
		service := &blockService{db: db, forkchoiceStore: mock_services.NewForkChoiceStorageMock(t), gossipImportTimeout: time.Minute}
		var roots [][32]byte
		for slot := uint64(1); slot <= 8; slot++ {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			block.Block.Slot = slot
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			roots = append(roots, root)
			service.scheduleBlockForLaterProcessing(block, nil, false, true)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(1), db.attempts.Load(), "one failed write must delay all queued storage retries")

		outageEnd := time.Now().Add(2 * blockJobExpiry)
		for _, delay := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 2 * time.Second} {
			attempts := db.attempts.Load()
			time.Sleep(delay - blockJobsIntervalTick)
			synctest.Wait()
			require.Equal(t, attempts, db.attempts.Load(), "all jobs must share the retry deadline")
			time.Sleep(blockJobsIntervalTick)
			synctest.Wait()
			require.Equal(t, attempts+1, db.attempts.Load())
		}
		time.Sleep(time.Until(outageEnd))
		synctest.Wait()
		require.LessOrEqual(t, db.attempts.Load(), int32(35), "retry work must not grow with the number of retained blocks")
		for _, root := range roots {
			job := serviceJob(t, service, root)
			job.mu.Lock()
			pending := job.pendingBlockWrite
			job.mu.Unlock()
			require.NotNil(t, pending)
		}

		db.failing.Store(false)
		time.Sleep(blockRetryMaxDelay + blockJobsIntervalTick)
		synctest.Wait()
		for _, root := range roots {
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
				require.NoError(t, err)
				require.NotNil(t, slot)
				return nil
			}))
		}
	})
}

func TestBlockServiceExpiresJobsDuringStorageFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &blockWriteOutageDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		db.failing.Store(true)
		service := &blockService{db: db, forkchoiceStore: mock_services.NewForkChoiceStorageMock(t), gossipImportTimeout: time.Minute}
		handles := make(map[[32]byte]PublishedBlockJob)
		for slot := uint64(1); slot <= 8; slot++ {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			block.Block.Slot = slot
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			handles[root] = service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				return forkchoice.ErrNewPayloadNoStatus
			})
		}
		var pendingRoot [32]byte
		// Expiry must not depend on a job's position in the scan.
		service.blocksScheduledForLaterExecution.Range(func(key, value any) bool {
			pendingRoot = key.([32]byte)
			job := value.(*blockJob)
			job.pendingBlockWrite = job.block
			return false
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		time.Sleep(blockJobExpiry + blockRetryMaxDelay + blockJobsIntervalTick)
		synctest.Wait()
		waitCtx, stop := context.WithTimeout(t.Context(), blockJobsIntervalTick)
		defer stop()
		for root, handle := range handles {
			if root == pendingRoot {
				continue
			}
			require.ErrorIs(t, handle.Wait(waitCtx), ErrPublishedBlockJobExpired,
				"a pending write must not keep unrelated jobs past their expiry")
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
		}
		_, retained := service.blocksScheduledForLaterExecution.Load(pendingRoot)
		require.True(t, retained, "the accepted block must still wait for storage recovery")
	})
}

func TestPublishedBlockJobBacksOffExecutionFailures(t *testing.T) {
	for _, tc := range []struct {
		name             string
		interveningError error
	}{
		{name: "consecutive failures"},
		{name: "interleaved with missing data", interveningError: forkchoice.ErrEIP4844DataNotAvailable},
		{name: "interleaved with missing segment", interveningError: forkchoice.ErrMissingSegment},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := &blockService{forkchoiceStore: mock_services.NewForkChoiceStorageMock(t), gossipImportTimeout: time.Minute}
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			calls := 0
			retryError := fmt.Errorf("execution failure: %w", forkchoice.ErrNewPayloadNoStatus)
			failure := retryError
			handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				calls++
				return failure
			})
			job := serviceJob(t, service, root)
			now := time.Now()
			for _, delay := range []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 2 * time.Second} {
				callsBefore := calls
				started := time.Now()
				service.processScheduledBlock(t.Context(), root, job, now)
				require.Equal(t, callsBefore+1, calls)
				require.False(t, job.retryAfter.Before(started.Add(delay)), "backoff must start after the failed attempt")
				require.False(t, job.retryAfter.After(time.Now().Add(delay)))
				service.processScheduledBlock(t.Context(), root, job, job.retryAfter.Add(-time.Nanosecond))
				require.Equal(t, callsBefore+1, calls, "a local failure must delay the next retry")
				now = job.retryAfter
				if tc.interveningError != nil {
					failure = tc.interveningError
					service.processScheduledBlock(t.Context(), root, job, now)
					require.Equal(t, callsBefore+2, calls)
					failure = retryError
				}
			}
			callsBefore := calls
			failure = nil
			service.processScheduledBlock(t.Context(), root, job, now)
			require.Equal(t, callsBefore+1, calls)
			require.True(t, job.terminal)
			require.NoError(t, handle.Wait(t.Context()))
			_, queued := service.blocksScheduledForLaterExecution.Load(root)
			require.False(t, queued)
		})
	}
}

func TestPublishedBlockJobUpgradeResetsExecutionBackoff(t *testing.T) {
	for _, previousStore := range []string{"block-only", "published"} {
		t.Run(previousStore, func(t *testing.T) {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			fcu := mock_services.NewForkChoiceStorageMock(t)
			fcu.OnBlockErr = forkchoice.ErrNewPayloadNoStatus
			service := &blockService{db: mdbxtest.NewTestDB(t, dbcfg.ChainDB), forkchoiceStore: fcu, gossipImportTimeout: time.Minute}
			if previousStore == "block-only" {
				service.ScheduleBlockForLaterProcessing(block)
			} else {
				service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
					return forkchoice.ErrNewPayloadNoStatus
				})
			}
			job := serviceJob(t, service, root)
			beforeBackoff := time.Now()
			service.processScheduledBlock(t.Context(), root, job, beforeBackoff)
			require.ErrorIs(t, job.lastAttempt.err, forkchoice.ErrNewPayloadNoStatus)
			require.True(t, job.retryAfter.After(beforeBackoff))
			require.Equal(t, blockRetryInitialDelay, job.retryDelay)

			calls := 0
			failure := forkchoice.ErrNewPayloadNoStatus
			handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				calls++
				return failure
			})
			service.processScheduledBlock(t.Context(), root, job, beforeBackoff)
			require.Equal(t, 1, calls, "a new store generation must not inherit the old retry deadline")
			require.Equal(t, blockRetryInitialDelay, job.retryDelay, "a new store generation must start a fresh backoff sequence")

			failure = nil
			service.processScheduledBlock(t.Context(), root, job, job.retryAfter)
			require.Equal(t, 2, calls)
			require.True(t, job.terminal)
			require.NoError(t, handle.Wait(t.Context()))
		})
	}
}

func TestPublishedBlockJobBackoffDoesNotExtendExpiry(t *testing.T) {
	service := &blockService{forkchoiceStore: mock_services.NewForkChoiceStorageMock(t), gossipImportTimeout: time.Minute}
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	calls := 0
	handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
		calls++
		return forkchoice.ErrNewPayloadNoStatus
	})
	job := serviceJob(t, service, root)
	expiresAt := time.Now()
	job.creationTime = expiresAt.Add(-blockJobExpiry)
	service.processScheduledBlock(t.Context(), root, job, expiresAt)
	require.Equal(t, 1, calls)
	require.True(t, job.retryAfter.After(expiresAt))

	service.processScheduledBlock(t.Context(), root, job, expiresAt.Add(time.Nanosecond))
	require.Equal(t, 1, calls, "expiry must not trigger an extra attempt or wait for backoff")
	require.True(t, job.terminal)
	require.ErrorIs(t, handle.Wait(t.Context()), ErrPublishedBlockJobExpired)
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
}

func newWakeTestService(t *testing.T) *blockService {
	return newBlockService(nil, mock_services.NewForkChoiceStorageMock(t), nil, nil, &clparams.MainnetBeaconConfig, nil)
}

func wakeTestBlock(t *testing.T, slot uint64) (*cltypes.SignedBeaconBlock, [32]byte) {
	t.Helper()
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = slot
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return block, root
}

func TestPublishedBlockWakeProcessesBeforeTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		start := time.Now()

		block, root := wakeTestBlock(t, 1)
		var stores atomic.Int32
		handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
			stores.Add(1)
			return nil
		})
		synctest.Wait()

		require.Equal(t, int32(1), stores.Load(), "a published block must not wait for the ticker")
		require.Equal(t, start, time.Now())
		_, queued := service.blocksScheduledForLaterExecution.Load(root)
		require.False(t, queued)
		require.NoError(t, handle.Wait(t.Context()))

		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(1), stores.Load())
	})
}

func TestPublishedBlockWakeIgnoresCompletedJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		block, root := wakeTestBlock(t, 1)
		var stores atomic.Int32
		handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
			stores.Add(1)
			return nil
		})
		service.processScheduledBlock(t.Context(), root, serviceJob(t, service, root), time.Now())
		_, queued := service.blocksScheduledForLaterExecution.Load(root)
		require.False(t, queued)
		require.Equal(t, int32(1), stores.Load())

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()

		require.Equal(t, int32(1), stores.Load(), "a wake for a completed job must not run its store again")
		require.NoError(t, handle.Wait(t.Context()))
	})
}

func TestPublishedBlockWakeCoalescesSameRoot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		block, _ := wakeTestBlock(t, 1)
		var stores atomic.Int32
		for range 8 {
			service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				stores.Add(1)
				return errors.New("transient")
			})
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()

		require.Equal(t, int32(1), stores.Load(), "wakes for one root must run its store once")

		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(2), stores.Load(), "the ticker must keep retrying queued jobs")
	})
}

func TestPublishedBlockWakeHonoursStorageBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &blockWriteOutageDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		db.failing.Store(true)
		service := newBlockService(db, mock_services.NewForkChoiceStorageMock(t), nil, nil, &clparams.MainnetBeaconConfig, nil)
		pending, _ := wakeTestBlock(t, 1)
		service.scheduleBlockForLaterProcessing(pending, nil, false, true)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(1), db.attempts.Load())
		failedAt := time.Now()
		db.failing.Store(false)

		block, root := wakeTestBlock(t, 2)
		var stores atomic.Int32
		handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
			stores.Add(1)
			return nil
		})
		synctest.Wait()
		require.Zero(t, stores.Load(), "a published block must wait for the storage retry backoff")
		require.Equal(t, failedAt, time.Now())

		time.Sleep(blockRetryInitialDelay - time.Nanosecond)
		synctest.Wait()
		require.Zero(t, stores.Load())

		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(1), stores.Load())
		require.NoError(t, handle.Wait(t.Context()))
		_, queued := service.blocksScheduledForLaterExecution.Load(root)
		require.False(t, queued)
	})
}

func newAcceptedWriteOutageService(t *testing.T) (*blockService, *blockWriteOutageDB) {
	db := &blockWriteOutageDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
	db.failing.Store(true)
	return newBlockService(db, mock_services.NewForkChoiceStorageMock(t), nil, nil, &clparams.MainnetBeaconConfig, nil), db
}

func acceptedWriteFailure(block *cltypes.SignedBeaconBlock) func(context.Context) error {
	return func(context.Context) error {
		return &AcceptedBlockWriteError{Block: block, Err: errors.New("database unavailable")}
	}
}

func TestPublishedBlockWakeBacksOffAfterAcceptedWriteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, db := newAcceptedWriteOutageService(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()

		block, root := wakeTestBlock(t, 1)
		service.SchedulePublishedBlockForLaterProcessing(block, acceptedWriteFailure(block))
		synctest.Wait()
		job := serviceJob(t, service, root)
		job.mu.Lock()
		pending := job.pendingBlockWrite
		job.mu.Unlock()
		require.NotNil(t, pending, "the wake must run the store and keep the accepted block's write pending")

		time.Sleep(blockRetryInitialDelay - time.Nanosecond)
		synctest.Wait()
		require.Zero(t, db.attempts.Load(), "a storage failure in a wake must delay the pending write like a ticker failure")

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, int32(1), db.attempts.Load())
	})
}

func TestPublishedBlockWakeSuccessResetsStorageBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, db := newAcceptedWriteOutageService(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		start := time.Now()

		// Both wakes run between ticks, so only the wake path can touch the backoff.
		time.Sleep(blockJobsIntervalTick / 5)
		failing, _ := wakeTestBlock(t, 1)
		service.SchedulePublishedBlockForLaterProcessing(failing, acceptedWriteFailure(failing))
		synctest.Wait()

		time.Sleep(blockRetryInitialDelay + blockJobsIntervalTick/5)
		synctest.Wait()
		healthy, _ := wakeTestBlock(t, 2)
		handle := service.SchedulePublishedBlockForLaterProcessing(healthy, func(context.Context) error { return nil })
		synctest.Wait()
		require.NoError(t, handle.Wait(t.Context()))
		require.Zero(t, db.attempts.Load())

		time.Sleep(time.Until(start.Add(blockRetryInitialDelay + blockJobsIntervalTick)))
		synctest.Wait()
		require.Equal(t, int32(1), db.attempts.Load(), "the pending write retries on the first tick after the backoff")

		time.Sleep(blockRetryInitialDelay - time.Nanosecond)
		synctest.Wait()
		require.Equal(t, int32(1), db.attempts.Load())
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Equal(t, int32(2), db.attempts.Load(), "a successful wake must restart the delay from its initial value")
	})
}

func TestPublishedBlockWakeRunsNewerStoreGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		start := time.Now()

		block, _ := wakeTestBlock(t, 1)
		release := make(chan struct{})
		releaseFirst := sync.OnceFunc(func() { close(release) })
		t.Cleanup(releaseFirst)
		var firstStores, secondStores atomic.Int32
		first := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
			firstStores.Add(1)
			<-release
			return nil
		})
		synctest.Wait()
		require.Equal(t, int32(1), firstStores.Load())
		second := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
			secondStores.Add(1)
			return nil
		})
		synctest.Wait()
		require.Zero(t, secondStores.Load())

		releaseFirst()
		synctest.Wait()

		require.Equal(t, int32(1), secondStores.Load(), "the newer store generation must not wait for the ticker")
		require.Equal(t, start, time.Now())
		require.NoError(t, first.Wait(t.Context()))
		require.NoError(t, second.Wait(t.Context()))
	})
}

func TestPublishedBlockWakeNeverBlocksScheduling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		var handles []PublishedBlockJob
		for slot := range uint64(cap(service.publishedBlockScheduled) + 1) {
			block, _ := wakeTestBlock(t, slot)
			handles = append(handles, service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error { return nil }))
		}

		service.stopPublishedBlockJobs()

		for _, handle := range handles {
			require.ErrorIs(t, handle.Wait(t.Context()), ErrPublishedBlockJobStopped)
		}
		block, _ := wakeTestBlock(t, uint64(len(handles)))
		late := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error { return nil })
		require.ErrorIs(t, late.Wait(t.Context()), ErrPublishedBlockJobStopped)
	})
}

func TestPublishedBlockWakeOverflowFallsBackToTicker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := newWakeTestService(t)
		const overflow = 4
		wakes := cap(service.publishedBlockScheduled)
		var stores atomic.Int32
		var handles []PublishedBlockJob
		for slot := range uint64(wakes + overflow) {
			block, _ := wakeTestBlock(t, slot)
			handles = append(handles, service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				stores.Add(1)
				return nil
			}))
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()

		require.Equal(t, int32(wakes), stores.Load(), "only the retained wakes run before the ticker")

		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		require.Equal(t, int32(wakes+overflow), stores.Load())
		for _, handle := range handles {
			require.NoError(t, handle.Wait(t.Context()))
		}
	})
}

type readOutageDB struct {
	kv.RwDB
	failing  atomic.Bool
	attempts atomic.Int32
}

func (db *readOutageDB) View(ctx context.Context, f func(kv.Tx) error) error {
	db.attempts.Add(1)
	if db.failing.Load() {
		return errors.New("database unavailable")
	}
	return db.RwDB.View(ctx, f)
}

func TestStorageBackoffGrowsOncePerOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := &readOutageDB{RwDB: mdbxtest.NewTestDB(t, dbcfg.ChainDB)}
		db.failing.Store(true)
		service := &blockService{db: db, forkchoiceStore: mock_services.NewForkChoiceStorageMock(t), gossipImportTimeout: time.Minute}
		for slot := uint64(1); slot <= maxConcurrentGossipBlockImports; slot++ {
			block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
			block.Block.Slot = slot
			service.scheduleBlockForLaterProcessing(block, nil, true, false)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		synctest.Wait()
		time.Sleep(blockJobsIntervalTick)
		synctest.Wait()
		first := db.attempts.Load()
		start := time.Now()
		db.failing.Store(false)
		for db.attempts.Load() == first && time.Since(start) < 10*time.Second {
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
		}
		elapsed := time.Since(start)
		require.GreaterOrEqual(t, elapsed, blockRetryInitialDelay)
		require.LessOrEqual(t, elapsed, blockRetryInitialDelay+blockJobsIntervalTick)
	})
}

type signOrphanFunc func(slot, proposer uint64, parent byte) *cltypes.SignedBeaconBlock

// newGossipOrphanFixture adds validators 1..proposers, each with its own key. signOrphan signs a block of slot for
// proposer whose parent is unknown. expect makes proposer the expected proposer of slot in the head state's lookahead;
// the fixture's own validator 0 is the expected proposer of every other slot.
func newGossipOrphanFixture(t *testing.T, proposers int) (service *blockService, template *cltypes.SignedBeaconBlock, signOrphan signOrphanFunc, expect func(slot, proposer uint64)) {
	t.Helper()
	api, template, fcu, _, _ := newGloasGossipValidationFixture(t, nil)
	service = api.(*blockService)
	cfg := service.beaconCfg
	headState := fcu.StateAtBlockRootVal[template.Block.ParentRoot]
	keys := make([]*bls.PrivateKey, proposers+1)
	for i := 1; i <= proposers; i++ {
		privateKey, err := bls.GenerateKey()
		require.NoError(t, err)
		keys[i] = privateKey
		var publicKey [48]byte
		copy(publicKey[:], bls.CompressPublicKey(privateKey.PublicKey()))
		validator := solid.NewValidator()
		validator.SetPublicKey(publicKey)
		validator.SetExitEpoch(cfg.FarFutureEpoch)
		validator.SetEffectiveBalance(cfg.MaxEffectiveBalance)
		require.NoError(t, headState.AddValidator(validator, cfg.MaxEffectiveBalance))
	}
	require.NoError(t, service.syncedData.OnHeadState(headState))
	domain, err := headState.GetDomain(cfg.DomainBeaconProposer, template.Block.Slot/cfg.SlotsPerEpoch)
	require.NoError(t, err)
	signOrphan = func(slot, proposer uint64, parent byte) *cltypes.SignedBeaconBlock {
		block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
		block.Block.Slot = slot
		block.Block.ProposerIndex = proposer
		block.Block.ParentRoot = common.Hash{0xff, byte(proposer), parent}
		signingRoot, err := fork.ComputeSigningRoot(block.Block, domain)
		require.NoError(t, err)
		copy(block.Signature[:], keys[proposer].Sign(signingRoot[:]).Bytes())
		return block
	}
	expect = func(slot, proposer uint64) {
		epochs := slot/cfg.SlotsPerEpoch - headState.Slot()/cfg.SlotsPerEpoch
		headState.GetProposerLookahead().Set(int(epochs*cfg.SlotsPerEpoch+slot%cfg.SlotsPerEpoch), proposer)
		require.NoError(t, service.syncedData.OnHeadState(headState))
	}
	return service, template, signOrphan, expect
}

func requireOrphanIgnored(t *testing.T, err error) {
	t.Helper()
	require.ErrorIs(t, err, ErrIgnore)
	require.ErrorContains(t, err, "parent header not found")
}

func isScheduled(t *testing.T, service *blockService, block *cltypes.SignedBeaconBlock) bool {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, ok := service.blocksScheduledForLaterExecution.Load(root)
	return ok
}

// fillGossipQueue queues maxQueuedGossipBlocks orphans of slot from proposers 1.., oldest first.
func fillGossipQueue(t *testing.T, service *blockService, slot uint64, signOrphan signOrphanFunc) []*cltypes.SignedBeaconBlock {
	t.Helper()
	scheduled := scheduledBlockCount(t, service)
	var queued []*cltypes.SignedBeaconBlock
	for proposer := uint64(1); proposer <= maxQueuedGossipBlocks/maxQueuedGossipBlocksPerProposer; proposer++ {
		for parent := range maxQueuedGossipBlocksPerProposer {
			block := signOrphan(slot, proposer, byte(parent))
			requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
			queued = append(queued, block)
		}
	}
	require.Equal(t, scheduled+maxQueuedGossipBlocks, scheduledBlockCount(t, service))
	return queued
}

func TestGossipBlocksWaitingForParentAreBounded(t *testing.T) {
	const proposers = 2 * maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers)

	sendOrphans := func(firstProposer, lastProposer int) {
		const perProposer = 2 * maxQueuedGossipBlocksPerProposer
		errs := make([]error, (lastProposer-firstProposer+1)*perProposer)
		var wg sync.WaitGroup
		for i := range errs {
			block := signOrphan(template.Block.Slot, uint64(firstProposer+i/perProposer), byte(i))
			wg.Go(func() { errs[i] = service.ProcessMessage(t.Context(), nil, block) })
		}
		wg.Wait()
		for _, err := range errs {
			requireOrphanIgnored(t, err)
		}
	}

	sendOrphans(1, 1)
	require.Equal(t, maxQueuedGossipBlocksPerProposer, scheduledBlockCount(t, service), "one proposer must not fill the queue")

	sendOrphans(2, proposers)
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	service.ScheduleBlockForLaterProcessing(template)
	require.Equal(t, maxQueuedGossipBlocks+1, scheduledBlockCount(t, service), "a full gossip queue must not drop other scheduled blocks")

	service.blocksScheduledForLaterExecution.Range(func(key, value any) bool {
		service.processScheduledBlock(t.Context(), key.([32]byte), value.(*blockJob), time.Now().Add(blockJobExpiry+time.Second))
		return true
	})
	require.Zero(t, scheduledBlockCount(t, service))
	sendOrphans(1, 1)
	require.Equal(t, maxQueuedGossipBlocksPerProposer, scheduledBlockCount(t, service), "expired blocks must free their place")
}

func TestGossipQueueAdmissionIsSerialized(t *testing.T) {
	service, template, _, _ := newGossipOrphanFixture(t, 0)
	cfg := service.beaconCfg
	const rounds = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for round := range uint64(rounds) {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range 128 {
			block := cltypes.NewSignedBeaconBlock(cfg, clparams.GloasVersion)
			block.Block.Slot = template.Block.Slot
			block.Block.ProposerIndex = 1000 + round
			block.Block.ParentRoot = common.Hash{0xfe, byte(round), byte(i)}
			wg.Go(func() {
				<-start
				service.queueGossipBlock(block, proposerUnchecked)
			})
		}
		close(start)
		wg.Wait()
		require.Equal(t, int(round+1)*maxQueuedGossipBlocksPerProposer, scheduledBlockCount(t, service))
	}
}

func TestFullGossipQueueGivesPlaceToLookaheadProposer(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers+2)
	slot := template.Block.Slot
	expect(slot+1, proposers+1)
	queued := fillGossipQueue(t, service, slot, signOrphan)

	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, queued[len(queued)-1]))
	unexpected := signOrphan(slot, proposers+2, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, unexpected))
	require.False(t, isScheduled(t, service, unexpected), "a full queue must not take a block of a proposer that is not expected")
	for _, block := range queued {
		require.True(t, isScheduled(t, service, block), "a repeated or unexpected block must not evict another one")
	}

	expected := signOrphan(slot+1, proposers+1, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, expected))
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
	require.True(t, isScheduled(t, service, expected), "a full queue must take a block of the proposer in the head state's lookahead")
	require.False(t, isScheduled(t, service, queued[0]), "the oldest block without priority must give its place")

	for i := range 200 {
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(slot, uint64(1+i%proposers), byte(2+i))))
	}
	require.True(t, isScheduled(t, service, expected), "blocks without priority must not evict a block with priority")
}

// fillGossipQueueWithLookaheadProposers queues orphans of proposers 1..count, each the head lookahead proposer of
// slot+proposer, oldest first.
func fillGossipQueueWithLookaheadProposers(t *testing.T, service *blockService, slot, count uint64, signOrphan signOrphanFunc, expect func(slot, proposer uint64)) []*cltypes.SignedBeaconBlock {
	t.Helper()
	var queued []*cltypes.SignedBeaconBlock
	for proposer := uint64(1); proposer <= count; proposer++ {
		expect(slot+proposer, proposer)
		for parent := range maxQueuedGossipBlocksPerProposer {
			block := signOrphan(slot+proposer, proposer, byte(parent))
			requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
			queued = append(queued, block)
		}
	}
	return queued
}

// publishHeadLookahead publishes a copy of parentState whose lookahead names proposer for slot, so the head lookahead
// and the parent state disagree.
func publishHeadLookahead(t *testing.T, service *blockService, parentState *state.CachingBeaconState, slot, proposer uint64) {
	t.Helper()
	headState, err := parentState.Copy()
	require.NoError(t, err)
	cfg := service.beaconCfg
	epochs := slot/cfg.SlotsPerEpoch - headState.Slot()/cfg.SlotsPerEpoch
	headState.GetProposerLookahead().Set(int(epochs*cfg.SlotsPerEpoch+slot%cfg.SlotsPerEpoch), proposer)
	require.NoError(t, service.syncedData.OnHeadState(headState))
}

func TestFullGossipQueueGivesPlaceToExpectedProposerOfUnverifiedParentPayload(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for _, tc := range []struct {
		name           string
		lookaheadQueue bool
	}{
		{name: "queue of unchecked proposers"},
		{name: "queue of lookahead proposers", lookaheadQueue: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, child, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
			slot := child.Block.Slot
			var queued []*cltypes.SignedBeaconBlock
			if tc.lookaheadQueue {
				queued = fillGossipQueueWithLookaheadProposers(t, service, slot, proposers, signOrphan, expect)
			} else {
				queued = fillGossipQueue(t, service, slot, signOrphan)
			}
			require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
			parentState := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock).StateAtBlockRootVal[child.Block.ParentRoot]
			publishHeadLookahead(t, service, parentState, slot, proposers+1)

			err := service.ProcessMessage(t.Context(), nil, child)
			require.ErrorIs(t, err, ErrIgnore)
			require.ErrorContains(t, err, "parent payload is not verified")
			require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
			require.True(t, isScheduled(t, service, child), "a full queue must take a block whose proposer the parent state confirmed")
			require.False(t, isScheduled(t, service, queued[0]), "the oldest block without a confirmed proposer must give its place")
		})
	}
}

func TestFullGossipQueueGivesNoPlaceToBlockOfInvalidParentPayload(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for _, tc := range []struct {
		name       string
		invalidate func(fcu *mock_services.ForkChoiceStorageMock, parentRoot common.Hash)
	}{
		{name: "invalidated payload", invalidate: func(fcu *mock_services.ForkChoiceStorageMock, parentRoot common.Hash) {
			fcu.PayloadStatusByRootMap[parentRoot] = execution_client.PayloadStatusInvalidated
		}},
		{name: "rejected envelope", invalidate: func(fcu *mock_services.ForkChoiceStorageMock, parentRoot common.Hash) {
			fcu.IsEnvelopeRejectedFunc = func(root common.Hash) bool { return root == parentRoot }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, child, signOrphan, _ := newGossipOrphanFixture(t, proposers)
			fcu := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
			tc.invalidate(fcu, child.Block.ParentRoot)
			queued := fillGossipQueue(t, service, child.Block.Slot, signOrphan)

			require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, child), ErrIgnore)
			require.False(t, isScheduled(t, service, child), "a block that can never be imported must not take a place, even of the head lookahead proposer")
			for _, block := range queued {
				require.True(t, isScheduled(t, service, block))
			}
		})
	}
}

func TestQueuedBlockOfInvalidParentPayloadGivesItsPlace(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, child, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
	slot := child.Block.Slot
	fcu := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
	fcu.PayloadStatusByRootMap[child.Block.ParentRoot] = execution_client.PayloadStatusInvalidated
	require.ErrorIs(t, service.ProcessMessage(t.Context(), nil, child), ErrIgnore)
	require.True(t, isScheduled(t, service, child), "a queue with room still takes the block")
	for i := range maxQueuedGossipBlocks - 1 {
		block := signOrphan(slot, uint64(1+i/maxQueuedGossipBlocksPerProposer), byte(i%maxQueuedGossipBlocksPerProposer))
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	expect(slot+1, proposers+1)
	expected := signOrphan(slot+1, proposers+1, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, expected))
	require.True(t, isScheduled(t, service, expected))
	require.False(t, isScheduled(t, service, child), "the head lookahead must not keep a block that can never be imported")
}

func TestFullGossipQueueWithoutHeadStateGivesPlaceToExpectedProposer(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
	queued := fillGossipQueue(t, service, template.Block.Slot, signOrphan)
	service.syncedData.UnsetHeadState()

	block := signOrphan(template.Block.Slot, proposers+1, 0)
	service.queueGossipBlock(block, proposerConfirmed)
	require.True(t, isScheduled(t, service, block), "a block of the expected proposer needs no head state to take a place")
	require.False(t, isScheduled(t, service, queued[0]))
}

func TestFullGossipQueueWithoutBlockToEvictDropsExpectedProposer(t *testing.T) {
	const proposers = maxQueuedGossipBlocks/maxQueuedGossipBlocksPerProposer + 1
	service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers)
	for proposer := uint64(1); proposer <= proposers; proposer++ {
		expect(template.Block.Slot+proposer, proposer)
	}
	for proposer := uint64(1); proposer < proposers; proposer++ {
		for parent := range maxQueuedGossipBlocksPerProposer {
			requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(template.Block.Slot+proposer, proposer, byte(parent))))
		}
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	last := signOrphan(template.Block.Slot+proposers, proposers, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, last))
	require.False(t, isScheduled(t, service, last))
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
}

func TestGossipQueueLimitCountsOnlyGossipBlocks(t *testing.T) {
	service, template, signOrphan, _ := newGossipOrphanFixture(t, 1)
	for i := range maxQueuedGossipBlocks {
		service.ScheduleBlockForLaterProcessing(signOrphan(template.Block.Slot, 1, byte(i+1)))
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	for parent := range maxQueuedGossipBlocksPerProposer + 1 {
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(template.Block.Slot, 1, byte(0x80+parent))))
	}
	require.Equal(t, maxQueuedGossipBlocks+maxQueuedGossipBlocksPerProposer, scheduledBlockCount(t, service),
		"blocks of the proposer that are not gossip blocks must not count towards its limit, and its gossip blocks must")
}

func TestEvictingGossipBlockThatLeftTheQueueFreesItsPlace(t *testing.T) {
	service := newWakeTestService(t)
	block, root := wakeTestBlock(t, 1)
	job := scheduleOrphan(t, service, block)
	service.ScheduleBlockForLaterProcessing(block)

	require.True(t, service.evictGossipBlock(root, job), "a block reused outside the gossip queue no longer takes a place")
	require.True(t, isScheduled(t, service, block), "eviction must not drop a block reused outside the gossip queue")
}

func TestEvictingGossipBlockThatChangedAfterTheScanKeepsIt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*blockJob)
	}{
		{name: "prioritized", change: func(job *blockJob) { job.prioritized = true }},
		{name: "running", change: func(job *blockJob) { job.running = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := newWakeTestService(t)
			block, root := wakeTestBlock(t, 1)
			job := scheduleOrphan(t, service, block)
			tc.change(job)

			require.False(t, service.evictGossipBlock(root, job))
			require.True(t, isScheduled(t, service, block))
			require.False(t, job.terminal)
		})
	}
}

func TestEvictingOldestGossipBlockTriesTheNextCandidate(t *testing.T) {
	service, template, signOrphan, _ := newGossipOrphanFixture(t, 3)
	var blocks []*cltypes.SignedBeaconBlock
	var candidates []gossipEvictionCandidate
	for proposer := uint64(1); proposer <= 3; proposer++ {
		block := signOrphan(template.Block.Slot, proposer, 0)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		job := scheduleOrphan(t, service, block)
		blocks = append(blocks, block)
		candidates = append(candidates, gossipEvictionCandidate{key: root, job: job, sequence: job.scheduleSequence})
	}
	slices.Reverse(candidates)
	candidates[2].job.running = true
	candidates[1].lookahead = true

	require.True(t, service.evictOldestGossipBlock(candidates))
	require.True(t, isScheduled(t, service, blocks[0]), "a block that started processing after the scan is not replaced")
	require.True(t, isScheduled(t, service, blocks[1]), "a block of the lookahead proposer is not replaced")
	require.False(t, isScheduled(t, service, blocks[2]))
}

func TestAuthenticatedGossipBlockWaitingForColumnsKeepsItsPlace(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, child, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
	slot := child.Block.Slot
	root, job := parkUnknownParentBlock(t, service, child, service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock), true)
	require.False(t, job.prioritized)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.ErrorIs(t, job.lastAttempt.err, forkchoice.ErrEIP7594ColumnDataNotAvailable)
	expect(slot, proposers+1)

	for i := range maxQueuedGossipBlocks - 1 {
		block := signOrphan(slot, uint64(1+i/maxQueuedGossipBlocksPerProposer), byte(i%maxQueuedGossipBlocksPerProposer))
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	expect(slot+1, proposers+1)
	expected := signOrphan(slot+1, proposers+1, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, expected))
	require.True(t, isScheduled(t, service, expected))
	require.True(t, isScheduled(t, service, child), "a block whose proposer processing confirmed must not give its place")
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
}

func TestAuthenticatedGossipBlockThatCannotBeImportedGivesItsPlace(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, child, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
	slot := child.Block.Slot
	fcu := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
	root, job := parkUnknownParentBlock(t, service, child, fcu, true)
	require.ErrorContains(t, service.ProcessMessage(t.Context(), nil, child), "parent payload is not verified")
	require.True(t, job.prioritized)
	fcu.PayloadStatusByRootMap[child.Block.ParentRoot] = execution_client.PayloadStatusInvalidated
	require.ErrorContains(t, service.ProcessMessage(t.Context(), nil, child), "parent payload is not verified")
	require.False(t, job.prioritized, "a block that cannot be imported must lose its priority")
	service.db = &blockDBError{RwDB: service.db, viewErr: errors.New("database unavailable")}
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.ErrorIs(t, job.lastAttempt.err, errBlockStorage)
	require.False(t, job.terminal)
	require.False(t, job.prioritized, "processing must not give priority to a block that cannot be imported")

	for i := range maxQueuedGossipBlocks - 1 {
		block := signOrphan(slot, uint64(1+i/maxQueuedGossipBlocksPerProposer), byte(i%maxQueuedGossipBlocksPerProposer))
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	expect(slot+1, proposers+1)
	expected := signOrphan(slot+1, proposers+1, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, expected))
	require.True(t, isScheduled(t, service, expected))
	require.False(t, isScheduled(t, service, child), "a block that cannot be imported must give its place")
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
}

func TestGossipQueueCountsEachRefusedLimit(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	queueFull := pendingJobQueueRejectedCounter.WithLabelValues("gossip_block")
	proposerLimit := pendingJobQueueRejectedCounter.WithLabelValues("gossip_block_proposer")
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
	slot := template.Block.Slot
	fillGossipQueue(t, service, slot, signOrphan)
	full, perProposer := queueFull.GetValueUint64(), proposerLimit.GetValueUint64()

	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(slot, 1, maxQueuedGossipBlocksPerProposer)))
	require.Equal(t, perProposer+1, proposerLimit.GetValueUint64(), "the proposer limit refused the block")
	require.Equal(t, full, queueFull.GetValueUint64())

	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(slot, proposers+1, 0)))
	require.Equal(t, full+1, queueFull.GetValueUint64(), "the queue limit refused the block")
	require.Equal(t, perProposer+1, proposerLimit.GetValueUint64())
}

func TestFullGossipQueueKeepsBlockOfLookaheadProposerQueuedWithRoom(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers+2)
	slot := template.Block.Slot
	expect(slot+1, proposers+1)
	honest := signOrphan(slot+1, proposers+1, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, honest))
	for i := range maxQueuedGossipBlocks - 1 {
		block := signOrphan(slot, uint64(1+i/maxQueuedGossipBlocksPerProposer), byte(i%maxQueuedGossipBlocksPerProposer))
		requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, block))
	}
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))

	expect(slot+2, proposers+2)
	next := signOrphan(slot+2, proposers+2, 0)
	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, next))
	require.True(t, isScheduled(t, service, next))
	require.True(t, isScheduled(t, service, honest), "a block of the lookahead proposer must not give its place")
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
}

func TestEvictingGossipBlockThatProcessingRemovedFreesItsPlace(t *testing.T) {
	service, child, _, _ := newGossipOrphanFixture(t, 0)
	store := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock)
	root, job := parkUnknownParentBlock(t, service, child, store, true)
	store.OnBlockErr = forkchoice.ErrBlockInvalid
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.False(t, isScheduled(t, service, child))

	require.True(t, service.evictGossipBlock(root, job), "a block removed since the scan no longer takes a place")
}

func TestRepeatedGossipBlockTakesTheNewProposerCheck(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		first, check              proposerCheck
		prioritized, cannotImport bool
	}{
		{name: "unchecked", check: proposerUnchecked},
		{name: "confirmed", check: proposerConfirmed, prioritized: true},
		{name: "cannot import", check: proposerCannotImport, cannotImport: true},
		{name: "confirmed, then cannot import", first: proposerConfirmed, check: proposerCannotImport, cannotImport: true},
		{name: "cannot import, then confirmed", first: proposerCannotImport, check: proposerConfirmed, cannotImport: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := newWakeTestService(t)
			block, _ := wakeTestBlock(t, 1)
			service.queueGossipBlock(block, tc.first)
			service.queueGossipBlock(block, tc.check)

			job := gossipJob(t, service, block)
			require.Equal(t, tc.prioritized, job.prioritized)
			require.Equal(t, tc.cannotImport, job.cannotImport)
			require.Equal(t, 1, scheduledBlockCount(t, service))
		})
	}
}

func gossipJob(t *testing.T, service *blockService, block *cltypes.SignedBeaconBlock) *blockJob {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return serviceJob(t, service, root)
}

func TestFullGossipQueueReadsHeadLookaheadOfSlot(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	slotsPerEpoch := clparams.MainnetBeaconConfig.SlotsPerEpoch
	for _, tc := range []struct {
		name                   string
		headInEpoch, blockSlot uint64
	}{
		{name: "head at epoch start", headInEpoch: 0, blockSlot: slotsPerEpoch + 8},
		{name: "head inside epoch", headInEpoch: 8, blockSlot: slotsPerEpoch + 18},
		{name: "head inside epoch, next epoch", headInEpoch: 8, blockSlot: 2*slotsPerEpoch + 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
			headState := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock).StateAtBlockRootVal[template.Block.ParentRoot]
			require.NoError(t, headState.SetSlot(slotsPerEpoch+tc.headInEpoch))
			expect(tc.blockSlot, proposers+1)
			queued := fillGossipQueue(t, service, template.Block.Slot, signOrphan)

			expected := signOrphan(tc.blockSlot, proposers+1, 0)
			service.queueGossipBlock(expected, proposerUnchecked)
			require.True(t, isScheduled(t, service, expected), "a full queue must take a block of the proposer in the head state's lookahead")
			require.False(t, isScheduled(t, service, queued[0]))
		})
	}
}

func TestFullGossipQueueEvictsOldestEvictableBlock(t *testing.T) {
	const (
		proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
		arrivals  = 3
	)
	var even, odd []int
	for i := range maxQueuedGossipBlocks {
		if i%2 == 0 {
			even = append(even, i)
		} else {
			odd = append(odd, i)
		}
	}
	for _, tc := range []struct {
		name                          string
		prioritized, running, evicted []int
	}{
		{name: "oldest first", evicted: []int{0, 1, 2}},
		{name: "prioritized and running blocks stay", prioritized: []int{0, 2}, running: []int{1, 3}, evicted: []int{4, 5, 6}},
		{name: "nothing to evict", prioritized: even, running: odd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+arrivals)
			slot := template.Block.Slot
			queued := fillGossipQueue(t, service, slot, signOrphan)
			for _, i := range tc.prioritized {
				gossipJob(t, service, queued[i]).prioritized = true
			}
			for _, i := range tc.running {
				gossipJob(t, service, queued[i]).running = true
			}

			rejected := gossipBlockQueueRejected.GetValueUint64()
			for i := range arrivals {
				block := signOrphan(slot, uint64(proposers+1+i), 0)
				service.queueGossipBlock(block, proposerConfirmed)
				require.Equal(t, i < len(tc.evicted), isScheduled(t, service, block), "arrival %d", i)
			}
			require.Equal(t, uint64(arrivals-len(tc.evicted)), gossipBlockQueueRejected.GetValueUint64()-rejected)
			require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
			for i, block := range queued {
				require.Equal(t, !slices.Contains(tc.evicted, i), isScheduled(t, service, block), "queued block %d", i)
			}
		})
	}
}

func TestFullGossipQueueIgnoresResentBlock(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
	queued := fillGossipQueue(t, service, template.Block.Slot, signOrphan)
	expected := signOrphan(template.Block.Slot, proposers+1, 0)
	service.queueGossipBlock(expected, proposerConfirmed)
	require.False(t, isScheduled(t, service, queued[0]))

	service.queueGossipBlock(expected, proposerConfirmed)
	require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
	for _, block := range queued[1:] {
		require.True(t, isScheduled(t, service, block), "a resent block must not evict another one")
	}
}

func TestGossipQueueProposerLimitAppliesToPrioritizedBlocks(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for _, tc := range []struct {
		name      string
		check     proposerCheck
		lookahead bool
	}{
		{name: "expected proposer", check: proposerConfirmed},
		{name: "lookahead proposer", check: proposerUnchecked, lookahead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers)
			slot := template.Block.Slot
			queued := fillGossipQueue(t, service, slot, signOrphan)
			if tc.lookahead {
				expect(slot+1, proposers)
			}

			extra := signOrphan(slot+1, proposers, 0)
			service.queueGossipBlock(extra, tc.check)
			require.False(t, isScheduled(t, service, extra))
			require.Equal(t, maxQueuedGossipBlocks, scheduledBlockCount(t, service))
			for _, block := range queued {
				require.True(t, isScheduled(t, service, block), "a block over the proposer limit must not evict another one")
			}
		})
	}
}

func TestGossipQueueSkipsBlockReusedByLaterSchedule(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for _, tc := range []struct {
		name  string
		reuse func(*blockService, *cltypes.SignedBeaconBlock)
	}{
		{name: "published", reuse: func(service *blockService, block *cltypes.SignedBeaconBlock) {
			service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error { return nil })
		}},
		{name: "accepted", reuse: func(service *blockService, block *cltypes.SignedBeaconBlock) {
			service.scheduleBlockForLaterProcessing(block, nil, true, true)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
			slot := template.Block.Slot
			reused := signOrphan(slot, 1, 0xaa)
			requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, reused))
			tc.reuse(service, reused)
			job := gossipJob(t, service, reused)
			attempt := job.attempt

			queued := fillGossipQueue(t, service, slot, signOrphan)
			expected := signOrphan(slot, proposers+1, 0)
			service.queueGossipBlock(expected, proposerConfirmed)
			require.True(t, isScheduled(t, service, expected))
			require.False(t, isScheduled(t, service, queued[0]), "the oldest gossip block must give its place")
			require.Same(t, job, gossipJob(t, service, reused), "a reused block must not be evicted")
			select {
			case <-attempt.done:
				t.Fatal("a reused block must not be terminated")
			default:
			}
		})
	}
}

func TestGossipBlockEvictionReleasesImportClaimAndWaiters(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
	queued := fillGossipQueue(t, service, template.Block.Slot, signOrphan)
	job := gossipJob(t, service, queued[0])
	finished := 0
	job.finishPayloadImport = func() { finished++ }
	attempt := job.attempt
	waited := make(chan error, 1)
	go func() { waited <- (&publishedBlockJobHandle{job: job}).Wait(t.Context()) }()

	service.queueGossipBlock(signOrphan(template.Block.Slot, proposers+1, 0), proposerConfirmed)
	require.False(t, isScheduled(t, service, queued[0]))
	require.Equal(t, 1, finished)
	select {
	case <-attempt.done:
	default:
		t.Fatal("eviction must close the attempt")
	}
	require.ErrorIs(t, <-waited, ErrPublishedBlockJobExpired)
}

func TestStoppedBlockServiceDropsGossipQueue(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, _ := newGossipOrphanFixture(t, proposers+1)
	queued := fillGossipQueue(t, service, template.Block.Slot, signOrphan)
	attempt := gossipJob(t, service, queued[0]).attempt

	service.stopPublishedBlockJobs()
	require.Zero(t, scheduledBlockCount(t, service))
	select {
	case <-attempt.done:
	default:
		t.Fatal("stop must close the attempt")
	}
	require.ErrorIs(t, attempt.err, ErrPublishedBlockJobStopped)

	late := signOrphan(template.Block.Slot, proposers+1, 0)
	service.queueGossipBlock(late, proposerConfirmed)
	require.False(t, isScheduled(t, service, late))
}

func TestAcceptedGossipBlockLeavesGossipQueue(t *testing.T) {
	service, child, signOrphan, _ := newGossipOrphanFixture(t, maxQueuedGossipBlocks/maxQueuedGossipBlocksPerProposer)
	service.forkchoiceStore = &onBlockErrorStore{ForkChoiceStorage: service.forkchoiceStore}
	service.db = &blockDBError{RwDB: service.db, updateErr: errors.New("database unavailable")}
	root, err := child.Block.HashSSZ()
	require.NoError(t, err)
	service.queueGossipBlock(child, proposerConfirmed)
	job := serviceJob(t, service, root)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.ErrorIs(t, job.lastAttempt.err, errBlockStorage)
	require.NotNil(t, job.pendingBlockWrite)

	fillGossipQueue(t, service, child.Block.Slot, signOrphan)
	require.Same(t, job, serviceJob(t, service, root))
}

func TestPreFuluHeadStateGivesNoLookaheadPriority(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	for _, tc := range []struct {
		name    string
		version clparams.StateVersion
		evicts  bool
	}{
		{name: "electra", version: clparams.ElectraVersion},
		{name: "fulu", version: clparams.FuluVersion, evicts: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
			slot := template.Block.Slot
			queued := fillGossipQueue(t, service, slot, signOrphan)
			expect(slot+1, proposers+1)
			// Head states are copied into reused buffers, and a pre-Fulu copy keeps the lookahead of an earlier head.
			headState := service.forkchoiceStore.(*mock_services.ForkChoiceStorageMock).StateAtBlockRootVal[template.Block.ParentRoot]
			for range 3 {
				require.NoError(t, service.syncedData.OnHeadState(headState))
			}
			headState.SetVersion(tc.version)
			require.NoError(t, service.syncedData.OnHeadState(headState))

			block := signOrphan(slot+1, proposers+1, 0)
			service.queueGossipBlock(block, proposerUnchecked)
			require.Equal(t, tc.evicts, isScheduled(t, service, block))
			require.Equal(t, !tc.evicts, isScheduled(t, service, queued[0]))
		})
	}
}

func TestFullGossipQueueKeepsRetryOfValidatedBlock(t *testing.T) {
	const proposers = maxQueuedGossipBlocks / maxQueuedGossipBlocksPerProposer
	service, template, signOrphan, expect := newGossipOrphanFixture(t, proposers+1)
	slot := template.Block.Slot
	// A validated block whose import failed locally is retried without the payload-import claim.
	service.scheduleBlockForLaterProcessing(template, nil, false, true)
	expect(slot+1, proposers+1)
	fillGossipQueue(t, service, slot, signOrphan)

	requireOrphanIgnored(t, service.ProcessMessage(t.Context(), nil, signOrphan(slot+1, proposers+1, 0)))

	require.NotNil(t, gossipJob(t, service, template).pendingBlockWrite)
}

func scheduleOrphan(t *testing.T, service *blockService, block *cltypes.SignedBeaconBlock) *blockJob {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	job, _ := service.scheduleBlockRootForLaterProcessing(block, root, nil, false, false, true, false)
	return job
}

func TestGossipRetryReleasesImportClaimItsErrorDoesNotKeep(t *testing.T) {
	service, child, store, root, job := parkUnknownParentBlockWithBlobsForRetry(t, true, 0)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.NotNil(t, job.finishPayloadImport)

	store.OnBlockErr = errors.New("unrelated retry error")
	service.processScheduledBlock(t.Context(), root, job, time.Now())

	require.EqualError(t, job.lastAttempt.err, "unrelated retry error")
	require.Nil(t, job.finishPayloadImport)
	_, finish, ok := store.TryBeginPayloadPreparation(t.Context(), child.Block.Slot, child.Block.Slot+1)
	require.True(t, ok, "a retry that failed with an error that keeps no claim must not hold the slot")
	finish()

	store.OnBlockErr = forkchoice.ErrEIP7594ColumnDataNotAvailable
	service.processScheduledBlock(t.Context(), root, job, time.Now().Add(blockRetryMaxDelay))

	require.NotNil(t, job.finishPayloadImport)
	require.True(t, store.PayloadImportInProgress(child.Block.Slot))
}

func TestGossipRetryKeepsImportClaimWhenPublicationAttachesDuringFailingAttempt(t *testing.T) {
	service, child, store, root, job := parkUnknownParentBlockWithBlobsForRetry(t, true, 0)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.NotNil(t, job.finishPayloadImport)
	service.forkchoiceStore = &afterOnBlockStore{
		onBlockErrorStore: &onBlockErrorStore{ForkChoiceStorage: store, err: errors.New("unrelated retry error")},
		after: func() {
			service.SchedulePublishedBlockForLaterProcessing(child, func(context.Context) error { return nil })
		},
	}

	service.processScheduledBlock(t.Context(), root, job, time.Now())

	require.EqualError(t, job.lastAttempt.err, "unrelated retry error")
	require.NotNil(t, job.finishPayloadImport)
	require.True(t, store.PayloadImportInProgress(child.Block.Slot))
}

func TestGossipRetryKeepsImportClaimAttachedDuringAttempt(t *testing.T) {
	service, child, store, root, job := parkUnknownParentBlockWithBlobsForRetry(t, true, 0)
	require.Nil(t, job.finishPayloadImport)
	service.forkchoiceStore = &afterOnBlockStore{
		onBlockErrorStore: &onBlockErrorStore{ForkChoiceStorage: store, err: errors.New("unrelated retry error")},
		after: func() {
			service.scheduleBlockForLaterProcessing(child, nil, true, false)
		},
	}

	service.processScheduledBlock(t.Context(), root, job, time.Now())

	require.EqualError(t, job.lastAttempt.err, "unrelated retry error")
	require.NotNil(t, job.finishPayloadImport)
	require.True(t, store.PayloadImportInProgress(child.Block.Slot))
}

func TestGossipRetryKeepsImportClaimOfPendingBlockWrite(t *testing.T) {
	service, child, store, root, job := parkUnknownParentBlockWithBlobsForRetry(t, true, 0)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.NotNil(t, job.finishPayloadImport)
	service.scheduleBlockForLaterProcessing(child, nil, true, true)
	service.db = &blockDBError{RwDB: service.db, viewErr: context.Canceled}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	service.processScheduledBlock(ctx, root, job, time.Now().Add(blockRetryMaxDelay))

	require.ErrorIs(t, job.lastAttempt.err, context.Canceled)
	require.NotNil(t, job.pendingBlockWrite)
	require.NotNil(t, job.finishPayloadImport)
	require.True(t, store.PayloadImportInProgress(child.Block.Slot))
}

func TestFailingPublicationAttemptKeepsImportClaim(t *testing.T) {
	service, child, store, root, job := parkUnknownParentBlockWithBlobsForRetry(t, true, 0)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	require.NotNil(t, job.finishPayloadImport)
	service.SchedulePublishedBlockForLaterProcessing(child, func(context.Context) error { return errors.New("publication failed") })

	service.processScheduledBlock(t.Context(), root, job, time.Now())

	require.EqualError(t, job.lastAttempt.err, "publication failed")
	require.NotNil(t, job.finishPayloadImport)
	require.True(t, store.PayloadImportInProgress(child.Block.Slot))
}

func TestStaleRetryKeepsImportClaimAndColumnWaitRefreshedDuringAttempt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		panics bool
	}{
		{name: "local error"},
		{name: "panic", panics: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, block, store, root := newAcceptFixture(t)
			service.startGossipImport = func(f func()) { f() }
			inner := store.onBlockErrorStore
			inner.err = errors.New("local failure")
			job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
			require.NotNil(t, job.finishPayloadImport)
			service.forkchoiceStore = &afterOnBlockStore{onBlockErrorStore: inner, after: func() {
				service.forkchoiceStore = inner
				inner.err = forkchoice.ErrEIP7594ColumnDataNotAvailable
				require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
				if tc.panics {
					panic("stale attempt panics")
				}
			}}
			slot := block.Block.Slot

			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(blockRetryMaxDelay))

			if tc.panics {
				require.ErrorIs(t, job.lastAttempt.err, errGossipImportPanicked)
			} else {
				require.EqualError(t, job.lastAttempt.err, "local failure")
			}
			queued, ok := service.blocksScheduledForLaterExecution.Load([32]byte(root))
			require.True(t, ok, "a stale attempt must not end the refreshed job")
			require.Same(t, job, queued)
			_, _, ok = inner.TryBeginPayloadPreparation(t.Context(), slot, slot+1)
			require.False(t, ok, "a stale attempt must not release the claim a refresh brought")
			require.True(t, job.waitsForColumns)

			inner.err = errors.New("local failure")
			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(4*blockRetryMaxDelay))

			_, finish, ok := inner.TryBeginPayloadPreparation(t.Context(), slot, slot+1)
			require.True(t, ok, "a failed retry with no refresh must release its claim")
			finish()
			require.False(t, job.waitsForColumns)
		})
	}
}

func TestLoopRunsReadyImportWhileOlderPendingWritesKeepFailing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, block, store, root := newAcceptFixture(t)
		db := &blockWriteOutageDB{RwDB: service.db}
		db.failing.Store(true)
		service.db = db
		service.forkchoiceStore = store.onBlockErrorStore
		for i := range 18 {
			pending := copyBlockWithStateRoot(t, service, block, common.Hash{byte(i + 1)})
			service.scheduleBlockForLaterProcessing(pending, nil, false, true)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go service.loop(ctx)
		time.Sleep(4 * time.Second)
		synctest.Wait()

		service.scheduleBlockForLaterProcessing(block, nil, true, false)
		time.Sleep(blockJobExpiry)
		synctest.Wait()
		db.failing.Store(false)
		time.Sleep(5 * time.Second)
		synctest.Wait()

		require.Positive(t, store.onBlockErrorStore.calls.Load(), "older pending writes must not keep a ready import from running")
		require.True(t, blockPersisted(t, service, root))
	})
}

func TestPublishedBlock(t *testing.T) {
	api, block, _, _, _ := newGloasGossipValidationFixture(t, func(head, _ common.Hash) common.Hash { return head })
	service := api.(*blockService)
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, ok := service.PublishedBlock(root)
	require.False(t, ok)

	service.ScheduleBlockForLaterProcessing(block)
	_, ok = service.PublishedBlock(root)
	require.False(t, ok, "a block of another node")

	result := forkchoice.ErrParentEnvelopePending
	service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error { return result })
	job := serviceJob(t, service, root)
	for range 2 {
		published, ok := service.PublishedBlock(root)
		require.True(t, ok)
		require.Same(t, block, published)
		service.processScheduledBlock(t.Context(), root, job, time.Now())
		require.ErrorIs(t, job.lastAttempt.err, result)
	}

	job.mu.Lock()
	job.terminateLocked(forkchoice.ErrBlockInvalid)
	job.mu.Unlock()
	_, ok = service.PublishedBlock(root)
	require.False(t, ok)
}
