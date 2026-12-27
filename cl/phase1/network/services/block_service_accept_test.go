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
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

const acceptTestTimeout = 10 * time.Second

type blockingOnBlockStore struct {
	*onBlockErrorStore
	entered   chan struct{}
	release   chan struct{}
	panicWith any
	ctxErr    chan error
}

func (s *blockingOnBlockStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	s.entered <- struct{}{}
	<-s.release
	s.ctxErr <- ctx.Err()
	if s.panicWith != nil {
		panic(s.panicWith)
	}
	return s.onBlockErrorStore.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
}

type skippingOnBlockStore struct {
	*onBlockErrorStore
}

func (s *skippingOnBlockStore) OnBlock(context.Context, *cltypes.SignedBeaconBlock, bool, bool, bool) error {
	s.calls.Add(1)
	return nil
}

type ctxBoundOnBlockStore struct {
	*onBlockErrorStore
	hadDeadline chan bool
}

func (s *ctxBoundOnBlockStore) OnBlock(ctx context.Context, _ *cltypes.SignedBeaconBlock, _, _, _ bool) error {
	_, ok := ctx.Deadline()
	s.hadDeadline <- ok
	<-ctx.Done()
	return ctx.Err()
}

func newAcceptFixture(t *testing.T) (*blockService, *cltypes.SignedBeaconBlock, *blockingOnBlockStore, common.Hash) {
	t.Helper()
	service, block, processing, _ := newFuluColumnGossipFixture(t)
	processing.err = nil
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	store := &blockingOnBlockStore{
		onBlockErrorStore: processing,
		entered:           make(chan struct{}, 1),
		release:           make(chan struct{}),
		ctxErr:            make(chan error, 1),
	}
	service.forkchoiceStore = store
	t.Cleanup(func() {
		select {
		case <-store.release:
		default:
			close(store.release)
		}
	})
	return service, block, store, common.Hash(root)
}

func (s *blockingOnBlockStore) unblock() {
	close(s.release)
}

func processMessageWithin(t *testing.T, ctx context.Context, service *blockService, block *cltypes.SignedBeaconBlock) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- service.ProcessMessage(ctx, nil, block) }()
	select {
	case err := <-done:
		return err
	case <-time.After(acceptTestTimeout):
		t.Fatal("ProcessMessage did not return while the block import was still running")
		return nil
	}
}

func waitForGossipImports(t *testing.T, service *blockService) {
	t.Helper()
	require.Eventually(t, func() bool { return len(service.importSlots) == 0 }, acceptTestTimeout, time.Millisecond)
}

func blockPersisted(t *testing.T, service *blockService, root common.Hash) bool {
	t.Helper()
	var persisted bool
	require.NoError(t, service.db.View(t.Context(), func(tx kv.Tx) error {
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		persisted = slot != nil
		return err
	}))
	return persisted
}

func TestProcessMessageAcceptsFuluBlockBeforeImportFinishes(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)

	require.NoError(t, processMessageWithin(t, t.Context(), service, block))
	select {
	case <-store.entered:
	case <-time.After(acceptTestTimeout):
		t.Fatal("the background import did not reach OnBlock")
	}
	require.False(t, blockPersisted(t, service, root))

	store.unblock()
	require.Eventually(t, func() bool { return blockPersisted(t, service, root) }, acceptTestTimeout, time.Millisecond)
	waitForGossipImports(t, service)
}

func TestProcessMessageHoldsPayloadPreparationFromAcceptUntilImportEnds(t *testing.T) {
	service, block, store, _ := newAcceptFixture(t)
	var started func()
	service.startGossipImport = func(f func()) { started = f }
	fcu := service.forkchoiceStore

	require.NoError(t, processMessageWithin(t, t.Context(), service, block))

	require.NotNil(t, started)
	require.True(t, fcu.PayloadImportInProgress(block.Block.Slot), "the hold must cover the gap between accept and import start")
	store.unblock()
	started()
	require.False(t, fcu.PayloadImportInProgress(block.Block.Slot))
	require.Empty(t, service.importSlots)
}

func TestProcessMessageImportSurvivesCancelingTheGossipContext(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	require.NoError(t, processMessageWithin(t, ctx, service, block))
	select {
	case <-store.entered:
	case <-time.After(acceptTestTimeout):
		t.Fatal("the background import did not reach OnBlock")
	}
	cancel()
	store.unblock()

	select {
	case err := <-store.ctxErr:
		require.NoError(t, err, "canceling the gossip context must not cancel the import")
	case <-time.After(acceptTestTimeout):
		t.Fatal("OnBlock did not finish")
	}
	require.Eventually(t, func() bool { return blockPersisted(t, service, root) }, acceptTestTimeout, time.Millisecond)
	waitForGossipImports(t, service)
	_, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
	require.False(t, queued)
}

func TestProcessMessageImportsInlineWhenAllImportSlotsAreBusy(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	for range cap(service.importSlots) {
		service.importSlots <- struct{}{}
	}
	service.startGossipImport = func(func()) { t.Error("a busy service must not start another background import") }
	inline := gossipBlockImportInlineCounter
	imported := gossipBlockImportAfterAcceptCounter.WithLabelValues("imported")
	beforeInline, beforeImported := inline.GetValue(), imported.GetValue()
	store.unblock()

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))

	require.True(t, blockPersisted(t, service, root), "the inline import must finish before ProcessMessage returns")
	require.Equal(t, beforeInline+1, inline.GetValue())
	require.Equal(t, beforeImported+1, imported.GetValue(), "an inline import is counted once with its outcome")
	require.Len(t, service.importSlots, cap(service.importSlots), "the inline import must not release a slot it did not take")
	require.False(t, service.forkchoiceStore.PayloadImportInProgress(block.Block.Slot))
}

func TestProcessMessageRecoversFromPanicInBackgroundImport(t *testing.T) {
	service, block, store, _ := newAcceptFixture(t)
	store.panicWith = "boom"
	panics := gossipBlockImportAfterAcceptCounter.WithLabelValues("panic")
	before := panics.GetValue()
	store.unblock()

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))

	require.Eventually(t, func() bool { return panics.GetValue() == before+1 }, acceptTestTimeout, time.Millisecond)
	waitForGossipImports(t, service)
	require.Eventually(t, func() bool {
		return !service.forkchoiceStore.PayloadImportInProgress(block.Block.Slot)
	}, acceptTestTimeout, time.Millisecond)
}

func TestProcessMessageCountsImportSkippedByForkChoice(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	skipping := &skippingOnBlockStore{onBlockErrorStore: store.onBlockErrorStore}
	service.forkchoiceStore = skipping
	skipped := gossipBlockImportAfterAcceptCounter.WithLabelValues("skipped")
	imported := gossipBlockImportAfterAcceptCounter.WithLabelValues("imported")
	beforeSkipped, beforeImported := skipped.GetValue(), imported.GetValue()

	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))

	waitForGossipImports(t, service)
	require.Equal(t, int32(1), skipping.calls.Load())
	require.Equal(t, beforeSkipped+1, skipped.GetValue())
	require.Equal(t, beforeImported, imported.GetValue())
	require.False(t, blockPersisted(t, service, root))
}

func TestProcessMessageBoundsImportAndScheduledRetryWithDeadline(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	service.gossipImportTimeout = 50 * time.Millisecond
	bound := &ctxBoundOnBlockStore{onBlockErrorStore: store.onBlockErrorStore, hadDeadline: make(chan bool, 2)}
	service.forkchoiceStore = bound
	retries := gossipBlockImportAfterAcceptCounter.WithLabelValues("retry")
	beforeRetries := retries.GetValue()

	require.NoError(t, processMessageWithin(t, t.Context(), service, block))

	waitForGossipImports(t, service)
	require.True(t, receiveWithin(t, bound.hadDeadline), "each import attempt must run under a deadline")
	v, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
	require.True(t, queued, "a timed-out import must be scheduled for retry")
	require.Equal(t, beforeRetries+1, retries.GetValue())
	job := v.(*blockJob)
	job.mu.Lock()
	job.retryAfter = time.Time{}
	job.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		service.processScheduledBlock(t.Context(), [32]byte(root), job, time.Now())
	}()
	receiveWithin(t, done)
	require.True(t, receiveWithin(t, bound.hadDeadline), "a scheduled import attempt must run under a deadline")
	job.mu.Lock()
	defer job.mu.Unlock()
	require.False(t, job.retryAfter.IsZero(), "a retry that ran out of time must back off")
}

type stallingOnBlockStore struct {
	*onBlockErrorStore
	stallSlot uint64
	stalled   chan struct{}
}

func (s *stallingOnBlockStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	if block.Block.Slot == s.stallSlot {
		s.stalled <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}
	return s.onBlockErrorStore.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
}

func TestLoopRetriesOtherBlocksWhileOneImportStalls(t *testing.T) {
	service, block, store, _ := newAcceptFixture(t)
	service.gossipImportTimeout = time.Minute
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	other := cltypes.NewSignedBeaconBlock(service.beaconCfg, block.Version())
	require.NoError(t, other.DecodeSSZ(encoded, int(block.Version())))
	other.Block.Slot++
	stalling := &stallingOnBlockStore{onBlockErrorStore: store.onBlockErrorStore, stallSlot: block.Block.Slot, stalled: make(chan struct{}, 1)}
	service.forkchoiceStore = stalling
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	service.scheduleBlockForLaterProcessing(block, nil, true, false)
	go service.loop(ctx)
	receiveWithin(t, stalling.stalled)
	service.scheduleBlockForLaterProcessing(other, nil, true, false)

	require.Eventually(t, func() bool { return stalling.calls.Load() > 0 }, acceptTestTimeout, time.Millisecond, "a stalled retry must not hold the other scheduled retries")
}

// copyBlockWithStateRoot returns a copy of block that differs from it by stateRoot, so each copy has its own root.
func copyBlockWithStateRoot(t *testing.T, service *blockService, block *cltypes.SignedBeaconBlock, stateRoot common.Hash) *cltypes.SignedBeaconBlock {
	t.Helper()
	encoded, err := block.EncodeSSZ(nil)
	require.NoError(t, err)
	copied := cltypes.NewSignedBeaconBlock(service.beaconCfg, block.Version())
	require.NoError(t, copied.DecodeSSZ(encoded, int(block.Version())))
	copied.Block.StateRoot = stateRoot
	return copied
}

func scheduleBlockCopy(t *testing.T, service *blockService, block *cltypes.SignedBeaconBlock, stateRoot common.Hash) (*cltypes.SignedBeaconBlock, *blockJob) {
	t.Helper()
	copied := copyBlockWithStateRoot(t, service, block, stateRoot)
	job, _ := service.scheduleBlockForLaterProcessing(copied, nil, true, false)
	return copied, job
}

type targetReadyStore struct {
	*onBlockErrorStore
	target      common.Hash
	ready       atomic.Bool
	targetCalls atomic.Int32
	readyCalls  atomic.Int32
}

func (s *targetReadyStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	if block.Block.StateRoot != s.target {
		return forkchoice.ErrEIP7594ColumnDataNotAvailable
	}
	s.targetCalls.Add(1)
	if !s.ready.Load() {
		return forkchoice.ErrEIP7594ColumnDataNotAvailable
	}
	s.readyCalls.Add(1)
	return s.onBlockErrorStore.OnBlock(ctx, block, newPayload, fullValidation, checkDataAvaiability)
}

func TestLoopAdmitsReadyBlockWhileMoreThanRetrySlotsWait(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	service, block, store, _ := newAcceptFixture(t)
	for i := range maxConcurrentGossipBlockImports + 1 {
		scheduleBlockCopy(t, service, block, common.Hash{byte(i + 1)})
	}
	waiting := &targetReadyStore{onBlockErrorStore: store.onBlockErrorStore, target: common.Hash{maxConcurrentGossipBlockImports + 1}}
	waiting.ready.Store(true)
	service.forkchoiceStore = waiting
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go service.loop(ctx)

	require.Eventually(t, func() bool { return waiting.readyCalls.Load() > 0 }, 2*time.Second, time.Millisecond, "blocks waiting on dependencies must not keep every retry slot")
}

func TestLoopAdmitsWaitingBlockWhileFreshBlocksKeepArriving(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	service, block, store, _ := newAcceptFixture(t)
	next := 0
	schedule := func() {
		next++
		scheduleBlockCopy(t, service, block, common.Hash{byte(next), byte(next >> 8)})
	}
	waiting := &targetReadyStore{onBlockErrorStore: store.onBlockErrorStore, target: common.Hash{1}}
	service.forkchoiceStore = waiting
	schedule() // the target, admitted once while its dependency is missing
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go service.loop(ctx)
	require.Eventually(t, func() bool { return waiting.targetCalls.Load() > 0 }, time.Second, time.Millisecond)
	waiting.ready.Store(true)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && waiting.readyCalls.Load() == 0 {
		for range maxConcurrentGossipBlockImports {
			schedule()
		}
		time.Sleep(blockJobsIntervalTick / 5)
	}
	require.Positive(t, waiting.readyCalls.Load(), "a block that waits longer must not be starved by blocks that arrived after it")
}

func TestLoopRetriesGossipImportWhileAcceptedBlockWriteKeepsFailing(t *testing.T) {
	service, block, store, _ := newAcceptFixture(t)
	db := &blockWriteOutageDB{RwDB: service.db}
	db.failing.Store(true)
	service.db = db
	waiting := &targetReadyStore{onBlockErrorStore: store.onBlockErrorStore, target: common.Hash{1}}
	service.forkchoiceStore = waiting
	service.scheduleBlockForLaterProcessing(block, nil, true, true)
	scheduleBlockCopy(t, service, block, waiting.target)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go service.loop(ctx)

	require.Eventually(t, func() bool { return waiting.targetCalls.Load() > 0 }, 3*time.Second, time.Millisecond, "a failing block write must not keep later imports from running")
}

type heldRetriesStore struct {
	*onBlockErrorStore
	waiting      common.Hash
	waitingCalls atomic.Int32
	stalled      chan struct{}
	finish       chan struct{}
}

func (s *heldRetriesStore) OnBlock(ctx context.Context, block *cltypes.SignedBeaconBlock, newPayload, fullValidation, checkDataAvaiability bool) error {
	if block.Block.StateRoot == s.waiting {
		s.waitingCalls.Add(1)
		return forkchoice.ErrEIP7594ColumnDataNotAvailable
	}
	s.stalled <- struct{}{}
	select {
	case <-s.finish:
	case <-ctx.Done():
	}
	return forkchoice.ErrEIP7594ColumnDataNotAvailable
}

// startHeldRetries runs the loop with every retry slot held by a stalled import until finish is sent or closed, then
// schedules one more block, which waits for a slot.
func startHeldRetries(t *testing.T) (*blockService, *heldRetriesStore, *cltypes.SignedBeaconBlock, *blockJob) {
	t.Helper()
	service, block, store, _ := newAcceptFixture(t)
	stalling := &heldRetriesStore{
		onBlockErrorStore: store.onBlockErrorStore,
		waiting:           common.Hash{maxConcurrentGossipBlockImports + 1},
		stalled:           make(chan struct{}, 2*maxConcurrentGossipBlockImports),
		finish:            make(chan struct{}),
	}
	service.forkchoiceStore = stalling
	for i := range maxConcurrentGossipBlockImports {
		scheduleBlockCopy(t, service, block, common.Hash{byte(i + 1)})
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() {
		cancel()
		close(stalling.finish)
	})
	go service.loop(ctx)
	for range maxConcurrentGossipBlockImports {
		receiveWithin(t, stalling.stalled)
	}
	queued, job := scheduleBlockCopy(t, service, block, stalling.waiting)
	return service, stalling, queued, job
}

func TestLoopExpiresQueuedBlockThatGetsNoRetrySlot(t *testing.T) {
	service, _, queued, job := startHeldRetries(t)
	job.mu.Lock()
	job.creationTime = time.Now().Add(-blockJobExpiry - time.Second)
	job.mu.Unlock()

	require.Eventually(t, func() bool {
		return !isScheduled(t, service, queued)
	}, 2*time.Second, time.Millisecond, "a queued block without a retry slot must still expire")
}

func TestLoopAdmitsQueuedBlockBeforeStalledRetriesRunAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, stalling, _, _ := startHeldRetries(t)
		time.Sleep(3 * blockJobsIntervalTick)
		for range maxConcurrentGossipBlockImports {
			stalling.finish <- struct{}{}
			// A stalled retry may take its slot back within the same scan, so offer one slot at a time across several ticks.
			time.Sleep(2 * blockJobsIntervalTick)
		}

		require.Eventually(t, func() bool { return stalling.waitingCalls.Load() > 0 }, 2*time.Second, time.Millisecond, "a block that waited during the stall must run before the stalled retries take the slots again")
	})
}

func receiveWithin[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(acceptTestTimeout):
		t.Fatal("timed out waiting for the import")
		var zero T
		return zero
	}
}

func TestScheduledRetryOfLocalFailureBacksOffPayloadPreparationCancels(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	store.err = forkchoice.ErrMissingSegment
	service.forkchoiceStore = store.onBlockErrorStore
	job, _ := service.scheduleBlockForLaterProcessing(block, nil, false, false)
	slot := block.Block.Slot

	start := time.Now()
	interrupted := 0
	for tick := range 5 {
		_, finish, ok := service.forkchoiceStore.TryBeginPayloadPreparation(t.Context(), slot, slot)
		require.True(t, ok)
		service.processScheduledBlock(t.Context(), [32]byte(root), job, start.Add(time.Duration(tick)*blockJobsIntervalTick))
		if finish() {
			interrupted++
		}
	}

	require.Equal(t, 1, interrupted, "a failed retry must back off before it cancels payload preparation again")
	_, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
	require.True(t, queued, "a local failure may be transient, so the block stays queued")
}

type panickingRetryStore struct {
	*onBlockErrorStore
	failuresBeforePanic int32
	attempts            atomic.Int32
	entered             chan struct{}
	release             chan struct{}
}

func (s *panickingRetryStore) OnBlock(context.Context, *cltypes.SignedBeaconBlock, bool, bool, bool) error {
	if s.attempts.Add(1) <= s.failuresBeforePanic {
		return errors.New("local failure")
	}
	s.entered <- struct{}{}
	<-s.release
	panic("boom")
}

func newPanickingRetryFixture(t *testing.T, failuresBeforePanic int32) (*blockService, *cltypes.SignedBeaconBlock, *panickingRetryStore, [32]byte) {
	service, block, store, root := newAcceptFixture(t)
	panicking := &panickingRetryStore{
		onBlockErrorStore:   store.onBlockErrorStore,
		failuresBeforePanic: failuresBeforePanic,
		entered:             make(chan struct{}, 1),
		release:             make(chan struct{}),
	}
	service.forkchoiceStore = panicking
	return service, block, panicking, [32]byte(root)
}

func runRetryAttempt(service *blockService, root [32]byte, job *blockJob) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		service.processScheduledBlock(context.Background(), root, job, time.Now().Add(2*blockRetryMaxDelay))
	}()
	return done
}

func TestScheduledRetryRecoversFromPanicAndEndsTheJob(t *testing.T) {
	service, block, store, root := newPanickingRetryFixture(t, 1)
	job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
	service.processScheduledBlock(t.Context(), root, job, time.Now())
	job.mu.Lock()
	retryAfter := job.retryAfter
	job.mu.Unlock()
	close(store.release)

	service.processScheduledBlock(t.Context(), root, job, retryAfter)

	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
	require.False(t, service.forkchoiceStore.PayloadImportInProgress(block.Block.Slot))
}

func TestScheduledRetryPanicRunsPublicationAttachedDuringRetry(t *testing.T) {
	service, block, store, root := newPanickingRetryFixture(t, 0)
	job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
	retry := runRetryAttempt(service, root, job)
	receiveWithin(t, store.entered)
	published := false
	handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
		published = true
		return nil
	})
	close(store.release)
	receiveWithin(t, retry)

	service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

	ctx, cancel := context.WithTimeout(t.Context(), acceptTestTimeout)
	defer cancel()
	require.NoError(t, handle.Wait(ctx))
	require.True(t, published)
}

func TestScheduledRetryPanicKeepsWriteAttachedDuringRetry(t *testing.T) {
	service, block, store, root := newPanickingRetryFixture(t, 0)
	job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
	retry := runRetryAttempt(service, root, job)
	receiveWithin(t, store.entered)
	service.scheduleBlockForLaterProcessing(block, nil, false, true)
	close(store.release)
	receiveWithin(t, retry)
	require.False(t, blockPersisted(t, service, common.Hash(root)))
	job.mu.Lock()
	require.False(t, job.retryAfter.IsZero(), "a panicked retry with a pending write must back off")
	job.mu.Unlock()

	service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

	require.True(t, blockPersisted(t, service, common.Hash(root)))
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued)
}

func TestScheduledRetryLogsInvalidBlockAsWarning(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	store.onBlockErrorStore.err = fmt.Errorf("%w: bad block", forkchoice.ErrBlockInvalid)
	store.unblock()
	job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
	var output bytes.Buffer
	previous := log.Root().GetHandler()
	log.Root().SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(&output, log.LogfmtFormat())))
	defer log.Root().SetHandler(previous)

	service.processScheduledBlock(t.Context(), [32]byte(root), job, time.Now())

	require.Contains(t, output.String(), "Gossip block retry failed import")
}

type panicDB struct {
	kv.RwDB
	writePanicsLeft atomic.Int32
	readPanicsLeft  atomic.Int32
	onWritePanic    func()
}

func (db *panicDB) View(ctx context.Context, f func(kv.Tx) error) error {
	if db.readPanicsLeft.Add(-1) >= 0 {
		panic("read panicked")
	}
	return db.RwDB.View(ctx, f)
}

func (db *panicDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	if db.writePanicsLeft.Add(-1) >= 0 {
		if db.onWritePanic != nil {
			db.onWritePanic()
		}
		panic("write panicked")
	}
	return db.RwDB.Update(ctx, f)
}

func TestPanicAfterForkChoiceAcceptsBlockKeepsTheWrite(t *testing.T) {
	for _, tc := range []struct{ scheduled, pruned bool }{{}, {pruned: true}, {scheduled: true}, {scheduled: true, pruned: true}} {
		t.Run(fmt.Sprintf("scheduled=%v/pruned=%v", tc.scheduled, tc.pruned), func(t *testing.T) {
			service, block, store, root := newAcceptFixture(t)
			store.unblock()
			db := &panicDB{RwDB: service.db}
			db.writePanicsLeft.Store(1)
			if tc.pruned {
				db.onWritePanic = func() { store.headers.Delete(root) }
			}
			service.db = db
			if tc.scheduled {
				job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
				service.processScheduledBlock(t.Context(), root, job, time.Now())
			} else {
				require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
				waitForGossipImports(t, service)
			}
			require.False(t, blockPersisted(t, service, root))
			job := serviceJob(t, service, root)
			require.NotNil(t, job.pendingBlockWrite)

			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

			require.True(t, blockPersisted(t, service, root))
			_, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
			require.False(t, queued)
		})
	}
}

func TestRepeatedStoragePanicWithPublicationAttachedIsRecovered(t *testing.T) {
	for _, readPanic := range []bool{false, true} {
		t.Run(fmt.Sprintf("readPanic=%v", readPanic), func(t *testing.T) {
			service, block, store, root := newAcceptFixture(t)
			store.unblock()
			db := &panicDB{RwDB: service.db}
			db.writePanicsLeft.Store(1)
			service.db = db
			job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
			service.processScheduledBlock(t.Context(), root, job, time.Now())
			published := false
			handle := service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				published = true
				return nil
			})
			if readPanic {
				db.readPanicsLeft.Store(1)
			} else {
				db.writePanicsLeft.Store(1)
			}

			var attempt *blockJobAttempt
			require.NotPanics(t, func() {
				attempt = service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))
			})
			require.ErrorIs(t, attempt.err, errBlockStorage, "a storage panic must take the storage backoff")
			require.False(t, published)
			require.False(t, blockPersisted(t, service, root))
			require.NotNil(t, serviceJob(t, service, root).pendingBlockWrite)
			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(4*blockRetryMaxDelay))

			ctx, cancel := context.WithTimeout(t.Context(), acceptTestTimeout)
			defer cancel()
			require.NoError(t, handle.Wait(ctx))
			require.True(t, published)
			require.True(t, blockPersisted(t, service, root))
		})
	}
}

func TestProcessMessageRetriesBlockAfterPanicInBackgroundImport(t *testing.T) {
	service, block, store, root := newPanickingRetryFixture(t, 0)
	before := afterAcceptCounts()
	close(store.release)
	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	receiveWithin(t, store.entered)
	waitForGossipImports(t, service)

	service.processScheduledBlock(t.Context(), root, serviceJob(t, service, root), time.Now())
	_, queued := service.blocksScheduledForLaterExecution.Load(root)
	require.False(t, queued, "a block that panics again is dropped")
	before[gossipImportPanic] += 2
	require.Equal(t, before, afterAcceptCounts())
}

func TestPanicAfterForkChoiceStoresHeaderKeepsTheWrite(t *testing.T) {
	for _, scheduled := range []bool{false, true} {
		t.Run(fmt.Sprintf("scheduled=%v", scheduled), func(t *testing.T) {
			service, block, store, root := newAcceptFixture(t)
			service.forkchoiceStore = &afterOnBlockStore{onBlockErrorStore: store.onBlockErrorStore, after: func() {
				panic("panic after fork choice accepted the block")
			}}
			if scheduled {
				job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
				service.processScheduledBlock(t.Context(), root, job, time.Now())
			} else {
				require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
				waitForGossipImports(t, service)
			}
			job := serviceJob(t, service, root)
			require.NotNil(t, job.pendingBlockWrite, "a block that fork choice holds must keep its write")

			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

			require.True(t, blockPersisted(t, service, root))
		})
	}
}

func TestAcceptedImportRetryCountsItsOutcome(t *testing.T) {
	service, _, store, root, job := parkAfterAcceptJob(t)
	store.onBlockErrorStore.err = fmt.Errorf("%w: bad block", forkchoice.ErrBlockInvalid)
	before := afterAcceptCounts()

	service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

	before[gossipImportInvalid]++
	require.Equal(t, before, afterAcceptCounts())
}

func TestOtherScheduledBlockRetryCountsNothing(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	service.forkchoiceStore = store.onBlockErrorStore
	service.scheduleBlockForLaterProcessing(block, nil, true, false)
	job := serviceJob(t, service, root)
	store.onBlockErrorStore.err = fmt.Errorf("%w: bad block", forkchoice.ErrBlockInvalid)
	before := afterAcceptCounts()

	service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

	require.Equal(t, before, afterAcceptCounts())
}

var afterAcceptResults = []gossipImportResult{gossipImportImported, gossipImportSkipped, gossipImportWaiting, gossipImportRetry, gossipImportInvalid, gossipImportPanic, gossipImportDropped}

func afterAcceptCounts() map[gossipImportResult]float64 {
	counts := make(map[gossipImportResult]float64, len(afterAcceptResults))
	for _, result := range afterAcceptResults {
		counts[result] = gossipBlockImportAfterAcceptCounter.WithLabelValues(string(result)).GetValue()
	}
	return counts
}

func parkAfterAcceptJob(t *testing.T) (*blockService, *cltypes.SignedBeaconBlock, *blockingOnBlockStore, common.Hash, *blockJob) {
	t.Helper()
	service, block, store, root := newAcceptFixture(t)
	service.forkchoiceStore = store.onBlockErrorStore
	store.onBlockErrorStore.err = forkchoice.ErrMissingSegment
	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	waitForGossipImports(t, service)
	job := serviceJob(t, service, root)
	job.mu.Lock()
	require.True(t, job.afterAccept)
	job.mu.Unlock()
	return service, block, store, root, job
}

func TestPublicationEndingAfterAcceptJobCountsItsOutcome(t *testing.T) {
	for _, tc := range []struct {
		name         string
		storeErr     error
		inForkChoice bool
		want         gossipImportResult
	}{
		{name: "store imports the block", inForkChoice: true, want: gossipImportImported},
		{name: "invalid but already in fork choice", storeErr: forkchoice.ErrBlockInvalid, inForkChoice: true, want: gossipImportImported},
		{name: "invalid and not in fork choice", storeErr: forkchoice.ErrBlockInvalid, want: gossipImportDropped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, block, store, root, job := parkAfterAcceptJob(t)
			service.SchedulePublishedBlockForLaterProcessing(block, func(context.Context) error {
				if tc.inForkChoice {
					store.headers.Store(root, block.SignedBeaconBlockHeader().Header)
				}
				if tc.storeErr != nil {
					return fmt.Errorf("%w: store failed", tc.storeErr)
				}
				return nil
			})
			before := afterAcceptCounts()

			service.processScheduledBlock(t.Context(), root, job, time.Now().Add(2*blockRetryMaxDelay))

			before[tc.want]++
			require.Equal(t, before, afterAcceptCounts())
		})
	}
}

func TestAfterAcceptJobEndedWithoutAttemptCountsDropped(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		service, _, _, root, job := parkAfterAcceptJob(t)
		before := afterAcceptCounts()
		expired := job.creationTime.Add(blockJobExpiry + time.Second)

		service.processScheduledBlock(t.Context(), root, job, expired)
		service.processScheduledBlock(t.Context(), root, job, expired)

		before[gossipImportDropped]++
		require.Equal(t, before, afterAcceptCounts())
	})
	t.Run("expired without afterAccept", func(t *testing.T) {
		service, block, _, root := newAcceptFixture(t)
		job, _ := service.scheduleBlockForLaterProcessing(block, nil, true, false)
		before := afterAcceptCounts()

		service.processScheduledBlock(t.Context(), root, job, job.creationTime.Add(blockJobExpiry+time.Second))

		require.Equal(t, before, afterAcceptCounts())
	})
	t.Run("stopped", func(t *testing.T) {
		service, _, _, _, _ := parkAfterAcceptJob(t)
		before := afterAcceptCounts()

		service.stopPublishedBlockJobs()
		service.stopPublishedBlockJobs()

		before[gossipImportDropped]++
		require.Equal(t, before, afterAcceptCounts())
	})
}

func TestAcceptedImportRetryStoppedBeforeImportReturnsCountsDropped(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	store.onBlockErrorStore.err = forkchoice.ErrMissingSegment
	before := afterAcceptCounts()
	require.NoError(t, processMessageWithin(t, t.Context(), service, block))
	receiveWithin(t, store.entered)

	service.stopPublishedBlockJobs()
	store.unblock()
	waitForGossipImports(t, service)

	before[gossipImportRetry]++
	before[gossipImportDropped]++
	require.Equal(t, before, afterAcceptCounts())
	_, queued := service.blocksScheduledForLaterExecution.Load([32]byte(root))
	require.False(t, queued)
}

func TestAcceptedImportReusingScheduledJobCountsItsOutcomeOnce(t *testing.T) {
	service, block, store, root := newAcceptFixture(t)
	service.forkchoiceStore = store.onBlockErrorStore
	service.startGossipImport = func(f func()) { f() }
	store.onBlockErrorStore.err = forkchoice.ErrEIP7594ColumnDataNotAvailable
	service.scheduleBlockForLaterProcessing(block, nil, true, false)
	require.NoError(t, service.ProcessMessage(t.Context(), nil, block))
	store.onBlockErrorStore.err = fmt.Errorf("%w: bad block", forkchoice.ErrBlockInvalid)
	before := afterAcceptCounts()

	service.processScheduledBlock(t.Context(), root, serviceJob(t, service, root), time.Now().Add(2*blockRetryMaxDelay))

	before[gossipImportInvalid]++
	require.Equal(t, before, afterAcceptCounts())
}
