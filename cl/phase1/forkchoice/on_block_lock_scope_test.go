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

package forkchoice

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	das_mock "github.com/erigontech/erigon/cl/das/mock_services"
	"github.com/erigontech/erigon/cl/phase1/execution_client"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/fork_graph"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

const lockScopeTimeout = 5 * time.Second

// selfConsistentPayload makes the payload name its own derived hash, which is what a
// caller must do before any invalid verdict for it can be cached.
func selfConsistentPayload(t *testing.T, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	payload := block.Block.Body.ExecutionPayload
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Extra = solid.NewExtraData()
	executionHash, err := payload.ComputeBlockHash(&block.Block.ParentRoot, common.Hash{}, nil)
	require.NoError(t, err)
	payload.BlockHash = executionHash
}

// blockingEngine returns a mock whose NewPayload signals entry and then blocks until
// the returned release channel is closed, so a test can hold OnBlock inside the EL call.
func blockingEngine(tb testing.TB, times int, status execution_client.PayloadStatus, retErr error) (*execution_client.MockExecutionEngine, chan struct{}, chan struct{}) {
	tb.Helper()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(tb))
	entered := make(chan struct{}, times)
	release := make(chan struct{})
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(times).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			entered <- struct{}{}
			<-release
			return status, retErr
		})
	return engine, entered, release
}

func awaitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(lockScopeTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// OnBlock must not hold f.mu across the EL NewPayload call: an unrelated fork-choice
// writer has to be able to make progress while the EL is still working.
func TestOnBlockYieldsForkChoiceLockDuringNewPayload(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)

	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")

	tickDone := make(chan struct{})
	go func() {
		store.OnTick(48 * 1000)
		close(tickDone)
	}()
	awaitSignal(t, tickDone, "OnTick to acquire the fork-choice lock while NewPayload is blocked")

	close(releaseEL)
	select {
	case err := <-onBlockDone:
		require.NoError(t, err)
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlock did not finish after the EL was released")
	}

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, ok := store.forkGraph.GetHeader(blockRoot)
	require.True(t, ok, "block should have been added once the EL validated it")
	require.True(t, store.verifiedExecutionPayload.Contains(blockRoot))
}

func TestValidPreGloasBlockVerifiesOptimisticParentPayload(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	parentHash := block.Block.Body.ExecutionPayload.ParentHash
	store.trackOptimisticPayloadLocked(block.Block.ParentRoot, &cltypes.Eth1Block{BlockHash: parentHash, ParentHash: common.Hash{0xaa}}, payloadInBeaconBlock)
	require.NoError(t, store.OnBlock(t.Context(), block, true, false, false))
	_, optimistic := store.optimisticPayloads.Load(parentHash)
	require.False(t, optimistic)
}

func TestValidPreGloasBlockVerifiesAncestorAcrossForwardSyncGap(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	fixture := newOverlapTestStore(t, anchor, engine, false)
	store := fixture.store

	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusNotValidated, nil)
	ancestorRoot := importOverlapBlock(t, fixture, blocks[0])
	importOverlapSetupBlock(t, fixture, blocks[1]) // Forward sync skips newPayload.
	require.True(t, store.IsRootOptimistic(ancestorRoot))

	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusValidated, nil)
	importOverlapBlock(t, fixture, blocks[2])
	status, known := store.GetRecentExecutionPayloadStatusByRoot(ancestorRoot)
	require.True(t, known)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
	_, optimistic := store.optimisticPayloads.Load(blocks[0].Block.Body.ExecutionPayload.BlockHash)
	require.False(t, optimistic)
}

func requireCachedValidPayload(t *testing.T, store *ForkChoiceStore, hash common.Hash) {
	t.Helper()
	status, known := store.GetRecentExecutionPayloadStatus(hash)
	require.True(t, known)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
}

func TestGloasHeadVerdictSurvivesLatePreGloasNewPayload(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	engine, entered, release := blockingEngine(t, 1, execution_client.PayloadStatusNotValidated, nil)
	fixture := newOverlapTestStore(t, anchor, engine, false)
	store, block := fixture.store, blocks[0]
	importOverlapSetupBlock(t, fixture, block) // Forward sync skipped newPayload.
	root := mustRoot(t, block)
	hash := block.Block.Body.ExecutionPayload.BlockHash

	done := make(chan error, 1)
	go func() { done <- store.OnBlock(t.Context(), block, true, true, false) }()
	awaitSignal(t, entered, "newPayload")
	discard := store.ApplyGloasHeadVerdict(hash, true, nil)
	close(release)
	require.NoError(t, <-done)
	require.False(t, discard)

	status, known := store.GetRecentExecutionPayloadStatusByRoot(root)
	require.True(t, known)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
	require.False(t, store.IsRootOptimistic(root))
	requireCachedValidPayload(t, store, hash)
}

func TestGloasHeadVerdictSurvivesLateNewPayloadForAnotherRoot(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	fixture := newOverlapTestStore(t, anchor, engine, false)
	store, block := fixture.store, blocks[0]
	importOverlapSetupBlock(t, fixture, block) // Forward sync skipped newPayload.
	hash := block.Block.Body.ExecutionPayload.BlockHash
	root := mustRoot(t, block)

	// Only the second copy has received a newPayload reply.
	other := cloneOverlapFixture(t, block)
	other.Block.Body.Graffiti[0] ^= 1
	otherRoot := mustRoot(t, other)
	require.NotEqual(t, root, otherRoot)
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusNotValidated, nil)
	require.NoError(t, store.OnBlock(t.Context(), other, true, false, false))
	require.True(t, store.IsRootOptimistic(otherRoot))

	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			require.False(t, store.ApplyGloasHeadVerdict(hash, true, nil))
			status, known := store.GetRecentExecutionPayloadStatusByRoot(root)
			require.True(t, known, "forkchoiceUpdated must cover the forward-synced copy before newPayload returns")
			require.EqualValues(t, execution_client.PayloadStatusValidated, status)
			requireCachedValidPayload(t, store, hash)
			require.True(t, store.executionPayloadStatus.Remove(hash))
			return execution_client.PayloadStatusNotValidated, nil
		})
	require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	requireCachedValidPayload(t, store, hash)
	for _, r := range []common.Hash{root, otherRoot} {
		status, known := store.GetRecentExecutionPayloadStatusByRoot(r)
		require.True(t, known)
		require.EqualValues(t, execution_client.PayloadStatusValidated, status)
		require.False(t, store.IsRootOptimistic(r))
	}
}

func TestOnBlockKeepsValidatedHashOnNewPayloadError(t *testing.T) {
	failure := errors.New("execution unavailable")
	engine := newReturningEngine(t, execution_client.PayloadStatusNone, failure)
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	hash := block.Block.Body.ExecutionPayload.BlockHash
	require.False(t, store.ApplyGloasHeadVerdict(hash, true, nil))

	err := store.OnBlock(t.Context(), block, true, false, false)
	require.ErrorIs(t, err, ErrNewPayloadNoStatus)
	require.ErrorIs(t, err, failure)
	requireCachedValidPayload(t, store, hash)
}

func TestOnBlockChecksPayloadHashBeforeReusingValidVerdict(t *testing.T) {
	engine := newReturningEngine(t, execution_client.PayloadStatusNotValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	payload := block.Block.Body.ExecutionPayload
	require.False(t, store.ApplyGloasHeadVerdict(payload.BlockHash, true, nil))
	payload.GasUsed++

	err := store.OnBlock(t.Context(), block, true, false, false)
	require.ErrorIs(t, err, ErrBlockInvalid)
	require.ErrorContains(t, err, "invalid execution payload hash")
	requireCachedValidPayload(t, store, payload.BlockHash)
}

func TestGloasVerdictClearsPreGloasRootOptimism(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status execution_client.PayloadStatus
	}{
		{"VALID", execution_client.PayloadStatusValidated},
		{"INVALID", execution_client.PayloadStatusInvalidated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
			engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil)
			store, block := buildExAnteStorePendingLast(t, engine)
			selfConsistentPayload(t, block)
			require.NoError(t, store.OnBlock(t.Context(), block, true, false, false))
			root, err := block.Block.HashSSZ()
			require.NoError(t, err)
			require.True(t, store.IsRootOptimistic(root))

			graph := newOptimisticTestGraph(store)
			graph.blocks[root] = block
			graph.MarkPayloadAccepted(root, false)
			childRoot := common.Hash{77}
			parent := block.Block.Body.ExecutionPayload
			child := &cltypes.Eth1Block{BlockHash: common.Hash{111}, ParentHash: parent.BlockHash, SlotNumber: block.Block.Slot + 1}
			graph.addBlock(childRoot, child).Block.ParentRoot = root
			var verdictErr error
			if tc.status == execution_client.PayloadStatusInvalidated {
				verdictErr = &execution_client.InvalidPayloadError{LatestValidHash: parent.ParentHash}
			}
			store.RecordGloasPayloadResult(childRoot, child, tc.status, verdictErr)
			store.payloadStatusByRoot.Remove(root)
			status, known := store.GetRecentExecutionPayloadStatusByRoot(root)
			require.True(t, known)
			require.Equal(t, tc.status, status)
			require.False(t, store.IsRootOptimistic(root), "cache eviction must not restore the old optimism")
			delete(graph.blocks, root)
			require.False(t, store.IsRootOptimistic(root), "the verdict still applies after pruning")
		})
	}
}

func TestValidForkchoiceUpdateClearsOptimisticExecutionHashes(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(execution_client.PayloadStatusNotValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	payload := block.Block.Body.ExecutionPayload
	store.trackOptimisticPayloadLocked(block.Block.ParentRoot, &cltypes.Eth1Block{BlockHash: payload.ParentHash}, payloadInBeaconBlock)
	require.NoError(t, store.OnBlock(t.Context(), block, true, false, false))
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)

	store.OnHeadPayloadValidated(root, payload.BlockHash)
	for _, hash := range []common.Hash{payload.BlockHash, payload.ParentHash} {
		_, optimistic := store.optimisticPayloads.Load(hash)
		require.False(t, optimistic, "execution hash %x", hash)
	}
}

// A GetHead that runs while f.mu is released caches a head computed without the
// incoming block, so OnBlock has to drop that cache again after it resumes.
func TestOnBlockResetsCachedHeadAfterNewPayload(t *testing.T) {
	// A VALID status with an error is rejected before markPayloadStatus, which would
	// otherwise reset the head cache itself and mask a missing invalidation here.
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, errors.New("el unavailable"))
	store, block := buildExAnteStorePendingLast(t, engine)

	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")

	headCached := make(chan struct{})
	var headErr error
	go func() {
		defer close(headCached)
		_, _, headErr = store.GetHead(nil)
	}()
	awaitSignal(t, headCached, "GetHead to populate the head cache")
	require.NoError(t, headErr)

	store.mu.RLock()
	cachedHead := store.headHash
	store.mu.RUnlock()
	require.NotEqual(t, common.Hash{}, cachedHead, "GetHead should have cached a head during the released-lock window")

	close(releaseEL)
	require.Error(t, <-onBlockDone)

	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Equal(t, common.Hash{}, store.headHash, "head cached during the EL call must be invalidated")
	require.Equal(t, cltypes.PayloadStatusPending, store.headPayloadStatus)
}

// Finality can move while f.mu is released, so the finalized-descendant checks that
// gated entry into OnBlock have to be redone before the block is committed.
func TestOnBlockRechecksFinalityAfterNewPayload(t *testing.T) {
	t.Run("finalized past the block", func(t *testing.T) {
		store, block, run := startOnBlockInsideEL(t, execution_client.PayloadStatusValidated, nil)
		// Epoch 1 starts at slot 32, above the block's slot.
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: block.Block.ParentRoot})
		require.NoError(t, run())
		requireBlockNotAdded(t, store, block)
	})

	t.Run("finalized onto another branch", func(t *testing.T) {
		store, block, run := startOnBlockInsideEL(t, execution_client.PayloadStatusValidated, nil)
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: common.HexToHash("0xdead")})
		require.ErrorIs(t, run(), ErrNotFinalizedDescendant)
		requireBlockNotAdded(t, store, block)
	})
}

// startOnBlockInsideEL parks an OnBlock call inside the EL NewPayload call with f.mu
// released. run releases the EL and returns OnBlock's error.
func startOnBlockInsideEL(t *testing.T, status execution_client.PayloadStatus, retErr error) (*ForkChoiceStore, *cltypes.SignedBeaconBlock, func() error) {
	t.Helper()
	engine, elEntered, releaseEL := blockingEngine(t, 1, status, retErr)
	store, block := buildExAnteStorePendingLast(t, engine)
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")
	return store, block, func() error {
		close(releaseEL)
		select {
		case err := <-onBlockDone:
			return err
		case <-time.After(lockScopeTimeout):
			t.Fatal("OnBlock did not finish after the EL was released")
			return nil
		}
	}
}

func requireBlockNotAdded(t *testing.T, store *ForkChoiceStore, block *cltypes.SignedBeaconBlock) {
	t.Helper()
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, ok := store.forkGraph.GetHeader(blockRoot)
	require.False(t, ok, "block must not be committed once finality moved past it")
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.NotContains(t, store.headSet, common.Hash(blockRoot))
}

// Two equivocating blocks can both clear the entry admission check before either is
// inserted, so the guard has to be redone after the EL call. Whichever finishes second
// must be rejected.
func TestOnBlockRejectsEquivocationRegisteredDuringNewPayload(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store, sibling := buildExAnteStorePendingLast(t, engine)

	// Same slot and proposer as the sibling, but a different root.
	parked := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	require.NoError(t, utils.DecodeSSZSnappy(parked, diffBlockd4Enc, int(clparams.AltairVersion)))
	parked.Block.StateRoot = common.HexToHash("0xfeed")
	siblingRoot, err := sibling.Block.HashSSZ()
	require.NoError(t, err)
	parkedRoot, err := parked.Block.HashSSZ()
	require.NoError(t, err)
	require.NotEqual(t, siblingRoot, parkedRoot, "the two blocks must have distinct roots")
	require.Equal(t, sibling.Block.Slot, parked.Block.Slot)
	require.Equal(t, sibling.Block.ProposerIndex, parked.Block.ProposerIndex)

	// Park one block inside the EL with f.mu released, so nothing is inserted yet.
	done := make(chan error, 1)
	go func() {
		done <- store.OnBlockWithEquivocationCheck(context.Background(), parked, true, true, false)
	}()
	awaitSignal(t, elEntered, "NewPayload to start for the equivocating block")

	// Register the sibling while the parked caller is still in the EL.
	require.NoError(t, store.OnBlock(context.Background(), sibling, false, true, false))
	_, ok := store.forkGraph.GetHeader(siblingRoot)
	require.True(t, ok, "the sibling must be registered before the EL call returns")

	close(releaseEL)
	select {
	case err := <-done:
		require.ErrorContains(t, err, "conflicts with a previously validated proposal",
			"the equivocating block must be rejected by the equivocation guard, not incidentally")
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlockWithEquivocationCheck did not finish")
	}
	_, ok = store.forkGraph.GetHeader(parkedRoot)
	require.False(t, ok, "the equivocating block must not be inserted")
}

// Finality moving during the EL call must not swallow the EL's own verdict: the error is
// still reported, it is only the commit that is dropped.
func TestOnBlockKeepsELVerdictWhenFinalityMovesDuringNewPayload(t *testing.T) {
	t.Run("engine error", func(t *testing.T) {
		store, block, run := startOnBlockInsideEL(t, execution_client.PayloadStatusNone, errors.New("el unavailable"))
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: block.Block.ParentRoot})

		require.ErrorIs(t, run(), ErrNewPayloadNoStatus)
		requireBlockNotAdded(t, store, block)
	})
}

// A NOT_VALIDATED verdict does not add the block to the optimistic store when finality
// drops it: the block is not imported, so nothing could remove the entry later.
func TestOnBlockSkipsOptimisticStoreWhenFinalityMovesDuringNewPayload(t *testing.T) {
	store, block, run := startOnBlockInsideEL(t, execution_client.PayloadStatusNotValidated, nil)
	store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: block.Block.ParentRoot})

	require.NoError(t, run())
	requireBlockNotAdded(t, store, block)

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.False(t, store.IsRootOptimistic(blockRoot), "a block that is not imported is not in the optimistic store")
}

// The VALID result must be published before the admission token is released. Pinning f.mu
// means the finishing caller cannot publish after relock, so if the marker is set by the
// time the token comes free, it was published under the token.
func TestNewPayloadPublishesValidatedBeforeReleasingAdmission(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")

	// Pin f.mu so the caller cannot reach any post-relock publishing.
	pinned, unpin := make(chan struct{}), make(chan struct{})
	go func() {
		store.mu.Lock()
		close(pinned)
		<-unpin
		store.mu.Unlock()
	}()
	awaitSignal(t, pinned, "the competing writer to take the fork-choice lock")
	close(releaseEL)

	// Sending into the admission channel blocks until the caller hands the token back.
	select {
	case store.payloadValidationAdmission <- struct{}{}:
	case <-time.After(lockScopeTimeout):
		t.Fatal("timed out waiting for the admission token to be released")
	}
	require.True(t, store.verifiedExecutionPayload.Contains(blockRoot),
		"the validated payload must be published before the admission token is released")
	<-store.payloadValidationAdmission

	close(unpin)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlock did not finish")
	}
}

// The INVALIDATED verdict must be published under the admission token too. Without it,
// callers queued for the same payload each resend it to the EL, because the invalid gate
// they check on entry is only refreshed once the first caller reacquires f.mu.
func TestNewPayloadPublishesInvalidatedBeforeReleasingAdmission(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusInvalidated, errors.New("bad block"))
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	blockRoot := mustRoot(t, block)
	done := make(chan struct{})
	go func() {
		defer close(done)
		store.mu.Lock()
		defer store.mu.Unlock()
		_, _, _ = store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
			blockRoot, block.Block, func() error { return nil }, nil, nil, nil)
	}()
	awaitSignal(t, elEntered, "NewPayload to start")

	// Pin f.mu so the caller cannot reach anything it would record after relock.
	pinned, unpin := make(chan struct{}), make(chan struct{})
	go func() {
		store.mu.Lock()
		close(pinned)
		<-unpin
		store.mu.Unlock()
	}()
	awaitSignal(t, pinned, "the competing writer to take the fork-choice lock")
	close(releaseEL)

	// Sending into the admission channel blocks until the caller hands the token back.
	select {
	case store.payloadValidationAdmission <- struct{}{}:
	case <-time.After(lockScopeTimeout):
		t.Fatal("timed out waiting for the admission token to be released")
	}
	status, ok := store.payloadStatusByRoot.Get(blockRoot)
	require.True(t, ok, "the invalid verdict must be published before the token is released")
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	<-store.payloadValidationAdmission

	close(unpin)
	awaitSignal(t, done, "the validating caller to finish")
}

// getHead snapshots the justified checkpoint before taking f.mu. If it moved by the time
// the lock is held, the head computed from the old one must be discarded rather than cached.
func TestGetHeadOnceDiscardsSupersededCheckpoint(t *testing.T) {
	store, _ := buildExAnteStorePendingLast(t, nil)
	stale := store.justifiedCheckpoint.Load().(solid.Checkpoint)
	store.justifiedCheckpoint.Store(solid.Checkpoint{Epoch: stale.Epoch + 1, Root: stale.Root})

	_, _, ok, err := store.getHeadOnce(nil, stale, false)
	require.NoError(t, err)
	require.False(t, ok, "a superseded checkpoint must not produce a head")

	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Equal(t, common.Hash{}, store.headHash, "nothing may be cached from the stale checkpoint")
}

// A block can go stale between entry and the admission token being taken. When the
// re-check inside the token sees that, it must not spend an EL call, because that call
// serializes on the shared token and delays unrelated payloads behind it.
func TestNewPayloadSkipsELWhenBlockIsNoLongerAdmissible(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(0)
	store, block := buildExAnteStorePendingLast(t, engine)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	store.mu.Lock()
	status, _, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		blockRoot, block.Block, func() error { return errBlockAtFinalizedHorizon }, nil, nil, nil)
	store.mu.Unlock()

	require.ErrorIs(t, err, errBlockAtFinalizedHorizon)
	require.EqualValues(t, execution_client.PayloadStatusNone, status)
}

// signalOnAdmissionCheck reports the first admission check. validateBlockAdmissionLocked
// runs under f.mu, so a test that takes f.mu after the signal is handed the lock only once
// the caller yields it for the EL call.
type signalOnAdmissionCheck struct {
	fork_graph.ForkGraph
	once sync.Once
	at   chan struct{}
}

func (g *signalOnAdmissionCheck) AnchorSlot() uint64 {
	g.once.Do(func() { close(g.at) })
	return g.ForkGraph.AnchorSlot()
}

// parkBeforeAdmissionWait starts an OnBlock caller and holds it between its entry
// admission check and the admission token: the token is taken up front so the caller has
// to block on it, and f.mu is handed to the test as soon as the caller releases it.
// It returns with f.mu held; admit hands the token over.
func parkBeforeAdmissionWait(t *testing.T, store *ForkChoiceStore, start func()) (admit func()) {
	t.Helper()
	checking := make(chan struct{})
	store.forkGraph = &signalOnAdmissionCheck{ForkGraph: store.forkGraph, at: checking}
	store.payloadValidationOnce.Do(func() { store.payloadValidationAdmission = make(chan struct{}, 1) })
	store.payloadValidationAdmission <- struct{}{}

	start()
	awaitSignal(t, checking, "the caller to reach its entry admission check")
	store.mu.Lock()
	return func() { <-store.payloadValidationAdmission }
}

func awaitOnBlock(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlock did not finish")
		return nil
	}
}

// A block admissible on entry can go stale while its caller waits for the capacity-1
// admission token. The re-check inside the token is best effort, so both outcomes have to
// hold through public OnBlock: the block is never committed, and the caller answers with
// the same verdict either way.
func TestOnBlockRejectsBlockThatWentStaleWaitingForAdmission(t *testing.T) {
	t.Run("free lock, re-check rejects before the EL", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().
			NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Times(0)
		store, block := buildExAnteStorePendingLast(t, engine)
		done := make(chan error, 1)
		admit := parkBeforeAdmissionWait(t, store, func() {
			go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
		})

		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: common.HexToHash("0xdead")})
		store.mu.Unlock()
		admit()

		err := awaitOnBlock(t, done)
		require.ErrorIs(t, err, ErrNotFinalizedDescendant)
		// Gossip maps ErrNewPayloadNoStatus to IGNORE and a requeue, so a stale block has
		// to come back as the admission verdict itself, not as a missing EL verdict.
		require.NotErrorIs(t, err, ErrNewPayloadNoStatus)
		requireBlockNotAdded(t, store, block)
	})

	t.Run("free lock, a block below the horizon is not an error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		engine := execution_client.NewMockExecutionEngine(ctrl)
		engine.EXPECT().
			NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
			Times(0)
		store, block := buildExAnteStorePendingLast(t, engine)
		done := make(chan error, 1)
		admit := parkBeforeAdmissionWait(t, store, func() {
			go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
		})

		// Epoch 1 starts at slot 32, above the block's slot.
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 1, Root: block.Block.ParentRoot})
		store.mu.Unlock()
		admit()

		require.NoError(t, awaitOnBlock(t, done))
		requireBlockNotAdded(t, store, block)
	})

	t.Run("busy lock, the skipped re-check leaves it to the post-relock one", func(t *testing.T) {
		engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
		store, block := buildExAnteStorePendingLast(t, engine)
		done := make(chan error, 1)
		admit := parkBeforeAdmissionWait(t, store, func() {
			go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
		})

		// Keeping f.mu makes TryRLock fail, so the re-check inside the token is skipped
		// and the EL call goes ahead on a block that is already stale.
		store.finalizedCheckpoint.Store(solid.Checkpoint{Epoch: 0, Root: common.HexToHash("0xdead")})
		admit()
		awaitSignal(t, elEntered, "NewPayload to start with the re-check skipped")
		store.mu.Unlock()
		close(releaseEL)

		require.ErrorIs(t, awaitOnBlock(t, done), ErrNotFinalizedDescendant)
		requireBlockNotAdded(t, store, block)
	})
}

func TestOnBlockRejectsPayloadInvalidatedDuringValidation(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusNotValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")
	store.MarkPayloadInvalid(blockRoot, block.Block.Body.ExecutionPayload.BlockHash)
	close(releaseEL)

	err = awaitOnBlock(t, done)
	require.ErrorIs(t, err, ErrInvalidExecutionPayloadEnvelope)
	require.ErrorIs(t, err, ErrBlockInvalid)
}

// Invalid is terminal. A root invalidated while the EL call was in flight must not be
// reported as validated to a queued caller, nor have its validated marker revived.
func TestNewPayloadKeepsInvalidAheadOfValidated(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.mu.Lock()
		defer store.mu.Unlock()
		_, _, _ = store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
			blockRoot, block.Block, func() error { return nil }, nil, nil, nil)
	}()
	awaitSignal(t, elEntered, "NewPayload to start")

	// The root is invalidated while the EL is still working on it.
	store.payloadStatusByRoot.Add(blockRoot, execution_client.PayloadStatusInvalidated)
	close(releaseEL)
	awaitSignal(t, done, "the validating caller to finish")

	require.False(t, store.verifiedExecutionPayload.Contains(blockRoot),
		"a root invalidated during the call must not gain a validated marker")
}

// Two beacon blocks can carry the same execution payload. The invalid verdict must be
// cached against the payload, not only the beacon root, or the second one resends it.
func TestNewPayloadPublishesInvalidatedAgainstThePayload(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusInvalidated, errors.New("bad block"))
	store, block := buildExAnteStorePendingLast(t, engine)
	payload := block.Block.Body.ExecutionPayload
	selfConsistentPayload(t, block)
	executionHash := payload.BlockHash

	done := make(chan struct{})
	go func() {
		defer close(done)
		store.mu.Lock()
		defer store.mu.Unlock()
		_, _, _ = store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
			common.HexToHash("0xaaaa"), block.Block, func() error { return nil }, nil, nil, nil)
	}()
	awaitSignal(t, elEntered, "NewPayload to start")

	// Pin f.mu so nothing can be recorded after relock.
	pinned, unpin := make(chan struct{}), make(chan struct{})
	go func() {
		store.mu.Lock()
		close(pinned)
		<-unpin
		store.mu.Unlock()
	}()
	awaitSignal(t, pinned, "the competing writer to take the fork-choice lock")
	close(releaseEL)

	select {
	case store.payloadValidationAdmission <- struct{}{}:
	case <-time.After(lockScopeTimeout):
		t.Fatal("timed out waiting for the admission token to be released")
	}
	status, ok := store.executionPayloadStatus.Get(executionHash)
	require.True(t, ok, "the verdict must be cached against the payload before the token is released")
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	<-store.payloadValidationAdmission

	close(unpin)
	awaitSignal(t, done, "the validating caller to finish")

	// A different beacon root carrying the same payload must reuse that verdict. The mock
	// allows one call only, so a resend fails here.
	store.mu.Lock()
	second, _, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		common.HexToHash("0xbbbb"), block.Block, func() error { return nil }, nil, nil, nil)
	store.mu.Unlock()
	require.NoError(t, err)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, second)
}

// The verdict must also survive eviction from the bounded status caches: the authoritative
// invalid set outlives them and has to be consulted too.
func TestNewPayloadHonoursTheAuthoritativeInvalidSet(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(0)
	store, block := buildExAnteStorePendingLast(t, engine)
	payload := block.Block.Body.ExecutionPayload
	selfConsistentPayload(t, block)

	// Only the authoritative set knows, as it would be once the LRUs evicted the entry.
	store.invalidatedExecutionPayloads.Store(payload.BlockHash, &optimisticPayload{parentHash: new(payload.ParentHash)})

	store.mu.Lock()
	status, _, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		common.HexToHash("0xcccc"), block.Block, func() error { return nil }, nil, nil, nil)
	store.mu.Unlock()
	require.NoError(t, err)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
}

// stillAdmissible has to run after the admission token is acquired, not before. Running it
// earlier would re-open the window where a block goes stale while queued.
func TestNewPayloadChecksAdmissionOnlyAfterWinningTheToken(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(0)
	store, block := buildExAnteStorePendingLast(t, engine)

	// The channel is created lazily on first use, so make sure it exists before taking it.
	store.payloadValidationOnce.Do(func() { store.payloadValidationAdmission = make(chan struct{}, 1) })
	store.payloadValidationAdmission <- struct{}{}

	var checked atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	locked, done := make(chan struct{}), make(chan error, 1)
	go func() {
		store.mu.Lock()
		close(locked)
		_, _, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(ctx,
			common.HexToHash("0xbbbb"), block.Block, func() error {
				checked.Store(true)
				return nil
			}, nil, nil, nil)
		store.mu.Unlock()
		done <- err
	}()

	awaitSignal(t, locked, "the caller to take the fork-choice lock")
	cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrPayloadValidationInterrupted)
	case <-time.After(lockScopeTimeout):
		t.Fatal("the caller did not return after cancellation")
	}
	require.False(t, checked.Load(), "admission was checked before the token was won")
	<-store.payloadValidationAdmission
}

// A payload whose claimed hash does not match its contents is rejected for naming the
// wrong payload. That verdict says nothing about either identity, so repeating the
// submission must keep reaching the EL and must never blacklist the claimed hash.
func TestOnBlockMalformedHashIsNotCachedAgainstTheClaimedHash(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(2).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			return execution_client.PayloadStatusInvalidated, errors.New("mismatching hash")
		})
	store, block := buildExAnteStorePendingLast(t, engine)
	payload := block.Block.Body.ExecutionPayload
	payload.Transactions = solid.NewTransactionsSSZFromTransactions(nil)
	payload.Extra = solid.NewExtraData()
	claimed := payload.BlockHash
	derivedHash, err := payload.ComputeBlockHash(&block.Block.ParentRoot, common.Hash{}, nil)
	require.NoError(t, err)
	require.NotEqual(t, claimed, derivedHash, "the payload must not name its own hash")

	for range 2 {
		err = store.OnBlock(context.Background(), block, true, true, false)
		require.ErrorContains(t, err, "invalid execution payload hash")
		require.ErrorIs(t, err, ErrBlockInvalid)
	}

	_, cached := store.GetRecentExecutionPayloadStatus(claimed)
	require.False(t, cached, "a hash the payload never owned must not be blacklisted")
	require.False(t, store.executionHashMarkedInvalid(claimed))
	require.False(t, store.rootMarkedInvalid(common.Hash(mustRoot(t, block))))
}

func mustRoot(t *testing.T, block *cltypes.SignedBeaconBlock) common.Hash {
	t.Helper()
	root, err := block.Block.HashSSZ()
	require.NoError(t, err)
	return root
}

// The global admission token must never be held waiting on f.mu: whoever holds the lock
// may be in a slow EL call of its own, and every other payload would queue behind it.
func TestNewPayloadDoesNotWaitForTheLockWhileHoldingTheToken(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store, block := buildExAnteStorePendingLast(t, engine)

	// Occupy the token so the caller below parks on it with f.mu already released.
	store.payloadValidationOnce.Do(func() { store.payloadValidationAdmission = make(chan struct{}, 1) })
	store.payloadValidationAdmission <- struct{}{}

	var checked atomic.Bool
	blockRoot := mustRoot(t, block)
	locked, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		store.mu.Lock()
		close(locked)
		_, _, _ = store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
			blockRoot, block.Block, func() error {
				checked.Store(true)
				return nil
			}, nil, nil, nil)
		store.mu.Unlock()
	}()

	// Taking f.mu proves the caller released it, and holding it is the contention the
	// caller must not wait on once it wins the token.
	awaitSignal(t, locked, "the caller to take the fork-choice lock")
	store.mu.Lock()
	<-store.payloadValidationAdmission

	awaitSignal(t, elEntered, "NewPayload to start while the fork-choice lock is held")
	require.False(t, checked.Load(), "admission must be skipped rather than wait for the lock")
	store.mu.Unlock()
	close(releaseEL)
	awaitSignal(t, done, "the caller to finish")
}

// A caller that wins admission only after someone else validated the same payload
// must not send it to the EL a second time.
func TestNewPayloadForBlockWhileYieldingLockSkipsValidatedPayload(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	verified, err := lru.New[common.Hash, struct{}](8)
	require.NoError(t, err)
	f := &ForkChoiceStore{engine: engine, verifiedExecutionPayload: verified}
	block := cltypes.NewBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	blockRoot := common.HexToHash("0xabc")
	verified.Add(blockRoot, struct{}{})

	f.mu.Lock()
	status, _, err := f.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		blockRoot, block, func() error { return nil }, nil, nil, nil)
	locked := f.mu.TryLock()
	f.mu.Unlock()

	require.NoError(t, err)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
	require.False(t, locked, "the fork-choice lock must be held again when the helper returns")
}

// A cancelled EL call must still release f.mu, propagate the same error as before,
// and commit nothing.
func TestOnBlockCancelledNewPayloadLeavesStoreConsistent(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	elEntered := make(chan struct{})
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *cltypes.Eth1Block, _ *common.Hash, _ []common.Hash, _ []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			close(elEntered)
			<-ctx.Done()
			return execution_client.PayloadStatusNone, ctx.Err()
		})
	store, block := buildExAnteStorePendingLast(t, engine)

	ctx, cancel := context.WithCancel(context.Background())
	onBlockDone := make(chan error, 1)
	go func() { onBlockDone <- store.OnBlock(ctx, block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")
	cancel()

	select {
	case err := <-onBlockDone:
		require.ErrorIs(t, err, ErrNewPayloadNoStatus)
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlock did not finish after the EL call was cancelled")
	}

	require.True(t, store.mu.TryLock(), "the fork-choice lock must be free after a cancelled EL call")
	store.mu.Unlock()
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	_, ok := store.forkGraph.GetHeader(blockRoot)
	require.False(t, ok, "a block whose EL validation was cancelled must not be committed")
	require.False(t, store.verifiedExecutionPayload.Contains(blockRoot))
}

// Two OnBlock calls racing on the same block must both succeed and leave the payload
// validated, whichever order they win admission in.
func TestConcurrentOnBlockForSameBlockStaysConsistent(t *testing.T) {
	engine := execution_client.NewMockExecutionEngine(gomock.NewController(t))
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(1).
		DoAndReturn(func(context.Context, *cltypes.Eth1Block, *common.Hash, []common.Hash, []hexutil.Bytes) (execution_client.PayloadStatus, error) {
			return execution_client.PayloadStatusValidated, nil
		})
	store, block := buildExAnteStorePendingLast(t, engine)

	done := make(chan error, 2)
	for range 2 {
		go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
	}
	for range 2 {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(lockScopeTimeout):
			t.Fatal("concurrent OnBlock did not finish")
		}
	}

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.True(t, store.verifiedExecutionPayload.Contains(blockRoot))
	_, ok := store.forkGraph.GetHeader(blockRoot)
	require.True(t, ok)
	status, ok := store.executionPayloadStatus.Get(block.Block.Body.ExecutionPayload.BlockHash)
	require.True(t, ok)
	require.EqualValues(t, execution_client.PayloadStatusValidated, status)
}

// The status caches are bounded, so an invalid verdict published inside the admission
// token can be evicted before the caller relocks and makes it durable. A caller queued
// behind that window must still see it rather than spending another EL call.
func TestNewPayloadInvalidVerdictSurvivesStatusCacheEviction(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Return(execution_client.PayloadStatusInvalidated, errors.New("bad block")).
		Times(1)
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	executionHash := block.Block.Body.ExecutionPayload.BlockHash

	store.mu.Lock()
	status, _, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		blockRoot, block.Block, func() error { return nil }, nil, nil, nil)
	store.mu.Unlock()
	require.ErrorContains(t, err, "bad block")
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)

	// The caller has not relocked yet, so nothing durable exists. Dropping the bounded
	// caches here is what a busy node does between the publish and the durable write.
	store.payloadStatusByRoot.Purge()
	store.executionPayloadStatus.Purge()

	require.True(t, store.executionHashMarkedInvalid(executionHash),
		"a queued caller must still see the verdict after the bounded caches drop it")
}

// The in-flight entry only bridges the gap until the verdict is durable. Leaving it behind
// would be a permanent entry in an unbounded map, which is what the refcounted set avoids.
func TestOnBlockClearsTheInFlightInvalidEntry(t *testing.T) {
	engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusInvalidated, errors.New("bad block"))
	store, block := buildExAnteStorePendingLast(t, engine)
	selfConsistentPayload(t, block)
	executionHash := block.Block.Body.ExecutionPayload.BlockHash

	done := make(chan error, 1)
	go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
	awaitSignal(t, elEntered, "NewPayload to start")

	// Pin f.mu so the writer parks on its relock with the entry recorded but not durable.
	pinned, unpin := make(chan struct{}), make(chan struct{})
	go func() {
		store.mu.Lock()
		close(pinned)
		<-unpin
		store.mu.Unlock()
	}()
	awaitSignal(t, pinned, "the competing writer to take the fork-choice lock")
	close(releaseEL)

	select {
	case store.payloadValidationAdmission <- struct{}{}:
	case <-time.After(lockScopeTimeout):
		t.Fatal("timed out waiting for the admission token to be released")
	}
	_, recorded := store.inFlightInvalidPayloads.Load(executionHash)
	require.True(t, recorded, "the writer must record its verdict before releasing the token")
	<-store.payloadValidationAdmission

	close(unpin)
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(lockScopeTimeout):
		t.Fatal("OnBlock did not finish after the lock was released")
	}

	_, stillInFlight := store.inFlightInvalidPayloads.Load(executionHash)
	require.False(t, stillInFlight, "the writer must retract its entry once the verdict is durable")
	_, durable := store.invalidatedExecutionPayloads.Load(executionHash)
	require.True(t, durable, "the verdict the entry stood in for must have been made durable")
}

// A caller that short-circuits on somebody else's verdict derives nothing, so it must not
// report a published hash: its defer would otherwise retract the writer's entry.
func TestNewPayloadFastPathPublishesNothingToRetract(t *testing.T) {
	ctrl := gomock.NewController(t)
	engine := execution_client.NewMockExecutionEngine(ctrl)
	engine.EXPECT().
		NewPayload(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
		Times(0)
	store, block := buildExAnteStorePendingLast(t, engine)
	// A distinct hash, so "published nothing" is not the zero value by accident.
	executionHash := common.HexToHash("0xbeef")
	block.Block.Body.ExecutionPayload.BlockHash = executionHash
	store.inFlightInvalidPayloads.Store(executionHash, struct{}{})
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	store.mu.Lock()
	status, published, err := store.newPayloadForBlockWhileYieldingForkChoiceLock(context.Background(),
		blockRoot, block.Block, func() error { return nil }, nil, nil, nil)
	store.mu.Unlock()

	require.NoError(t, err)
	require.EqualValues(t, execution_client.PayloadStatusInvalidated, status)
	require.Equal(t, common.Hash{}, published, "the fast path must not claim the writer's entry")
	_, held := store.inFlightInvalidPayloads.Load(executionHash)
	require.True(t, held, "the writer's entry must survive a non-writer passing through")
}

// UpdateValidatorsCustody writes the indexing DB, so it must run without f.mu: the fork
// choice stage holds an indexing-DB write tx while it waits for f.mu.
func TestOnBlockUpdatesValidatorsCustodyWithoutForkChoiceLock(t *testing.T) {
	store, block := buildExAnteStorePendingLast(t, nil)
	store.localValidators.SetFeeRecipient(0, common.Address{})
	peerDas := das_mock.NewMockPeerDas(gomock.NewController(t))
	peerDas.EXPECT().IsArchivedMode().Return(false).AnyTimes()
	peerDas.EXPECT().UpdateValidatorsCustody(gomock.Any()).Times(1).Do(func(uint64) {
		require.True(t, store.mu.TryLock(), "UpdateValidatorsCustody must not run under the fork-choice lock")
		store.mu.Unlock()
	})
	store.InitPeerDas(peerDas)

	require.NoError(t, store.OnBlock(context.Background(), block, false, true, false))
}

// A newPayload verdict says nothing about the beacon block: its payload may build on another
// execution block than the payload of ParentRoot, which only the state transition checks. The
// optimistic store is updated only once the block passed the state transition.
func TestOnBlockUpdatesOptimisticStoreOnlyAfterImport(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status           execution_client.PayloadStatus
		corrupt          bool
		parentOptimistic bool
		blockOptimistic  bool
	}{
		{name: "VALID, imported", status: execution_client.PayloadStatusValidated},
		{name: "VALID, fails the state transition", status: execution_client.PayloadStatusValidated, corrupt: true, parentOptimistic: true},
		{name: "NOT_VALIDATED, imported", status: execution_client.PayloadStatusNotValidated, parentOptimistic: true, blockOptimistic: true},
		{name: "NOT_VALIDATED, fails the state transition", status: execution_client.PayloadStatusNotValidated, corrupt: true, parentOptimistic: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, _, releaseEL := blockingEngine(t, 1, tc.status, nil)
			close(releaseEL)
			store, block := buildExAnteStorePendingLast(t, engine)
			parentRoot := block.Block.ParentRoot
			parent, ok := store.forkGraph.GetBlock(parentRoot)
			require.True(t, ok)
			require.NoError(t, store.optimisticStore.AddOptimisticCandidate(parentRoot, parent.Block))
			require.True(t, store.IsRootOptimistic(parentRoot))
			if tc.corrupt {
				// The fixture states are pre-merge, so the transition skips the parent hash check.
				// A broken proposer signature fails the transition after the EL verdict instead.
				block.Block.StateRoot = common.HexToHash("0xfeed")
			}
			blockRoot := mustRoot(t, block)

			err := store.OnBlock(context.Background(), block, true, true, false)
			if tc.corrupt {
				require.ErrorContains(t, err, "invalid block signature")
				requireBlockNotAdded(t, store, block)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.parentOptimistic, store.IsRootOptimistic(parentRoot))
			require.Equal(t, tc.blockOptimistic, store.IsRootOptimistic(blockRoot))
		})
	}
}

// A VALID block validates only its own chain: an optimistic block of another fork stays optimistic,
// also with a lower execution block number.
func TestOnBlockKeepsLowerNumberedOptimisticRootOfOtherFork(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	block := blocks[0]
	store := newBlockTestStore(t, anchor)
	store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
	store.OnTick(slotStartTimeMs(store, block.Block.Slot))
	blockNumber := block.Block.Body.ExecutionPayload.BlockNumber
	require.Positive(t, blockNumber)
	sideRoot := common.HexToHash("0x51de")
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(sideRoot, &cltypes.BeaconBlock{
		Body: &cltypes.BeaconBody{ExecutionPayload: &cltypes.Eth1Block{BlockHash: sideRoot, BlockNumber: blockNumber - 1}},
	}))

	require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	require.True(t, store.IsRootOptimistic(sideRoot))
}

// A caller that waits for a same-root import releases f.mu after its NOT_VALIDATED verdict.
// If the payload is resolved VALID in that window, the caller must not put the root back into
// the optimistic store when it resumes: nothing would remove it again. An INVALID payload
// rejects the block. Without a recorded verdict the root has to stay optimistic, even if its
// tracking entry is gone.
func TestOnBlockSkipsStaleOptimisticVerdictAfterSameRootWait(t *testing.T) {
	for _, tc := range []struct {
		name       string
		duringWait func(store *ForkChoiceStore, payload *cltypes.Eth1Block)
		optimistic bool
		invalid    bool
	}{
		{
			name: "payload resolved VALID",
			duringWait: func(store *ForkChoiceStore, payload *cltypes.Eth1Block) {
				store.validateOptimisticPayloadChainLocked(payload)
			},
		},
		{
			name: "payload resolved INVALID",
			duringWait: func(store *ForkChoiceStore, payload *cltypes.Eth1Block) {
				store.invalidateOptimisticPayloadsLocked([]common.Hash{payload.BlockHash})
			},
			invalid: true,
		},
		{
			// Pruning can drop the entry without a verdict, so its absence alone must not
			// count as one.
			name: "tracking entry dropped without a verdict",
			duringWait: func(store *ForkChoiceStore, payload *cltypes.Eth1Block) {
				store.optimisticPayloads.Delete(payload.BlockHash)
			},
			optimistic: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			store, block := newBlockTestStore(t, anchor), blocks[0]
			engine, elEntered, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusNotValidated, nil)
			store.engine = engine
			store.OnTick(slotStartTimeMs(store, block.Block.Slot))
			blockRoot := mustRoot(t, block)
			payload := block.Block.Body.ExecutionPayload

			// Stand in for a same-root import that is still in flight.
			settled := make(chan struct{})
			store.mu.Lock()
			if store.blockImportsInFlight == nil {
				store.blockImportsInFlight = make(map[common.Hash]chan struct{})
			}
			store.blockImportsInFlight[blockRoot] = settled
			store.mu.Unlock()

			done := make(chan error, 1)
			go func() { done <- store.OnBlock(context.Background(), block, true, true, false) }()
			awaitSignal(t, elEntered, "NewPayload to start")
			close(releaseEL)

			// The caller tracks the payload under f.mu and keeps the lock until the same-root
			// wait releases it, so holding f.mu with the payload tracked means it is waiting.
			require.Eventually(t, func() bool {
				_, tracked := store.optimisticPayloads.Load(payload.BlockHash)
				return tracked
			}, lockScopeTimeout, time.Millisecond)
			store.mu.Lock()
			tc.duringWait(store, payload)
			delete(store.blockImportsInFlight, blockRoot)
			close(settled)
			store.mu.Unlock()

			err := awaitOnBlock(t, done)
			if tc.invalid {
				require.ErrorIs(t, err, ErrBlockInvalid)
				requireBlockNotAdded(t, store, block)
			} else {
				require.NoError(t, err)
				_, ok := store.forkGraph.GetHeader(blockRoot)
				require.True(t, ok)
			}
			require.Equal(t, tc.optimistic, store.IsRootOptimistic(blockRoot))
		})
	}
}

// prunedHeaderGraph stands in for a fork graph that pruned the header of one block.
type prunedHeaderGraph struct {
	fork_graph.ForkGraph
	pruned common.Hash
}

func (g prunedHeaderGraph) GetHeader(root common.Hash) (*cltypes.BeaconBlockHeader, bool) {
	if root == g.pruned {
		return nil, false
	}
	return g.ForkGraph.GetHeader(root)
}

// A VALID block validates its optimistic ancestors also behind a block that forward sync
// imported, after the fork graph pruned that block.
func TestValidPayloadValidatesOptimisticAncestorsBehindPrunedForwardSyncBlock(t *testing.T) {
	engine, _, releaseEL := blockingEngine(t, 1, execution_client.PayloadStatusNotValidated, nil)
	close(releaseEL)
	store, b3a, _, bd4 := buildExAnteStoreBeforeBlocks(t, engine, nil)
	store.OnTick(0)
	store.OnTick(12 * 1000)
	// R (NOT_VALIDATED) <- b3a (forward sync, pruned later) <- bd4 (NOT_VALIDATED, VALID later)
	rootR := b3a.Block.ParentRoot
	blockR := cltypes.NewSignedBeaconBlock(store.beaconCfg, clparams.BellatrixVersion)
	blockR.Block.Body.ExecutionPayload.BlockHash = common.HexToHash("0xfeed")
	require.NoError(t, store.optimisticStore.AddOptimisticCandidate(rootR, blockR.Block))
	require.NoError(t, store.OnBlock(context.Background(), b3a, false, true, false))
	store.OnTick(36 * 1000)
	require.NoError(t, store.OnBlock(context.Background(), bd4, true, true, false))
	bd4Root := mustRoot(t, bd4)
	require.True(t, store.optimisticStore.IsOptimistic(bd4Root))

	store.forkGraph = prunedHeaderGraph{ForkGraph: store.forkGraph, pruned: mustRoot(t, b3a)}
	store.mu.Lock()
	store.validateOptimisticPayloadChainLocked(bd4.Block.Body.ExecutionPayload)
	store.mu.Unlock()

	require.False(t, store.optimisticStore.IsOptimistic(bd4Root))
	require.False(t, store.optimisticStore.IsOptimistic(rootR))
}

func TestLateValidReplyAfterChildImportKeepsStallGateClosed(t *testing.T) {
	blocks, anchor, _ := tests.GetBellatrixRandom()
	store := newBlockTestStore(t, anchor)
	store.engine = newReturningEngine(t, execution_client.PayloadStatusNotValidated, nil)
	for _, block := range blocks[:2] {
		store.OnTick(slotStartTimeMs(store, block.Block.Slot))
		require.NoError(t, store.OnBlock(t.Context(), block, true, true, false))
	}
	head, _, err := store.GetHead(nil)
	require.NoError(t, err)
	child := blocks[2]
	require.Equal(t, child.Block.ParentRoot, head)
	headState, err := store.GetStateAtBlockRoot(head)
	require.NoError(t, err)
	require.NoError(t, store.syncedDataManager.OnHeadState(headState))
	store.MarkStallObserved(child.Block.Slot, store.HighestSeen())
	require.True(t, store.StallObserved(child.Block.Slot) && store.syncedDataManager.SelectedHeadMatchesPublished())
	store.OnTick(slotStartTimeMs(store, child.Block.Slot))
	require.NoError(t, store.OnBlock(t.Context(), child, false, true, false))
	store.OnHeadPayloadValidated(head, blocks[1].Block.Body.ExecutionPayload.BlockHash)
	require.Equal(t, head, store.validatedHead)
	selected, _, known := store.syncedDataManager.SelectedHead()
	require.True(t, known, "the child import and the late VALID reply dropped the synced selection")
	require.Equal(t, head, selected)
	require.Falsef(t, store.StallObserved(child.Block.Slot) && store.syncedDataManager.SelectedHeadMatchesPublished(),
		"stall gate open on head slot %d after importing child at slot %d", blocks[1].Block.Slot, child.Block.Slot)
}

func TestChildImportClosesStallGateSelectedDuringValidation(t *testing.T) {
	blocks, anchor, _ := tests.GetCapellaRandom()
	store := newBlockTestStore(t, anchor)
	parent, child := blocks[0], blocks[1]
	store.OnTick(slotStartTimeMs(store, child.Block.Slot))
	require.NoError(t, store.OnBlock(t.Context(), parent, false, true, false))
	parentRoot := mustRoot(t, parent)
	parentState, err := store.GetStateAtBlockRoot(parentRoot)
	require.NoError(t, err)
	require.NoError(t, store.syncedDataManager.OnHeadState(parentState))
	store.MarkStallObserved(child.Block.Slot, store.HighestSeen())
	engine, entered, release := blockingEngine(t, 1, execution_client.PayloadStatusValidated, nil)
	store.engine = engine
	imported := make(chan error, 1)
	go func() { imported <- store.OnBlock(t.Context(), child, true, true, false) }()
	awaitSignal(t, entered, "child payload validation")
	before, _, headErr := store.GetHead(nil)
	close(release)
	require.NoError(t, <-imported)
	require.NoError(t, headErr)
	require.Equal(t, parentRoot, before)
	selected, _, known := store.syncedDataManager.SelectedHead()
	require.True(t, known, "the child import dropped the synced selection")
	require.Equal(t, parentRoot, selected)
	require.Falsef(t, store.StallObserved(child.Block.Slot) && store.syncedDataManager.SelectedHeadMatchesPublished(),
		"stall gate open on parent slot %d after importing child at slot %d", parent.Block.Slot, child.Block.Slot)
}

func TestValidVerdictReachesBlockThatEnteredOptimisticStoreAfterItsDescendants(t *testing.T) {
	for _, validHeadBeforeReply := range []bool{false, true} {
		t.Run(fmt.Sprintf("validHeadBeforeReply=%t", validHeadBeforeReply), func(t *testing.T) {
			blocks, anchor, _ := tests.GetBellatrixRandom()
			p, m, v := blocks[0], blocks[1], blocks[2]
			store := newBlockTestStore(t, anchor)
			engine, entered, release := blockingEngine(t, 1, execution_client.PayloadStatusNotValidated, nil)
			store.engine = engine
			store.OnTick(slotStartTimeMs(store, v.Block.Slot))
			done := make(chan error, 1)
			go func() { done <- store.OnBlock(t.Context(), p, true, true, false) }()
			awaitSignal(t, entered, "NewPayload(P)")
			require.NoError(t, store.OnBlock(t.Context(), p, false, true, false))
			require.NoError(t, store.OnBlock(t.Context(), m, false, true, false))
			if validHeadBeforeReply {
				store.OnHeadPayloadValidated(mustRoot(t, m), m.Block.Body.ExecutionPayload.BlockHash)
			}
			close(release)
			require.NoError(t, awaitOnBlock(t, done))
			require.Equal(t, !validHeadBeforeReply, store.IsRootOptimistic(mustRoot(t, p)))
			require.Equal(t, !validHeadBeforeReply, store.optimisticStore.IsOptimistic(mustRoot(t, p)))

			store.engine = newReturningEngine(t, execution_client.PayloadStatusValidated, nil)
			require.NoError(t, store.OnBlock(t.Context(), v, true, true, false))
			require.False(t, store.optimisticStore.IsOptimistic(mustRoot(t, v)))
			require.False(t, store.optimisticStore.IsOptimistic(mustRoot(t, p)))
		})
	}
}
