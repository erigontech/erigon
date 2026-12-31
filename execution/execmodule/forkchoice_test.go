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

package execmodule_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/blockgen"
)

func TestPruneRunsForkchoicePipeline(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks))
	m.ExecModule.Drain()
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStagePruneProgress(tx, stages.Execution, 0)
	}))
	provider, ok := m.DB.(state.HasAgg)
	require.True(t, ok)
	agg, ok := provider.Agg().(*state.Aggregator)
	require.True(t, ok)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var observed []state.MaintenancePoint
	agg.SetMaintenanceObserver(func(observerCtx context.Context, event state.MaintenanceEvent) {
		if event.Point != state.MaintenancePruneReady && event.Point != state.MaintenancePruneCommitted {
			return
		}
		observed = append(observed, event.Point)
		ready, err := m.ExecModule.Ready(t.Context())
		require.NoError(t, err)
		require.False(t, ready, "pruning must hold the execution semaphore through commit")
		cancel()
		require.NoError(t, observerCtx.Err(), "caller cancellation must not release an active prune barrier")
	})
	defer agg.SetMaintenanceObserver(nil)

	finished, err := m.ExecModule.Prune(ctx)
	require.NoError(t, err)
	require.NotNil(t, finished)
	<-finished
	require.Equal(t, []state.MaintenancePoint{state.MaintenancePruneReady, state.MaintenancePruneCommitted}, observed)
	require.NoError(t, m.DB.View(t.Context(), func(tx kv.Tx) error {
		progress, err := stages.GetStagePruneProgress(tx, stages.Execution)
		require.NoError(t, err)
		require.Equal(t, chain.TopBlock.NumberU64(), progress, "the full pruning pipeline must run")
		return nil
	}))
	ready, err := m.ExecModule.Ready(t.Context())
	require.NoError(t, err)
	require.True(t, ready, "pruning must release the execution semaphore")
}

func TestRepeatedForkchoicePersistsFinality(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		storedFinality              bool
		updateSafe, updateFinalized bool
	}{
		{name: "initialize_both", updateSafe: true, updateFinalized: true},
		{name: "update_both", storedFinality: true, updateSafe: true, updateFinalized: true},
		{name: "update_safe_only", storedFinality: true, updateSafe: true},
		{name: "update_finalized_only", storedFinality: true, updateFinalized: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := execmoduletester.New(t)
			chain, err := m.GenerateChain(4, nil)
			require.NoError(t, err)
			var previousSafe, previousFinalized common.Hash
			fcuOpts := make([][]execmoduletester.UFCOpt, len(chain.Blocks))
			if tc.storedFinality {
				previousSafe, previousFinalized = chain.Blocks[2].Hash(), chain.Blocks[1].Hash()
				fcuOpts[len(fcuOpts)-1] = []execmoduletester.UFCOpt{
					execmoduletester.WithSafeHash(previousSafe),
					execmoduletester.WithFinalisedHash(previousFinalized),
				}
			}
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks, execmoduletester.WithFcuOptSeq(fcuOpts)))
			m.ExecModule.Drain()

			head := chain.TopBlock.Hash()
			var safe, finalized common.Hash
			wantSafe, wantFinalized := previousSafe, previousFinalized
			if tc.updateSafe {
				safe = head
				wantSafe = safe
			}
			if tc.updateFinalized {
				finalized = chain.Blocks[2].Hash()
				wantFinalized = finalized
			}
			result, err := m.ExecModule.UpdateForkChoice(t.Context(), head, safe, finalized)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			m.ExecModule.Drain()
			assertPersistedForkchoice(t, m.DB, head, wantSafe, wantFinalized)

			result, err = m.ExecModule.UpdateForkChoice(t.Context(), head, common.Hash{0xff}, wantFinalized)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusInvalidForkchoice, result.Status)
			m.ExecModule.Drain()
			assertPersistedForkchoice(t, m.DB, head, wantSafe, wantFinalized)

			result, err = m.ExecModule.UpdateForkChoice(t.Context(), chain.Blocks[0].Hash(), common.Hash{}, common.Hash{})
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			m.ExecModule.Drain()
			assertPersistedForkchoice(t, m.DB, head, wantSafe, wantFinalized)
		})
	}
}

func TestRepeatedForkchoiceRepairsHeadHeader(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks))
	m.ExecModule.Drain()
	head, safe, finalized := chain.TopBlock.Hash(), chain.Blocks[2].Hash(), chain.Blocks[1].Hash()
	result, err := m.ExecModule.UpdateForkChoice(t.Context(), head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	m.ExecModule.Drain()
	assertPersistedForkchoice(t, m.DB, head, safe, finalized)

	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteHeadHeaderHash(tx, chain.Blocks[0].Hash())
	}))
	result, err = m.ExecModule.UpdateForkChoice(t.Context(), head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	m.ExecModule.Drain()
	assertPersistedForkchoice(t, m.DB, head, safe, finalized)
}

func TestRepeatedForkchoiceDoesNotWaitForWriter(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks))
	m.ExecModule.Drain()
	head, safe, finalized := chain.TopBlock.Hash(), chain.Blocks[2].Hash(), chain.Blocks[1].Hash()
	result, err := m.ExecModule.UpdateForkChoice(t.Context(), head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	m.ExecModule.Drain()

	for _, tc := range []struct {
		name            string
		safe, finalized common.Hash
	}{
		{name: "unchanged_hashes", safe: safe, finalized: finalized},
		{name: "zero_safe_and_finalized"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer m.ExecModule.Drain()
			writer, err := m.DB.BeginTemporalRw(t.Context())
			require.NoError(t, err)
			defer writer.Rollback()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			result, err := m.ExecModule.UpdateForkChoice(ctx, head, tc.safe, tc.finalized)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status, "unchanged markers must not need the MDBX writer lock")
		})
	}

	assertPersistedForkchoice(t, m.DB, head, safe, finalized)
}

func TestRepeatedForkchoicePersistsAfterCallerTimeout(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks))
	m.ExecModule.Drain()
	head, safe, finalized := chain.TopBlock.Hash(), chain.Blocks[2].Hash(), chain.Blocks[1].Hash()

	// Release the writer before draining, including on assertion failures.
	defer m.ExecModule.Drain()
	writer, err := m.DB.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer writer.Rollback()
	previousSafe, previousFinalized := rawdb.ReadForkchoiceSafe(writer), rawdb.ReadForkchoiceFinalized(writer)
	require.NotEqual(t, safe, previousSafe)
	require.NotEqual(t, finalized, previousFinalized)

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result, err := m.ExecModule.UpdateForkChoice(ctx, head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBusy, result.Status, "changed markers cannot succeed before the durable write")
	require.True(t, result.UpdateInProgress)
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		ready, err := m.ExecModule.Ready(t.Context())
		require.NoError(collect, err)
		require.False(collect, ready, "the pending marker update must hold the execution semaphore")
	}, time.Minute, 10*time.Millisecond)
	assertPersistedForkchoice(t, m.DB, head, previousSafe, previousFinalized)

	result, err = m.ExecModule.UpdateForkChoice(ctx, head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBusy, result.Status)
	require.False(t, result.UpdateInProgress)

	writer.Rollback()
	idleCtx, idleCancel := context.WithTimeout(t.Context(), time.Minute)
	defer idleCancel()
	m.ExecModule.WaitIdle(idleCtx)
	require.NoError(t, idleCtx.Err(), "the marker update must finish after the writer is released")
	assertPersistedForkchoice(t, m.DB, head, safe, finalized)
	result, err = m.ExecModule.UpdateForkChoice(idleCtx, head, safe, finalized)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status, "later FCUs must be able to acquire the execution semaphore")
}

func TestRepeatedForkchoiceWithLaggingFinish(t *testing.T) {
	for _, tc := range []struct {
		name               string
		requestedHeadIndex int
		ignored            bool
	}{
		{name: "below_finality", requestedHeadIndex: 0, ignored: true},
		{name: "at_finality", requestedHeadIndex: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := execmoduletester.New(t)
			chain, err := m.GenerateChain(4, nil)
			require.NoError(t, err)
			require.NoError(t, m.InsertValidateAndUfc1By1(t.Context(), chain.Blocks))
			m.ExecModule.Drain()
			head, safe, finalized := chain.TopBlock.Hash(), chain.Blocks[2].Hash(), chain.Blocks[1].Hash()
			result, err := m.ExecModule.UpdateForkChoice(t.Context(), head, safe, finalized)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			m.ExecModule.Drain()

			requestedHead := chain.Blocks[tc.requestedHeadIndex]
			// A matching Finish height must not override stored finality, even when
			// stage progress and forkchoice markers disagree.
			require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
				return stages.SaveStageProgress(tx, stages.Finish, requestedHead.NumberU64())
			}))
			result, err = m.ExecModule.UpdateForkChoice(t.Context(), requestedHead.Hash(), requestedHead.Hash(), requestedHead.Hash())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			require.Equal(t, requestedHead.Hash(), result.LatestValidHash)
			m.ExecModule.Drain()

			wantHead, wantSafe, wantFinalized := head, safe, finalized
			if !tc.ignored {
				wantHead, wantSafe, wantFinalized = requestedHead.Hash(), requestedHead.Hash(), requestedHead.Hash()
			}
			assertPersistedForkchoice(t, m.DB, wantHead, wantSafe, wantFinalized)
		})
	}
}

func TestInvalidForkchoiceDoesNotCommitCatchup(t *testing.T) {
	for _, field := range []string{"safe", "finalized"} {
		t.Run(field, func(t *testing.T) {
			m := execmoduletester.New(t)
			chain, err := m.GenerateChain(99, nil)
			require.NoError(t, err)
			status, err := m.InsertBlocks(t.Context(), chain.Blocks)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, status)
			head := chain.Blocks[0].Hash()
			require.Equal(t, execmodule.ExecutionStatusSuccess, updateForkChoice(t, m, head, head, head).Status)

			safe, finalized := head, head
			if field == "safe" {
				safe = common.Hash{0xde}
			} else {
				finalized = common.Hash{0xde}
			}
			result := updateForkChoice(t, m, chain.TopBlock.Hash(), safe, finalized)
			require.Equal(t, execmodule.ExecutionStatusInvalidForkchoice, result.Status)
			assertPersistedForkchoice(t, m.DB, head, head, head)
			require.Zero(t, canonicalHashAt(t, m, 2))
			require.Equal(t, execmodule.ExecutionStatusSuccess, updateForkChoice(t, m, head, head, head).Status)
			require.Equal(t, execmodule.ExecutionStatusSuccess, updateForkChoice(t, m, chain.TopBlock.Hash(), chain.Blocks[1].Hash(), head).Status)
		})
	}
}

func TestInvalidSafeHashStopsCatchupBeforeBlockExecution(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(20, nil)
	require.NoError(t, err)
	bad := tamperBlockGasUsed(t, chain.TopBlock, 1)
	chain.Blocks[len(chain.Blocks)-1] = bad
	status, err := m.InsertBlocks(t.Context(), chain.Blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)

	result := updateForkChoice(t, m, bad.Hash(), common.Hash{0xde}, common.Hash{})
	require.Equal(t, execmodule.ExecutionStatusInvalidForkchoice, result.Status)
	require.Zero(t, canonicalHashAt(t, m, 1))
	result = updateForkChoice(t, m, bad.Hash(), common.Hash{}, common.Hash{})
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
}

func TestForkchoiceHashesAcrossCatchupBatches(t *testing.T) {
	var commits int
	m := execmoduletester.New(t, execmoduletester.WithBatchSize(1), execmoduletester.WithStepSize(16), execmoduletester.WithLoopBlockLimit(8),
		execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
			if point == execmodule.StateTransitionFCUCatchupCommitComplete {
				commits++
			}
		}))
	chain, err := m.GenerateChain(30, nil)
	require.NoError(t, err)
	status, err := m.InsertBlocks(t.Context(), chain.Blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)

	head, safe, finalized := chain.TopBlock.Hash(), chain.Blocks[28].Hash(), chain.Blocks[10].Hash()
	result := updateForkChoice(t, m, head, common.Hash{0xde}, finalized)
	require.Equal(t, execmodule.ExecutionStatusInvalidForkchoice, result.Status)
	require.Zero(t, commits)

	result = updateForkChoice(t, m, head, safe, finalized)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	require.Greater(t, commits, 1)
	assertPersistedForkchoice(t, m.DB, head, safe, finalized)
}

func TestForkchoiceKeepsInsertedBodyVisibleUntilCommit(t *testing.T) {
	var checkBody func(execmodule.StateTransitionPoint)
	m := execmoduletester.New(t, execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
		if checkBody != nil && (point == execmodule.StateTransitionOverlayPublished || point == execmodule.StateTransitionCommitReady) {
			checkBody(point)
		}
	}))
	m.ExecModule.Drain()
	chain, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	status, err := m.InsertBlocks(t.Context(), chain.Blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	hash := chain.TopBlock.Hash()
	before, err := m.ExecModule.GetBody(t.Context(), &hash, nil)
	require.NoError(t, err)
	require.NotNil(t, before)
	var checked []execmodule.StateTransitionPoint
	checkBody = func(point execmodule.StateTransitionPoint) {
		body, err := m.ExecModule.GetBody(t.Context(), &hash, nil)
		if err != nil || body == nil {
			t.Errorf("inserted body missing at %v: body=%v err=%v", point, body, err)
		}
		checked = append(checked, point)
	}
	result, err := m.UpdateForkChoice(t.Context(), chain.TopBlock.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	m.ExecModule.Drain()
	require.Equal(t, []execmodule.StateTransitionPoint{execmodule.StateTransitionOverlayPublished, execmodule.StateTransitionCommitReady}, checked)
	var fallback bool
	m.ExecModule.SetPublishedSD(func() *execctx.SharedDomains {
		fallback = true
		return nil
	})
	after, err := m.ExecModule.GetBody(t.Context(), &hash, nil)
	require.NoError(t, err)
	require.NotNil(t, after)
	require.True(t, fallback)
}

func TestCatchupCommitObservations(t *testing.T) {
	var mu sync.Mutex
	var observed []execmodule.StateTransitionPoint
	m := execmoduletester.New(t, execmoduletester.WithStateTransitionObserver(func(_ context.Context, point execmodule.StateTransitionPoint) {
		mu.Lock()
		defer mu.Unlock()
		observed = append(observed, point)
	}))
	m.ExecModule.Drain()
	mu.Lock()
	observed = nil
	mu.Unlock()
	chain, err := m.GenerateChain(20, nil)
	require.NoError(t, err)
	status, err := m.InsertBlocks(t.Context(), chain.Blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	result, err := m.UpdateForkChoice(t.Context(), chain.TopBlock.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
	m.ExecModule.Drain()

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []execmodule.StateTransitionPoint{
		execmodule.StateTransitionFCUCatchupCommitReady,
		execmodule.StateTransitionFCUCatchupCommitComplete,
		execmodule.StateTransitionOverlayPublished,
		execmodule.StateTransitionCommitReady,
		execmodule.StateTransitionCommitComplete,
		execmodule.StateTransitionOverlayCleared,
	}, observed)
}

func assertPersistedForkchoice(t *testing.T, db kv.RoDB, head, safe, finalized common.Hash) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		require.Equal(t, head, rawdb.ReadHeadBlockHash(tx), "head block marker")
		require.Equal(t, head, rawdb.ReadHeadHeaderHash(tx), "head header marker")
		require.Equal(t, head, rawdb.ReadForkchoiceHead(tx), "forkchoice head marker")
		require.Equal(t, safe, rawdb.ReadForkchoiceSafe(tx), "safe marker")
		require.Equal(t, finalized, rawdb.ReadForkchoiceFinalized(tx), "finalized marker")
		return nil
	}))
}

func TestForkchoiceMissingSegmentReportsMissingHeader(t *testing.T) {
	m := execmoduletester.New(t)
	chain, err := m.GenerateChain(4, nil)
	require.NoError(t, err)
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, b := range chain.Blocks[2:] {
			if err := rawdb.WriteHeader(tx, b.Header()); err != nil {
				return err
			}
		}
		return nil
	}))
	missing := chain.Blocks[1]
	// The genesis forkchoice update of New can still hold the semaphore, which would answer Busy.
	m.ExecModule.WaitIdle(t.Context())

	result, err := m.ExecModule.UpdateForkChoice(t.Context(), chain.TopBlock.Hash(), common.Hash{}, common.Hash{})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusMissingSegment, result.Status)
	require.Equal(t, missing.Hash(), result.MissingHash)
}

func TestForkchoiceAcceptsFrozenFinalityWithoutTotalDifficulty(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	m := execmoduletester.New(t, execmoduletester.WithE2RetireStep(10), execmoduletester.WithMaxReorgDepth(1))
	require.NoError(t, m.WaitForBlockRetirement(ctx))
	chain, err := m.GenerateChain(12, nil)
	require.NoError(t, err)
	status, err := m.InsertBlocks(ctx, chain.Blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
	for _, b := range chain.Blocks[10:] {
		result, err := m.UpdateForkChoice(ctx, b.Header())
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
		require.NoError(t, m.WaitForBlockRetirement(ctx))
	}
	m.ExecModule.Drain()
	require.NoError(t, m.BlockSnapshots.OpenFolder())
	require.Equal(t, uint64(9), m.BlockReader.FrozenBlocks())

	fork, err := m.GenerateChainFrom(chain.Blocks[3], 1, func(_ int, gen *blockgen.BlockGen) {
		gen.SetCoinbase(common.Address{1})
	})
	require.NoError(t, err)
	forkHeader := fork.TopBlock.Header()

	// Blocks 1-8 lose the rows that pruneCanonicalMarkers deletes; blocks 9 and 10 lose only their TD.
	// InsertBlocks skips frozen heights, so the side header is written directly and has no TD.
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		if err := rawdb.WriteHeader(tx, forkHeader); err != nil {
			return err
		}
		for i, b := range chain.Blocks[:10] {
			hash := b.Hash()
			if err := tx.Delete(kv.HeaderTD, dbutils.HeaderKey(b.NumberU64(), hash)); err != nil {
				return err
			}
			if i >= 8 {
				continue
			}
			if err := tx.Delete(kv.HeaderNumber, hash[:]); err != nil {
				return err
			}
			if err := tx.Delete(kv.HeaderCanonical, hexutil.EncodeTs(b.NumberU64())); err != nil {
				return err
			}
		}
		return nil
	}))

	head := chain.TopBlock.Hash()
	frozenCanonical := chain.Blocks[4].Hash()
	for _, tc := range []struct {
		name            string
		safe, finalized common.Hash
		want            execmodule.ExecutionStatus
	}{
		{name: "frozen_canonical", safe: frozenCanonical, finalized: frozenCanonical, want: execmodule.ExecutionStatusSuccess},
		{name: "frozen_non_canonical", safe: fork.TopBlock.Hash(), finalized: fork.TopBlock.Hash(), want: execmodule.ExecutionStatusInvalidForkchoice},
		{name: "unknown", safe: common.Hash{0xff}, finalized: common.Hash{0xff}, want: execmodule.ExecutionStatusInvalidForkchoice},
		{name: "last_frozen_without_td", safe: chain.Blocks[8].Hash(), finalized: chain.Blocks[8].Hash(), want: execmodule.ExecutionStatusSuccess},
		{name: "unfrozen_without_td", safe: chain.Blocks[9].Hash(), finalized: chain.Blocks[9].Hash(), want: execmodule.ExecutionStatusInvalidForkchoice},
		{name: "safe_frozen_finalized_zero", safe: frozenCanonical, want: execmodule.ExecutionStatusSuccess},
		{name: "safe_frozen_finalized_side", safe: frozenCanonical, finalized: fork.TopBlock.Hash(), want: execmodule.ExecutionStatusInvalidForkchoice},
		{name: "safe_unfrozen_finalized_frozen", safe: chain.Blocks[10].Hash(), finalized: frozenCanonical, want: execmodule.ExecutionStatusSuccess},
		{name: "finalized_genesis", safe: frozenCanonical, finalized: m.Genesis.Hash(), want: execmodule.ExecutionStatusSuccess},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer m.ExecModule.Drain()
			result, err := m.ExecModule.UpdateForkChoice(ctx, head, tc.safe, tc.finalized)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.Status)
			if tc.finalized == (common.Hash{}) {
				return
			}
			canonical, err := m.ExecModule.IsCanonicalHash(ctx, tc.finalized)
			require.NoError(t, err)
			require.Equal(t, tc.want == execmodule.ExecutionStatusSuccess, canonical)
		})
	}
}
