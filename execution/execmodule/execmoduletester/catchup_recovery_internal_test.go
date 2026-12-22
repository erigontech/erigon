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

package execmoduletester

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/tests/chaos_monkey"
	"github.com/erigontech/erigon/execution/types"
)

func TestForkchoiceRejectionUsesFinishedCheckpoint(t *testing.T) {
	ctx := t.Context()
	m, chain := NewWithExecLag(t, 1, 1)
	executed, parent, head := chain.Blocks[0], chain.Blocks[1], chain.TopBlock
	requireBlocksInserted(t, m, head)
	// Catch-up can persist the proposed head before execution reaches it.
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		rawdb.WriteHeadBlockHash(tx, parent.Hash())
		return rawdb.WriteHeadHeaderHash(tx, parent.Hash())
	}))
	m.posStagedSync.MockExecFunc(stages.Execution, func(bool, *stagedsync.StageState, stagedsync.Unwinder, *execctx.SharedDomains, kv.TemporalRwTx, log.Logger) error {
		return rules.ErrInvalidBlock
	})

	result, err := m.UpdateForkChoice(ctx, head.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
	require.Contains(t, result.ValidationError, rules.ErrInvalidBlock.Error())
	require.Equal(t, executed.Hash(), result.LatestValidHash)
	require.Equal(t, &execmodule.RejectedHeaders{
		Hashes: []common.Hash{head.Hash()}, ParentHash: parent.Hash(),
	}, result.RejectedHeaders)
}

type failingRejectionReader struct {
	dbservices.FullBlockReader
	hash      common.Hash
	err       error
	headerErr error
	canonical bool
	badHeader bool // Header answers with headerErr, or with a missing header when headerErr is nil
}

func (r *failingRejectionReader) IsCanonical(ctx context.Context, tx kv.Getter, hash common.Hash, number uint64) (bool, error) {
	if r.err != nil && hash == r.hash {
		return false, r.err
	}
	if r.canonical && hash == r.hash {
		return true, nil
	}
	return r.FullBlockReader.IsCanonical(ctx, tx, hash, number)
}

func (r *failingRejectionReader) Header(ctx context.Context, tx kv.Getter, hash common.Hash, number uint64) (*types.Header, error) {
	if r.badHeader && hash == r.hash {
		return nil, r.headerErr
	}
	return r.FullBlockReader.Header(ctx, tx, hash, number)
}

func TestForkchoiceRetriesWithoutHeadRejection(t *testing.T) {
	other := &stagedsync.RejectedBlockError{Number: 1, Hash: common.Hash{99}, Err: rules.ErrInvalidBlock}
	for _, tc := range []struct {
		name      string
		stageErr  error
		readErr   error
		badHeader bool
		headerErr error
		// The requested head is below the rejected block, which claims to be canonical.
		aboveHead bool
	}{
		{name: "rejected block on another branch", stageErr: other},
		{name: "failed to check the rejected block", stageErr: other, readErr: errors.New("canonical lookup failed")},
		{name: "failed to read the rejected ancestor", badHeader: true, headerErr: errors.New("header lookup failed")},
		{name: "head did not advance"},
		{name: "rejected canonical block above the requested head", aboveHead: true},
		{name: "rejected ancestor header is missing", badHeader: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			reader := &failingRejectionReader{hash: other.Hash, err: tc.readErr}
			m := New(t, WithBlockReaderWrap(func(br dbservices.FullBlockReader) dbservices.FullBlockReader {
				reader.FullBlockReader = br
				return reader
			}))
			chain, err := m.GenerateChain(2, nil)
			require.NoError(t, err)
			head := chain.TopBlock
			if tc.aboveHead {
				head = chain.Blocks[0]
			}
			requireBlocksInserted(t, m, chain.Blocks...)
			firstAttempt := true
			m.posStagedSync.MockExecFunc(stages.Finish, func(_ bool, s *stagedsync.StageState, _ stagedsync.Unwinder, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
				if firstAttempt {
					firstAttempt = false
					if tc.badHeader {
						reader.hash, reader.badHeader, reader.headerErr = chain.Blocks[0].Hash(), true, tc.headerErr
						return &stagedsync.RejectedBlockError{Number: 1, Hash: reader.hash, Err: rules.ErrInvalidBlock}
					}
					if tc.aboveHead {
						reader.hash, reader.canonical = chain.Blocks[1].Hash(), true
						return &stagedsync.RejectedBlockError{Number: 2, Hash: reader.hash, Err: rules.ErrInvalidBlock}
					}
					return tc.stageErr
				}
				return stagedsync.FinishForward(s, tx, stagedsync.StageFinishCfg())
			})

			result, err := m.UpdateForkChoice(ctx, head.Header())
			require.Error(t, err, "unexpected forkchoice result %+v", result)
			// The Engine API also treats errors wrapping ErrInvalidBlock as INVALID.
			require.NotErrorIs(t, err, rules.ErrInvalidBlock)
			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
			}
			if tc.headerErr != nil {
				require.ErrorIs(t, err, tc.headerErr)
			}
			reader.canonical, reader.badHeader = false, false

			result, err = m.UpdateForkChoice(ctx, head.Header())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			require.Equal(t, head.Hash(), result.LatestValidHash)
		})
	}
}

func TestRejectedCatchupRetry(t *testing.T) {
	for _, tc := range []struct {
		name          string
		accepted      int
		finalizedOnly bool
	}{
		{name: "first_proposal_extended"},
		{name: "accepted_head", accepted: 2},
		{name: "finalized_without_accepted_head", finalizedOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testRejectedCatchupRetry(t, tc.accepted, tc.finalizedOnly)
		})
	}
}

func testRejectedCatchupRetry(t *testing.T, accepted int, finalizedOnly bool) {
	ctx := t.Context()
	// One catch-up batch takes the checkpoint beyond the old head's validation window.
	m := New(t, WithStepSize(16), WithLoopBlockLimit(8), WithMaxReorgDepth(4))
	chain, err := m.GenerateChain(20, nil)
	require.NoError(t, err)
	var acceptedHead common.Hash
	if accepted > 0 {
		require.NoError(t, m.InsertValidateAndUfc1By1(ctx, chain.Blocks[:accepted]))
		m.ExecModule.WaitIdle(ctx)
		acceptedHead = chain.Blocks[accepted-1].Hash()
	} else {
		// The tester selects genesis during setup. Start this case before any accepted forkchoice.
		m.ExecModule.WaitIdle(ctx)
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.LastForkchoice) }))
	}

	withWrongGasUsed := func(block *types.Block) *types.Block {
		header := block.Header()
		header.GasUsed++
		return block.WithSeal(header)
	}
	proposal := slices.Clone(chain.Blocks[accepted : len(chain.Blocks)-1])
	validTip := proposal[len(proposal)-1]
	badTip := withWrongGasUsed(validTip)
	proposal[len(proposal)-1] = badTip
	requireBlocksInserted(t, m, proposal...)

	// Interrupt the second cycle before execution can reject the tip. The first
	// cycle has already made the whole proposal canonical on disk.
	interrupted := errors.New("interrupted catch-up")
	cycle := 0
	m.posStagedSync.MockExecFunc(stages.BlockHashes, func(_ bool, s *stagedsync.StageState, _ stagedsync.Unwinder, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
		cycle++
		if cycle == 2 {
			return interrupted
		}
		return stagedsync.SpawnBlockHashStage(s, tx)
	})
	_, err = m.UpdateForkChoice(ctx, badTip.Header())
	m.ExecModule.WaitIdle(ctx)
	require.ErrorIs(t, err, interrupted)

	pendingCheckpoint := func() uint64 {
		t.Helper()
		var finish uint64
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			hash, err := rawdb.ReadCanonicalHash(tx, badTip.NumberU64())
			require.NoError(t, err)
			require.Equal(t, badTip.Hash(), hash)
			finish, err = stages.GetStageProgress(tx, stages.Finish)
			return err
		}))
		return finish
	}
	finish := pendingCheckpoint()
	require.Greater(t, finish, uint64(accepted))
	require.Less(t, finish, badTip.NumberU64())

	if finalizedOnly {
		finalized := chain.Blocks[finish] // first block above the checkpoint
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			rawdb.WriteForkchoiceFinalized(tx, finalized.Hash())
			return nil
		}))
		result, err := m.UpdateForkChoice(ctx, badTip.Header())
		require.NoError(t, err)
		require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
		m.ExecModule.WaitIdle(ctx)
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			hash, err := rawdb.ReadCanonicalHash(tx, finalized.NumberU64())
			require.NoError(t, err)
			require.Equal(t, finalized.Hash(), hash, "the finalized block must remain canonical")
			require.Equal(t, finalized.Hash(), rawdb.ReadForkchoiceFinalized(tx))
			return nil
		}))
		return
	}

	checkpoint := chain.Blocks[finish-1].Hash()
	child := chain.Blocks[finish]
	// Rejecting a different child of the checkpoint must leave the pending proposal available for retry.
	sibling := withWrongGasUsed(child)
	requireBlocksInserted(t, m, sibling)
	result, err := m.UpdateForkChoice(ctx, sibling.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
	require.Equal(t, checkpoint, result.LatestValidHash)
	m.ExecModule.WaitIdle(ctx)
	require.Equal(t, finish, pendingCheckpoint())

	retryHead := badTip
	if accepted == 0 {
		// The new request extends the proposal whose tip is still recorded on disk.
		header := chain.TopBlock.Header()
		header.ParentHash = badTip.Hash()
		retryHead = chain.TopBlock.WithSeal(header)
		requireBlocksInserted(t, m, retryHead)
	}
	result, err = m.UpdateForkChoice(ctx, retryHead.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
	require.Equal(t, &execmodule.RejectedHeaders{
		Hashes: []common.Hash{badTip.Hash()}, ParentHash: badTip.ParentHash(),
	}, result.RejectedHeaders)
	m.ExecModule.WaitIdle(ctx)
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
		hash, err := rawdb.ReadCanonicalHash(tx, badTip.NumberU64())
		require.NoError(t, err)
		require.Zero(t, hash, "the rejected tip must no longer be canonical")
		require.Equal(t, checkpoint, rawdb.ReadHeadBlockHash(tx))
		require.Equal(t, checkpoint, rawdb.ReadHeadHeaderHash(tx))
		require.Equal(t, acceptedHead, rawdb.ReadForkchoiceHead(tx))
		return nil
	}))
	require.Equal(t, checkpoint, result.LatestValidHash)

	validation, err := m.ValidateChain(ctx, child)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, validation.ValidationStatus, "validate checkpoint child %d: %s", child.NumberU64(), validation.ValidationStatus)
	require.Equal(t, child.Hash(), validation.LatestValidHash)
	insertAndSwitchTo(t, m, []*types.Block{validTip})
}

func TestForkchoiceRetriesAfterIncompleteExecution(t *testing.T) {
	// Use a catch-up batch so the executor enables deterministic fault injection.
	const blockCount = 20
	for _, tc := range []struct {
		name       string
		blockLimit uint
	}{
		{"full batch", blockCount},
		{"partial batch", 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var droppedBlockNum atomic.Uint64
			faults := chaos_monkey.Faults{
				DropLastBlockResult: func(blockNum uint64) bool {
					return droppedBlockNum.CompareAndSwap(0, blockNum)
				},
			}
			// The first catch-up cycle can stop at the block limit only after a complete step.
			m := New(t, WithStepSize(16), WithLoopBlockLimit(tc.blockLimit), WithExecutionFaults(faults))
			chain, err := m.GenerateChain(blockCount, nil)
			require.NoError(t, err)
			requireBlocksInserted(t, m, chain.Blocks...)
			head := chain.TopBlock.Header()

			result, err := m.UpdateForkChoice(t.Context(), head)
			require.ErrorContains(t, err, "without a blockResult", "unexpected forkchoice result %+v", result)
			require.EqualValues(t, tc.blockLimit, droppedBlockNum.Load())
			require.NotErrorIs(t, err, &stagedsync.ErrLoopExhausted{})
			require.NotErrorIs(t, err, rules.ErrInvalidBlock)

			result, err = m.UpdateForkChoice(t.Context(), head)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status)
			require.Equal(t, head.Hash(), result.LatestValidHash)
		})
	}
}

func requireBlocksInserted(t *testing.T, m *ExecModuleTester, blocks ...*types.Block) {
	t.Helper()
	status, err := m.InsertBlocks(t.Context(), blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
}
