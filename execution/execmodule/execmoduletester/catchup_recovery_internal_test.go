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
	"time"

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

func (r *failingRejectionReader) HeaderByHash(ctx context.Context, tx kv.Getter, hash common.Hash) (*types.Header, error) {
	if r.badHeader && hash == r.hash {
		return nil, r.headerErr
	}
	return r.FullBlockReader.HeaderByHash(ctx, tx, hash)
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
		// The rejected block is a stored sibling of block 1.
		sibling bool
	}{
		{name: "rejected block on another branch", stageErr: other},
		{name: "rejected block stored on another branch", sibling: true},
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
			sibling := siblingOf(chain.Blocks[0])
			if tc.sibling {
				requireBlocksInserted(t, m, sibling)
			}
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
					if tc.sibling {
						return &stagedsync.RejectedBlockError{Number: 1, Hash: sibling.Hash(), Err: rules.ErrInvalidBlock}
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

// timedOutForkchoice gives up on the update while the Finish stage is still running, then waits for it.
// The first run of the stage fails with stageErr; later runs succeed.
func timedOutForkchoice(t *testing.T, m *ExecModuleTester, head common.Hash, stageErr error) (runs *int, reported *[]execmodule.ForkChoiceResult) {
	t.Helper()
	runs, reported = new(int), new([]execmodule.ForkChoiceResult)
	release := make(chan struct{})
	m.posStagedSync.MockExecFunc(stages.Finish, func(_ bool, s *stagedsync.StageState, _ stagedsync.Unwinder, _ *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
		*runs++
		if *runs == 1 {
			<-release
			return stageErr
		}
		return stagedsync.FinishForward(s, tx, stagedsync.StageFinishCfg())
	})
	ctx, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	result, err := m.ExecModule.UpdateForkChoice(ctx, head, common.Hash{}, common.Hash{}, func(r execmodule.ForkChoiceResult) {
		*reported = append(*reported, r)
	})
	close(release)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusBusy, result.Status)
	require.True(t, result.UpdateInProgress)
	m.ExecModule.WaitIdle(t.Context())
	return runs, reported
}

func TestForkchoiceKeepsExecutionRejectionAfterTimeout(t *testing.T) {
	for _, tc := range []struct {
		name   string
		failed int
	}{
		{name: "rejected head", failed: 1},
		{name: "rejected ancestor of the head", failed: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m := New(t)
			chain, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			failed, head, child := chain.Blocks[tc.failed], chain.Blocks[1], chain.Blocks[2]
			requireBlocksInserted(t, m, chain.Blocks[:2]...)

			runs, reported := timedOutForkchoice(t, m, head.Hash(),
				&stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock})
			require.Len(t, *reported, 1)
			rejection := (*reported)[0]
			require.Equal(t, execmodule.ExecutionStatusBadBlock, rejection.Status)
			require.Contains(t, rejection.ValidationError, rules.ErrInvalidBlock.Error())
			require.Equal(t, &execmodule.RejectedHeaders{
				Hashes: []common.Hash{failed.Hash()}, ParentHash: failed.ParentHash(),
			}, rejection.RejectedHeaders)

			requireBlocksInserted(t, m, child)
			badHeader := failed.Header()
			badHeader.Root = common.Hash{1}
			badSibling := failed.WithSeal(badHeader)
			requireBlocksInserted(t, m, badSibling)
			validation, err := m.ValidateChain(ctx, badSibling)
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusBadBlock, validation.ValidationStatus)
			for _, block := range []*types.Block{head, failed, child} {
				result, err := m.ExecModule.UpdateForkChoice(ctx, block.Hash(), common.Hash{}, common.Hash{}, func(execmodule.ForkChoiceResult) {
					t.Errorf("block %d: a remembered rejection was reported again", block.NumberU64())
				})
				require.NoError(t, err)
				require.Equal(t, rejection, result, "block %d", block.NumberU64())
				m.ExecModule.WaitIdle(ctx)
			}
			require.Equal(t, 1, *runs, "a remembered rejection must not run the pipeline")

			insertAndSwitchTo(t, m, []*types.Block{siblingOf(failed)})
		})
	}
}

func TestForkchoiceAcceptsValidatedDescendantOfRejectedBlock(t *testing.T) {
	// Block 1 of the chain 1-2-3 is rejected; head, validate and then are indexes into it.
	for _, tc := range []struct {
		name     string
		head     int
		validate int
		then     []int
	}{
		{name: "rejected block itself", head: 1, validate: 0, then: []int{1}},
		{name: "requested head", head: 1, validate: 1, then: []int{1, 0}},
		{name: "ancestor of the requested head", head: 2, validate: 1, then: []int{2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := New(t)
			chain, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			failed := chain.Blocks[0]
			requireBlocksInserted(t, m, chain.Blocks[:tc.head+1]...)
			timedOutForkchoice(t, m, chain.Blocks[tc.head].Hash(),
				&stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock})
			requireBlocksInserted(t, m, chain.Blocks...)

			requireValidationSuccess(t, m, chain.Blocks[tc.validate])

			for _, i := range tc.then {
				requireForkchoiceSuccess(t, m, chain.Blocks[i])
			}
		})
	}
}

// Reporting a block that is known valid would make the engine API reject it for good.
func TestForkchoiceRetriesBlockValidatedBeforeItsRejection(t *testing.T) {
	// setup validates the block validated, which descends from failed or is it.
	type setup func(t *testing.T) (m *ExecModuleTester, failed, validated, head *types.Block)
	// Block 1 of the chain 1-2-3 is rejected; validate is an index into it.
	freshChain := func(validate int, otherBranch bool) setup {
		return func(t *testing.T) (*ExecModuleTester, *types.Block, *types.Block, *types.Block) {
			m := New(t)
			chain, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			requireBlocksInserted(t, m, chain.Blocks...)
			validated := chain.Blocks[validate]
			if otherBranch {
				validated = siblingOf(validated)
				requireBlocksInserted(t, m, validated)
			}
			requireValidationSuccess(t, m, validated)
			return m, chain.Blocks[0], validated, chain.TopBlock
		}
	}
	for _, tc := range []struct {
		name  string
		setup setup
		// noFailedHash makes the run fail without naming a block, which rejects the requested head.
		noFailedHash bool
	}{
		{name: "failed block validated", setup: freshChain(0, false)},
		{name: "child of the failed block validated", setup: freshChain(1, false)},
		{name: "grandchild of the failed block validated", setup: freshChain(2, false)},
		{name: "descendant on another branch validated", setup: freshChain(1, true)},
		{name: "child of a head rejected without a block hash validated", noFailedHash: true, setup: func(t *testing.T) (*ExecModuleTester, *types.Block, *types.Block, *types.Block) {
			m, _, validated, head := freshChain(2, false)(t)
			parent, err := m.GenerateChain(2, nil)
			require.NoError(t, err)
			require.Equal(t, head.ParentHash(), parent.TopBlock.Hash())
			return m, parent.TopBlock, validated, parent.TopBlock
		}},
		{name: "rejected ancestor canonical and not executed at validation", setup: func(t *testing.T) (*ExecModuleTester, *types.Block, *types.Block, *types.Block) {
			m, chain := NewWithExecLag(t, 2, 1)
			requireBlocksInserted(t, m, chain.TopBlock)
			requireValidationSuccess(t, m, chain.TopBlock)
			return m, chain.Blocks[1], chain.TopBlock, chain.TopBlock
		}},
		{name: "rejected ancestor executed by forkchoice, then reorged out", setup: func(t *testing.T) (*ExecModuleTester, *types.Block, *types.Block, *types.Block) {
			m := New(t, WithAlwaysGenerateChangesets(true))
			chain, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			insertAndSwitchTo(t, m, chain.Blocks[:2])
			requireBlocksInserted(t, m, chain.TopBlock)
			requireValidationSuccess(t, m, chain.TopBlock)
			insertAndSwitchTo(t, m, []*types.Block{siblingOf(chain.Blocks[0])})
			return m, chain.Blocks[0], chain.TopBlock, chain.TopBlock
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, failed, validated, head := tc.setup(t)
			var stageErr error = &stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock}
			if tc.noFailedHash {
				stageErr = rules.ErrInvalidBlock
			}
			runs, reported := timedOutForkchoice(t, m, head.Hash(), stageErr)
			require.Empty(t, *reported)

			requireForkchoiceSuccess(t, m, failed)
			require.Equal(t, 2, *runs)
			requireForkchoiceSuccess(t, m, validated)
		})
	}
}

func TestForkchoiceKeepsRejectionWhenCompetingBranchValidated(t *testing.T) {
	m := New(t)
	chain, err := m.GenerateChain(2, nil)
	require.NoError(t, err)
	failed := siblingOf(chain.Blocks[0])
	requireBlocksInserted(t, m, chain.Blocks...)
	requireBlocksInserted(t, m, failed)
	requireValidationSuccess(t, m, chain.TopBlock)

	runs, reported := timedOutForkchoice(t, m, failed.Hash(),
		&stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock})
	require.Len(t, *reported, 1)

	result, err := m.UpdateForkChoice(t.Context(), failed.Header())
	require.NoError(t, err)
	require.Equal(t, (*reported)[0], result)
	require.Equal(t, 1, *runs)
}

// The rejection of block 1 or 2 of the chain 1-2-3 is checked against the validated block 3.
func TestForkchoiceRejectionWithUnreadableValidatedChain(t *testing.T) {
	lookupErr := errors.New("header lookup failed")
	for _, tc := range []struct {
		name string
		// unreadable is an index into the chain
		unreadable int
		headerErr  error // nil means the header is missing
		// noFailedHash rejects the requested head, block 2.
		noFailedHash bool
	}{
		{name: "validated header lookup fails", unreadable: 2, headerErr: lookupErr},
		{name: "validated header lookup fails for a rejected head", unreadable: 2, headerErr: lookupErr, noFailedHash: true},
		{name: "parent header lookup fails", unreadable: 1, headerErr: lookupErr},
		{name: "validated header is missing", unreadable: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &failingRejectionReader{headerErr: tc.headerErr}
			m := New(t, WithBlockReaderWrap(func(br dbservices.FullBlockReader) dbservices.FullBlockReader {
				reader.FullBlockReader = br
				return reader
			}))
			chain, err := m.GenerateChain(3, nil)
			require.NoError(t, err)
			requireBlocksInserted(t, m, chain.Blocks...)
			requireValidationSuccess(t, m, chain.TopBlock)
			failed, head := chain.Blocks[0], chain.Blocks[1]
			var stageErr error = &stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock}
			if tc.noFailedHash {
				stageErr = rules.ErrInvalidBlock
			}
			m.posStagedSync.MockExecFunc(stages.Finish, func(bool, *stagedsync.StageState, stagedsync.Unwinder, *execctx.SharedDomains, kv.TemporalRwTx, log.Logger) error {
				reader.hash, reader.badHeader = chain.Blocks[tc.unreadable].Hash(), true
				return stageErr
			})

			var reported int
			result, err := m.ExecModule.UpdateForkChoice(t.Context(), head.Hash(), common.Hash{}, common.Hash{}, func(execmodule.ForkChoiceResult) {
				reported++
			})
			m.ExecModule.WaitIdle(t.Context())
			require.NoError(t, err)
			require.Equal(t, execmodule.ExecutionStatusBadBlock, result.Status)
			// A failed lookup cannot show that the block is not valid, so the verdict is not kept.
			wantReported := 1
			if tc.headerErr != nil {
				wantReported = 0
			}
			require.Equal(t, wantReported, reported)
		})
	}
}

func TestForkchoiceForgetsRejectionOnCachedValidation(t *testing.T) {
	m := New(t)
	chain, err := m.GenerateChain(2, nil)
	require.NoError(t, err)
	requireBlocksInserted(t, m, chain.Blocks...)
	failed := chain.Blocks[0]
	runs, reported := timedOutForkchoice(t, m, chain.TopBlock.Hash(),
		&stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock})
	require.Len(t, *reported, 1)

	// Genesis is already executed, so this success comes without a new execution.
	requireValidationSuccess(t, m, m.Genesis)

	requireForkchoiceSuccess(t, m, failed)
	require.Equal(t, 2, *runs)
}

func TestForkchoiceForgetsRejectionOnNextRun(t *testing.T) {
	m := New(t)
	chain, err := m.GenerateChain(1, nil)
	require.NoError(t, err)
	failed := chain.TopBlock
	sibling := siblingOf(failed)
	requireBlocksInserted(t, m, failed, sibling)
	runs, reported := timedOutForkchoice(t, m, failed.Hash(),
		&stagedsync.RejectedBlockError{Number: failed.NumberU64(), Hash: failed.Hash(), Err: rules.ErrInvalidBlock})
	require.Len(t, *reported, 1)

	requireForkchoiceSuccess(t, m, sibling)
	requireForkchoiceSuccess(t, m, failed)
	require.Equal(t, 3, *runs)
}

func requireValidationSuccess(t *testing.T, m *ExecModuleTester, block *types.Block) {
	t.Helper()
	validation, err := m.ValidateChain(t.Context(), block)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, validation.ValidationStatus)
}

func siblingOf(block *types.Block) *types.Block {
	header := block.Header()
	header.Extra = []byte("sibling")
	return block.WithSeal(header)
}

func requireForkchoiceSuccess(t *testing.T, m *ExecModuleTester, block *types.Block) {
	t.Helper()
	result, err := m.UpdateForkChoice(t.Context(), block.Header())
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status, "block %d: %s", block.NumberU64(), result.ValidationError)
	require.Equal(t, block.Hash(), result.LatestValidHash)
	m.ExecModule.WaitIdle(t.Context())
}

func TestForkchoiceIgnoresRejectionAfterSuccessWasAnswered(t *testing.T) {
	ctx := t.Context()
	reader := &failingRejectionReader{}
	m := New(t, WithParallelStateFlushing(true), WithBlockReaderWrap(func(br dbservices.FullBlockReader) dbservices.FullBlockReader {
		reader.FullBlockReader = br
		return reader
	}))
	chain, err := m.GenerateChain(2, nil)
	require.NoError(t, err)
	insertAndSwitchTo(t, m, chain.Blocks[:1])
	parent, head := chain.Blocks[0], chain.TopBlock
	requireBlocksInserted(t, m, head)
	requireValidationSuccess(t, m, head)
	runs := 0
	m.posStagedSync.MockExecFunc(stages.Finish, func(bool, *stagedsync.StageState, stagedsync.Unwinder, *execctx.SharedDomains, kv.TemporalRwTx, log.Logger) error {
		runs++
		// Without the header of the validated head, its parent is not known to be valid.
		reader.hash, reader.badHeader = head.Hash(), true
		return &stagedsync.RejectedBlockError{Number: parent.NumberU64(), Hash: parent.Hash(), Err: rules.ErrInvalidBlock}
	})

	var reported []execmodule.ForkChoiceResult
	result, err := m.ExecModule.UpdateForkChoice(ctx, head.Hash(), common.Hash{}, common.Hash{}, func(r execmodule.ForkChoiceResult) {
		reported = append(reported, r)
	})
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, result.Status, result.ValidationError)
	m.ExecModule.WaitIdle(ctx)
	require.Equal(t, 1, runs)
	require.Empty(t, reported)
}

func TestForkchoiceForgetsRejectionOnSetHead(t *testing.T) {
	m := New(t, WithAlwaysGenerateChangesets(true))
	chain, err := m.GenerateChain(3, nil)
	require.NoError(t, err)
	insertAndSwitchTo(t, m, chain.Blocks[:2])
	head := chain.TopBlock
	requireBlocksInserted(t, m, head)
	runs, _ := timedOutForkchoice(t, m, head.Hash(),
		&stagedsync.RejectedBlockError{Number: head.NumberU64(), Hash: head.Hash(), Err: rules.ErrInvalidBlock})

	require.NoError(t, m.ExecModule.SetHead(t.Context(), 1))

	requireForkchoiceSuccess(t, m, head)
	require.Equal(t, 2, *runs)
}

func TestForkchoiceForgetsOperationalErrorAfterTimeout(t *testing.T) {
	m := New(t)
	chain, err := m.GenerateChain(2, nil)
	require.NoError(t, err)
	requireBlocksInserted(t, m, chain.Blocks...)
	head := chain.TopBlock

	runs, reported := timedOutForkchoice(t, m, head.Hash(), errors.New("disk failure"))
	require.Empty(t, *reported)

	requireForkchoiceSuccess(t, m, head)
	require.Equal(t, 2, *runs)
}

func requireBlocksInserted(t *testing.T, m *ExecModuleTester, blocks ...*types.Block) {
	t.Helper()
	status, err := m.InsertBlocks(t.Context(), blocks)
	require.NoError(t, err)
	require.Equal(t, execmodule.ExecutionStatusSuccess, status)
}
