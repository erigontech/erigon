package stagedsync

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

type nopRollbackTx struct{ kv.TemporalTx }

func (nopRollbackTx) Rollback() {}

func TestCommitFailureMovesOwnershipToExecLoop(t *testing.T) {
	pe, be := newPoolUnit(t, 1)
	pe.commits = newCommitQueue(t.Context())
	result := &exec.TxResult{TxTask: newPoolUnitTask(be, 0).tv}

	pe.commit(result) // the block is not registered: the in-order work fails

	require.ErrorContains(t, (<-pe.commits.outcomes).err, "unknown block")
	pe.commit(result)
	require.Len(t, pe.commits.items[pe.commits.head:], 1, "a worker processed a result although the exec loop owns the queue")
	require.Empty(t, pe.commits.outcomes)
}

func TestCommitPanicMovesOwnershipToExecLoop(t *testing.T) {
	pe, be := newPoolUnit(t, 1)
	pe.commits = newCommitQueue(t.Context())

	pe.commit(&exec.TxResult{}) // no TxTask: the in-order work panics

	require.ErrorContains(t, (<-pe.commits.outcomes).err, "in-order commit panic")
	pe.commit(&exec.TxResult{TxTask: newPoolUnitTask(be, 0).tv})
	require.Len(t, pe.commits.items[pe.commits.head:], 1, "a worker processed a result although the exec loop owns the queue")
	require.Empty(t, pe.commits.outcomes)
}

func TestBusyOwnerHandsQueueToExecLoopWhenEmpty(t *testing.T) {
	pe, be := newPoolUnit(t, 1)
	pe.commits = newCommitQueue(t.Context())
	q := pe.commits
	q.owned = true // a worker owns the queue

	require.False(t, q.own())
	pe.drainCommits() // the worker empties the queue

	require.Equal(t, commitOutcome{}, <-q.outcomes)
	require.True(t, q.owned, "the hand-over must keep the queue owned, now by the exec loop")
	require.False(t, q.wanted)
	pe.commit(&exec.TxResult{TxTask: newPoolUnitTask(be, 0).tv})
	require.Len(t, q.items[q.head:], 1, "a worker processed a result although the exec loop owns the queue")
}

func TestOwnCountsWaitingOutcomeAsOwned(t *testing.T) {
	pe := &parallelExecutor{commits: newCommitQueue(t.Context())}
	q := pe.commits
	q.owned = true
	q.outcomes <- commitOutcome{block: &blockResult{}} // the exec loop's own hand-over

	require.False(t, q.own())
	<-q.outcomes
	pe.drainCommits()

	require.Empty(t, q.outcomes, "the exec loop asked itself for a hand-over")
	require.False(t, q.owned)
}

func TestExecLoopHoldsOneRequestWhileWorkerOwnsQueue(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	pe := &parallelExecutor{cancelWorkers: func() {}, cancelExecLoop: cancel}
	pe.logger, pe.applyTx = log.New(), nopRollbackTx{}
	pe.execRequests = make(chan *execRequest, 64)
	pe.commits = newCommitQueue(ctx)
	pe.commits.owned = true // a worker owns the queue and is busy
	for range cap(pe.execRequests) {
		pe.execRequests <- &execRequest{}
	}
	done := make(chan error, 1)
	go func() { done <- pe.execLoop(ctx) }()

	require.Never(t, func() bool { return len(pe.execRequests) < cap(pe.execRequests)-1 }, 300*time.Millisecond, time.Millisecond,
		"the exec loop took more than one request while a worker owns the queue")

	cancel(context.Canceled)
	q := pe.commits
	require.Eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return len(q.items) > 0 && q.items[len(q.items)-1] == nil
	}, 5*time.Second, time.Millisecond)
	pe.drainCommits()
	require.NoError(t, <-done)
}

func TestExecLoopDeliversFinishedBlockBeforeFailingRequest(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	pe := &parallelExecutor{cancelWorkers: func() {}, cancelExecLoop: cancel}
	pe.logger, pe.applyTx = log.New(), nopRollbackTx{}
	pe.execRequests = make(chan *execRequest, 1)
	pe.commits = newCommitQueue(ctx)
	pe.commits.owned = true // a worker owns the queue and is busy
	applyResults := make(chan applyResult, 1)
	consumers := newResultStream()
	consumers.register("applyResults", applyResults)
	pe.blockExecutors = map[uint64]*blockExecutor{1: newBlockExec(1, common.Hash{}, nil, nil, consumers, false, nil)}
	unsigned := &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 21000}} // its sender recovery fails
	pe.execRequests <- &execRequest{blockNum: 2, blockContext: &exec.BlockContext{
		Header: &types.Header{Number: *uint256.NewInt(2)}, Config: chain.AllProtocolChanges, Txs: types.Transactions{unsigned},
	}}
	done := make(chan error, 1)
	go func() { done <- pe.execLoop(ctx) }()
	require.Eventually(t, func() bool { return len(pe.execRequests) == 0 }, 5*time.Second, time.Millisecond)

	storageErr := errors.New("storage error")
	pe.commits.handOver(commitOutcome{block: &blockResult{BlockNum: 1, Err: storageErr}})
	<-done

	require.Len(t, applyResults, 1, "block 1's result did not reach the apply loop")
	require.ErrorIs(t, (<-applyResults).(*blockResult).Err, storageErr)
}

func TestCommitQueueKeepsCapacityWhenEmptied(t *testing.T) {
	pe := &parallelExecutor{commits: newCommitQueue(t.Context())}
	q := pe.commits
	q.owned = true
	for _, backlog := range []int{1, 2, 3} {
		allocs := testing.AllocsPerRun(100, func() {
			for range backlog {
				pe.commit(nil)
			}
			for range backlog {
				pe.drainCommits()
				<-q.outcomes
			}
		})
		require.Zero(t, allocs, "backlog %d", backlog)
	}
}

func TestCommitQueueCapacityBoundedWhenNeverEmpty(t *testing.T) {
	pe := &parallelExecutor{commits: newCommitQueue(t.Context())}
	q := pe.commits
	q.owned = true
	pe.commit(nil)
	for range 1000 {
		pe.commit(nil)
		pe.drainCommits()
		<-q.outcomes
	}
	require.LessOrEqual(t, cap(q.items), 8)
}

func TestOwnDuringHandOverAsksForNoExtraHandOver(t *testing.T) {
	pe := &parallelExecutor{commits: newCommitQueue(t.Context())}
	q := pe.commits
	for name, handOver := range map[string]func(){
		"block end":   func() { q.handOver(commitOutcome{done: true}) },
		"empty queue": pe.drainCommits, // the exec loop asked for the queue
	} {
		for i := range 10_000 {
			q.mu.Lock()
			q.owned, q.wanted = true, name == "empty queue" // a worker owns the queue and hands it over now
			q.mu.Unlock()
			go handOver()
			for received := false; !received; {
				q.own()
				select {
				case <-q.outcomes:
					received = true
				default:
					runtime.Gosched()
				}
			}
			pe.drainCommits()
			require.Empty(t, q.outcomes, "%s, iteration %d: the exec loop got a second hand-over", name, i)
		}
	}
}
