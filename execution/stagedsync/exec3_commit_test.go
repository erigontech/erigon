package stagedsync

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

type nopRollbackTx struct{ kv.TemporalTx }

func (nopRollbackTx) Rollback() {}

func TestCommitFailureMovesOwnershipToExecLoop(t *testing.T) {
	pe, be := newPoolUnit(t, 1)
	pe.commits = newCommitQueue(t.Context())
	result := &exec.TxResult{TxTask: newPoolUnitTask(be, 0).tv}

	pe.commit(commitItem{result: result}) // no database: the in-order work panics

	require.ErrorContains(t, (<-pe.commits.outcomes).err, "in-order commit panic")
	pe.commit(commitItem{result: result})
	require.Len(t, pe.commits.items, 1, "a worker processed a result although the exec loop owns the queue")
	require.Empty(t, pe.commits.outcomes)
}

func TestExecLoopCountsQueuedRequestsAsPendingBlocks(t *testing.T) {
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

	require.Never(t, func() bool { return len(pe.execRequests) < 32 }, 300*time.Millisecond, time.Millisecond,
		"the exec loop queued more requests than maxPendingBlocks")

	cancel(context.Canceled)
	q := pe.commits
	require.Eventually(t, func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.items[len(q.items)-1] == (commitItem{})
	}, 5*time.Second, time.Millisecond)
	pe.drainCommits()
	require.NoError(t, <-done)
}

func TestCommitQueueKeepsCapacityWhenEmptied(t *testing.T) {
	pe := &parallelExecutor{commits: newCommitQueue(t.Context())}
	q := pe.commits
	q.owned = true
	allocs := testing.AllocsPerRun(100, func() {
		pe.commit(commitItem{})
		pe.drainCommits()
		<-q.outcomes
	})
	require.Zero(t, allocs)
}
