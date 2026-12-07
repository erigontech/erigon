package stagedsync

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

// commitOutcome moves ownership of the commit queue to the exec loop. The zero outcome only hands it over.
type commitOutcome struct {
	block *blockResult
	err   error
	done  bool
}

// commitQueue runs the in-order work of a batch. Whoever holds owned runs the commits, so state
// marked "commit queue owner only" needs no lock. A worker that adds a finished tx to a queue
// that is not owned takes it and commits on its own goroutine. A block end or an error hands
// ownership to the exec loop through outcomes; the loop finishes the block, drains the queue
// and releases it.
// The exec loop also takes ownership to start a block; if a worker holds it, the loop sets
// wanted and the worker hands ownership over once the queue is empty.
type commitQueue struct {
	mu       sync.Mutex
	items    []*exec.TxResult // a nil item ends the batch
	head     int              // items[:head] are taken
	owned    bool
	wanted   bool
	outcomes chan commitOutcome

	// Commit queue owner only.
	ctx     context.Context
	tx      kv.TemporalTx
	process time.Duration
}

func newCommitQueue(ctx context.Context) *commitQueue {
	return &commitQueue{ctx: ctx, outcomes: make(chan commitOutcome, 1)}
}

func (pe *parallelExecutor) commit(result *exec.TxResult) {
	q := pe.commits
	q.mu.Lock()
	q.items = append(q.items, result)
	owned := q.owned
	q.owned = true
	q.mu.Unlock()
	if !owned {
		pe.drainCommits()
	}
}

// own makes the exec loop the owner of a queue that is not owned. Otherwise it returns false and,
// unless an outcome already waits for the exec loop, asks the owner to hand the queue over.
func (q *commitQueue) own() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.owned {
		q.wanted = len(q.outcomes) == 0
		return false
	}
	q.owned = true
	return true
}

// handOver sends under the lock, else an own call in between asks for a second hand-over. The send
// does not block: the exec loop takes each outcome before it owns the queue, so at most one waits.
func (q *commitQueue) handOver(o commitOutcome) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.wanted = false
	q.outcomes <- o
}

// drainCommits: commit queue owner only.
func (pe *parallelExecutor) drainCommits() {
	q := pe.commits
	defer func() {
		if rec := recover(); rec != nil {
			q.handOver(commitOutcome{err: fmt.Errorf("in-order commit panic: %v\n%s", rec, dbg.Stack())})
		}
	}()
	for {
		q.mu.Lock()
		if q.head == len(q.items) {
			q.owned = q.wanted
			if q.wanted {
				q.wanted = false
				q.outcomes <- commitOutcome{}
			}
			q.mu.Unlock()
			return
		}
		r := q.items[q.head]
		q.items[q.head] = nil
		q.head++
		if q.head > len(q.items)/2 { // the queue may never empty, so reuse the taken prefix
			q.items, q.head = slices.Delete(q.items, 0, q.head), 0
		}
		q.mu.Unlock()
		if o := pe.commitOne(r); o != (commitOutcome{}) {
			q.handOver(o)
			return
		}
	}
}

func (pe *parallelExecutor) commitOne(r *exec.TxResult) (o commitOutcome) {
	if r == nil {
		return commitOutcome{done: true}
	}
	q := pe.commits
	if logNpPhases {
		defer func(start time.Time) { q.process += time.Since(start) }(time.Now())
	}
	o.block, o.err = pe.processSingleResult(q.ctx, q.tx, r)
	return o
}

// finishBlock hands a finished block to the apply loop and forgets its executor. A failed
// block stays: the apply loop reports the failure. Commit queue owner only.
func (pe *parallelExecutor) finishBlock(ctx context.Context, be *blockExecutor, br *blockResult, terminal bool) error {
	pe.lastExecutedBlockNum.Store(int64(br.BlockNum))
	if err := be.sendResult(ctx, br, terminal); err != nil || br.Err != nil {
		return err
	}
	pe.Lock()
	delete(pe.blockExecutors, br.BlockNum)
	pe.Unlock()
	return nil
}

// drainCommitsToExit processes the results that arrived before the stop, then returns the exec loop's error.
func (pe *parallelExecutor) drainCommitsToExit(ctx context.Context) error {
	pe.commit(nil)
	for o := range pe.commits.outcomes {
		if o.err != nil {
			return o.err
		}
		if o.done {
			break
		}
		if o.block != nil {
			pe.RLock()
			be, ok := pe.blockExecutors[o.block.BlockNum]
			pe.RUnlock()
			if ok {
				if err := pe.finishBlock(ctx, be, o.block, false); err != nil || o.block.Err != nil {
					return err
				}
				if err := pe.scheduleNextPending(); err != nil {
					return err
				}
			}
		}
		pe.drainCommits()
	}
	return pe.execLoopExitCheck(ctx, "ctx-done-drain: no more results")
}
