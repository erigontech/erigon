package stagedsync

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

// commitItem is one step of the in-order work of a batch: a finished tx, or a block to schedule.
// The zero item ends the batch.
type commitItem struct {
	result  *exec.TxResult
	request *execRequest
}

type commitOutcome struct {
	block *blockResult
	err   error
	done  bool
}

// commitQueue runs the in-order work on the goroutine that adds it, so a worker commits the tx it
// finished without handing it to another goroutine. One goroutine at a time owns the queue and empties it.
// When an item ends a block or fails, its outcome moves the ownership to the exec loop.
type commitQueue struct {
	mu       sync.Mutex
	items    []commitItem
	requests int // requests in items
	owned    bool
	outcomes chan commitOutcome

	// Only the owner may use these.
	ctx     context.Context
	tx      kv.TemporalTx
	process time.Duration
}

func newCommitQueue(ctx context.Context) *commitQueue {
	return &commitQueue{ctx: ctx, outcomes: make(chan commitOutcome, 1)}
}

func (pe *parallelExecutor) commit(it commitItem) {
	q := pe.commits
	q.mu.Lock()
	q.items = append(q.items, it)
	if it.request != nil {
		q.requests++
	}
	owned := q.owned
	q.owned = true
	q.mu.Unlock()
	if !owned {
		pe.drainCommits()
	}
}

// drainCommits must be called by the owner of the queue.
func (pe *parallelExecutor) drainCommits() {
	q := pe.commits
	defer func() {
		if rec := recover(); rec != nil {
			q.outcomes <- commitOutcome{err: fmt.Errorf("in-order commit panic: %v\n%s", rec, dbg.Stack())}
		}
	}()
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.owned = false
			q.mu.Unlock()
			return
		}
		it := q.items[0]
		q.items[0] = commitItem{}
		if len(q.items) == 1 {
			q.items = q.items[:0]
		} else {
			q.items = q.items[1:]
		}
		if it.request != nil {
			q.requests--
		}
		q.mu.Unlock()
		if o := pe.commitOne(it); o != (commitOutcome{}) {
			q.outcomes <- o
			return
		}
	}
}

func (pe *parallelExecutor) commitOne(it commitItem) (o commitOutcome) {
	if it == (commitItem{}) {
		return commitOutcome{done: true}
	}
	q := pe.commits
	if q.tx, o.err = pe.refreshApplyTx(q.ctx, q.tx); o.err != nil {
		return o
	}
	if it.request != nil {
		if q.ctx.Err() == nil { // the exec loop stops: start no more blocks
			o.err = pe.processRequest(it.request, q.tx)
		}
		return o
	}
	if logNpPhases {
		defer func(start time.Time) { q.process += time.Since(start) }(time.Now())
	}
	o.block, o.err = pe.processSingleResult(q.ctx, q.tx, it.result)
	return o
}

// drainCommitsToExit processes the results that arrived before the stop, then returns the exec loop's error.
func (pe *parallelExecutor) drainCommitsToExit(ctx context.Context) error {
	pe.commit(commitItem{})
	for o := range pe.commits.outcomes {
		if o.err != nil {
			return o.err
		}
		if o.done {
			break
		}
		pe.RLock()
		be, ok := pe.blockExecutors[o.block.BlockNum]
		pe.RUnlock()
		if ok {
			pe.lastExecutedBlockNum.Store(int64(o.block.BlockNum))
			if err := be.sendResult(ctx, o.block, false); err != nil {
				return err
			}
			if o.block.Err != nil {
				return nil
			}
			pe.Lock()
			delete(pe.blockExecutors, o.block.BlockNum)
			pe.Unlock()
			if err := pe.scheduleNextPending(); err != nil {
				return err
			}
		}
		pe.drainCommits()
	}
	return pe.execLoopExitCheck(ctx, "ctx-done-drain: no more results")
}

func (q *commitQueue) queuedRequests() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.requests
}
