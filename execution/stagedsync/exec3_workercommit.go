package stagedsync

import (
	"context"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

// workerCommit lets the worker that finishes a tx do the exec loop's in-order work itself,
// instead of handing the result to the exec-loop goroutine. Read per executor, so a test can switch it.
var workerCommit = dbg.EnvBool("WORKER_COMMIT", true)

var workerCommitHold = dbg.EnvBool("WORKER_COMMIT_HOLD", false)

// commitItem is one unit of in-order work: a tx result, a block to schedule, or the request to stop.
type commitItem struct {
	res  *exec.TxResult
	req  *execRequest
	stop bool
}

type commitOutcome struct {
	block *blockResult
	err   error
	stop  bool
}

// commitQueue has at most one owner at a time. The owner processes items until the queue is empty or
// an item ends a block. Then the ownership moves to the exec loop with the outcome.
type commitQueue struct {
	mu       sync.Mutex
	items    []commitItem
	owned    bool
	ctx      context.Context
	tx       kv.TemporalTx
	outcomes chan commitOutcome
}

func newCommitQueue(ctx context.Context) *commitQueue {
	return &commitQueue{ctx: ctx, outcomes: make(chan commitOutcome, 1)}
}

func (pe *parallelExecutor) deliver(it commitItem, worker bool) {
	q := pe.commits
	q.mu.Lock()
	q.items = append(q.items, it)
	if q.owned {
		q.mu.Unlock()
		return
	}
	q.owned = true
	q.mu.Unlock()
	pe.drainCommits(worker)
}

// drainCommits must be called by the owner of the queue. A worker takes its next task right after it returns,
// so one task queued here needs no wake-up of another worker.
func (pe *parallelExecutor) drainCommits(worker bool) {
	q := pe.commits
	defer func() {
		if rec := recover(); rec != nil {
			q.outcomes <- commitOutcome{err: fmt.Errorf("exec loop panic: %v\n%s", rec, dbg.Stack())}
		}
	}()
	hold := worker && workerCommitHold
	held := 0
	for {
		q.mu.Lock()
		if len(q.items) == 0 {
			q.owned = false
			q.mu.Unlock()
			pe.pool.signal(held - 1)
			return
		}
		it := q.items[0]
		q.items[0] = commitItem{}
		q.items = q.items[1:]
		q.mu.Unlock()
		pe.pool.signal(held)
		if hold {
			pe.pool.holdSignals()
		}
		o := pe.commitOne(it)
		if hold {
			held = pe.pool.releaseSignals()
		}
		if o != (commitOutcome{}) {
			pe.pool.signal(held)
			q.outcomes <- o
			return
		}
	}
}

func (pe *parallelExecutor) commitOne(it commitItem) (o commitOutcome) {
	if it.stop {
		return commitOutcome{stop: true}
	}
	q := pe.commits
	if q.tx, o.err = pe.refreshApplyTx(q.ctx, q.tx); o.err != nil {
		return o
	}
	if it.req != nil {
		o.err = pe.processRequest(it.req, q.tx)
		return o
	}
	cpTx := -1
	if tv, ok := it.res.Task.(*taskVersion); ok {
		cpTx = tv.index
	}
	cpEv('r', cpTx, 0)
	o.block, o.err = pe.processSingleResult(q.ctx, q.tx, it.res)
	cpEv('d', cpTx, 0)
	return o
}
