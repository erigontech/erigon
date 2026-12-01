package stagedsync

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/execution/exec"
)

// ExecWorkers keeps the idle exec workers between ExecV3 calls.
type ExecWorkers struct {
	idle     atomic.Pointer[[]*exec.WorkerContext]
	keepPool bool
	ctx      context.Context
	cancel   context.CancelFunc

	mu     sync.Mutex
	closed bool
	parked *taskPool
	runs   sync.WaitGroup
}

// NewExecWorkers returns a set that also keeps the idle task pool; its owner must Close it.
func NewExecWorkers() *ExecWorkers {
	ctx, cancel := context.WithCancel(context.Background())
	return &ExecWorkers{keepPool: true, ctx: ctx, cancel: cancel}
}

// Close cancels and joins the runs that may park a pool, then closes the idle pool and workers.
func (w *ExecWorkers) Close() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.closed = true
	pool := w.parked
	w.parked = nil
	ws := w.idle.Swap(nil)
	w.mu.Unlock()
	if w.cancel != nil {
		w.cancel()
	}
	w.runs.Wait()
	if pool != nil {
		w.discard(pool)
	}
	if ws != nil {
		closeWorkers(*ws)
	}
}

// begin checks out the parked pool for a run, or nil when the run must build it. A nil end
// means the run keeps no pool: w keeps none or is closed. Close cancels the returned ctx.
func (w *ExecWorkers) begin(ctx context.Context, poolSize int) (context.Context, *taskPool, func(pool *taskPool, clean bool)) {
	if w == nil || !w.keepPool {
		return ctx, nil, nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ctx, nil, nil
	}
	w.runs.Add(1)
	pool := w.parked
	w.parked = nil
	w.mu.Unlock()
	if pool != nil && len(pool.base) != poolSize {
		w.discard(pool)
		pool = nil
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(w.ctx, cancel)
	return ctx, pool, func(pool *taskPool, clean bool) {
		defer w.runs.Done()
		stop()
		cancel()
		if pool == nil {
			return
		}
		if clean {
			w.mu.Lock()
			if !w.closed && w.parked == nil {
				w.parked, pool = pool, nil
			}
			w.mu.Unlock()
		}
		if pool != nil {
			w.discard(pool)
		}
	}
}

func (w *ExecWorkers) discard(pool *taskPool) {
	pool.shutdown()
	putWorkers(w, pool.base)
}

// poolSizeFor is one worker beyond the configured count, except for a count of one
// (--exec.serial), which must run one transaction at a time.
func poolSizeFor(workerCount int) int {
	if workerCount <= 1 {
		return 1
	}
	return workerCount + 1
}
