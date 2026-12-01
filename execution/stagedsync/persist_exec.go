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
	parked *persistState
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
	ps := w.parked
	w.parked = nil
	ws := w.idle.Swap(nil)
	w.mu.Unlock()
	if w.cancel != nil {
		w.cancel()
	}
	w.runs.Wait()
	if ps != nil {
		w.discard(ps)
	}
	if ws != nil {
		closeWorkers(*ws)
	}
}

// begin checks out the parked state for a run, or a new one whose pool the run builds. A nil
// end means the run keeps nothing: w keeps no pool or is closed. Close cancels the returned ctx.
func (w *ExecWorkers) begin(ctx context.Context, poolSize int) (context.Context, *persistState, func(clean bool)) {
	if w == nil || !w.keepPool {
		return ctx, nil, nil
	}
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return ctx, nil, nil
	}
	w.runs.Add(1)
	ps := w.parked
	w.parked = nil
	w.mu.Unlock()
	if ps != nil && ps.pool != nil && len(ps.pool.base) != poolSize {
		w.discard(ps)
		ps = nil
	}
	if ps == nil {
		ps = newPersistState(poolSize)
	}
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(w.ctx, cancel)
	return ctx, ps, func(clean bool) {
		defer w.runs.Done()
		stop()
		cancel()
		if clean {
			ps.drain()
			w.mu.Lock()
			if !w.closed && w.parked == nil {
				w.parked, ps = ps, nil
			}
			w.mu.Unlock()
		}
		if ps != nil {
			w.discard(ps)
		}
	}
}

func (w *ExecWorkers) discard(ps *persistState) {
	if ps.pool != nil {
		ps.pool.shutdown()
		putWorkers(w, ps.pool.base)
	}
}

// persistState is what one ExecV3 call hands to the next: the task pool and the result channels.
type persistState struct {
	pool          *taskPool
	applyResults  chan applyResult
	commitResults chan applyResult
	rootResults   chan commitmentResult
	blockRequests chan *blockRequest
	execRequests  chan *execRequest
	results       chan *exec.TxResult
}

func newPersistState(poolSize int) *persistState {
	return &persistState{
		applyResults:  make(chan applyResult, 16_384),
		commitResults: make(chan applyResult, 16_384),
		rootResults:   make(chan commitmentResult, 64),
		blockRequests: make(chan *blockRequest, 2_048),
		execRequests:  make(chan *execRequest, 128),
		results:       make(chan *exec.TxResult, poolSize*8),
	}
}

// drain empties the channels of a run whose producers have all exited.
func (ps *persistState) drain() {
	drainNow(ps.applyResults)
	drainNow(ps.commitResults)
	drainNow(ps.rootResults)
	drainNow(ps.blockRequests)
	drainNow(ps.execRequests)
	drainNow(ps.results)
}

func drainNow[T any](ch chan T) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// streamEnd replaces close on a reused result channel.
type streamEnd struct{}

func isStreamEnd(r applyResult) bool {
	_, ok := r.(streamEnd)
	return ok
}

// poolSizeFor is one worker beyond the configured count, except for a count of one
// (--exec.serial), which must run one transaction at a time.
func poolSizeFor(workerCount int) int {
	if workerCount <= 1 {
		return 1
	}
	return workerCount + 1
}
