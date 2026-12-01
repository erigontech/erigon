package stagedsync

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	commonerrors "github.com/erigontech/erigon/common/errors"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

// ExecWorkers keeps the idle exec workers between ExecV3 calls.
type ExecWorkers struct {
	idle         atomic.Pointer[[]*exec.WorkerContext]
	keepExecutor bool
	parked       atomic.Pointer[persistState]
	closed       atomic.Bool

	goMu   sync.Mutex
	idleGo []chan func()
}

const maxIdleGoroutines = 1024

// NewExecWorkers returns a set that also keeps the idle parallel executor; its owner must Close it.
func NewExecWorkers() *ExecWorkers { return &ExecWorkers{keepExecutor: true} }

// Close stops the idle executor and closes the idle workers; later runs do not park.
func (w *ExecWorkers) Close() {
	if w == nil {
		return
	}
	w.closed.Store(true)
	if ps := w.parked.Swap(nil); ps != nil {
		ps.discard()
	}
	w.goMu.Lock()
	for _, c := range w.idleGo {
		close(c)
	}
	w.idleGo = nil
	w.goMu.Unlock()
	if ws := w.idle.Swap(nil); ws != nil {
		closeWorkers(*ws)
	}
}

// spawn runs f on an idle goroutine of w, or on a new one that w keeps for later calls.
func (w *ExecWorkers) spawn(f func()) {
	if w == nil || !w.keepExecutor {
		go f()
		return
	}
	w.goMu.Lock()
	if n := len(w.idleGo); n > 0 {
		c := w.idleGo[n-1]
		w.idleGo = w.idleGo[:n-1]
		w.goMu.Unlock()
		c <- f
		return
	}
	w.goMu.Unlock()
	c := make(chan func(), 1)
	go func() {
		for f != nil {
			f()
			f = nil
			if w.parkGoroutine(c) {
				f = <-c
			}
		}
	}()
}

func (w *ExecWorkers) parkGoroutine(c chan func()) bool {
	w.goMu.Lock()
	defer w.goMu.Unlock()
	if w.closed.Load() || len(w.idleGo) >= maxIdleGoroutines {
		return false
	}
	w.idleGo = append(w.idleGo, c)
	return true
}

type execWorkersKey struct{}

func withExecWorkers(ctx context.Context, w *ExecWorkers) context.Context {
	return context.WithValue(ctx, execWorkersKey{}, w)
}

// spawnIn runs f on a goroutine of the ExecWorkers in ctx, or on a new goroutine.
func spawnIn(ctx context.Context, f func()) {
	w, _ := ctx.Value(execWorkersKey{}).(*ExecWorkers)
	w.spawn(f)
}

// execGroup is commonerrors.Group with members started by spawnIn.
type execGroup struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
	wg     sync.WaitGroup
	mu     sync.Mutex
	errs   []error
}

func newExecGroup(ctx context.Context) (*execGroup, context.Context) {
	ctx, cancel := context.WithCancelCause(ctx)
	return &execGroup{ctx: ctx, cancel: cancel}, ctx
}

func (g *execGroup) Go(fn func() error) {
	g.wg.Add(1)
	spawnIn(g.ctx, func() {
		defer g.wg.Done()
		if err := fn(); err != nil {
			g.mu.Lock()
			first := len(g.errs) == 0
			g.errs = append(g.errs, err)
			g.mu.Unlock()
			if first {
				g.cancel(err)
			}
		}
	})
}

// Wait joins every member, then reports the real failures together, as commonerrors.Group does.
func (g *execGroup) Wait() error {
	g.wg.Wait()
	g.cancel(nil)
	g.mu.Lock()
	defer g.mu.Unlock()
	real := make([]error, 0, len(g.errs))
	for _, err := range g.errs {
		if commonerrors.NilIfCanceled(err) != nil {
			real = append(real, err)
		}
	}
	if len(real) == 1 {
		return real[0]
	}
	return errors.Join(real...)
}

// streamEnd replaces close on a reused result channel.
type streamEnd struct{}

func isStreamEnd(r applyResult) bool {
	_, ok := r.(streamEnd)
	return ok
}

// persistState is the stateless part of a parallel executor that one ExecV3 call hands to the next.
type persistState struct {
	owner         *ExecWorkers
	db            kv.TemporalRoDB
	pool          *taskPool
	applyResults  chan applyResult
	commitResults chan applyResult
	rootResults   chan commitmentResult
	blockRequests chan *blockRequest
	execRequests  chan *execRequest
	results       chan *exec.TxResult
}

// poolSizeFor is one worker beyond the configured count, except for a count of one
// (--exec.serial), which must run one transaction at a time.
func poolSizeFor(workerCount int) int {
	if workerCount <= 1 {
		return 1
	}
	return workerCount + 1
}

// takePersistState returns the parked state of cfg, or a fresh one whose pool run() creates.
func takePersistState(cfg *ExecuteBlockCfg, poolSize int) *persistState {
	if ps := cfg.workers.parked.Swap(nil); ps != nil {
		if ps.db == cfg.db && len(ps.pool.wks) == poolSize {
			return ps
		}
		ps.discard()
	}
	return &persistState{
		owner:         cfg.workers,
		db:            cfg.db,
		applyResults:  make(chan applyResult, 16_384),
		commitResults: make(chan applyResult, 16_384),
		rootResults:   make(chan commitmentResult, 64),
		blockRequests: make(chan *blockRequest, 2_048),
		execRequests:  make(chan *execRequest, 128),
		results:       make(chan *exec.TxResult, poolSize*8),
	}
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

// park keeps ps for the next call; every producer of this call has exited.
func (ps *persistState) park() {
	if ps.pool == nil {
		return
	}
	drainNow(ps.applyResults)
	drainNow(ps.commitResults)
	drainNow(ps.rootResults)
	drainNow(ps.blockRequests)
	drainNow(ps.execRequests)
	drainNow(ps.results)
	if !ps.owner.parked.CompareAndSwap(nil, ps) {
		ps.discard()
		return
	}
	if ps.owner.closed.Load() && ps.owner.parked.CompareAndSwap(ps, nil) {
		ps.discard()
	}
}

func (ps *persistState) discard() {
	if ps.pool == nil {
		return
	}
	ps.pool.shutdown()
	workers := make([]*exec.WorkerContext, len(ps.pool.wks))
	for i, wk := range ps.pool.wks {
		workers[i] = wk.w
	}
	putWorkers(ps.owner, workers)
	ps.pool = nil
}
