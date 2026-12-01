package stagedsync

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	commonerrors "github.com/erigontech/erigon/common/errors"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

// persistExec keeps the parallel executor's goroutines, task pool, workers and
// result channels alive across ExecV3 calls (stub, measurement only).
var persistExec = dbg.EnvBool("PERSIST_EXEC", false)

// parked holds idle goroutines; spawn hands f to one of them, or starts one.
var parked = make(chan chan func(), 1024)

func spawn(f func()) {
	if !persistExec {
		go f()
		return
	}
	select {
	case c := <-parked:
		c <- f
	default:
		c := make(chan func())
		go func() {
			for {
				f()
				f = nil
				select {
				case parked <- c:
				default:
					return
				}
				f = <-c
			}
		}()
	}
}

type execGroupRunner interface {
	Go(fn func() error)
	Wait() error
}

// execGroup is commonerrors.Group on spawn goroutines.
type execGroup struct {
	wg     sync.WaitGroup
	cancel context.CancelCauseFunc
	mu     sync.Mutex
	errs   []error
}

func newExecGroup(ctx context.Context) (execGroupRunner, context.Context) {
	if !persistExec {
		return commonerrors.NewGroup(ctx)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	return &execGroup{cancel: cancel}, ctx
}

func (g *execGroup) Go(fn func() error) {
	g.wg.Add(1)
	spawn(func() {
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

func (g *execGroup) Wait() error {
	g.wg.Wait()
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.errs) > 0 {
		g.cancel(g.errs[0])
	} else {
		g.cancel(nil)
	}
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

// persistState is what one ExecV3 call hands to the next.
type persistState struct {
	key           *atomic.Pointer[[]*exec.WorkerContext]
	db            kv.TemporalRoDB
	pool          *taskPool
	applyResults  chan applyResult
	commitResults chan applyResult
	rootResults   chan commitmentResult
	blockRequests chan *blockRequest
	execRequests  chan *execRequest
	results       chan *exec.TxResult
}

var persisted atomic.Pointer[persistState]

func poolSizeFor(workerCount int) int {
	if workerCount <= 1 {
		return 1
	}
	return workerCount + 1
}

// takePersistState returns the parked state for cfg, or a fresh one whose pool
// run() creates.
func takePersistState(cfg *ExecuteBlockCfg, poolSize int) *persistState {
	if ps := persisted.Swap(nil); ps != nil {
		if ps.key == cfg.workers && ps.db == cfg.db && len(ps.pool.wks) == poolSize {
			return ps
		}
		ps.discard()
	}
	return &persistState{
		key:           cfg.workers,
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
	if ps.pool == nil || ps.key == nil {
		ps.discard()
		return
	}
	drainNow(ps.applyResults)
	drainNow(ps.commitResults)
	drainNow(ps.rootResults)
	drainNow(ps.blockRequests)
	drainNow(ps.execRequests)
	drainNow(ps.results)
	if !persisted.CompareAndSwap(nil, ps) {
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
	putWorkers(ps.key, workers)
	ps.pool = nil
}
