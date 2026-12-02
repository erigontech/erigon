package stagedsync

import (
	"context"
	"errors"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/blockreplay"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func newReuseReplay(t *testing.T) (*ephemeralReplay, *blockreplay.Fixture) {
	t.Helper()
	fx := loadPoolFixture(t)
	require.NotNil(t, fx.Outputs)
	t.Setenv("EPHEMERAL_WORKERS", "4")
	r, closeFn := setupEphemeralReplay(t, fx)
	t.Cleanup(closeFn)
	return r, fx
}

// runOnParent executes r.block over a fresh copy of the parent state and checks the post-state.
func runOnParent(t *testing.T, r *ephemeralReplay, fx *blockreplay.Fixture) error {
	t.Helper()
	tx, doms, ws := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()
	if err := r.exec(tx, doms); err != nil {
		return err
	}
	return r.verify(tx, doms, ws, fx.Outputs)
}

func parked(w *ExecWorkers) *execState {
	if s := w.idle.Load(); s != closedExec {
		return s
	}
	return nil
}

func idleWorkers(r *ephemeralReplay) []*exec.WorkerContext {
	if s := parked(r.cfg.workers); s != nil {
		return slices.Clone(s.workers)
	}
	return nil
}

// keptJobs identifies the parked pool goroutines; nil when only the workers are parked.
func keptJobs(r *ephemeralReplay) chan func() {
	if s := parked(r.cfg.workers); s != nil {
		return s.jobs
	}
	return nil
}

// takenDuringCall reports whether every pool read tx of the next call was opened
// while the cache was empty, so the call ran on the workers it took.
func takenDuringCall(t *testing.T, r *ephemeralReplay, onOpen func()) func() bool {
	t.Helper()
	var opened, cacheHeld atomic.Bool
	poolOnRoTxOpen = func() {
		opened.Store(true)
		if len(idleWorkers(r)) > 0 {
			cacheHeld.Store(true)
		}
		if onOpen != nil {
			onOpen()
		}
	}
	t.Cleanup(func() { poolOnRoTxOpen = nil })
	return func() bool { return opened.Load() && !cacheHeld.Load() }
}

// runWithoutFunds runs the block over a parent where the first tx's sender has no
// balance, so a worker that kept the first run's account reads lets the block pass.
func runWithoutFunds(t *testing.T, r *ephemeralReplay, fx *blockreplay.Fixture) error {
	t.Helper()
	tx, doms, _ := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()
	signer := types.MakeSigner(r.cfg.chainConfig, r.num, r.block.Time())
	sender, err := signer.Sender(r.block.Transactions()[0])
	require.NoError(t, err)
	acc, err := state.NewReaderV3(doms.AsGetter(tx)).ReadAccountData(sender)
	require.NoError(t, err)
	require.NotNil(t, acc)
	acc.Balance.Clear()
	addr := sender.Value()
	require.NoError(t, doms.DomainPut(kv.AccountsDomain, tx, addr[:], accounts.SerialiseV3(acc), ephemeralSeedTxNum, nil))
	return r.exec(tx, doms)
}

func TestExecV3ReusesWorkersOverARewoundState(t *testing.T) {
	r, fx := newReuseReplay(t)
	require.NoError(t, runOnParent(t, r, fx))
	workers := idleWorkers(r)
	require.Len(t, workers, 5)

	ranOnCached := takenDuringCall(t, r, nil)
	require.ErrorContains(t, runWithoutFunds(t, r, fx), "insufficient funds", "a reused worker read the first run's sender balance")
	require.True(t, ranOnCached(), "the second call did not run on the cached workers")
	require.True(t, slices.Equal(workers, idleWorkers(r)), "the second call did not reuse the first call's workers")

	require.NoError(t, runOnParent(t, r, fx))
	require.True(t, slices.Equal(workers, idleWorkers(r)))
}

func TestExecV3ReusedWorkersAfterAnInvalidBlock(t *testing.T) {
	r, fx := newReuseReplay(t)
	valid := r.block
	h := types.CopyHeader(valid.HeaderNoCopy())
	h.GasUsed++
	r.block = valid.WithSeal(h)
	require.ErrorContains(t, runOnParent(t, r, fx), "gas used")
	require.Nil(t, keptJobs(r), "an invalid block kept the pool and its channels")
	workers := idleWorkers(r)
	require.NotEmpty(t, workers)

	r.block = valid
	ranOnCached := takenDuringCall(t, r, nil)
	require.NoError(t, runOnParent(t, r, fx))
	require.True(t, ranOnCached(), "the call after an invalid block did not run on the cached workers")
	require.True(t, slices.Equal(workers, idleWorkers(r)))
}

func TestExecV3ReusedWorkersAfterACancelledCall(t *testing.T) {
	r, fx := newReuseReplay(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.ctx = ctx
	c := countPool(t)
	poolOnRoTxOpen = func() {
		c.opens.Add(1)
		cancel()
	}
	tx, doms, _ := r.newDomains(t, fx)
	src := &singleBlockSource{block: r.block, num: r.num, parent: r.parent}
	out, err := ExecV3(r.ctx, r.cfg, doms, tx, stages.ModeApplyingBlocks, false, "replay", r.rng, src, r.logger)
	doms.Close()
	tx.Rollback()
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, out.verdict, "a cancelled call gave a block verdict")
	require.Positive(t, c.opens.Load(), "no pool worker ran before the cancel")
	require.Nil(t, keptJobs(r), "a failed call kept the pool and its channels")
	workers := idleWorkers(r)
	require.NotEmpty(t, workers)

	r.ctx = context.Background()
	ranOnCached := takenDuringCall(t, r, nil)
	require.NoError(t, runOnParent(t, r, fx))
	require.True(t, ranOnCached(), "the call after a cancel did not run on the cached workers")
	require.True(t, slices.Equal(workers, idleWorkers(r)))
}

func TestWorkerStartupErrorKeepsIdleWorkers(t *testing.T) {
	pe, _ := newResumeTestExec(t, newResumeTestDB(t), chain.AllProtocolChanges)
	pe.workerCount = 1
	pe.cfg.workers = new(ExecWorkers)
	worker := exec.NewWorkerContext(t.Context(), true, nil, pe.cfg.db, pe.cfg.blockReader, pe.cfg.chainConfig, pe.cfg.genesis, pe.cfg.engine, pe.cfg.dirs, pe.logger)
	pe.cfg.workers.put(&execState{workers: []*exec.WorkerContext{worker}}, true)
	t.Cleanup(pe.cfg.workers.Close)

	pe.enableChaosMonkey = true
	failure := errors.New("worker startup failed")
	pe.chaosFaults.WorkerError = failure
	_, finish, err := pe.run(t.Context())
	require.ErrorIs(t, err, failure)
	finish(nil)
	pe.cfg.workers.put(pe.kept, false)

	idle := parked(pe.cfg.workers)
	require.NotNil(t, idle, "a startup failure took the worker out of the cache")
	require.Len(t, idle.workers, 1)
	require.Same(t, worker, idle.workers[0])
}

func TestExecV3ConfigsSharingACacheReuseOneWorkerSet(t *testing.T) {
	r, fx := newReuseReplay(t)
	shared := new(ExecWorkers)
	t.Cleanup(shared.Close)
	other := r.cfg
	other.workers = new(ExecWorkers)
	r.cfg = r.cfg.ShareWorkers(shared)
	other = other.ShareWorkers(shared)

	require.NoError(t, runOnParent(t, r, fx))
	workers := idleWorkers(r)
	require.Len(t, workers, 5)

	r.cfg = other
	ranOnCached := takenDuringCall(t, r, nil)
	require.NoError(t, runOnParent(t, r, fx))
	require.True(t, ranOnCached(), "the second config did not run on the set the first one parked")
	require.True(t, slices.Equal(workers, idleWorkers(r)))
}

func TestWorkerCacheNeverGivesOneWorkerToTwoCalls(t *testing.T) {
	const n = 2
	cache := new(ExecWorkers)
	var inUse sync.Map
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 200 {
				s := cache.take(n)
				if s.workers == nil {
					for range n {
						s.workers = append(s.workers, exec.NewWorkerContext(t.Context(), false, nil, nil, nil, chain.AllProtocolChanges, nil, nil, datadir.Dirs{}, log.New()))
					}
				}
				workers := s.workers
				for _, w := range workers {
					_, busy := inUse.LoadOrStore(w, struct{}{})
					assert.False(t, busy, "one worker went to two calls at the same time")
				}
				for _, w := range workers {
					inUse.Delete(w)
				}
				cache.put(s, true)
			}
		})
	}
	wg.Wait()
	cache.Close()
}

func TestExecV3ReusesWorkersAcrossExecutionModes(t *testing.T) {
	r, fx := newReuseReplay(t)
	require.NoError(t, runOnParent(t, r, fx))
	workers := idleWorkers(r)
	require.NotEmpty(t, workers)

	tx, doms, ws := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()
	src := &singleBlockSource{block: r.block, num: r.num, parent: r.parent}
	out, err := ExecV3(r.ctx, r.cfg, doms, tx, stages.ModeForkValidation, false, "replay", r.rng, src, r.logger)
	require.NoError(t, err)
	require.Nil(t, out.verdict)
	require.NoError(t, r.verify(tx, doms, ws, fx.Outputs))
	require.True(t, slices.Equal(workers, idleWorkers(r)), "the fork-validation call did not reuse the workers of the applying-blocks call")
}

func TestExecV3KeepsOneExecutorAcrossCalls(t *testing.T) {
	r, fx := newReuseReplay(t)
	require.NoError(t, runOnParent(t, r, fx))
	kept := parked(r.cfg.workers)
	require.NotNil(t, kept.jobs)
	results := kept.results

	require.NoError(t, runOnParent(t, r, fx))
	require.Same(t, kept, parked(r.cfg.workers), "a successful call did not park the executor it took")
	require.Equal(t, results, kept.results, "a successful call replaced the result channels")
}

func TestExecWorkersPutDrainsLeftoverResults(t *testing.T) {
	w := new(ExecWorkers)
	t.Cleanup(w.Close)
	s := w.take(1)
	s.applyResults <- &blockResult{}
	s.commitResults <- streamEnd{}
	s.rootResults <- commitmentResult{}
	s.blockRequests <- &blockRequest{}
	s.execRequests <- &execRequest{}
	s.results <- &exec.TxResult{}
	w.put(s, true)

	require.Same(t, s, parked(w))
	for name, n := range map[string]int{"applyResults": len(s.applyResults), "commitResults": len(s.commitResults), "rootResults": len(s.rootResults),
		"blockRequests": len(s.blockRequests), "execRequests": len(s.execRequests), "results": len(s.results)} {
		require.Zero(t, n, "%s kept a result of the finished run", name)
	}
}

func TestExecWorkersCloseStopsALatePut(t *testing.T) {
	w := new(ExecWorkers)
	s := w.take(1)
	jobs := s.jobs
	w.Close()
	w.put(s, true)
	require.Nil(t, parked(w), "a closed owner kept an executor")
	_, open := <-jobs
	require.False(t, open, "the late executor's goroutines still run")
}

// finalizePanicDB panics on the read tx that execV3Finalize opens on ExecV3's own goroutine.
type finalizePanicDB struct {
	kv.TemporalRwDB
}

func (d finalizePanicDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	if strings.Contains(string(debug.Stack()), ".execV3Finalize(") {
		panic("injected")
	}
	return d.TemporalRwDB.BeginTemporalRo(ctx)
}

func TestExecV3DropsThePoolWhenAPanicEscapes(t *testing.T) {
	r, fx := newReuseReplay(t)
	require.NoError(t, runOnParent(t, r, fx))
	require.NotNil(t, keptJobs(r))

	cfg := r.cfg
	cfg.db = finalizePanicDB{TemporalRwDB: r.cfg.db}
	tx, doms, _ := r.newDomains(t, fx)
	defer tx.Rollback()
	defer doms.Close()
	src := &singleBlockSource{block: r.block, num: r.num, parent: r.parent}
	require.PanicsWithValue(t, "injected", func() {
		_, _ = ExecV3(r.ctx, cfg, doms, tx, stages.ModeApplyingBlocks, false, "replay", r.rng, src, r.logger)
	})
	require.Nil(t, keptJobs(r), "a call that panicked kept the pool and its channels")
	require.NotEmpty(t, idleWorkers(r))
}
