package stagedsync

import (
	"container/heap"
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/exec"
)

const (
	psRun = iota
	psReexec
	psRecheck
)

type poolTask struct {
	be *blockExecutor
	tv *exec.TxTask

	next   int
	result *exec.TxResult
	reruns int

	mu            sync.Mutex
	parked        bool
	pending       bool
	pendingTarget int
	fin           bool

	inline bool // the exec loop runs the task, so its sends must not block
}

type poolWorker struct {
	w  *exec.WorkerContext
	tx kv.TemporalTx
}

type taskHeap []*poolTask

func (h taskHeap) Len() int { return len(h) }
func (h taskHeap) Less(i, j int) bool {
	if h[i].be.blockNum != h[j].be.blockNum {
		return h[i].be.blockNum < h[j].be.blockNum
	}
	return h[i].tv.Index < h[j].tv.Index
}
func (h taskHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *taskHeap) Push(x any)   { *h = append(*h, x.(*poolTask)) }
func (h *taskHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return x
}

type taskPool struct {
	pe *parallelExecutor

	mu     sync.Mutex
	cond   *sync.Cond
	queue  taskHeap
	closed bool

	// loop lets the exec loop run the lowest uncommitted tx itself: the loop already holds a P, while
	// a woken worker may wait for one. nil when the pool must run one tx at a time.
	loop        *poolWorker
	loopResults []*exec.TxResult // results the loop could not send; touched only by the exec loop goroutine
}

// runLowest runs the queued task of the lowest uncommitted tx on the calling exec loop goroutine,
// once the loop has no result to process.
func (p *taskPool) runLowest() bool {
	if p == nil || p.loop == nil {
		return false
	}
	for len(p.loopResults) > 0 && p.trySend(p.loopResults[0]) {
		p.loopResults[0] = nil
		p.loopResults = p.loopResults[1:]
	}
	// A consumer with queued results needs a P: the batch size it reports stops the loop.
	if len(p.loopResults) > 0 || len(p.pe.results) > 0 || (p.pe.consumers != nil && p.pe.consumers.queued()) {
		return false
	}
	p.mu.Lock()
	if p.closed || p.queue.Len() == 0 || p.queue[0].tv.Index != p.queue[0].be.frontier()+1 {
		p.mu.Unlock()
		return false
	}
	pt := heap.Pop(&p.queue).(*poolTask)
	p.mu.Unlock()
	pt.inline = true
	pt.step(p, p.loop)
	pt.inline = false
	if p.loop.w != nil {
		p.loop.w.PublishReadMetrics()
	}
	return true
}

func (p *taskPool) trySend(r *exec.TxResult) bool {
	select {
	case p.pe.results <- r:
		return true
	default:
		return false
	}
}

func (p *taskPool) closeLoop() {
	if p != nil && p.loop != nil && p.loop.tx != nil {
		p.loop.tx.Rollback()
		p.loop.tx = nil
	}
}

// Test hooks; nil in production.
var (
	poolOnRoTxOpen  func()
	poolOnRun       func(txIndex, runs int)
	poolOnAbort     func()
	onFinalizeReval func()
)

func newTaskPool(pe *parallelExecutor, base []*exec.WorkerContext) *taskPool {
	p := &taskPool{pe: pe}
	p.cond = sync.NewCond(&p.mu)
	context.AfterFunc(pe.workersCtx, func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		p.cond.Broadcast()
	})
	for _, w := range base {
		pe.runWG.Go(func() { p.workerLoop(&poolWorker{w: w}) })
	}
	return p
}

func (p *taskPool) push(pt *poolTask) {
	if p == nil {
		return
	}
	p.mu.Lock()
	heap.Push(&p.queue, pt)
	p.mu.Unlock()
	p.cond.Signal()
}

func (p *taskPool) pop() *poolTask {
	p.mu.Lock()
	defer p.mu.Unlock()
	for !p.closed && p.queue.Len() == 0 {
		p.cond.Wait()
	}
	if p.closed {
		return nil
	}
	return heap.Pop(&p.queue).(*poolTask)
}

func (p *taskPool) workerLoop(wk *poolWorker) {
	defer func() {
		if wk.tx != nil {
			wk.tx.Rollback()
		}
	}()
	for pt := p.pop(); pt != nil; pt = p.pop() {
		pt.step(p, wk)
		wk.w.PublishReadMetrics()
	}
}

func (wk *poolWorker) ensureTx(p *taskPool) error {
	if wk.tx != nil {
		return nil
	}
	tx, err := p.pe.cfg.db.BeginTemporalRo(p.pe.workersCtx) //nolint:gocritic // worker-lifetime rotx: rolled back when the worker exits
	if err != nil {
		return err
	}
	if poolOnRoTxOpen != nil {
		poolOnRoTxOpen()
	}
	if err := wk.w.ResetTx(tx); err != nil {
		tx.Rollback()
		return err
	}
	wk.tx = tx
	return nil
}

func (pe *parallelExecutor) dispatchPoolTask(be *blockExecutor, tv *exec.TxTask) {
	pt := &poolTask{be: be, tv: tv, next: psRun}
	be.poolTasks[tv.Index] = pt
	pe.pool.push(pt)
}

func (pt *poolTask) send(p *taskPool, r *exec.TxResult) {
	if pt.inline {
		if !p.trySend(r) {
			p.loopResults = append(p.loopResults, r)
		}
		return
	}
	select {
	case p.pe.results <- r:
		// The send readies the exec loop into this P's runnext slot, where it waits until this worker blocks; yield so the loop runs now.
		runtime.Gosched()
	case <-p.pe.workersCtx.Done():
	}
}

func (pt *poolTask) sendOperational(p *taskPool, err error) {
	pt.send(p, &exec.TxResult{TxTask: pt.tv, Err: err, Operational: true})
}

func (pt *poolTask) bumpInc(p *taskPool) bool {
	be, tv := pt.be, pt.tv
	tv.Incarnation++
	if int(tv.Incarnation) > len(be.tasks)+8 {
		pt.sendOperational(p, fmt.Errorf("block %d tx %d exceeded the self-loop incarnation limit (%d) without a settled verdict",
			be.blockNum, tv.Index, len(be.tasks)+8))
		return false
	}
	return true
}

func (pt *poolTask) waitThen(t, next int) bool {
	pt.next = next
	return !pt.be.requeueAt(pt.tv.Index, t, pt, pt.be.wakeAt)
}

const poolNamedReruns = 3

func (pt *poolTask) rerunAfter(named int) bool {
	if t, ok := pt.rerunTarget(named); ok {
		pt.next = psReexec
		return !pt.be.requeueAt(pt.tv.Index, t, pt, pt.be.wakeValidated)
	}
	return pt.waitThen(pt.tv.Index-1, psReexec)
}

// rerunAfterPredecessor re-runs the task once its predecessor commits: the predecessor's deferred sender charge
// (pre-Amsterdam) lands only at commit, so waking on its validation could repeat the same failure.
func (pt *poolTask) rerunAfterPredecessor() bool {
	t, _ := pt.rerunTarget(pt.tv.Index - 1)
	return pt.waitThen(t, psReexec)
}

func (pt *poolTask) rerunTarget(t int) (int, bool) {
	pt.reruns++
	if pt.reruns > poolNamedReruns {
		return pt.tv.Index - 1, false
	}
	return t, true
}

func (pt *poolTask) step(p *taskPool, wk *poolWorker) {
	be, tv := pt.be, pt.tv
	defer func() {
		if rec := recover(); rec != nil {
			pt.sendOperational(p, fmt.Errorf("self-loop worker panic (block %d tx %d): %v\n%s",
				be.blockNum, tv.Index, rec, dbg.Stack()))
		}
	}()
	for {
		switch pt.next {
		case psReexec:
			if !pt.bumpInc(p) {
				return
			}
			pt.next = psRun
		case psRecheck:
			valid, _, blocker := be.selfLoopEvaluate(tv, pt.result)
			if !valid {
				if !pt.rerunAfter(blocker) {
					return
				}
				continue
			}
			if !pt.publish(p) {
				return
			}
		case psRun:
			if !pt.run(p, wk) {
				return
			}
		}
	}
}

func (pt *poolTask) run(p *taskPool, wk *poolWorker) bool {
	be, tv := pt.be, pt.tv
	finalExec := be.frontier() >= tv.Index-1
	if err := wk.ensureTx(p); err != nil {
		pt.sendOperational(p, fmt.Errorf("block %d tx %d: open roTx: %w", be.blockNum, tv.Index, err))
		return false
	}
	for {
		last := be.runInc[tv.Index].Load()
		if int64(tv.Incarnation) <= last {
			panic(fmt.Sprintf("self-loop: tx %d run at incarnation %d <= last-run %d (two runs share an incarnation)",
				tv.Index, tv.Incarnation, last))
		}
		if be.runInc[tv.Index].CompareAndSwap(last, int64(tv.Incarnation)) {
			break
		}
	}
	if poolOnRun != nil {
		poolOnRun(tv.TxIndex, int(tv.Incarnation)+1)
	}
	be.cntExec.Add(1)
	if tv.Incarnation == 0 {
		be.cntKept.Add(1)
	}
	result := wk.w.RunTxTask(pt.tv)
	// Occupancy accounting sums every incarnation's exec CPU (including aborts);
	// per-tx stats keep the last successful run.
	if logNpPhases {
		be.execCpuNanos.Add(result.Duration.Nanoseconds())
	}
	if be.profile && result.Err == nil {
		be.Mutex.Lock()
		be.stats[tv.TxIndex] = ExecutionStat{
			TxIdx:       tv.TxIndex,
			Incarnation: int(tv.Incarnation),
			Duration:    result.Duration,
		}
		be.Mutex.Unlock()
	}
	return pt.afterRun(p, result, finalExec)
}

// afterRun decides what follows a run: re-run, publish, or wait for the read target.
func (pt *poolTask) afterRun(p *taskPool, result *exec.TxResult, finalExec bool) bool {
	be, tv := pt.be, pt.tv
	// A run that recorded a read dependency is void whatever it returned — a run
	// cancelled mid-flight returns an error — so re-run it once its predecessor writer
	// validates. The dependency is a scheduler verdict, not an infra failure, so this
	// precedes the error and sender-charge checks that would otherwise re-run at tx-1.
	if result.Dep >= 0 && result.Dep < tv.TxIndex && !result.Operational {
		be.cntAbort.Add(1)
		if poolOnAbort != nil {
			poolOnAbort()
		}
		return pt.rerunAfter(be.taskIndexOf(result.Dep))
	}
	if tv.ChargesSenderAtValidation(int(tv.Incarnation)) &&
		(result.Err != nil || touchedSenderAccount(tv, result)) {
		return pt.rerunAfterPredecessor()
	}
	if result.Err != nil {
		if finalExec {
			pt.send(p, result)
			return false
		}
		return pt.rerunAfterPredecessor()
	}
	be.selfLoopFlush(result)
	if finalExec {
		// every lower tx committed before the run, so no read can be stale
		pt.result = result
		return pt.publish(p)
	}

	committed := be.frontier()
	valid, target, blocker := be.selfLoopEvaluate(tv, result)
	if !valid {
		return pt.rerunAfter(blocker)
	}
	return pt.settle(p, result, target, committed)
}

// settle publishes a validated result, or on a non-BAL block first re-validates it once its read target
// commits. committed is the frontier before the validation: a target already at or below it was final
// during that scan, so there is no commit to wait for. The exec loop validates the result again in
// runDepOrderValidation.
func (pt *poolTask) settle(p *taskPool, result *exec.TxResult, target, committed int) bool {
	pt.result = result
	if !pt.be.blockState.HasBAL && target > committed {
		return pt.waitThen(target, psRecheck)
	}
	return pt.publish(p)
}

func (pt *poolTask) publish(p *taskPool) bool {
	pt.send(p, pt.result)
	pt.result = nil
	pt.next = psReexec
	pt.mu.Lock()
	if pt.pending {
		pt.pending = false
		target, _ := pt.rerunTarget(pt.pendingTarget)
		pt.mu.Unlock()
		return pt.waitThen(target, psReexec)
	}
	pt.parked = true
	pt.mu.Unlock()
	return false
}
