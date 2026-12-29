package stagedsync

import (
	"container/heap"
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
)

const (
	psRun = iota
	psReexec
	psRecheck
)

const (
	rerunAbort       = iota // the run recorded a read dependency
	rerunInvalid            // the apply loop rejected a sent result
	rerunPoolInvalid        // the worker's own validation failed
	rerunError              // a speculative run failed
	rerunSender             // a deferred-charge run failed or touched its sender
	rerunCauses
)

var rerunReasons = [rerunCauses]string{"abort", "invalid", "pool_invalid", "error", "sender"}

type poolTask struct {
	be *blockExecutor
	tv *exec.TxTask

	next       int
	prevWrites *state.WriteSet
	result     *exec.TxResult
	reruns     int

	mu            sync.Mutex
	parked        bool
	pending       bool
	pendingTarget int
	fin           bool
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
	// blockFiles is the generation every worker of this pass joins, held under
	// mu so the teardown cannot release it while a worker is joining.
	blockFiles *blocksnapshots.View
	// viewer is nil when the database cannot pin a generation.
	viewer blockFilesViewer
}

// Test hooks; nil in production.
var (
	poolOnRoTxOpen func()
	poolOnRun      func(txIndex, runs int)
)

// blockFilesViewer is the database's ability to pin one block-files generation
// and open transactions against it. A database without it leaves each worker on
// whatever generation was current when the worker first needed a transaction.
type blockFilesViewer interface {
	BlockFilesView() *blocksnapshots.View
	BeginTemporalRoOnBlockFiles(ctx context.Context, v *blocksnapshots.View) (kv.TemporalTx, error)
}

func newTaskPool(pe *parallelExecutor, base []*exec.WorkerContext) *taskPool {
	p := &taskPool{pe: pe}
	p.cond = sync.NewCond(&p.mu)
	// One generation for the whole pass: a set published while the pass runs
	// cannot narrow what its workers read, so the bound the pass started from
	// and the reads that serve it come from the same set.
	if viewer, ok := pe.cfg.db.(blockFilesViewer); ok {
		p.viewer = viewer
		p.blockFiles = viewer.BlockFilesView()
	}
	context.AfterFunc(pe.workersCtx, func() {
		p.mu.Lock()
		p.closed = true
		view := p.blockFiles
		p.blockFiles = nil
		p.mu.Unlock()
		view.Close()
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
	p.mu.Lock()
	joined := p.blockFiles.Join()
	p.mu.Unlock()
	var tx kv.TemporalTx
	var err error
	if joined != nil {
		tx, err = p.viewer.BeginTemporalRoOnBlockFiles(p.pe.workersCtx, joined) //nolint:gocritic // worker-lifetime rotx: rolled back when the worker exits
		if err != nil {
			joined.Close()
		}
	} else {
		tx, err = p.pe.cfg.db.BeginTemporalRo(p.pe.workersCtx) //nolint:gocritic // worker-lifetime rotx: rolled back when the worker exits
	}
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
	tv.NoDeferredCredits = be.noDeferredCredits[tv.Index].Load()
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

// rerunStale re-runs a task whose read set failed validation: after its blocker validates, or after
// tx-1 commits when the scan stopped at a check that names no writer.
func (pt *poolTask) rerunStale(blocker int, scanned bool) bool {
	if !scanned {
		return pt.rerunAfterPredecessor()
	}
	return pt.rerunAfter(blocker)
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
			valid, _, blocker, scanned := be.selfLoopEvaluate(tv, pt.result)
			if !valid {
				p.pe.reruns[rerunPoolInvalid].Add(1)
				if !pt.rerunStale(blocker, scanned) {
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
	// A run that recorded a read dependency is void whatever it returned (a cancelled frame tx returns an error).
	// A recorded dependency always names a lower tx.
	if result.Dep >= 0 && result.Dep < tv.TxIndex && !result.Operational {
		p.pe.reruns[rerunAbort].Add(1)
		return pt.rerunAfter(be.taskIndexOf(result.Dep))
	}
	if tv.ChargesSenderAtValidation(int(tv.Incarnation)) &&
		(result.Err != nil || touchedSenderAccount(tv, result)) {
		p.pe.reruns[rerunSender].Add(1)
		if result.Err == nil {
			return pt.rerunAfter(-1)
		}
		return pt.rerunAfterPredecessor()
	}
	if result.Err != nil {
		if finalExec {
			pt.send(p, result)
			return false
		}
		p.pe.reruns[rerunError].Add(1)
		return pt.rerunAfterPredecessor()
	}
	be.selfLoopFlush(tv.Version(), result, pt.prevWrites)
	pt.prevWrites = result.TxOut

	committed := be.frontier()
	valid, target, blocker, scanned := be.selfLoopEvaluate(tv, result)
	if !valid {
		p.pe.reruns[rerunPoolInvalid].Add(1)
		return pt.rerunStale(blocker, scanned)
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

func (pt *poolTask) rerunTarget(t int) (int, bool) {
	pt.reruns++
	if pt.reruns > poolNamedReruns {
		return pt.tv.Index - 1, false
	}
	return t, true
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
		p.pe.reruns[rerunInvalid].Add(1)
		return pt.waitThen(target, psReexec)
	}
	pt.parked = true
	pt.mu.Unlock()
	return false
}
