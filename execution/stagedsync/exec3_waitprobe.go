package stagedsync

import (
	"runtime"
	"runtime/metrics"
	"time"
)

// Probe only: the state of the lowest uncommitted tx while the exec loop waits.
const (
	wsUndispatched = iota
	wsQueued       // in the pool queue, a worker is idle
	wsQueuedBusy   // in the pool queue, no worker is idle
	wsFirstRun
	wsReRun
	wsParked      // waiting for a lower tx before it runs again
	wsSettle      // finished, waiting for its read targets to commit before its recheck
	wsPublished   // sent to the loop
	wsNone        // no block or no uncommitted tx
	wsPopped      // taken by a worker, before bumpInc
	wsBump        // in bumpInc
	wsTxOpen      // after bumpInc, before RunTxTask (ensureTx and the run bookkeeping)
	wsQueuedPBusy // in the pool queue, a worker is idle, but every P was busy or a goroutine was runnable at push
	wsCount
)

func (pe *parallelExecutor) waitState() (*blockExecutor, int, bool) {
	pe.RLock()
	var be *blockExecutor
	for n, b := range pe.blockExecutors {
		if be == nil || n < be.blockNum {
			be = b
		}
	}
	pe.RUnlock()
	if be == nil {
		return nil, wsNone, false
	}
	i := be.coinbaseFlushedUpTo + 1
	if i < 0 || i >= len(be.poolTasks) {
		return be, wsNone, false
	}
	pt := be.poolTasks[i]
	if pt == nil {
		return be, wsUndispatched, false
	}
	st := int(pt.st.Load())
	if st != wsQueued {
		return be, st, false
	}
	if pe.pool.idle.Load() == 0 {
		st = wsQueuedBusy
	} else if pt.pushBusy {
		st = wsQueuedPBusy
	}
	for _, h := range be.poolTasks[i+1:] {
		if h != nil {
			if s := h.st.Load(); s == wsFirstRun || s == wsReRun {
				return be, st, true
			}
		}
	}
	return be, st, false
}

// markPush samples the scheduler when the loop queues pt. Call with p.mu held.
func (p *taskPool) markPush(pt *poolTask) {
	if p.samples == nil {
		p.samples = []metrics.Sample{{Name: "/sched/goroutines/running:goroutines"}, {Name: "/sched/goroutines/runnable:goroutines"}}
	}
	metrics.Read(p.samples)
	running, runnable := p.samples[0].Value.Uint64(), p.samples[1].Value.Uint64()
	pt.pushBusy = runnable > 0 || running >= uint64(runtime.GOMAXPROCS(0))
	pt.pushAt = time.Now()
}

// markPop records the push-to-pop latency of pt by the scheduler state at push.
func (pt *poolTask) markPop() {
	if pt.pushAt.IsZero() || pt.be == nil {
		return
	}
	b := 0
	if pt.pushBusy {
		b = 1
	}
	pt.be.wakeNs[b].Add(int64(time.Since(pt.pushAt)))
	pt.be.wakeN[b].Add(1)
	pt.pushAt = time.Time{}
}
