package stagedsync

// Probe only: the state of the lowest uncommitted tx while the exec loop waits.
const (
	wsUndispatched = iota
	wsQueued       // in the pool queue, a worker is idle
	wsQueuedBusy   // in the pool queue, no worker is idle
	wsFirstRun
	wsReRun
	wsParked    // waiting for a lower tx before it runs again
	wsSettle    // finished, waiting for its read targets to commit before its recheck
	wsPublished // sent to the loop
	wsNone      // no block or no uncommitted tx
	wsPopped    // taken by a worker, before bumpInc
	wsBump      // in bumpInc
	wsTxOpen    // after bumpInc, before RunTxTask (ensureTx and the run bookkeeping)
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
