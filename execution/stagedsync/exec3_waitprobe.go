package stagedsync

import (
	"fmt"
	"strings"
	"time"

	"github.com/erigontech/erigon/execution/exec"
)

// Probe only: split of a re-run, summed per block, ns.
const (
	crN = iota
	crTotal
	crWall // RunTxTask
	crSetup
	crApply
	crFinal
	crFlush
	crEval
	crAfter // afterRun minus flush and eval
	crMapNs
	crMapN
	crMissNs
	crMissN
	crOtherNs
	crOtherN
	crP0 // misses by AccountPath, 8 slots
	crCount = crP0 + 10
)

var crNames = [crCount]string{"n", "tot", "wall", "setup", "apply", "final", "flush", "eval", "after", "mapNs", "mapN", "missNs", "missN", "othNs", "othN", "mAddr", "mSD", "mBal", "mNonce", "mInc", "mCode", "mHash", "mSize", "mStor", "mCC"}

func (be *blockExecutor) crAdd(first, crit bool, r *exec.TxResult, total, wall, flush, eval, after time.Duration) {
	for b := 0; b < 3; b++ {
		if (b == 2) != first || b == 1 && !crit {
			continue
		}
		c := &be.pcr[b]
		c[crN].Add(1)
		c[crTotal].Add(int64(total))
		c[crWall].Add(int64(wall))
		c[crSetup].Add(int64(r.ProbeSetup))
		c[crApply].Add(int64(r.ProbeApply))
		c[crFinal].Add(int64(r.ProbeFinal))
		c[crFlush].Add(int64(flush))
		c[crEval].Add(int64(eval))
		c[crAfter].Add(int64(after))
		for i, v := range r.ProbeMissPath {
			c[crP0+i].Add(v)
		}
		for o := range 8 {
			switch o {
			case 2: // outcomeMapDone
				c[crMapNs].Add(r.ProbeReadNs[o])
				c[crMapN].Add(r.ProbeReadN[o])
			case 4: // outcomeStorageRead
				c[crMissNs].Add(r.ProbeReadNs[o])
				c[crMissN].Add(r.ProbeReadN[o])
			default:
				c[crOtherNs].Add(r.ProbeReadNs[o])
				c[crOtherN].Add(r.ProbeReadN[o])
			}
		}
	}
}

func (be *blockExecutor) crString(b int) string {
	var sb strings.Builder
	for i := range crCount {
		if i > 0 {
			sb.WriteByte('/')
		}
		fmt.Fprintf(&sb, "%s:%d", crNames[i], be.pcr[b][i].Load())
	}
	return sb.String()
}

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

func (be *blockExecutor) crWhy() string {
	var sb strings.Builder
	for i := range be.pcrReason {
		if i > 0 {
			sb.WriteByte('/')
		}
		fmt.Fprintf(&sb, "%d:%d:%d", i, be.pcrReason[i][0].Load(), be.pcrReason[i][1].Load())
	}
	return sb.String()
}
