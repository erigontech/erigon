package state

import (
	"runtime"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// ArchTraceOn turns on the per-run read trace (probe only, alex/archtrace_39_dbg).
var ArchTraceOn = dbg.EnvString("ARCHTRACE_FILE", "") != ""

const (
	TraceOpRead uint8 = iota
	TraceOpCredit
	TraceOpDebit
	TraceOpGet // IntraBlockState.GetBalance
)

// TraceRead is one read of a run with its offset from the run start: each readCore resolution (Op read) and each
// balance API call (credit, debit, get), so a balance touched only by credits can be told apart.
type TraceRead struct {
	Addr accounts.Address
	Key  accounts.StorageKey
	Off  time.Duration
	Path AccountPath
	Op   uint8
	IO   TraceIO // own cost of the read; set on IO-traced runs only
}

// TraceIO is the wall, thread CPU and page faults of a span on one OS thread.
type TraceIO struct {
	Wall, CPU time.Duration
	Maj, Min  int64
}

// TraceBegin starts the run's trace. With io the run is pinned to its OS thread, so per-thread CPU time and page faults
// of the run and of each read are its own.
func (ibs *IntraBlockState) TraceBegin(io bool) {
	if !ArchTraceOn {
		return
	}
	ibs.traceIO = io
	if io {
		runtime.LockOSThread()
		ibs.traceRun = threadUsage()
	}
	ibs.traceStart = time.Now()
	ibs.traceReads = ibs.traceReads[:0]
}

// TraceEnd returns a copy of the run's reads, the run's wall time and, on IO-traced runs, its thread CPU and faults.
func (ibs *IntraBlockState) TraceEnd() ([]TraceRead, time.Duration, TraceIO) {
	if !ArchTraceOn || ibs.traceStart.IsZero() {
		return nil, 0, TraceIO{}
	}
	d := time.Since(ibs.traceStart)
	ibs.traceStart = time.Time{}
	var run TraceIO
	if ibs.traceIO {
		run = threadUsage().sub(ibs.traceRun)
		run.Wall = d
		runtime.UnlockOSThread()
		ibs.traceIO = false
	}
	return append([]TraceRead(nil), ibs.traceReads...), d, run
}

func (u TraceIO) sub(v TraceIO) TraceIO {
	return TraceIO{CPU: u.CPU - v.CPU, Maj: u.Maj - v.Maj, Min: u.Min - v.Min}
}

// traceReadIO records the own cost of read i: started holds the thread usage at its start.
func (ibs *IntraBlockState) traceReadIO(i int, start time.Time, started TraceIO) {
	io := threadUsage().sub(started)
	io.Wall = time.Since(start)
	ibs.traceReads[i].IO = io
}

func (ibs *IntraBlockState) traceRead(addr accounts.Address, path AccountPath, key accounts.StorageKey, op uint8) {
	ibs.traceReads = append(ibs.traceReads, TraceRead{Addr: addr, Key: key, Off: time.Since(ibs.traceStart), Path: path, Op: op})
}

// RecordDep marks the run as having read the in-flight write of tx dep (trace replay only).
func (ibs *IntraBlockState) RecordDep(dep int) { ibs.recordDep(dep) }
