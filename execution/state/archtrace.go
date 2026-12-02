package state

import (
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
}

func (ibs *IntraBlockState) TraceBegin() {
	if !ArchTraceOn {
		return
	}
	ibs.traceStart = time.Now()
	ibs.traceReads = ibs.traceReads[:0]
}

// TraceEnd returns a copy of the run's reads and the run's wall time.
func (ibs *IntraBlockState) TraceEnd() ([]TraceRead, time.Duration) {
	if !ArchTraceOn || ibs.traceStart.IsZero() {
		return nil, 0
	}
	d := time.Since(ibs.traceStart)
	ibs.traceStart = time.Time{}
	return append([]TraceRead(nil), ibs.traceReads...), d
}

func (ibs *IntraBlockState) traceRead(addr accounts.Address, path AccountPath, key accounts.StorageKey, op uint8) {
	ibs.traceReads = append(ibs.traceReads, TraceRead{Addr: addr, Key: key, Off: time.Since(ibs.traceStart), Path: path, Op: op})
}

// RecordDep marks the run as having read the in-flight write of tx dep (trace replay only).
func (ibs *IntraBlockState) RecordDep(dep int) { ibs.recordDep(dep) }
