package stagedsync

import (
	"bytes"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Probe only (alex/archtrace_39_dbg): ARCHTRACE_FILE=<path> appends, for each selected block, one T line per
// finalized tx (final incarnation), its R reads in run order (offset, op, source, writer tx) and W writes,
// and a B line at block end. Blocks: ARCHTRACE_BLOCKS=n1,n2,... and/or ARCHTRACE_EVERY=N (blockNum % N == 0).
var (
	archTraceEvery = uint64(dbg.EnvInt("ARCHTRACE_EVERY", 0))
	// archWindow overrides the dispatch window (stub: ARCH_WINDOW=100000 dispatches the whole block at once).
	archWindow = dbg.EnvInt("ARCH_WINDOW", 0)
	// archNoSettle publishes a valid non-BAL run at once instead of waiting until the commit frontier reaches the
	// highest tx it read from (stub: the bound of removing the settle wait).
	archNoSettle = dbg.EnvBool("ARCH_NOSETTLE", false)
	// archWakeCommit wakes a named re-run when its writer commits (the in-order frontier) instead of when it
	// validates (stub: the wake point of the old block-at-read design).
	archWakeCommit = dbg.EnvBool("ARCH_WAKECOMMIT", false)
	// archFlushDone flushes a finished run's writes as Done instead of Estimate, so readers use them before the
	// writer validates (stub: Block-STM write visibility; validation still catches a changed writer).
	archFlushDone = dbg.EnvBool("ARCH_FLUSHDONE", false)
	// archTraceIO adds per-run and per-read wall, thread CPU and page faults (U and Q lines) on traced blocks.
	archTraceIO     = dbg.EnvBool("ARCHTRACE_IO", false)
	archTraceBlocks = func() map[uint64]bool {
		m := map[uint64]bool{}
		for _, s := range dbg.EnvStrings("ARCHTRACE_BLOCKS", ",", nil) {
			if n, err := strconv.ParseUint(s, 10, 64); err == nil {
				m[n] = true
			}
		}
		return m
	}()
	archMu  sync.Mutex
	archOut *os.File
)

type archTrace struct {
	buf   bytes.Buffer
	begin time.Time
}

func archTraceWanted(bn uint64) bool {
	return state.ArchTraceOn && (archTraceBlocks[bn] || archTraceEvery > 0 && bn%archTraceEvery == 0)
}

type archKey struct {
	addr accounts.Address
	key  accounts.StorageKey
	path state.AccountPath
}

func (be *blockExecutor) archTx(tx int, txTask exec.Task, r *execResult, txVersion state.Version) {
	if be.arch == nil || r == nil || r.TxResult == nil {
		return
	}
	b := &be.arch.buf
	var from, to accounts.Address
	if tt, ok := txTask.(*exec.TxTask); ok && tt.Tx() != nil {
		from, _ = tt.TxSender()
		if t := tt.Tx().GetTo(); t != nil {
			to = accounts.InternAddress(*t)
		}
	}
	hdrs := map[archKey]state.ReadHeader{}
	r.TxIn.RangeFullHeaders(func(a accounts.Address, p state.AccountPath, k accounts.StorageKey, h state.ReadHeader) bool {
		hdrs[archKey{a, k, p}] = h
		return true
	})
	fmt.Fprintf(b, "T %d %d %d %d %d %x %x\n", tx, txVersion.TxIndex, txVersion.Incarnation, r.TraceDur.Nanoseconds(),
		r.ExecutionResult.ReceiptGasUsed, addrBytes(from), addrBytes(to))
	if archTraceIO {
		fmt.Fprintf(b, "U %d %d %d\n", r.TraceIO.CPU.Nanoseconds(), r.TraceIO.Maj, r.TraceIO.Min)
	}
	for _, rd := range r.TraceReads {
		src, writer := "o", -1
		if h, ok := hdrs[archKey{rd.Addr, rd.Key, rd.Path}]; ok {
			switch h.Source {
			case state.MapRead:
				src, writer = "m", h.Version.TxIndex
			case state.StorageRead:
				src = "s"
			}
		}
		fmt.Fprintf(b, "R %d %d %d %s %d %x %x\n", rd.Off.Nanoseconds(), rd.Path, rd.Op, src, writer, addrBytes(rd.Addr), keyBytes(rd.Key))
		if archTraceIO && rd.Op == state.TraceOpRead {
			fmt.Fprintf(b, "Q %d %d %d %d\n", rd.IO.Wall.Nanoseconds(), rd.IO.CPU.Nanoseconds(), rd.IO.Maj, rd.IO.Min)
		}
	}
	for h := range be.blockIO.WriteSet(txVersion.TxIndex).AllHeaders() {
		fmt.Fprintf(b, "W %d %x %x\n", h.Path, addrBytes(h.Address), keyBytes(h.Key))
	}
}

func addrBytes(a accounts.Address) []byte {
	if a.IsNil() {
		return nil
	}
	v := a.Value()
	return v[:]
}

func keyBytes(k accounts.StorageKey) []byte {
	if k.IsNil() {
		return nil
	}
	v := k.Value()
	return v[:]
}

func (be *blockExecutor) archBlockEnd(workers int) {
	if be.arch == nil {
		return
	}
	fmt.Fprintf(&be.arch.buf, "B %d %d %d %d %d %d %x\n", be.blockNum, len(be.tasks), time.Since(be.arch.begin).Nanoseconds(),
		be.cntExec, be.cntValidationFail, workers, addrBytes(be.coinbase))
	archMu.Lock()
	defer archMu.Unlock()
	if archOut == nil {
		f, err := os.OpenFile(dbg.EnvString("ARCHTRACE_FILE", ""), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			be.arch = nil
			return
		}
		archOut = f
	}
	archOut.Write(be.arch.buf.Bytes()) //nolint:errcheck
	be.arch = nil
}
