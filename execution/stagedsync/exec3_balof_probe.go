package stagedsync

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	balofPath  = dbg.EnvString("BALOF_FILE", "")
	balofEpoch = time.Now()
	balofMu    sync.Mutex
	balofOut   *bufio.Writer
)

const (
	bCoinbase = 1 << iota
	bSenderBal
	bRecipBal
	bOtherBal
	bSenderNonce
	bOtherNonce
	bStorage
	bCode
	bAccount
	bLifecycle
	bCharge
	bErrNonce
	bErrFunds
	bErrOther
	bUnknown
	bRepublish
	bSameValue
	bDiffValue
)

var balofNames = []string{"cb", "sb", "rb", "ob", "sn", "on", "st", "cd", "ac", "lc", "chg", "enonce", "efunds", "eother", "uk", "rp", "sv", "dv"}

type balofEvent struct {
	site          string
	tx, inc       int
	mask          uint32
	writer        int
	t0, failAt    int64
	runNs, waitNs int64
}

type balofProbe struct {
	mu        sync.Mutex
	ev        []balofEvent
	pendingEv []atomic.Int32
	runStart  []atomic.Int64
	firstRun  []atomic.Int64
	sumRun    []atomic.Int64
	lastRun   []atomic.Int64
	firstEnd  []atomic.Int64
	flush1    []atomic.Int64
	flushN    []atomic.Int64
	validated []atomic.Int64
	committed []atomic.Int64
}

func balofNow() int64 { return time.Since(balofEpoch).Nanoseconds() + 1 }

func (be *blockExecutor) balofInit() {
	if balofPath == "" {
		return
	}
	n := len(be.tasks)
	p := &balofProbe{pendingEv: make([]atomic.Int32, n), runStart: make([]atomic.Int64, n), firstRun: make([]atomic.Int64, n),
		sumRun: make([]atomic.Int64, n), firstEnd: make([]atomic.Int64, n), lastRun: make([]atomic.Int64, n), flush1: make([]atomic.Int64, n), flushN: make([]atomic.Int64, n),
		validated: make([]atomic.Int64, n), committed: make([]atomic.Int64, n)}
	for i := range p.pendingEv {
		p.pendingEv[i].Store(-1)
	}
	be.balof = p
}

func (be *blockExecutor) balofRunStart(tx int) int64 {
	p := be.balof
	if p == nil {
		return 0
	}
	now := balofNow()
	if i := p.pendingEv[tx].Swap(-1); i >= 0 {
		p.mu.Lock()
		p.ev[i].waitNs = now - p.ev[i].failAt
		p.mu.Unlock()
	}
	p.runStart[tx].Store(now)
	p.firstRun[tx].CompareAndSwap(0, now)
	return now
}

func (be *blockExecutor) balofRunEnd(tx int, start int64) {
	if p := be.balof; p != nil {
		now := balofNow()
		d := now - start
		p.firstEnd[tx].CompareAndSwap(0, now)
		p.sumRun[tx].Add(d)
		p.lastRun[tx].Store(d)
	}
}

func (be *blockExecutor) balofFlush(tx int) {
	if p := be.balof; p != nil && tx >= 0 && tx < len(p.flushN) {
		now := balofNow()
		p.flush1[tx].CompareAndSwap(0, now)
		p.flushN[tx].Store(now)
	}
}

func (be *blockExecutor) balofMark(marks []atomic.Int64, tx int) {
	if be.balof != nil && tx >= 0 && tx < len(marks) {
		marks[tx].CompareAndSwap(0, balofNow())
	}
}

func (be *blockExecutor) balofKeyClass(tx int, addr accounts.Address, path state.AccountPath) uint32 {
	var coinbase, sender, to accounts.Address
	if t, ok := be.tasks[tx].Task.(*exec.TxTask); ok {
		if t.Header != nil {
			coinbase = accounts.InternAddress(t.Header.Coinbase)
		}
		if s, err := t.TxSender(); err == nil {
			sender = s
		}
		if txn := t.Tx(); txn != nil && txn.GetTo() != nil {
			to = accounts.InternAddress(*txn.GetTo())
		}
	}
	switch path {
	case state.BalancePath:
		switch {
		case addr == coinbase:
			return bCoinbase
		case addr == sender:
			return bSenderBal
		case addr == to:
			return bRecipBal
		}
		return bOtherBal
	case state.NoncePath:
		if addr == sender {
			return bSenderNonce
		}
		return bOtherNonce
	case state.StoragePath:
		return bStorage
	case state.CodePath, state.CodeHashPath, state.CodeSizePath:
		return bCode
	case state.SelfDestructPath:
		if addr.IsNil() {
			return bLifecycle
		}
	}
	return bAccount
}

// balofFail records one validation failure or re-run cause of task tx; rs, when set, is classified key by key.
func (be *blockExecutor) balofFail(site string, tx int, rs *state.ReadSet, mask uint32, writer int) {
	p := be.balof
	if p == nil || tx < 0 || tx >= len(p.runStart) {
		return
	}
	if rs != nil {
		own := be.tasks[tx].Version().TxIndex
		be.versionMap.ProbeStaleReads(own, *rs, func(addr accounts.Address, path state.AccountPath, read, w state.Version, _, same bool) {
			mask |= be.balofKeyClass(tx, addr, path)
			if same {
				mask |= bSameValue
			} else {
				mask |= bDiffValue
			}
			if read.TxIndex == w.TxIndex && read.TxIndex >= 0 {
				mask |= bRepublish
			}
			for _, v := range [2]int{read.TxIndex, w.TxIndex} {
				if b := be.taskIndexOf(v); v >= 0 && b < tx && b > writer {
					writer = b
				}
			}
		})
		if mask == 0 {
			mask = bUnknown
		}
	}
	now := balofNow()
	ev := balofEvent{site: site, tx: tx, inc: int(be.runInc[tx].Load()), mask: mask, writer: writer,
		t0: p.runStart[tx].Load(), failAt: now, runNs: p.lastRun[tx].Load()}
	p.mu.Lock()
	p.ev = append(p.ev, ev)
	i := int32(len(p.ev) - 1)
	p.mu.Unlock()
	p.pendingEv[tx].Store(i)
}

func errClass(err error) uint32 {
	switch s := err.Error(); {
	case strings.Contains(s, "nonce"):
		return bErrNonce
	case strings.Contains(s, "insufficient funds"):
		return bErrFunds
	}
	return bErrOther
}

func balofMaskString(m uint32) string {
	var b strings.Builder
	for i, n := range balofNames {
		if m&(1<<i) != 0 {
			if b.Len() > 0 {
				b.WriteByte(',')
			}
			b.WriteString(n)
		}
	}
	if b.Len() == 0 {
		return "-"
	}
	return b.String()
}

func (p *balofProbe) writerState(w int, t0 int64) string {
	if w < 0 || w >= len(p.committed) {
		return "-"
	}
	at := func(m []atomic.Int64) bool { v := m[w].Load(); return v != 0 && v <= t0 }
	switch {
	case at(p.committed):
		return "C"
	case at(p.validated):
		return "V"
	case at(p.flush1):
		return "F"
	case at(p.firstRun):
		return "R"
	}
	return "N"
}

func (be *blockExecutor) balofBlockEnd() {
	p := be.balof
	if p == nil {
		return
	}
	balofMu.Lock()
	defer balofMu.Unlock()
	if balofOut == nil {
		f, err := os.OpenFile(balofPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			balofPath = ""
			return
		}
		balofOut = bufio.NewWriterSize(f, 1<<20)
	}
	p.mu.Lock()
	evs := p.ev
	p.mu.Unlock()
	var runs, wasted, total, wait int64
	for i := range be.runInc {
		runs += be.runInc[i].Load() + 1
		total += p.sumRun[i].Load()
		wasted += p.sumRun[i].Load() - p.lastRun[i].Load()
	}
	taskMask := make([]uint32, len(be.runInc))
	taskSite := make([]string, len(be.runInc))
	for _, e := range evs {
		taskMask[e.tx] |= e.mask
		if taskSite[e.tx] == "" {
			taskSite[e.tx] = e.site
		}
	}
	var stall int64
	for t := 1; t < len(be.runInc); t++ {
		if be.runInc[t].Load() <= 0 {
			continue
		}
		c, prev, end := p.committed[t].Load(), p.committed[t-1].Load(), p.firstEnd[t].Load()
		s := c - max(prev, end)
		if c == 0 || prev == 0 || s < 0 {
			s = 0
		}
		stall += s
		fmt.Fprintf(balofOut, "balof T %d %d %d %s %s %d\n", be.blockNum, t, be.runInc[t].Load()+1, taskSite[t], balofMaskString(taskMask[t]), s/1000)
	}
	for _, e := range evs {
		early := 0
		if e.writer >= 0 && e.writer < len(p.flushN) && e.t0 < p.flushN[e.writer].Load() {
			early = 1
		}
		wait += e.waitNs
		fmt.Fprintf(balofOut, "balof E %d %s %d %d %s %d %s %d %d %d\n", be.blockNum, e.site, e.tx, e.inc, balofMaskString(e.mask),
			e.writer, p.writerState(e.writer, e.t0), early, e.runNs/1000, e.waitNs/1000)
	}
	fmt.Fprintf(balofOut, "balof B %d tasks=%d runs=%d events=%d valFail=%d runUs=%d wastedUs=%d waitUs=%d stallUs=%d wallUs=%d\n", be.blockNum, len(be.tasks), runs,
		len(evs), be.cntValidationFail, total/1000, wasted/1000, wait/1000, stall/1000, time.Since(be.execStarted).Microseconds())
	_ = balofOut.Flush()
}

func (be *blockExecutor) balofCommitted() []atomic.Int64 {
	if be.balof == nil {
		return nil
	}
	return be.balof.committed
}

func (be *blockExecutor) balofValidated() []atomic.Int64 {
	if be.balof == nil {
		return nil
	}
	return be.balof.validated
}

var balofStubSerialRerun = strings.Contains(dbg.EnvString("BALOF_STUB", ""), "sr")

var balofStubMask = func() (m uint32) {
	for _, n := range strings.Split(dbg.EnvString("BALOF_STUB", ""), ",") {
		for i, k := range balofNames {
			if n == k && n != "chg" {
				m |= 1 << i
			}
		}
	}
	return m
}()

func (be *blockExecutor) balofStub() {
	if balofStubMask == 0 || be.versionMap == nil {
		return
	}
	be.versionMap.ProbeSkip = func(txIdx int, addr accounts.Address, path state.AccountPath) bool {
		tx := be.taskIndexOf(txIdx)
		return tx > 0 && tx < len(be.tasks) && be.balofKeyClass(tx, addr, path)&balofStubMask != 0
	}
}
