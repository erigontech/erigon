package execmodule

import (
	"sync/atomic"
	"syscall"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/types"
)

// warmupTipWindow is the length in blocks of each on/off window of the mempool warmup; 0 keeps it always on.
var warmupTipWindow = uint64(dbg.EnvInt("WARMUP_TIP_WINDOW", 0))

var (
	warmupTipBlock  atomic.Pointer[types.Block] // block of the running newPayload
	warmupTipCPUEnd atomic.Int64                // process CPU at the end of the last newPayload or forkchoice answer
)

func warmupTipOn(block uint64) bool {
	return warmupTipWindow == 0 || block/warmupTipWindow%2 == 1
}

func processCPU() int64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		return 0
	}
	return r.Utime.Nano() + r.Stime.Nano()
}

func (e *ExecModule) warmupTipPayload() func() {
	if warmupTipWindow == 0 {
		return func() {}
	}
	start, cpuIdle, busy := time.Now(), processCPU()-warmupTipCPUEnd.Load(), exec.MempoolWarmupBusy.Load()
	warmupTipBlock.Store(nil)
	commitmentdb.CommittedKeys.Store(0)
	return func() {
		took, block := time.Since(start), warmupTipBlock.Load()
		warmupTipCPUEnd.Store(processCPU())
		if block == nil {
			return
		}
		e.logger.Info("[warmup-tip] np", "blk", block.NumberU64(), "hash", block.Hash(), "on", warmupTipOn(block.NumberU64()), "gas", block.GasUsed(),
			"txs", len(block.Transactions()), "keys", commitmentdb.CommittedKeys.Load(), "start", start.UnixMilli(), "us", took.Microseconds(), "busy", busy, "cpuIdleUs", cpuIdle/1000)
	}
}

func (e *ExecModule) warmupTipForkchoice(head common.Hash) func(ForkChoiceResult) {
	if warmupTipWindow == 0 {
		return func(ForkChoiceResult) {}
	}
	start := time.Now()
	return func(r ForkChoiceResult) {
		e.logger.Info("[warmup-tip] fcu", "hash", head, "status", r.Status, "start", start.UnixMilli(), "us", time.Since(start).Microseconds())
		warmupTipCPUEnd.Store(processCPU())
	}
}
