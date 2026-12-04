package stagedsync

import (
	"bufio"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/erigontech/erigon/common/dbg"
)

// Probe only: NP_CRITPATH=<file> appends one event list per block, for an offline critical-path walk.
// Kinds: P push to the pool queue, S step start on a worker (a=worker), R run start, E run end, D result sent,
// r exec loop received a result, d exec loop done with it, C commit frontier reached tx.
var cpFile = dbg.EnvString("NP_CRITPATH", "")

type cpEvent struct {
	ns   int64
	kind byte
	tx   int32
	a    int32
}

var (
	cpStart = time.Now()
	cpBuf   = make([]cpEvent, 1<<18)
	cpN     atomic.Int64
	cpOut   *bufio.Writer
)

func cpEv(kind byte, tx int, a int) {
	if cpFile == "" {
		return
	}
	if i := cpN.Add(1) - 1; i < int64(len(cpBuf)) {
		cpBuf[i] = cpEvent{int64(time.Since(cpStart)), kind, int32(tx), int32(a)}
	}
}

// cpFlush runs on the exec loop after a block's last result.
func cpFlush(blk uint64, tasks int) {
	if cpFile == "" {
		return
	}
	if cpOut == nil {
		f, err := os.OpenFile(cpFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			panic(err)
		}
		cpOut = bufio.NewWriterSize(f, 1<<20)
	}
	n := min(cpN.Load(), int64(len(cpBuf)))
	fmt.Fprintf(cpOut, "B %d %d %d\n", blk, tasks, n)
	for _, e := range cpBuf[:n] {
		fmt.Fprintf(cpOut, "%c %d %d %d\n", e.kind, e.ns, e.tx, e.a)
	}
	cpOut.Flush()
	cpN.Store(0)
}
