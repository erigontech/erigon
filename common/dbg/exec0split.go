package dbg

import (
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"
)

var Exec0Split = EnvBool("EXEC0_SPLIT", false)

// Accumulated by the commitment calculator during one cycle, in ns.
var Exec0FoldFinal, Exec0FoldEdge, Exec0FoldEdgeN, Exec0Gas, Exec0Txs atomic.Int64

// Exec0Mark is a point in time with the process's CPU and disk counters.
type Exec0Mark struct {
	T       time.Time
	cpu     float64
	majflt  int64
	in, out int64
}

func Exec0Now() Exec0Mark {
	var r syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &r)
	s := func(t syscall.Timeval) float64 { return float64(t.Sec) + float64(t.Usec)/1e6 }
	return Exec0Mark{T: time.Now(), cpu: s(r.Utime) + s(r.Stime), majflt: int64(r.Majflt), in: int64(r.Inblock) / 2048, out: int64(r.Oublock) / 2048}
}

// Exec0Log prints wall, CPU cores in use, major faults and MB read/written since m.
func Exec0Log(what string, m Exec0Mark, kv ...any) {
	if !Exec0Split {
		return
	}
	n := Exec0Now()
	w := n.T.Sub(m.T).Seconds()
	s := fmt.Sprintf("EXEC0 t=%s what=%s wall=%.3f cores=%.2f majflt=%d rMB=%d wMB=%d", n.T.UTC().Format("15:04:05.000"), what, w, (n.cpu-m.cpu)/max(w, 1e-6), n.majflt-m.majflt, n.in-m.in, n.out-m.out)
	for i := 0; i+1 < len(kv); i += 2 {
		s += fmt.Sprintf(" %v=%v", kv[i], kv[i+1])
	}
	fmt.Fprintln(os.Stderr, s)
}
