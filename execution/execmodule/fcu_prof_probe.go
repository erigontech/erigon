package execmodule

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"strconv"
	"time"

	"github.com/felixge/fgprof"

	"github.com/erigontech/erigon/common/dbg"
)

var (
	fcuProfMode = dbg.EnvString("FCU_PROF", "")
	fcuProfBlk  = dbg.EnvStrings("FCU_PROF_BLK", "+", nil)
	fcuProfHz   = dbg.EnvInt("FCU_PROF_HZ", 1000)
)

// fcuProfile profiles the background part of the FCU of an FCU_PROF_BLK block into $TMPDIR/fcuprof (probe).
func fcuProfile(blk uint64) func() {
	if fcuProfMode == "" || !slices.Contains(fcuProfBlk, strconv.FormatUint(blk, 10)) {
		return func() {}
	}
	dir := filepath.Join(os.TempDir(), "fcuprof")
	_ = os.MkdirAll(dir, 0o755)
	f, err := os.Create(filepath.Join(dir, fmt.Sprintf("%d-%d.%s.out", blk, time.Now().UnixMicro(), fcuProfMode)))
	if err != nil {
		return func() {}
	}
	switch fcuProfMode {
	case "trace":
		if err := trace.Start(f); err != nil {
			_ = f.Close()
			return func() {}
		}
		return func() { trace.Stop(); _ = f.Close() }
	case "fgprof":
		stop := fgprof.Start(f, fgprof.FormatPprof)
		return func() { _ = stop(); _ = f.Close() }
	default:
		runtime.SetCPUProfileRate(fcuProfHz)
		if err := pprof.StartCPUProfile(f); err != nil {
			_ = f.Close()
			return func() {}
		}
		return func() { pprof.StopCPUProfile(); _ = f.Close() }
	}
}

// fsDur is b-a, or -1 when a border was not reached.
func fsDur(a, b time.Time) time.Duration {
	if a.IsZero() || b.IsZero() {
		return -1
	}
	return b.Sub(a)
}
