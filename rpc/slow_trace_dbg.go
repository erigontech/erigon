package rpc

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime/trace"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// slowCallTracer keeps a Go flight recorder running and writes its window to a file when a
// call takes longer than the threshold. Enabled only by ERIGON_DBG_SLOW_TRACE_DIR and
// ERIGON_DBG_SLOW_TRACE_MS. Within recordWindow of the last dump, only a call at least
// 20% slower than the last dumped one is dumped again, so each slow episode yields few files.
type slowCallTracer struct {
	dir       string
	threshold time.Duration
	fr        *trace.FlightRecorder
	writing   atomic.Bool
	written   atomic.Int32

	mu      sync.Mutex
	lastAt  time.Time
	lastDur time.Duration
}

const (
	slowTraceRecordWindow = 10 * time.Second
	slowTraceMaxFiles     = 20000
)

var slowCalls = newSlowCallTracer()

func newSlowCallTracer() *slowCallTracer {
	dir := os.Getenv("ERIGON_DBG_SLOW_TRACE_DIR")
	ms, _ := strconv.Atoi(os.Getenv("ERIGON_DBG_SLOW_TRACE_MS"))
	if dir == "" || ms <= 0 {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil
	}
	fr := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 5 * time.Second, MaxBytes: 128 << 20})
	if err := fr.Start(); err != nil {
		return nil
	}
	return &slowCallTracer{dir: dir, threshold: time.Duration(ms) * time.Millisecond, fr: fr}
}

func (s *slowCallTracer) observe(method string, d time.Duration) {
	if s == nil || d < s.threshold {
		return
	}
	now := time.Now()
	s.mu.Lock()
	if now.Sub(s.lastAt) < slowTraceRecordWindow && d < s.lastDur*6/5 {
		s.mu.Unlock()
		return
	}
	if s.written.Load() >= slowTraceMaxFiles || !s.writing.CompareAndSwap(false, true) {
		s.mu.Unlock()
		return
	}
	s.lastAt, s.lastDur = now, d
	s.mu.Unlock()
	s.written.Add(1)

	go func() {
		defer s.writing.Store(false)
		name := fmt.Sprintf("slow_%d_%d_%s.trace", now.UnixMilli(), d.Microseconds(), method)
		f, err := os.Create(filepath.Join(s.dir, name))
		if err != nil {
			return
		}
		defer f.Close()
		_, _ = s.fr.WriteTo(f)
	}()
}
