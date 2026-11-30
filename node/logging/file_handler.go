package logging

import (
	"io"
	"os"
	"sync"
	"time"

	"github.com/erigontech/erigon/common/log/v3"
)

const (
	fileLogBufferLimit   = 1 << 20
	fileLogFlushInterval = 100 * time.Millisecond
)

var (
	fileLogStopsMu sync.Mutex
	fileLogStops   []func()
)

func addFileLogStop(stop func()) {
	fileLogStopsMu.Lock()
	defer fileLogStopsMu.Unlock()
	fileLogStops = append(fileLogStops, stop)
}

// CloseFileLogs writes the buffered lines of every log file; later lines are written synchronously.
func CloseFileLogs() {
	fileLogStopsMu.Lock()
	defer fileLogStopsMu.Unlock()
	for _, stop := range fileLogStops {
		stop()
	}
	fileLogStops = nil
}

// Exit writes the buffered lines of every log file and exits the process.
func Exit(code int) {
	CloseFileLogs()
	os.Exit(code)
}

// newFileHandler returns the handler of the log file and a func that flushes and stops it.
// Records are formatted on the caller; the file write runs on a background goroutine.
func newFileHandler(w io.Writer, f log.Format) (log.Handler, func()) {
	aw := newAsyncWriter(w, fileLogBufferLimit, fileLogFlushInterval)
	return flushOnErrorHandler{Handler: log.StreamHandler(aw, f), w: aw}, aw.Close
}

// flushOnErrorHandler writes Error and Crit records to the file before Log returns:
// Crit exits the process right after logging.
type flushOnErrorHandler struct {
	log.Handler
	w *asyncWriter
}

func (h flushOnErrorHandler) Log(r *log.Record) error {
	err := h.Handler.Log(r)
	if r.Lvl <= log.LvlError {
		h.w.Flush()
	}
	return err
}

// asyncWriter collects writes in a bounded buffer that one goroutine writes to w.
// A writer that finds the buffer full waits for it to drain, so no line is dropped.
type asyncWriter struct {
	w     io.Writer
	limit int

	mu       sync.Mutex
	changed  *sync.Cond // the buffer was taken or written
	buf      []byte
	appended uint64
	written  uint64
	closed   bool
	blocked  int // writers waiting for buffer space

	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func newAsyncWriter(w io.Writer, limit int, interval time.Duration) *asyncWriter {
	a := &asyncWriter{w: w, limit: limit, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{})}
	a.changed = sync.NewCond(&a.mu)
	go a.loop(interval)
	return a
}

func (a *asyncWriter) Write(p []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.closed && len(a.buf) > 0 && len(a.buf)+len(p) > a.limit {
		a.blocked++
		defer func() { a.blocked--; a.changed.Broadcast() }()
	}
	for !a.closed && len(a.buf) > 0 && len(a.buf)+len(p) > a.limit {
		a.signal()
		a.changed.Wait()
	}
	if a.closed {
		return a.w.Write(p)
	}
	a.buf = append(a.buf, p...)
	a.appended += uint64(len(p))
	return len(p), nil
}

// Flush returns once everything written before the call has reached w.
func (a *asyncWriter) Flush() {
	a.mu.Lock()
	defer a.mu.Unlock()
	target := a.appended
	for !a.closed && a.written < target {
		a.signal()
		a.changed.Wait()
	}
}

// Close writes the buffer to w and stops the goroutine; later writes go to w directly.
func (a *asyncWriter) Close() {
	a.closeOnce.Do(func() {
		close(a.stop)
		<-a.done
	})
}

func (a *asyncWriter) signal() {
	select {
	case a.wake <- struct{}{}:
	default:
	}
}

func (a *asyncWriter) loop(interval time.Duration) {
	defer close(a.done)
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-a.wake:
		case <-t.C:
		case <-a.stop:
		}
		// stop wins over a pending wake, so no buffered write runs after Close started
		select {
		case <-a.stop:
			a.closeOut()
			return
		default:
		}
		a.writeOut()
	}
}

// closeOut holds the lock over the last write, so no line lands in the buffer after it,
// and waits for the writers blocked on a full buffer to write to w directly.
func (a *asyncWriter) closeOut() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.buf) > 0 {
		_, _ = a.w.Write(a.buf)
		a.written += uint64(len(a.buf))
		a.buf = nil
	}
	a.closed = true
	a.changed.Broadcast()
	for a.blocked > 0 {
		a.changed.Wait()
	}
}

func (a *asyncWriter) writeOut() {
	a.mu.Lock()
	b := a.buf
	a.buf = nil
	a.changed.Broadcast()
	a.mu.Unlock()
	if len(b) > 0 {
		_, _ = a.w.Write(b)
	}
	a.mu.Lock()
	a.written += uint64(len(b))
	a.changed.Broadcast()
	a.mu.Unlock()
}
