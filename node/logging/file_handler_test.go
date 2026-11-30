package logging

import (
	"bytes"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

type blockingWriter struct{ release chan struct{} }

func (w *blockingWriter) Write(p []byte) (int, error) {
	<-w.release
	return len(p), nil
}

func record(lvl log.Lvl, msg string) *log.Record {
	return &log.Record{Time: time.Now(), Lvl: lvl, Msg: msg}
}

func TestFileHandlerDoesNotBlockCallerOnSlowWrite(t *testing.T) {
	w := &blockingWriter{release: make(chan struct{})}
	h, stop := newFileHandler(w, log.TerminalFormatNoColor())
	t.Cleanup(func() { close(w.release); stop() })

	done := make(chan struct{})
	go func() {
		_ = h.Log(record(log.LvlDebug, "per-block line"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Log waited for the file write")
	}
}

type recordingWriter struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *recordingWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestFileHandlerWritesErrorBeforeLogReturns(t *testing.T) {
	w := &recordingWriter{}
	h, stop := newFileHandler(w, log.TerminalFormatNoColor())
	t.Cleanup(stop)

	require.NoError(t, h.Log(record(log.LvlInfo, "before")))
	require.NoError(t, h.Log(record(log.LvlError, "failure")))

	out := w.String()
	require.Contains(t, out, "before")
	require.Contains(t, out, "failure")
}

func TestFileHandlerStopWritesEveryLine(t *testing.T) {
	w := &recordingWriter{}
	h, stop := newFileHandler(w, log.TerminalFormatNoColor())
	const n = 1000
	for i := 0; i < n; i++ {
		require.NoError(t, h.Log(record(log.LvlDebug, "line")))
	}
	stop()
	require.Equal(t, n, strings.Count(w.String(), "\n"))

	require.NoError(t, h.Log(record(log.LvlDebug, "after stop")))
	require.Contains(t, w.String(), "after stop")
}

func TestAsyncWriterWaitsWhenBufferIsFull(t *testing.T) {
	w := &blockingWriter{release: make(chan struct{})}
	a := newAsyncWriter(w, 8, time.Hour)
	t.Cleanup(a.Close)

	_, err := a.Write([]byte("12345678"))
	require.NoError(t, err)
	a.signal() // the loop takes the first write and blocks in w

	done := make(chan struct{})
	go func() {
		_, _ = a.Write([]byte("abcdefgh"))
		_, _ = a.Write([]byte("ABCDEFGH"))
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("a write past the buffer limit did not wait")
	case <-time.After(100 * time.Millisecond):
	}
	close(w.release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the waiting write did not resume")
	}
}
