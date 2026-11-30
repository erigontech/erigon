package logging

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/natefinch/lumberjack.v2"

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
	for range n {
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

type gatedWriter struct {
	release chan struct{}
	recordingWriter
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	<-w.release
	return w.recordingWriter.Write(p)
}

func TestFileHandlerWritesErrorUnderFullBuffer(t *testing.T) {
	w := &gatedWriter{release: make(chan struct{})}
	a := newAsyncWriter(w, 64, time.Hour)
	t.Cleanup(a.Close)
	h := flushOnErrorHandler{Handler: log.StreamHandler(a, log.TerminalFormatNoColor()), w: a}

	const n = 50
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range n {
			_ = h.Log(record(log.LvlDebug, fmt.Sprintf("line%d", i)))
		}
		_ = h.Log(record(log.LvlError, "failure"))
	}()
	select {
	case <-done:
		t.Fatal("writes past a full buffer did not wait for the file")
	case <-time.After(100 * time.Millisecond):
	}
	close(w.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Log of the Error record did not return")
	}

	out := w.String()
	require.Contains(t, out, "failure")
	require.Equal(t, n+1, strings.Count(out, "\n"))
}

// slowChunkWriter is slow only on buffered chunks, so direct writes after Close stay fast.
type slowChunkWriter struct{ recordingWriter }

func (w *slowChunkWriter) Write(p []byte) (int, error) {
	if bytes.Count(p, []byte{'\n'}) > 1 {
		time.Sleep(50 * time.Millisecond)
	}
	return w.recordingWriter.Write(p)
}

func TestAsyncWriterCloseKeepsConcurrentWrites(t *testing.T) {
	w := &slowChunkWriter{}
	a := newAsyncWriter(w, fileLogBufferLimit, time.Hour)

	const writers, lines = 4, 2000
	var wg sync.WaitGroup
	for range writers {
		wg.Go(func() {
			for range lines {
				_, _ = a.Write([]byte("line\n"))
				time.Sleep(10 * time.Microsecond)
			}
		})
	}
	time.Sleep(5 * time.Millisecond)
	a.Close()
	wg.Wait()

	require.Equal(t, writers*lines, strings.Count(w.String(), "\n"))
}

func TestAsyncWriterCloseBeforeAnyWrite(t *testing.T) {
	w := &recordingWriter{}
	a := newAsyncWriter(w, fileLogBufferLimit, time.Hour)

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.Close()
		a.Close()
		a.Flush()
		_, _ = a.Write([]byte("after close\n"))
		CloseFileLogs()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close without records did not return")
	}
	require.Equal(t, "after close\n", w.String())
}

func TestFileHandlerKeepsLinesAcrossRotation(t *testing.T) {
	dir := t.TempDir()
	lj := &lumberjack.Logger{Filename: filepath.Join(dir, "test.log"), MaxSize: 100}
	t.Cleanup(func() { _ = lj.Close() })
	h, stop := newFileHandler(lj, log.TerminalFormatNoColor())

	const writers, rotations = 4, 10
	rotated := make(chan struct{})
	var counts [writers]int
	var wg sync.WaitGroup
	for g := range writers {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-rotated:
					counts[g] = i
					return
				default:
				}
				_ = h.Log(&log.Record{Time: time.Now(), Lvl: log.LvlDebug, Msg: "line", Ctx: []any{"g", g, "i", i}})
			}
		})
	}
	for range rotations {
		// lumberjack names backups by millisecond, so faster rotations overwrite each other.
		time.Sleep(3 * time.Millisecond)
		require.NoError(t, lj.Rotate())
	}
	close(rotated)
	wg.Wait()
	stop()

	files, err := filepath.Glob(filepath.Join(dir, "*.log"))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(files), rotations)
	lineRe := regexp.MustCompile(`^\[DBUG\] \[[^\]]+\] line +g=(\d+) i=(\d+)$`)
	seen := make(map[string]int)
	for _, f := range files {
		data, err := os.ReadFile(f)
		require.NoError(t, err)
		for l := range strings.SplitSeq(strings.TrimSuffix(string(data), "\n"), "\n") {
			if l == "" {
				continue
			}
			m := lineRe.FindStringSubmatch(l)
			require.NotNil(t, m, "interleaved line %q", l)
			seen[m[1]+"/"+m[2]]++
		}
	}
	total := 0
	for g, n := range counts {
		total += n
		for i := range n {
			require.Equal(t, 1, seen[fmt.Sprintf("%d/%d", g, i)], "line g=%d i=%d", g, i)
		}
	}
	require.Len(t, seen, total)
}
