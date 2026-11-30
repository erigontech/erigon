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
	release := sync.OnceFunc(func() { close(w.release) })
	t.Cleanup(func() { release(); a.Close() })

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
	release()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("the waiting write did not resume")
	}
}

// gatedWriter holds each write that contains a key of gates until that gate is released.
type gatedWriter struct {
	gates   map[string]chan struct{}
	entered chan string
	recordingWriter
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	for k, g := range w.gates {
		if bytes.Contains(p, []byte(k)) {
			w.entered <- k
			<-g
		}
	}
	return w.recordingWriter.Write(p)
}

func (w *gatedWriter) waitEntered(t *testing.T, key string) {
	t.Helper()
	select {
	case k := <-w.entered:
		require.Equal(t, key, k)
	case <-time.After(5 * time.Second):
		t.Fatalf("the write of %q did not reach the sink", key)
	}
}

// newGatedAsyncWriter returns a writer whose sink holds the writes of "first" and of keys until release;
// the loop is left holding the "first" chunk.
func newGatedAsyncWriter(t *testing.T, limit int, keys ...string) (*asyncWriter, *gatedWriter, func(key string)) {
	keys = append(keys, "first")
	w := &gatedWriter{gates: make(map[string]chan struct{}), entered: make(chan string, len(keys))}
	releases := make(map[string]func())
	for _, k := range keys {
		g := make(chan struct{})
		w.gates[k] = g
		releases[k] = sync.OnceFunc(func() { close(g) })
	}
	a := newAsyncWriter(w, limit, time.Hour)
	t.Cleanup(func() {
		for _, release := range releases {
			release()
		}
		closed := make(chan struct{})
		go func() { defer close(closed); a.Close() }()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Error("Close did not return in cleanup")
		}
	})
	_, err := a.Write([]byte("first\n"))
	require.NoError(t, err)
	a.signal()
	w.waitEntered(t, "first")
	return a, w, func(key string) { releases[key]() }
}

func waitBlocked(t *testing.T, a *asyncWriter) {
	t.Helper()
	require.Eventually(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.blocked == 1
	}, 5*time.Second, time.Millisecond, "the write did not wait for buffer space")
}

func bufferHas(a *asyncWriter, s string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return bytes.Contains(a.buf, []byte(s))
}

func TestFileHandlerWritesErrorUnderFullBuffer(t *testing.T) {
	a, w, release := newGatedAsyncWriter(t, 64)
	h := flushOnErrorHandler{Handler: log.StreamHandler(a, log.TerminalFormatNoColor()), w: a}
	require.NoError(t, h.Log(record(log.LvlDebug, strings.Repeat("x", 64))))

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = h.Log(record(log.LvlError, "failure"))
	}()
	waitBlocked(t, a)
	require.False(t, bufferHas(a, "failure"), "the Error record did not wait on buffer capacity")
	release("first")
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Log of the Error record did not return")
	}

	out := w.String()
	require.Equal(t, 3, strings.Count(out, "\n"))
	require.True(t, strings.HasSuffix(strings.TrimSpace(out), "failure"), out)
}

func TestAsyncWriterCloseWaitsForBlockedWrite(t *testing.T) {
	a, w, release := newGatedAsyncWriter(t, 8, "blocked")
	_, err := a.Write([]byte("queued\n"))
	require.NoError(t, err)

	written := make(chan struct{})
	go func() {
		defer close(written)
		_, _ = a.Write([]byte("blocked\n"))
	}()
	waitBlocked(t, a)

	closed := make(chan struct{})
	go func() {
		defer close(closed)
		a.Close()
	}()
	require.Eventually(t, func() bool {
		select {
		case <-a.stop:
			return true
		default:
			return false
		}
	}, 5*time.Second, time.Millisecond, "Close did not start")
	release("first")
	w.waitEntered(t, "blocked")
	select {
	case <-closed:
		t.Fatal("Close returned before the blocked write reached the sink")
	case <-time.After(100 * time.Millisecond):
	}
	release("blocked")
	for _, c := range []chan struct{}{closed, written} {
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatal("Close or the blocked write did not return")
		}
	}
	require.Equal(t, "first\nqueued\nblocked\n", w.String())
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
	t.Cleanup(stop)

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
	stopWriters := sync.OnceFunc(func() {
		close(rotated)
		wg.Wait()
	})
	t.Cleanup(stopWriters)
	aw := h.(flushOnErrorHandler).w
	for range rotations {
		// lumberjack names backups by millisecond, so faster rotations overwrite each other.
		time.Sleep(3 * time.Millisecond)
		flushed := make(chan struct{})
		go func() { aw.Flush(); close(flushed) }()
		require.NoError(t, lj.Rotate())
		select {
		case <-flushed:
		case <-time.After(5 * time.Second):
			t.Fatal("Flush did not return")
		}
	}
	stopWriters()
	require.NoError(t, h.Log(&log.Record{Time: time.Now(), Lvl: log.LvlDebug, Msg: "line", Ctx: []any{"g", 0, "i", counts[0]}}))
	counts[0]++
	stop()

	files, err := filepath.Glob(filepath.Join(dir, "*.log"))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(files), rotations)
	lineRe := regexp.MustCompile(`^\[DBUG\] \[[^\]]+\] line +g=(\d+) i=(\d+)$`)
	seen := make(map[string]int)
	var activeLines, backupLines int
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
			if f == lj.Filename {
				activeLines++
			} else {
				backupLines++
			}
		}
	}
	require.Positive(t, activeLines)
	require.Positive(t, backupLines)
	total := 0
	for g, n := range counts {
		total += n
		for i := range n {
			require.Equal(t, 1, seen[fmt.Sprintf("%d/%d", g, i)], "line g=%d i=%d", g, i)
		}
	}
	require.Len(t, seen, total)
}
