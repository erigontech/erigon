package exec

import (
	"bytes"
	"runtime"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
)

func goroutineID() string {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	return string(bytes.Fields(buf)[1])
}

func TestWorkerGoReusesIdleGoroutine(t *testing.T) {
	w := &WorkerContext{}
	t.Cleanup(func() { close(w.idle) })
	var wg sync.WaitGroup
	ids := map[string]struct{}{}
	for range 100 {
		w.Go(&wg, func() { ids[goroutineID()] = struct{}{} })
		wg.Wait()
	}
	require.Len(t, ids, 1)
}

func TestWorkerGoDropsTheLastRun(t *testing.T) {
	w := &WorkerContext{}
	t.Cleanup(func() { close(w.idle) })
	var wg sync.WaitGroup
	ref := runOnBigObject(w, &wg)
	wg.Wait()
	require.Eventually(t, func() bool {
		runtime.GC()
		return ref.Value() == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func runOnBigObject(w *WorkerContext, wg *sync.WaitGroup) weak.Pointer[[1 << 20]byte] {
	obj := new([1 << 20]byte)
	w.Go(wg, func() { obj[0] = 1 })
	return weak.Make(obj)
}
