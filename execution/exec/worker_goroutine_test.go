package exec

import (
	"bytes"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func goroutineID() string {
	buf := make([]byte, 64)
	buf = buf[:runtime.Stack(buf, false)]
	return string(bytes.Fields(buf)[1])
}

func TestWorkerGoReusesIdleGoroutine(t *testing.T) {
	w := &WorkerContext{idle: make(chan func())}
	t.Cleanup(func() { close(w.idle) })
	var wg sync.WaitGroup
	ids := map[string]struct{}{}
	for range 100 {
		w.Go(&wg, func() { ids[goroutineID()] = struct{}{} })
		wg.Wait()
	}
	require.Less(t, len(ids), 50)
}
