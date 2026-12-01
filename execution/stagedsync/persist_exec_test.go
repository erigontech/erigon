package stagedsync

import (
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestExecWorkersReusesAnIdleGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewExecWorkers()
		defer w.Close()
		done := make(chan struct{})
		w.spawn(func() { close(done) })
		<-done
		synctest.Wait()
		require.Len(t, w.idleGo, 1)
		done = make(chan struct{})
		w.spawn(func() { close(done) })
		<-done
		synctest.Wait()
		require.Len(t, w.idleGo, 1, "the second call started a new goroutine")
	})
}

func TestExecWorkersCloseStopsIdleGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := NewExecWorkers()
		var wg sync.WaitGroup
		for range 3 {
			wg.Add(1)
			w.spawn(wg.Done)
		}
		wg.Wait()
		synctest.Wait()
		w.Close()
		ran := make(chan struct{})
		w.spawn(func() { close(ran) })
		<-ran
		synctest.Wait()
		require.Empty(t, w.idleGo, "a goroutine parked after Close")
	})
}
