// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package concurrent

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestClosingWaitGroup_BeginCloseIdempotent(t *testing.T) {
	var g ClosingWaitGroup
	if !g.BeginClose() {
		t.Fatal("first BeginClose should latch and return true")
	}
	if g.BeginClose() {
		t.Fatal("second BeginClose should return false")
	}
}

func TestClosingWaitGroup_TryAddRefusedAfterClose(t *testing.T) {
	var g ClosingWaitGroup
	if !g.TryAdd() {
		t.Fatal("TryAdd before close should succeed")
	}
	g.Done()

	g.BeginClose()
	if g.TryAdd() {
		t.Fatal("TryAdd after BeginClose should be refused")
	}
}

func TestClosingWaitGroup_TryGo(t *testing.T) {
	var g ClosingWaitGroup
	var ran atomic.Bool
	if !g.TryGo(func() { ran.Store(true) }) {
		t.Fatal("TryGo before close should start the goroutine")
	}

	g.BeginClose()
	g.Wait()
	if !ran.Load() {
		t.Fatal("Wait should join the goroutine started by TryGo")
	}
	if g.TryGo(func() { t.Error("f must not run after BeginClose") }) {
		t.Fatal("TryGo after BeginClose should be refused")
	}
}

// Wait must not return until every registered goroutine has called Done — this
// is the join guarantee Close relies on before tearing down shared resources.
func TestClosingWaitGroup_WaitJoinsInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g ClosingWaitGroup
		if !g.TryAdd() {
			t.Fatal("TryAdd should succeed")
		}

		release := make(chan struct{})
		var doneRan atomic.Bool
		go func() {
			<-release
			doneRan.Store(true)
			g.Done()
		}()

		g.BeginClose()

		waited := make(chan struct{})
		go func() {
			g.Wait()
			close(waited)
		}()

		// The goroutine is in-flight (Done not yet called), so Wait must still block.
		synctest.Wait()
		select {
		case <-waited:
			t.Fatal("Wait returned before the in-flight goroutine called Done")
		default:
		}

		close(release)
		synctest.Wait()
		select {
		case <-waited:
		default:
			t.Fatal("Wait did not return after Done")
		}
		if !doneRan.Load() {
			t.Fatal("Wait returned before the in-flight goroutine finished")
		}
	})
}

// Every TryAdd that succeeds while BeginClose races it must be joined by Wait: none is accepted
// after Wait returns.
func TestClosingWaitGroup_TryAddRacesClose(t *testing.T) {
	for range 10_000 {
		var g ClosingWaitGroup
		var accepted, waited atomic.Bool
		var workers sync.WaitGroup
		for range 4 {
			workers.Go(func() {
				for g.TryAdd() {
					if waited.Load() {
						t.Error("TryAdd accepted a caller after Wait returned")
					}
					accepted.Store(true)
					g.Done()
					runtime.Gosched() // lets BeginClose run between registrations on one P
				}
			})
		}
		for !accepted.Load() {
			runtime.Gosched()
		}
		g.BeginClose()
		g.Wait()
		waited.Store(true)
		workers.Wait()
	}
}

// Wait without BeginClose behaves like sync.WaitGroup.Wait: it returns once the count reaches 0.
func TestClosingWaitGroup_WaitWithoutClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var g ClosingWaitGroup
		if !g.TryAdd() {
			t.Fatal("TryAdd should succeed")
		}
		release := make(chan struct{})
		go func() {
			<-release
			g.Done()
		}()
		waited := make(chan struct{})
		go func() {
			g.Wait()
			close(waited)
		}()
		synctest.Wait()
		select {
		case <-waited:
			t.Fatal("Wait returned before Done")
		default:
		}
		close(release)
		synctest.Wait()
		select {
		case <-waited:
		default:
			t.Fatal("Wait did not return after Done")
		}
	})
}

// Callers refused after BeginClose must not keep the count above 0, or Wait never returns.
func TestClosingWaitGroup_RefusedTryAddsDoNotBlockWait(t *testing.T) {
	var g ClosingWaitGroup
	if !g.TryAdd() {
		t.Fatal("TryAdd should succeed")
	}
	g.BeginClose()
	var refused atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if g.TryAdd() {
					t.Error("TryAdd succeeded after BeginClose")
					g.Done()
				}
				refused.Add(1)
			}
		})
	}
	defer func() {
		close(stop)
		wg.Wait()
	}()
	for refused.Load() < 64 {
		runtime.Gosched()
	}
	g.Done()
	waited := make(chan struct{})
	go func() {
		g.Wait()
		close(waited)
	}()
	select {
	case <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait is blocked by refused TryAdds")
	}
}

// A caller may call Done on another P than its TryAdd: Wait after BeginClose still joins every caller.
func TestClosingWaitGroup_DoneOnAnotherGoroutine(t *testing.T) {
	for range 200 {
		var g ClosingWaitGroup
		var active atomic.Int64
		handoff := make(chan struct{}, 64)
		registered := make(chan struct{})
		var firstRegistered sync.Once
		var workers sync.WaitGroup
		for range 8 {
			workers.Go(func() {
				for g.TryAdd() {
					active.Add(1)
					handoff <- struct{}{}
					firstRegistered.Do(func() { close(registered) })
				}
			})
		}
		<-registered
		g.BeginClose() // the consumers start only now, so at least one Done is still to come
		var consumers sync.WaitGroup
		for range 8 {
			consumers.Go(func() {
				for range handoff {
					active.Add(-1)
					g.Done()
				}
			})
		}
		g.Wait()
		if n := active.Load(); n != 0 {
			t.Fatalf("Wait returned with %d registered callers still running", n)
		}
		workers.Wait()
		close(handoff)
		consumers.Wait()
	}
}

func TestClosingWaitGroup_UnmatchedDonePanicsInWait(t *testing.T) {
	var g ClosingWaitGroup
	g.Done()
	g.BeginClose()
	defer func() {
		if recover() == nil {
			t.Fatal("Wait returned after a Done without TryAdd")
		}
	}()
	g.Wait()
}
