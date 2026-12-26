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

package p2p

import (
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func TestNoopNotifierNeverFires(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		n := noopNotifier{}
		select {
		case <-n.Events():
			t.Fatal("noop notifier must never fire")
		case <-time.After(50 * time.Millisecond):
		}
		if err := n.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

func TestExternalIPTrackerRetriesSoonAfterFailure(t *testing.T) {
	t.Parallel()
	down := fakeResult{err: errors.New("down")}
	for failures, want := range map[int]time.Duration{0: 0, 1: 30 * time.Second, 3: 210 * time.Second, 6: 1530 * time.Second} {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			applied := make(chan time.Duration, 1)
			tr := &externalIPTracker{
				nat:    &fakeNAT{results: append(slices.Repeat([]fakeResult{down}, failures), fakeResult{ip: net.ParseIP("203.0.113.7")})},
				set:    func(net.IP) bool { applied <- time.Since(start); return true },
				logger: log.New(),
			}
			stop := make(chan struct{})
			defer close(stop)
			go tr.runWithNotifier(stop, noopNotifier{}, externalIPRefreshInterval, defaultEventDebounce)
			require.Equal(t, want, <-applied, "%d failures", failures)
		})
	}
}

type fakeNotifier struct{ ch chan struct{} }

func (f *fakeNotifier) Events() <-chan struct{} { return f.ch }
func (f *fakeNotifier) Close() error            { return nil }

// countingNAT is concurrency-safe and counts ExternalIP calls.
type countingNAT struct {
	mu    sync.Mutex
	ips   []net.IP
	calls int
}

func (c *countingNAT) ExternalIP() (net.IP, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := c.calls
	if i >= len(c.ips) {
		i = len(c.ips) - 1
	}
	c.calls++
	return c.ips[i], nil
}

func (c *countingNAT) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func (c *countingNAT) AddMapping(string, int, int, string, time.Duration) error { return nil }
func (c *countingNAT) DeleteMapping(string, int, int) error                     { return nil }
func (c *countingNAT) SupportsMapping() bool                                    { return false }
func (c *countingNAT) String() string                                           { return "countingNAT" }

func TestNetworkChangeEventTriggersRefresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ip1 := net.ParseIP("203.0.113.7")
		ip2 := net.ParseIP("198.51.100.9")
		applied := make(chan net.IP, 4)
		tr := &externalIPTracker{
			nat:    &countingNAT{ips: []net.IP{ip1, ip2}},
			set:    func(ip net.IP) bool { applied <- ip; return true },
			logger: log.New(),
		}
		fn := &fakeNotifier{ch: make(chan struct{}, 1)}
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			tr.runWithNotifier(stop, fn, time.Hour, 10*time.Millisecond)
			close(done)
		}()
		defer expectClosed(t, done)
		defer close(stop)

		expectApplied(t, applied, ip1) // initial resolve
		fn.ch <- struct{}{}
		expectApplied(t, applied, ip2) // event-driven resolve, after debounce
	})
}

func TestNetworkChangeEventsCoalesce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ip1 := net.ParseIP("203.0.113.7")
		nat := &countingNAT{ips: []net.IP{ip1}}
		applied := make(chan net.IP, 1)
		tr := &externalIPTracker{
			nat:    nat,
			set:    func(ip net.IP) bool { applied <- ip; return true },
			logger: log.New(),
		}
		fn := &fakeNotifier{ch: make(chan struct{}, 16)}
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			tr.runWithNotifier(stop, fn, time.Hour, 250*time.Millisecond)
			close(done)
		}()
		defer expectClosed(t, done)
		defer close(stop)

		expectApplied(t, applied, ip1) // initial resolve -> 1 call

		for range 8 { // burst, buffered, no inter-event sleeps
			fn.ch <- struct{}{}
		}
		for _, wait := range []time.Duration{250 * time.Millisecond, time.Minute} {
			time.Sleep(wait)
			synctest.Wait()
			if got := nat.callCount(); got != 2 {
				t.Fatalf("expected a burst to coalesce into 1 extra resolve (2 calls total), got %d", got)
			}
		}
	})
}

func expectApplied(t *testing.T, ch <-chan net.IP, want net.IP) {
	t.Helper()
	select {
	case got := <-ch:
		if !got.Equal(want) {
			t.Fatalf("applied %v, want %v", got, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %v to be applied", want)
	}
}

func expectClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("runWithNotifier did not return after stop")
	}
}
