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

package caplin

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
)

type stubRestarter struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (s *stubRestarter) Restart() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.err
}

func (s *stubRestarter) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// TestUnwindCompletedTriggersRestart pins the happy path: an
// UnwindCompleted event on the bus invokes Restarter.Restart exactly
// once.
func TestUnwindCompletedTriggersRestart(t *testing.T) {
	r := &stubRestarter{}
	p := NewProvider(log.New())
	p.SetRestarter(r)
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	bus.Publish(flow.UnwindCompleted{ToBlock: 2_954_363, TipBlock: 2_984_363})
	bus.WaitAsync()

	require.Equal(t, 1, r.Calls(), "Restart must fire exactly once per UnwindCompleted")
}

// TestUnwindCompletedNoRestarterIsFatalLogNotPanic guards the wiring-error
// case: a Restarter that isn't set means the component logs the failure
// but doesn't panic the storage-bus dispatcher.
func TestUnwindCompletedNoRestarterIsFatalLogNotPanic(t *testing.T) {
	p := NewProvider(log.New()) // no SetRestarter call
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	require.NotPanics(t, func() {
		bus.Publish(flow.UnwindCompleted{ToBlock: 1, TipBlock: 2})
		bus.WaitAsync()
	})
}

// TestUnwindCompletedRestartErrorIsLogged: Restart returning an error
// must NOT propagate to the bus dispatcher; the component logs and
// returns. (Future iterations may add retry / dead-letter handling.)
func TestUnwindCompletedRestartErrorIsLogged(t *testing.T) {
	r := &stubRestarter{err: errors.New("teardown timeout")}
	p := NewProvider(log.New())
	p.SetRestarter(r)
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	require.NotPanics(t, func() {
		bus.Publish(flow.UnwindCompleted{ToBlock: 1, TipBlock: 2})
		bus.WaitAsync()
	})
	require.Equal(t, 1, r.Calls(), "Restart must be attempted even when it errors")
}

// TestBindBusErrorsOnDoubleBind: a second BindBus call after a
// successful subscribe is a programming error and must surface.
func TestBindBusErrorsOnDoubleBind(t *testing.T) {
	p := NewProvider(log.New())
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))
	err := p.BindBus(bus)
	require.Error(t, err)
	require.Contains(t, err.Error(), "already bound")
}

// TestBindBusErrorsOnNilBus: nil bus is a wiring error.
func TestBindBusErrorsOnNilBus(t *testing.T) {
	p := NewProvider(log.New())
	err := p.BindBus(nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "nil bus")
}

// headSource is a scripted execution-layer head: each call returns the
// next scripted value, repeating the last one once exhausted.
type headSource struct {
	mu     sync.Mutex
	values []uint64
	calls  int
}

func (h *headSource) Head() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	v := h.values[min(h.calls, len(h.values)-1)]
	h.calls++
	return v
}

// TestUnwindCompletedSkipsRestartWhenExecutionAdvances: the execution
// layer can only move past the unwind target by accepting a forkchoice
// update, which the consensus layer alone can drive. Observing that is
// proof the gap was bridged, so tearing Caplin down would cost a
// checkpoint sync for nothing.
func TestUnwindCompletedSkipsRestartWhenExecutionAdvances(t *testing.T) {
	r := &stubRestarter{}
	h := &headSource{values: []uint64{4_088_080, 4_088_080, 4_088_081}}
	p := NewProvider(log.New())
	p.SetRestarter(r)
	p.SetExecutionHead(h.Head)
	p.setBridgeTimingForTest(2*time.Second, time.Millisecond)
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	bus.Publish(flow.UnwindCompleted{ToBlock: 4_088_080, TipBlock: 4_088_380})
	bus.WaitAsync()

	require.Equal(t, 0, r.Calls(), "execution advanced past the unwind target, so the consensus layer bridged the gap")
}

// TestUnwindCompletedRestartsWhenExecutionStalls: a head pinned at the
// unwind target means no forkchoice update was accepted — the wedge the
// restart exists to clear.
func TestUnwindCompletedRestartsWhenExecutionStalls(t *testing.T) {
	r := &stubRestarter{}
	h := &headSource{values: []uint64{4_088_080}}
	p := NewProvider(log.New())
	p.SetRestarter(r)
	p.SetExecutionHead(h.Head)
	p.setBridgeTimingForTest(50*time.Millisecond, time.Millisecond)
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	bus.Publish(flow.UnwindCompleted{ToBlock: 4_088_080, TipBlock: 4_088_380})
	bus.WaitAsync()

	require.Equal(t, 1, r.Calls(), "execution never advanced, so the consensus layer needs the restart")
}

// TestUnwindCompletedRestartsImmediatelyWithoutHeadSource: configurations
// with no execution-head source keep the unconditional restart.
func TestUnwindCompletedRestartsImmediatelyWithoutHeadSource(t *testing.T) {
	r := &stubRestarter{}
	p := NewProvider(log.New())
	p.SetRestarter(r)
	bus := event.NewEventBus(nil)
	require.NoError(t, p.BindBus(bus))

	start := time.Now()
	bus.Publish(flow.UnwindCompleted{ToBlock: 1, TipBlock: 2})
	bus.WaitAsync()

	require.Equal(t, 1, r.Calls())
	require.Less(t, time.Since(start), time.Second, "no head source means no grace window to wait out")
}
