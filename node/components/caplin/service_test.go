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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

var _ rpchelper.ChainConfigRestartable = (*CaplinService)(nil)

// fakeLaunch returns a LaunchFn that blocks until its ctx is cancelled
// and records each invocation. Used to simulate the Caplin goroutine
// without standing up the real one.
type fakeLaunch struct {
	starts   atomic.Int32
	released chan struct{}

	// exitDelay keeps the closure running this long after its ctx is
	// cancelled, standing in for Caplin's stage loop finishing the
	// stage it is already inside.
	exitDelay time.Duration
}

func newFakeLaunch() *fakeLaunch {
	return &fakeLaunch{released: make(chan struct{}, 8)}
}

func (f *fakeLaunch) fn() LaunchFn {
	return func(ctx context.Context) error {
		f.starts.Add(1)
		select {
		case f.released <- struct{}{}:
		default:
		}
		<-ctx.Done()
		time.Sleep(f.exitDelay)
		return ctx.Err()
	}
}

func TestCaplinService_StartSpawnsLaunch(t *testing.T) {
	fl := newFakeLaunch()
	s := NewCaplinService(context.Background(), datadir.Dirs{}, fl.fn(), nil, log.New())
	require.NoError(t, s.Start(context.Background()))

	select {
	case <-fl.released:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not invoke launch within 2s")
	}
	require.Equal(t, int32(1), fl.starts.Load())

	s.Close()
}

func TestCaplinService_DoubleStartIsIdempotent(t *testing.T) {
	s := NewCaplinService(context.Background(), datadir.Dirs{}, newFakeLaunch().fn(), nil, log.New())
	require.NoError(t, s.Start(context.Background()))
	require.NoError(t, s.Start(context.Background()),
		"second Start while running must be a no-op — matches the sentry/storage Restartable exemplars")
	s.Close()
}

func TestCaplinService_StopExitsCleanly(t *testing.T) {
	unexpected := atomic.Int32{}
	fl := newFakeLaunch()
	s := NewCaplinService(context.Background(), datadir.Dirs{}, fl.fn(), func(error) { unexpected.Add(1) }, log.New())
	require.NoError(t, s.Start(context.Background()))
	<-fl.released

	s.Close()
	require.Equal(t, int32(0), unexpected.Load(),
		"onUnexpectedExit must not fire when the exit was triggered by Stop")
}

// TestCaplinService_RestartTearsDownAndRelaunches pins the recovery
// path: Restart cancels the prior goroutine, waits for it to exit,
// then spawns a fresh one. The relaunched Caplin runs the normal
// /finalized checkpoint-sync — no anchor override.
func TestCaplinService_RestartTearsDownAndRelaunches(t *testing.T) {
	unexpected := atomic.Int32{}
	fl := newFakeLaunch()
	s := NewCaplinService(context.Background(), datadir.Dirs{}, fl.fn(), func(error) { unexpected.Add(1) }, log.New())
	require.NoError(t, s.Start(context.Background()))
	<-fl.released

	require.NoError(t, s.Restart())

	select {
	case <-fl.released:
	case <-time.After(5 * time.Second):
		t.Fatal("Restart did not invoke launch a second time within 5s")
	}
	require.Equal(t, int32(2), fl.starts.Load())
	require.Equal(t, int32(0), unexpected.Load(),
		"Restart-driven teardown must not fire onUnexpectedExit")

	s.Close()
}

func TestCaplinService_RestartBeforeStartErrors(t *testing.T) {
	s := NewCaplinService(context.Background(), datadir.Dirs{}, newFakeLaunch().fn(), nil, log.New())
	err := s.Restart()
	require.Error(t, err)
	require.Contains(t, err.Error(), "never started")
}

// TestCaplinService_UnexpectedExitFiresCallback: a launch closure that
// returns on its own (without ctx cancellation by Stop/Restart) must
// cascade to the onUnexpectedExit callback. This preserves the
// pre-refactor behaviour where Caplin death triggered backend shutdown.
func TestCaplinService_UnexpectedExitFiresCallback(t *testing.T) {
	unexpected := make(chan struct{}, 1)
	launch := func(ctx context.Context) error {
		return nil
	}
	s := NewCaplinService(context.Background(), datadir.Dirs{}, launch, func(error) {
		select {
		case unexpected <- struct{}{}:
		default:
		}
	}, log.New())
	require.NoError(t, s.Start(context.Background()))

	select {
	case <-unexpected:
	case <-time.After(2 * time.Second):
		t.Fatal("onUnexpectedExit must fire when Caplin exits without Stop/Restart")
	}
}

// TestCaplinService_StopStartRoundTrip is the ChainConfigRestartable
// exercise: Start spawns Caplin, Stop drains it cleanly (no unexpected-
// exit callback), and a subsequent Start relaunches with the current
// launch closure — including one swapped via SetLaunch, which the
// debug_setFork orchestrator uses to rebind Caplin to the new
// chain.Config.
func TestCaplinService_StopStartRoundTrip(t *testing.T) {
	unexpected := atomic.Int32{}
	fl := newFakeLaunch()
	s := NewCaplinService(context.Background(), datadir.Dirs{}, fl.fn(), func(error) { unexpected.Add(1) }, log.New())

	require.NoError(t, s.Start(context.Background()))
	<-fl.released
	require.Equal(t, int32(1), fl.starts.Load())

	require.NoError(t, s.Stop())
	require.Equal(t, int32(0), unexpected.Load(),
		"Stop-driven teardown must not fire onUnexpectedExit")

	// Second Start with a fresh launch closure — the orchestrator's
	// SetChainConfig+SetLaunch sequence in miniature. Assert the fresh
	// closure was invoked (not the original one).
	fl2 := newFakeLaunch()
	s.SetChainConfig(nil) // no-op stub; must not panic
	s.SetLaunch(fl2.fn())
	require.NoError(t, s.Start(context.Background()))
	<-fl2.released
	require.Equal(t, int32(1), fl2.starts.Load(), "the SetLaunch closure must be the one invoked on the second Start")
	require.Equal(t, int32(1), fl.starts.Load(), "the original closure must NOT run again")

	s.Close()
}

// Caplin's stage loop cannot be interrupted mid-stage: clstages evaluates
// ActionFunc as a select send value, and the ArgsFunc that follows it takes no
// cancellation path, so an exit well past the teardown bound is normal. The
// service must still end with Caplin running.
func TestCaplinService_SlowTeardownStillRelaunches(t *testing.T) {
	unexpected := atomic.Int32{}
	fl := newFakeLaunch()
	fl.exitDelay = 300 * time.Millisecond
	s := NewCaplinService(context.Background(), datadir.Dirs{}, fl.fn(), func(error) { unexpected.Add(1) }, log.New())
	s.teardownTimeout = 50 * time.Millisecond
	require.NoError(t, s.Start(context.Background()))
	<-fl.released

	err := s.Restart()
	require.ErrorContains(t, err, "relaunch deferred",
		"the overrun must be reported as a deferral, so the test covers that path and not the fast one")

	select {
	case <-fl.released:
	case <-time.After(5 * time.Second):
		t.Fatal("Caplin was not relaunched after a teardown that overran the bound")
	}
	require.Equal(t, int32(2), fl.starts.Load())
	require.Equal(t, int32(0), unexpected.Load(),
		"a slow Restart teardown is not an unexpected exit")

	s.Close()
}

// A goroutine that never exits must not be papered over with a second Caplin
// running alongside it: the service escalates instead.
func TestCaplinService_HungTeardownEscalatesAndDoesNotDoubleSpawn(t *testing.T) {
	unexpected := make(chan struct{}, 1)
	wedged := make(chan struct{})
	starts := atomic.Int32{}
	launch := func(ctx context.Context) error {
		starts.Add(1)
		<-wedged
		return nil
	}
	s := NewCaplinService(context.Background(), datadir.Dirs{}, launch, func(error) {
		select {
		case unexpected <- struct{}{}:
		default:
		}
	}, log.New())
	s.teardownTimeout = 50 * time.Millisecond
	require.NoError(t, s.Start(context.Background()))
	require.Eventually(t, func() bool { return starts.Load() == 1 }, 2*time.Second, 10*time.Millisecond)

	require.ErrorContains(t, s.Restart(), "relaunch deferred")

	select {
	case <-unexpected:
	case <-time.After(5 * time.Second):
		t.Fatal("a hung Caplin goroutine did not escalate to onUnexpectedExit")
	}
	require.Equal(t, int32(1), starts.Load(),
		"no second Caplin may run while the first is still inside its stage")

	close(wedged)
}

// A relaunch whose runtime cannot anchor - a checkpoint-sync endpoint
// answering 500, say - must be retried rather than taken as a reason to
// shut the node down: the execution layer is serving, and the restart was
// our own.
func TestCaplinService_RelaunchRetriesInsteadOfCascading(t *testing.T) {
	var calls atomic.Int32
	running := make(chan struct{}, 8)
	launch := func(ctx context.Context) error {
		if calls.Add(1) == 2 {
			return errors.New("remote checkpoint sync failed: bad status code 500")
		}
		select {
		case running <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}
	unexpected := make(chan struct{}, 1)
	s := NewCaplinService(context.Background(), datadir.Dirs{}, launch, func(error) {
		select {
		case unexpected <- struct{}{}:
		default:
		}
	}, log.New())
	s.relaunchBackoff = time.Millisecond
	require.NoError(t, s.Start(context.Background()))
	<-running

	require.NoError(t, s.Restart())

	select {
	case <-running:
	case <-time.After(2 * time.Second):
		t.Fatal("the failed relaunch must be retried")
	}
	select {
	case <-unexpected:
		t.Fatal("a relaunch failure must not cascade into a node shutdown")
	case <-time.After(100 * time.Millisecond):
	}
	s.Close()
}

// The first start is a different contract: a node whose consensus layer never
// came up has nothing to serve and no operator has been told, so that failure
// still cascades immediately.
func TestCaplinService_FirstStartFailureStillCascades(t *testing.T) {
	launch := func(ctx context.Context) error {
		return errors.New("remote checkpoint sync failed: bad status code 500")
	}
	unexpected := make(chan struct{}, 1)
	s := NewCaplinService(context.Background(), datadir.Dirs{}, launch, func(error) {
		select {
		case unexpected <- struct{}{}:
		default:
		}
	}, log.New())
	require.NoError(t, s.Start(context.Background()))

	select {
	case <-unexpected:
	case <-time.After(2 * time.Second):
		t.Fatal("a consensus layer that never came up must still cascade")
	}
}
