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

package storage

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/node/app/event"
	"github.com/erigontech/erigon/node/components/storage/flow"
	"github.com/erigontech/erigon/node/components/storage/lifecycle"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// TestWatchInitialValidation pins the settle-watcher's gate: it holds
// flow.InitialValidationComplete until after the initial download set
// completes AND every Local file has settled to Advertisable.
func TestWatchInitialValidation(t *testing.T) {
	old := initialValidationPollInterval
	initialValidationPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { initialValidationPollInterval = old })

	bus := event.NewEventBus(nil)
	inv := snapshot.NewInventory()
	advertisable := "v1-000000-000500-headers.seg"
	settling := "v1-000500-001000-headers.seg"
	for _, n := range []string{advertisable, settling} {
		e := &snapshot.FileEntry{Name: n, Local: true}
		snapshot.PopulateFromName(e)
		require.NoError(t, inv.AddFile(e))
	}
	inv.AdvanceTo(advertisable, snapshot.LifecycleAdvertisable)
	// `settling` stays at LifecycleDownloaded — not yet validated.

	p := &Provider{
		eventBus:        bus,
		Inventory:       inv,
		LifecycleDriver: &lifecycle.Driver{Inv: inv},
		logger:          log.Root(),
	}

	var done atomic.Int32
	require.NoError(t, bus.Subscribe(func(flow.InitialValidationComplete) {
		done.Add(1)
	}))

	downloadsComplete := make(chan struct{})
	startWatcher(t, p, downloadsComplete, nil)

	// Not fired before the download set completes.
	time.Sleep(40 * time.Millisecond)
	require.Zero(t, done.Load())

	close(downloadsComplete)

	// Still not fired: `settling` has not reached Advertisable.
	time.Sleep(60 * time.Millisecond)
	require.Zero(t, done.Load(), "must not fire while a file is still settling")

	// Settle the last file → the watcher fires InitialValidationComplete.
	inv.AdvanceTo(settling, snapshot.LifecycleAdvertisable)
	require.Eventually(t, func() bool { return done.Load() == 1 },
		2*time.Second, 10*time.Millisecond, "InitialValidationComplete after all files settle")
}

// TestWatchInitialValidation_TipFileOutsideInitialSet pins the gate's
// scope: a locally-built tip file that never reaches Advertisable must
// NOT block flow.InitialValidationComplete when it is outside the fixed
// initial-download set. A publisher at tip always has such a file (a
// partial-block commitment paused until the next step retires); gating
// on it would wedge the first publish indefinitely.
func TestWatchInitialValidation_TipFileOutsideInitialSet(t *testing.T) {
	old := initialValidationPollInterval
	initialValidationPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { initialValidationPollInterval = old })

	bus := event.NewEventBus(nil)
	inv := snapshot.NewInventory()
	initial := "v1-000000-000500-headers.seg"
	tipFile := "v1-000500-001000-headers.seg" // built locally at the tip
	for _, n := range []string{initial, tipFile} {
		e := &snapshot.FileEntry{Name: n, Local: true}
		snapshot.PopulateFromName(e)
		require.NoError(t, inv.AddFile(e))
	}
	// The initial-download file settles; the tip file stays unsettled.
	inv.AdvanceTo(initial, snapshot.LifecycleAdvertisable)

	p := &Provider{
		eventBus:        bus,
		Inventory:       inv,
		LifecycleDriver: &lifecycle.Driver{Inv: inv},
		logger:          log.Root(),
	}

	var done atomic.Int32
	require.NoError(t, bus.Subscribe(func(flow.InitialValidationComplete) {
		done.Add(1)
	}))

	downloadsComplete := make(chan struct{})
	initialSet := map[string]struct{}{initial: {}} // tipFile deliberately excluded
	startWatcher(t, p, downloadsComplete, initialSet)
	close(downloadsComplete)

	// Fires even though tipFile never reaches Advertisable — it is
	// outside the initial set.
	require.Eventually(t, func() bool { return done.Load() == 1 },
		2*time.Second, 10*time.Millisecond,
		"InitialValidationComplete must not wait on a tip file outside the initial set")
	tipState, ok := inv.LifecycleState(tipFile)
	require.True(t, ok)
	require.Less(t, tipState, snapshot.LifecycleAdvertisable,
		"tip file deliberately left unsettled")
}

// TestWatchInitialValidation_NamesWhatItIsWaitingFor pins the gate's
// diagnostic. A publisher blocked here advertises nothing, so silence
// costs an operator a log dive through every sweep in the file.
func TestWatchInitialValidation_NamesWhatItIsWaitingFor(t *testing.T) {
	oldPoll := initialValidationPollInterval
	initialValidationPollInterval = 10 * time.Millisecond
	oldReport := initialValidationStallReport
	initialValidationStallReport = 20 * time.Millisecond
	t.Cleanup(func() {
		initialValidationPollInterval = oldPoll
		initialValidationStallReport = oldReport
	})

	var mu sync.Mutex
	var lines []string
	logger := log.New()
	logger.SetHandler(&stallCaptureHandler{onLog: func(msg string) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, msg)
	}})

	bus := event.NewEventBus(nil)
	inv := snapshot.NewInventory()
	const settling = "v1-000500-001000-headers.seg"
	e := &snapshot.FileEntry{Name: settling, Local: true}
	snapshot.PopulateFromName(e)
	require.NoError(t, inv.AddFile(e))

	p := &Provider{
		eventBus:        bus,
		Inventory:       inv,
		LifecycleDriver: &lifecycle.Driver{Inv: inv},
		logger:          logger,
	}

	downloadsComplete := make(chan struct{})
	close(downloadsComplete)
	startWatcher(t, p, downloadsComplete, nil)

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, l := range lines {
			// Naming the count alone leaves an operator guessing which
			// files are stuck and how far each one got.
			if strings.Contains(l, "first manifest publish still gated") &&
				strings.Contains(l, settling+"@") {
				return true
			}
		}
		return false
	}, 2*time.Second, 10*time.Millisecond,
		"a gate blocked past the report interval must name what it waits on, with each file's state")
}

type stallCaptureHandler struct{ onLog func(string) }

func (h *stallCaptureHandler) Log(r *log.Record) error {
	var b strings.Builder
	b.WriteString(r.Msg)
	for _, kv := range r.Ctx {
		fmt.Fprintf(&b, " %v", kv)
	}
	h.onLog(b.String())
	return nil
}

func (h *stallCaptureHandler) Enabled(context.Context, log.Lvl) bool { return true }

// startWatcher runs the watcher for the duration of the test and waits for it
// to exit. Tests here rewind package-level timing knobs in a cleanup, so a
// watcher still polling after the test ends would read them as they are
// restored.
func startWatcher(t *testing.T, p *Provider, downloadsComplete <-chan struct{}, initialSet map[string]struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.watchInitialValidation(ctx, downloadsComplete, snapshotsync.RevalidationRedownload, initialSet)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// Block retirement follows the chain tip; commitment steps close on txNum
// boundaries. So a publisher that has just synced routinely holds block ranges
// above its newest commitment anchor, and those have no (step, block) binding
// to advance on — lifecycle.runBlockGroup leaves them where they are until a
// later step closes. Holding the first manifest for them means waiting out a
// step boundary, which on a live chain is far longer than any caller's bound.
func TestWatchInitialValidation_DoesNotWaitForABlockRangeWithNoBinding(t *testing.T) {
	old := initialValidationPollInterval
	initialValidationPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { initialValidationPollInterval = old })

	bus := event.NewEventBus(nil)
	inv := snapshot.NewInventory()

	bound := "v1-004094-004095-headers.seg"   // covered by the anchor below
	unbound := "v1-004095-004096-headers.seg" // starts past every anchor
	for _, n := range []string{bound, unbound} {
		e := &snapshot.FileEntry{Name: n, Local: true}
		snapshot.PopulateFromName(e)
		require.NoError(t, inv.AddFile(e))
	}
	// The newest commitment anchor sits inside the first range.
	inv.RegisterStepBlockBoundary(395, 4094489)
	inv.AdvanceTo(bound, snapshot.LifecycleAdvertisable)

	p := &Provider{
		eventBus:        bus,
		Inventory:       inv,
		LifecycleDriver: &lifecycle.Driver{Inv: inv},
		logger:          log.Root(),
	}

	var done atomic.Int32
	require.NoError(t, bus.Subscribe(func(flow.InitialValidationComplete) { done.Add(1) }))

	downloadsComplete := make(chan struct{})
	initialSet := map[string]struct{}{bound: {}, unbound: {}}
	startWatcher(t, p, downloadsComplete, initialSet)
	close(downloadsComplete)

	require.Eventually(t, func() bool { return done.Load() == 1 },
		2*time.Second, 10*time.Millisecond,
		"the gate must not wait on a block range whose binding needs a step that has not closed")
}

// A validator that keeps pausing leaves a file neither Advertisable nor
// quarantined — the one state the gate has no exit for, because a pause
// deliberately never ticks the quarantine counter. The node must still come
// up: a pause that stops making progress excludes its file from the first
// manifest instead of holding the publish forever.
func TestWatchInitialValidation_APauseThatNeverClearsDoesNotHoldTheGate(t *testing.T) {
	old := initialValidationPollInterval
	initialValidationPollInterval = 10 * time.Millisecond
	t.Cleanup(func() { initialValidationPollInterval = old })

	bus := event.NewEventBus(nil)
	inv := snapshot.NewInventory()
	stuck := "v1-000000-000500-headers.seg"
	e := &snapshot.FileEntry{Name: stuck, Local: true}
	snapshot.PopulateFromName(e)
	require.NoError(t, inv.AddFile(e))

	driver := &lifecycle.Driver{
		Inv:           inv,
		SweepInterval: 10 * time.Millisecond,
		OnValidation: func(context.Context, *snapshot.FileEntry) error {
			return fmt.Errorf("header 500 not imported: %w", validation.ErrPause)
		},
	}
	require.NoError(t, driver.Start(context.Background()))
	t.Cleanup(driver.Stop)

	p := &Provider{
		eventBus:        bus,
		Inventory:       inv,
		LifecycleDriver: driver,
		logger:          log.Root(),
	}

	var done atomic.Int32
	require.NoError(t, bus.Subscribe(func(flow.InitialValidationComplete) { done.Add(1) }))

	inv.AdvanceTo(stuck, snapshot.LifecycleIndexed)

	downloadsComplete := make(chan struct{})
	close(downloadsComplete)
	startWatcher(t, p, downloadsComplete, map[string]struct{}{stuck: {}})

	require.Eventually(t, func() bool { return done.Load() == 1 }, 10*time.Second, 20*time.Millisecond,
		"the gate must clear: a pause that never clears cannot hold the first publish forever")
	require.False(t, driver.IsQuarantined(stuck), "a pause is not a validation failure")
}
