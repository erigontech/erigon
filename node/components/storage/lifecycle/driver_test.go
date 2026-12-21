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

package lifecycle

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

func TestDriver_StartStopIsClean(t *testing.T) {
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SweepInterval: 10 * time.Millisecond}

	require.NoError(t, d.Start(context.Background()))
	d.Stop()
	// Multi-call safe.
	d.Stop()
}

func TestDriver_StartIsIdempotent(t *testing.T) {
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv, SweepInterval: 10 * time.Millisecond}
	defer d.Stop()

	require.NoError(t, d.Start(context.Background()))
	require.NoError(t, d.Start(context.Background()), "second Start must be no-op")
}

func TestDriver_SweepNoOpOnEmptyInventory(t *testing.T) {
	inv := snapshot.NewInventory()
	d := &Driver{Inv: inv}
	// Direct call — no Start needed for the invariant we're checking.
	d.Sweep(context.Background(), nil)
}

func TestDriver_SweepDispatchesByState(t *testing.T) {
	inv := snapshot.NewInventory()

	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "decl.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleDeclared,
	})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "down.kv", Domain: snapshot.DomainAccounts,
		Local: true, // → derives LifecycleDownloaded
	})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "idx.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed,
	})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "adv.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleAdvertisable, Local: true, Advertisable: true,
	})

	var indexingCount, validationCount atomic.Int32
	d := &Driver{
		Inv: inv,
		OnIndexing: func(_ context.Context, _ *snapshot.FileEntry) error {
			indexingCount.Add(1)
			return nil
		},
		OnValidation: func(_ context.Context, _ *snapshot.FileEntry) error {
			validationCount.Add(1)
			return nil
		},
	}

	d.Sweep(context.Background(), nil)
	require.Equal(t, int32(1), indexingCount.Load(),
		"Downloaded → OnIndexing dispatch")
	require.Equal(t, int32(1), validationCount.Load(),
		"Indexed → OnValidation dispatch")
	// Declared and Advertisable have no handler — sweep skips them.
}

func TestDriver_NilHandlersAreSafe(t *testing.T) {
	// Step 3 invariant: a Driver constructed with no handlers (the
	// default for the not-yet-cutover production wiring) does not
	// panic when sweeping a populated inventory.
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "down.kv", Domain: snapshot.DomainAccounts, Local: true,
	})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "idx.kv", Domain: snapshot.DomainAccounts,
		State: snapshot.LifecycleIndexed,
	})

	d := &Driver{Inv: inv} // no handlers wired
	d.Sweep(context.Background(), nil)
}

func TestDriver_SubscriptionWakesSweep(t *testing.T) {
	inv := snapshot.NewInventory()

	var indexingCount atomic.Int32
	d := &Driver{
		Inv:           inv,
		SweepInterval: time.Hour, // long: only ChangeSet wakes the sweep
		OnIndexing: func(_ context.Context, _ *snapshot.FileEntry) error {
			indexingCount.Add(1)
			return nil
		},
	}
	require.NoError(t, d.Start(context.Background()))
	defer d.Stop()

	// Initial sweep on Start. Add a Downloaded file BEFORE Start to
	// guarantee the initial sweep observes it; the assertion below is
	// the proof that Start fired a sweep.
	// Actually — Start fires the first sweep immediately, but the
	// add must come BEFORE Start to be guaranteed visible. Restructure:
	// add file first, then Start, then a second file post-Start to
	// assert the ChangeSet wake.

	// Re-do.
	d.Stop()
	indexingCount.Store(0)

	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "first.kv", Domain: snapshot.DomainAccounts, Local: true,
	})

	require.NoError(t, d.Start(context.Background()))
	defer d.Stop()

	// Initial sweep should see "first.kv".
	require.Eventually(t, func() bool {
		return indexingCount.Load() >= 1
	}, time.Second, 10*time.Millisecond,
		"initial sweep on Start must process pre-existing Downloaded files")

	beforeAdd := indexingCount.Load()

	// AddFile triggers ChangeSet, which wakes the sweep loop.
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "second.kv", Domain: snapshot.DomainAccounts, Local: true,
	})

	require.Eventually(t, func() bool {
		return indexingCount.Load() > beforeAdd
	}, time.Second, 10*time.Millisecond,
		"AddFile must wake the sweep via ChangeSet subscription")
}

func TestDriver_HandlerErrorDoesNotKillSweep(t *testing.T) {
	inv := snapshot.NewInventory()
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "a.kv", Domain: snapshot.DomainAccounts, Local: true,
	})
	_ = inv.AddFile(&snapshot.FileEntry{
		Name: "b.kv", Domain: snapshot.DomainStorage, Local: true,
	})

	var calls atomic.Int32
	d := &Driver{
		Inv: inv,
		OnIndexing: func(_ context.Context, _ *snapshot.FileEntry) error {
			calls.Add(1)
			return errOnIndexing
		},
	}

	d.Sweep(context.Background(), nil)
	require.Equal(t, int32(2), calls.Load(),
		"sweep must continue past handler errors")
}

// errOnIndexing is the test-side sentinel returned by the failing
// handler in TestDriver_HandlerErrorDoesNotKillSweep.
var errOnIndexing = errSentinel("simulated indexing failure")

type errSentinel string

func (e errSentinel) Error() string { return string(e) }

// TestDriver_PauseDoesNotQuarantine verifies that a handler returning
// validation.ErrPause does NOT advance the per-file quarantine counter.
// Real-world driver: the partial-block commitment validator pauses
// until the matching block .seg is at LifecycleAdvertisable; on a
// publisher just past retire that race window can span multiple
// sweeps. A naive quarantine would falsely retire the commitment
// before the block .seg catches up.
func TestDriver_PauseDoesNotQuarantine(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Name: "v2.0-commitment.0-1.kv", Domain: snapshot.DomainCommitment,
		Local: true, State: snapshot.LifecycleIndexed,
	}))

	var calls atomic.Int32
	d := &Driver{
		Inv: inv,
		// Validator pauses every sweep — the block .seg never lands.
		OnValidation: func(_ context.Context, _ *snapshot.FileEntry) error {
			calls.Add(1)
			return fmt.Errorf("partial-block pause: %w", validation.ErrPause)
		},
		QuarantineThreshold: 3,
	}

	// Sweep many more times than the threshold. A non-pause error
	// would quarantine after 3 calls; pauses must not.
	for range 10 {
		d.Sweep(context.Background(), nil)
	}

	require.Equal(t, int32(10), calls.Load(),
		"every sweep must dispatch — pause must not skip via quarantine")
	require.False(t, d.isQuarantined("v2.0-commitment.0-1.kv"),
		"pause errors must NOT advance the quarantine counter")
}

// TestDriver_NonPauseErrorStillQuarantines confirms non-pause errors
// continue to quarantine normally — pause is the exception, not the
// new default.
func TestDriver_NonPauseErrorStillQuarantines(t *testing.T) {
	inv := snapshot.NewInventory()
	require.NoError(t, inv.AddFile(&snapshot.FileEntry{
		Name: "bad.kv", Domain: snapshot.DomainAccounts,
		Local: true, State: snapshot.LifecycleIndexed,
	}))

	d := &Driver{
		Inv: inv,
		OnValidation: func(_ context.Context, _ *snapshot.FileEntry) error {
			return errSentinel("real failure, not pause")
		},
		QuarantineThreshold: 3,
	}

	for range 3 {
		d.Sweep(context.Background(), nil)
	}

	require.True(t, d.isQuarantined("bad.kv"),
		"3 non-pause failures at threshold=3 must quarantine")
}

// TestDriver_V4StateFileNeverValidated pins that a v4 state file stops at
// LifecycleIndexed. v4 files are transient local outputs of unwinds and retire
// tails, replaced by the background merge; they are never seeded or published,
// so the publication validators can never pass for them and would pause or
// quarantine them on every sweep.
func TestDriver_V4StateFileNeverValidated(t *testing.T) {
	inv := snapshot.NewInventory()
	v4 := &snapshot.FileEntry{Name: "domain/v4.0-commitment.126579863-126953125.kv", Local: true, State: snapshot.LifecycleIndexed}
	snapshot.PopulateFromName(v4)
	require.NoError(t, inv.AddFile(v4))
	stepNamed := &snapshot.FileEntry{Name: "domain/v2.2-commitment.256-320.kv", Local: true, State: snapshot.LifecycleIndexed}
	snapshot.PopulateFromName(stepNamed)
	require.NoError(t, inv.AddFile(stepNamed))

	var mu sync.Mutex
	var validated []string
	d := &Driver{
		Inv: inv,
		OnValidation: func(_ context.Context, e *snapshot.FileEntry) error {
			mu.Lock()
			defer mu.Unlock()
			validated = append(validated, e.Name)
			return nil
		},
	}
	d.Sweep(context.Background(), nil)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{stepNamed.Name}, validated, "only the step-named file enters validation")
	state, ok := inv.LifecycleState(v4.Name)
	require.True(t, ok)
	require.Equal(t, snapshot.LifecycleIndexed, state, "a v4 file stays at Indexed")
}

// A pause is recorded whichever stage gives it. OnValidation was the only
// stage that left any trace, so a file paused in OnIndexing was indistinguish-
// able from one making progress.
func TestDriver_PausedSweepsCountsAPauseFromAnyStage(t *testing.T) {
	for _, tc := range []struct {
		stage string
		wire  func(d *Driver, pause func() error)
		from  snapshot.LifecycleState
		name  string
	}{
		{"OnIndexing", func(d *Driver, pause func() error) {
			d.OnIndexing = func(context.Context, *snapshot.FileEntry) error { return pause() }
		}, snapshot.LifecycleDownloaded, "v1-000000-000500-headers.seg"},
		{"OnValidation", func(d *Driver, pause func() error) {
			d.OnValidation = func(context.Context, *snapshot.FileEntry) error { return pause() }
		}, snapshot.LifecycleIndexed, "v1-000000-000500-headers.seg"},
		{"OnMetaReady", func(d *Driver, pause func() error) {
			d.OnMetaReady = func(context.Context, *snapshot.FileEntry) error { return pause() }
		}, snapshot.LifecycleDownloaded, "erigondb.toml"},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			inv := snapshot.NewInventory()
			name := tc.name
			e := &snapshot.FileEntry{Name: name, Local: true}
			snapshot.PopulateFromName(e)
			require.NoError(t, inv.AddFile(e))

			d := &Driver{Inv: inv, SweepInterval: 10 * time.Millisecond}
			tc.wire(d, func() error {
				return fmt.Errorf("waiting on state: %w", validation.ErrPause)
			})
			require.NoError(t, d.Start(context.Background()))
			t.Cleanup(d.Stop)

			inv.AdvanceTo(name, tc.from)

			require.Eventually(t, func() bool {
				sweeps, paused := d.PausedSweeps(name)
				return paused && sweeps >= 3
			}, 5*time.Second, 10*time.Millisecond,
				"a pause at %s must be recorded and counted", tc.stage)
			require.False(t, d.IsQuarantined(name), "a pause is not a failure")
		})
	}
}
