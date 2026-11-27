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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func counterFn(calls *int) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		return nil
	}
}

func TestReconcileRunsOutsideAnUnwind(t *testing.T) {
	p := &Provider{}
	calls := 0

	require.NoError(t, p.reconcile(t.Context(), "post-indexed", counterFn(&calls)))

	require.Equal(t, 1, calls)
}

// An unwind holds the snapshot files and the DB out of step on purpose until
// it commits. Reconciling inside that window reads one side before the cut and
// the other after, and can re-enter the DB while the unwind holds its write tx.
func TestReconcileIsDeferredWhileUnwinding(t *testing.T) {
	p := &Provider{}
	calls := 0

	p.SetUnwindInProgress(true)
	require.NoError(t, p.reconcile(t.Context(), "post-indexed", counterFn(&calls)))
	require.Equal(t, 0, calls, "reconcile ran while the unwind owned both sides")

	p.SetUnwindInProgress(false)
	require.Equal(t, 1, calls, "the work deferred by the unwind was dropped")
}

// Several arrivals during one unwind are one reconcile afterwards: the work
// re-reads the whole directory, so replaying it per deferred call is waste.
func TestRepeatedDeferredReconcileReplaysOnce(t *testing.T) {
	p := &Provider{}
	calls := 0

	p.SetUnwindInProgress(true)
	for range 5 {
		require.NoError(t, p.reconcile(t.Context(), "post-indexed", counterFn(&calls)))
	}
	p.SetUnwindInProgress(false)

	require.Equal(t, 1, calls)
}

// Distinct reconcilers are distinct work — replaying one must not stand in for
// the other.
func TestEachDeferredReconcilerReplays(t *testing.T) {
	p := &Provider{}
	postIndexed, seedExtend := 0, 0

	p.SetUnwindInProgress(true)
	require.NoError(t, p.reconcile(t.Context(), "post-indexed", counterFn(&postIndexed)))
	require.NoError(t, p.reconcile(t.Context(), "seed-extend", counterFn(&seedExtend)))
	require.Equal(t, 0, postIndexed)
	require.Equal(t, 0, seedExtend)

	p.SetUnwindInProgress(false)
	require.Equal(t, 1, postIndexed)
	require.Equal(t, 1, seedExtend)
}

func TestUnwindWithNothingDeferredReplaysNothing(t *testing.T) {
	p := &Provider{}
	calls := 0

	p.SetUnwindInProgress(true)
	p.SetUnwindInProgress(false)
	require.NoError(t, p.reconcile(t.Context(), "post-indexed", counterFn(&calls)))

	require.Equal(t, 1, calls, "the reconcile after the window should run inline, not replay")
}

// Aggregator.OpenFolder fires OnFilesChange synchronously and that callback
// re-enters the Provider, so a reconciler runs another reconciler on its own
// goroutine. Holding a lock across the body deadlocks the post-index path on
// the first call, and a stub body never shows it.
func TestReconcileSurvivesAReentrantReconciler(t *testing.T) {
	p := &Provider{}
	inner := 0

	done := make(chan error, 1)
	go func() {
		done <- p.reconcile(t.Context(), "post-indexed", func(ctx context.Context) error {
			return p.reconcile(ctx, "seed-extend", counterFn(&inner))
		})
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
		require.Equal(t, 1, inner)
	case <-time.After(5 * time.Second):
		t.Fatal("a reconciler that runs another reconciler deadlocked")
	}
}

// The replay runs the same reconcilers, so it re-enters the same way.
func TestDeferredReplaySurvivesAReentrantReconciler(t *testing.T) {
	p := &Provider{}
	inner := 0

	p.SetUnwindInProgress(true)
	require.NoError(t, p.reconcile(t.Context(), "post-indexed", func(ctx context.Context) error {
		return p.reconcile(ctx, "seed-extend", counterFn(&inner))
	}))

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.SetUnwindInProgress(false)
	}()

	select {
	case <-done:
		require.Equal(t, 1, inner)
	case <-time.After(5 * time.Second):
		t.Fatal("replaying a reconciler that runs another reconciler deadlocked")
	}
}
