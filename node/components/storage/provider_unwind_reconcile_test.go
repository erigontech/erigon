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

	"github.com/stretchr/testify/require"
)

func providerWithReconcileCounter() (*Provider, *int) {
	calls := 0
	p := &Provider{}
	p.postIndexedBody = func(context.Context) error {
		calls++
		return nil
	}
	return p, &calls
}

func TestPostIndexedRunsOutsideAnUnwind(t *testing.T) {
	p, calls := providerWithReconcileCounter()

	require.NoError(t, p.postIndexed(t.Context()))

	require.Equal(t, 1, *calls)
}

// An unwind holds the snapshot view and the DB's txNum index out of step on
// purpose until it commits. A reconcile that starts inside that window reads
// one side before the cut and the other after, and the txNum append refuses
// the result.
func TestPostIndexedIsDeferredWhileUnwinding(t *testing.T) {
	p, calls := providerWithReconcileCounter()

	p.SetUnwindInProgress(true)
	require.NoError(t, p.postIndexed(t.Context()))
	require.Equal(t, 0, *calls, "reconcile ran while the unwind owned both sides")

	p.SetUnwindInProgress(false)
	require.Equal(t, 1, *calls, "the files that arrived during the unwind were never opened")
}

// Several arrivals during one unwind are one reconcile afterwards: the body
// re-reads the whole directory, so replaying it per skipped call is waste.
func TestDeferredReconcileReplaysOnce(t *testing.T) {
	p, calls := providerWithReconcileCounter()

	p.SetUnwindInProgress(true)
	for range 5 {
		require.NoError(t, p.postIndexed(t.Context()))
	}
	p.SetUnwindInProgress(false)

	require.Equal(t, 1, *calls)
}

func TestUnwindWithNoArrivalsReplaysNothing(t *testing.T) {
	p, calls := providerWithReconcileCounter()

	p.SetUnwindInProgress(true)
	p.SetUnwindInProgress(false)

	require.Equal(t, 0, *calls)
}
