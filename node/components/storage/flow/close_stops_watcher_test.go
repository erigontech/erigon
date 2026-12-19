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

package flow

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// The inventory watcher runs on the context Start was given, which in
// production outlives any single component: a node stops the orchestrator long
// before its own context is cancelled. A watcher that survives Close keeps
// re-checking the gate and re-publishing wants against an orchestrator whose
// handlers are already gone.
func TestClose_StopsTheInventoryWatcher(t *testing.T) {
	bus := newBusForTest()
	inv := snapshot.NewInventory()
	storage := &recordingStorage{inv: inv}
	o := NewWithStorage(bus, storage, logger())

	var postIndexedCalls atomic.Int32
	require.NoError(t, o.SetPostIndexed(func(ctx context.Context) error {
		postIndexedCalls.Add(1)
		return nil
	}))
	o.postIndexedRecheck = 20 * time.Millisecond

	runtime.GC()
	before := runtime.NumGoroutine()

	require.NoError(t, o.Start(context.Background()))
	waitUntil(t, func() bool {
		return postIndexedCalls.Load() >= 1
	}, 2*time.Second, "the watcher to re-check the gate at least once")

	require.NoError(t, o.Close())
	waitUntil(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= before
	}, 2*time.Second, "the inventory watcher to exit on Close")
}
