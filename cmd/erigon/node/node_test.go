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

package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/node"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
)

// recordingLifecycle records whether the node started and stopped it.
type recordingLifecycle struct{ started, stopped atomic.Bool }

func (l *recordingLifecycle) Start() error { l.started.Store(true); return nil }
func (l *recordingLifecycle) Stop() error  { l.stopped.Store(true); return nil }

// serve runs Serve on a stack with a recording lifecycle and returns the channel Serve's result arrives on.
func serve(t *testing.T, ctx context.Context) (<-chan error, *recordingLifecycle) {
	t.Helper()
	stack, err := node.New(t.Context(), &nodecfg.Config{Dirs: datadir.New(t.TempDir())}, log.New())
	require.NoError(t, err)
	lifecycle := &recordingLifecycle{}
	stack.RegisterLifecycle(lifecycle)
	served := make(chan error, 1)
	go func() { served <- (&ErigonNode{ctx: ctx, stack: stack}).Serve() }()
	return served, lifecycle
}

func requireServed(t *testing.T, served <-chan error) {
	t.Helper()
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after the context ended")
	}
}

func TestServeClosesTheNodeWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	served, lifecycle := serve(t, ctx)
	select {
	case <-served:
		t.Fatal("Serve returned before the context ended")
	case <-time.After(200 * time.Millisecond):
	}
	cancel()
	requireServed(t, served)
	require.True(t, lifecycle.stopped.Load())
}

type stopOnDone struct {
	context.Context
	stack *node.Node
}

func (c stopOnDone) Done() <-chan struct{} {
	c.stack.Close()
	return nil
}

func TestServeReturnsAQueuedCaplinErrorWhenTheNodeStoppedFirst(t *testing.T) {
	const passes = 200
	failure := errors.New("caplin failed")
	for name, queued := range map[string]error{"error_queued": failure, "nothing_queued": nil} {
		t.Run(name, func(t *testing.T) {
			wrong := 0
			for range passes {
				stack, err := node.New(t.Context(), &nodecfg.Config{Dirs: datadir.New(t.TempDir())}, log.New())
				require.NoError(t, err)
				caplinErr := make(chan error, 1)
				if queued != nil {
					caplinErr <- queued
				}
				eri := &ErigonNode{ctx: stopOnDone{Context: t.Context(), stack: stack}, stack: stack, caplinErr: caplinErr}
				if err := eri.Serve(); !errors.Is(err, queued) {
					wrong++
				}
			}
			require.Zerof(t, wrong, "passes with the wrong Serve result, out of %d", passes)
		})
	}
}

// A shutdown signal can end the context while the node is still being created or started.
func TestServeStopsANodeWhoseContextEndedBeforeItStarted(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	served, lifecycle := serve(t, ctx)
	requireServed(t, served)
	require.True(t, lifecycle.started.Load())
	require.True(t, lifecycle.stopped.Load(), "a lifecycle that was registered is stopped")
}

func TestRejectedStartReleasesDatadir(t *testing.T) {
	cfg := nodecfg.DefaultConfig
	cfg.Dirs = datadir.New(t.TempDir())
	logger := log.New()
	db, err := node.OpenDatabase(t.Context(), &cfg, dbcfg.ChainDB, "", false, logger)
	require.NoError(t, err)
	err = db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.DatabaseInfo, []byte("custom_trace.backfill.receipt"), []byte{1})
	})
	db.Close()
	require.NoError(t, err)
	ethCfg := ethconfig.Defaults
	_, err = New(t.Context(), &cfg, &ethCfg, nil, logger, nil)
	require.ErrorContains(t, err, "receipt backfill not finished")
	lock, locked, err := datadir.TryFlock(cfg.Dirs)
	require.NoError(t, err)
	require.True(t, locked, "a rejected start must release the datadir lock")
	require.NoError(t, lock.Unlock())
}
