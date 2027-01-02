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

package execmodule

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

// gatedWriterDB holds back the second write transaction, which prunes while the second startup batch executes.
// The third one is the second batch's write tx: flushed signals each time a flush writes account values into it.
type gatedWriterDB struct {
	kv.TemporalRwDB
	gate    chan error
	flushed chan struct{}
	writes  int
}

type batchTx interface {
	kv.TemporalRwTx
	freezeblocks.HasBlockFilesRoTx
}

type flushObservedTx struct {
	batchTx
	flushed chan<- struct{}
}

func (tx *flushObservedTx) RwCursor(table string) (kv.RwCursor, error) {
	if table == kv.TblAccountVals {
		select {
		case tx.flushed <- struct{}{}:
		default:
		}
	}
	return tx.batchTx.RwCursor(table)
}

func (db *gatedWriterDB) BeginTemporalRw(ctx context.Context) (kv.TemporalRwTx, error) {
	db.writes++
	if db.writes == 2 {
		select {
		case err := <-db.gate:
			if err != nil {
				return nil, err
			}
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	tx, err := db.TemporalRwDB.BeginTemporalRw(ctx) //nolint:gocritic
	if err != nil || db.writes != 3 {
		return tx, err
	}
	return &flushObservedTx{batchTx: tx.(batchTx), flushed: db.flushed}, nil
}

type overlapTest struct {
	pe            *PipelineExecutor
	db            *gatedWriterDB
	notifications *shards.Notifications
	run           func() error
}

// newOverlapTest runs batches of one block each. A batch checks the state that the previous batch wrote, and calls
// onBatch before it ends.
func newOverlapTest(t *testing.T, lastBatch uint64, onBatch func(o *overlapTest, batch uint64) error) *overlapTest {
	t.Helper()
	o := &overlapTest{}
	key := make([]byte, 20)
	key[0] = 0xcc
	pe, hook, notifications := newPinTestExecutor(t, func(_ bool, _ *stagedsync.StageState, _ stagedsync.Unwinder, sd *execctx.SharedDomains, tx kv.TemporalRwTx, _ log.Logger) error {
		if sd == nil {
			return nil
		}
		batch, err := stages.GetStageProgress(tx, stages.Finish)
		if err != nil {
			return err
		}
		batch++
		prev, _, err := sd.GetLatest(kv.AccountsDomain, tx, key)
		if err != nil {
			return err
		}
		if batch == 1 {
			require.Empty(t, prev)
		} else {
			require.Equal(t, []byte{byte(batch - 1)}, prev, "batch %d must see the previous batch", batch)
		}
		sd.SetDisableInlineTouchKey(true)
		if err := sd.DomainPut(kv.AccountsDomain, tx, key, []byte{byte(batch)}, batch, prev); err != nil {
			return err
		}
		sd.HandOffBuffered()
		o.notifications.Accumulator.StartChange(&types.Header{Number: *uint256.NewInt(batch)}, nil, false)
		if err := stages.SaveStageProgress(tx, stages.Finish, batch); err != nil {
			return err
		}
		if err := onBatch(o, batch); err != nil {
			return err
		}
		if batch < lastBatch {
			return &stagedsync.ErrLoopExhausted{From: batch, To: batch}
		}
		return nil
	})
	pe.blockReader = startupBlockReader{BlockReader: freezeblocks.NewBlockReader(nil), frozen: lastBatch}
	o.db = &gatedWriterDB{TemporalRwDB: pe.db, gate: make(chan error, 1), flushed: make(chan struct{}, 1)}
	pe.db = o.db
	o.pe, o.notifications = pe, notifications
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	o.run = func() error { return pe.ProcessFrozenBlocks(ctx, hook, false) }
	return o
}

func (o *overlapTest) committedBatch(t *testing.T) (batch uint64) {
	t.Helper()
	require.NoError(t, o.db.View(t.Context(), func(tx kv.Tx) (err error) {
		batch, err = stages.GetStageProgress(tx, stages.Finish)
		return err
	}))
	return batch
}

func (o *overlapTest) pendingChanges() (blocks []uint64) {
	for _, c := range o.notifications.Accumulator.Changes() {
		blocks = append(blocks, c.BlockHeight)
	}
	return blocks
}

func TestStartupBatchExecutesWhilePruneWaits(t *testing.T) {
	const last = 5
	o := newOverlapTest(t, last, func(o *overlapTest, batch uint64) error {
		if batch == 2 {
			o.db.gate <- nil
		}
		return nil
	})
	require.NoError(t, o.run())
	require.Equal(t, uint64(last), o.committedBatch(t))
	require.Equal(t, 1+2*(last-1), o.db.writes, "after the first batch, a prune tx and a commit tx per batch")
}

func TestStartupBatchFlushedWhileItExecutesCommitsItsWrites(t *testing.T) {
	const last = 4
	o := newOverlapTest(t, last, func(o *overlapTest, batch uint64) error {
		if batch == 2 {
			o.db.gate <- nil
			select {
			case <-o.db.flushed:
			case <-time.After(10 * startupFlushEvery):
				return errors.New("the batch's writes were not flushed while it executes")
			}
		}
		return nil
	})
	require.NoError(t, o.run())
	require.Equal(t, uint64(last), o.committedBatch(t))
}

func TestStartupKeepsCommittedBatchesWhenABatchFails(t *testing.T) {
	stageErr := errors.New("batch failed")
	o := newOverlapTest(t, 5, func(o *overlapTest, batch uint64) error {
		if batch == 2 {
			o.db.gate <- nil
			return stageErr
		}
		return nil
	})
	require.ErrorIs(t, o.run(), stageErr)
	require.Equal(t, uint64(1), o.committedBatch(t))
	require.Equal(t, []uint64{1}, o.pendingChanges())
}

func TestStartupDropsTheBatchWhenThePruneTxFailsToOpen(t *testing.T) {
	openErr := errors.New("write tx failed to open")
	o := newOverlapTest(t, 5, func(o *overlapTest, batch uint64) error {
		if batch == 2 {
			o.db.gate <- openErr
		}
		return nil
	})
	require.ErrorIs(t, o.run(), openErr)
	require.Equal(t, uint64(1), o.committedBatch(t))
	require.Equal(t, []uint64{1}, o.pendingChanges())
}

func stageProgress(t *testing.T, db kv.RoDB, stage stages.SyncStage) (progress uint64) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		progress, err = stages.GetStageProgress(tx, stage)
		return err
	}))
	return progress
}

func noPrune(context.Context, kv.RwTx) error { return nil }

func noPruned() {}

type testWrites struct {
	flush  func(kv.RwTx) error
	closed bool
}

func (w *testWrites) Flush(_ context.Context, tx kv.RwTx) error { return w.flush(tx) }
func (w *testWrites) Close()                                    { w.closed = true }

func saveExecProgress(progress uint64) *testWrites {
	return &testWrites{flush: func(tx kv.RwTx) error { return stages.SaveStageProgress(tx, stages.Execution, progress) }}
}

func TestStartupWriterCommitsPruneBeforeTheBatch(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	w := startWriter(t.Context(), db, func(_ context.Context, tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 1)
	}, noPruned, handOffs{})
	// The callbacks run on the writer goroutine, where a failed require would leave commitBatch waiting.
	var committed uint64
	require.NoError(t, w.commitBatch(func(tx kv.TemporalRwTx) error {
		if err := db.View(t.Context(), func(roTx kv.Tx) (err error) {
			committed, err = stages.GetStageProgress(roTx, stages.Execution)
			return err
		}); err != nil {
			return err
		}
		return tx.Commit()
	}))
	require.Equal(t, uint64(1), committed, "prune commits before the batch")
}

func TestStartupWriterCallsPrunedAfterThePruneCommit(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	committed := make(chan uint64, 1)
	w := startWriter(t.Context(), db, func(_ context.Context, tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, 1)
	}, func() {
		var progress uint64
		_ = db.View(t.Context(), func(roTx kv.Tx) (err error) {
			progress, err = stages.GetStageProgress(roTx, stages.Execution)
			return err
		})
		committed <- progress
	}, handOffs{})
	defer w.stop()
	require.Equal(t, uint64(1), <-committed, "pruned runs after the prune commits")
}

func TestStartupWriterFlushesIntoTheBatchTx(t *testing.T) {
	for name, toHandOffs := range map[string]func(chan kv.BufferedWrites) handOffs{
		"buffered":   func(c chan kv.BufferedWrites) handOffs { return handOffs{buffered: c} },
		"commitment": func(c chan kv.BufferedWrites) handOffs { return handOffs{commitment: c} },
	} {
		t.Run(name, func(t *testing.T) {
			db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
			handOff := make(chan kv.BufferedWrites, 1)
			flushed := make(chan struct{})
			writes := saveExecProgress(7)
			save := writes.flush
			writes.flush = func(tx kv.RwTx) error {
				defer close(flushed)
				return save(tx)
			}
			w := startWriter(t.Context(), db, noPrune, noPruned, toHandOffs(handOff))
			handOff <- writes
			select {
			case <-flushed:
			case err := <-w.done:
				require.FailNow(t, "the writer ended before the flush", "%v", err)
			}
			require.Zero(t, stageProgress(t, db, stages.Execution), "flushed writes stay invisible until the batch commits")
			var inBatchTx uint64
			require.NoError(t, w.commitBatch(func(tx kv.TemporalRwTx) (err error) {
				if inBatchTx, err = stages.GetStageProgress(tx, stages.Execution); err != nil {
					return err
				}
				return tx.Commit()
			}))
			require.Equal(t, uint64(7), inBatchTx, "the batch commits in the tx the flush wrote to")
			require.Equal(t, uint64(7), stageProgress(t, db, stages.Execution))
		})
	}
}

// The writer picks the hand-off or the commit at random when both are ready, so the test runs many batches to reach
// the commit that comes first.
func TestStartupWriterFlushesTheLastHandOffsBeforeTheCommit(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	for batch := uint64(1); batch <= 32; batch++ {
		buffered, commitment := make(chan kv.BufferedWrites, 1), make(chan kv.BufferedWrites, 1)
		w := startWriter(t.Context(), db, noPrune, noPruned, handOffs{buffered: buffered, commitment: commitment})
		buffered <- saveExecProgress(batch)
		commitment <- &testWrites{flush: func(tx kv.RwTx) error { return stages.SaveStageProgress(tx, stages.Senders, batch) }}
		var exec, senders uint64
		require.NoError(t, w.commitBatch(func(tx kv.TemporalRwTx) (err error) {
			if exec, err = stages.GetStageProgress(tx, stages.Execution); err != nil {
				return err
			}
			if senders, err = stages.GetStageProgress(tx, stages.Senders); err != nil {
				return err
			}
			return tx.Commit()
		}))
		require.Equal(t, batch, exec, "batch %d", batch)
		require.Equal(t, batch, senders, "batch %d: the commitment hand-off", batch)
	}
}

func TestStartupWriterRollsBackWhenPruneFails(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pruneErr := errors.New("prune failed")
	buffered := make(chan kv.BufferedWrites, 1)
	writes := saveExecProgress(7)
	buffered <- writes
	w := startWriter(t.Context(), db, func(_ context.Context, tx kv.RwTx) error {
		if err := stages.SaveStageProgress(tx, stages.Execution, 1); err != nil {
			return err
		}
		return pruneErr
	}, noPruned, handOffs{buffered: buffered})
	var committed bool
	require.ErrorIs(t, w.commitBatch(func(kv.TemporalRwTx) error {
		committed = true
		return nil
	}), pruneErr)
	require.False(t, committed, "the batch must not commit after a failed prune")
	require.Zero(t, stageProgress(t, db, stages.Execution), "prune changes must not be durable")
	require.True(t, writes.closed, "writes the writer did not flush are closed")
}

func TestStartupWriterStopCancelsIt(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pruning := make(chan struct{})
	w := startWriter(t.Context(), db, func(ctx context.Context, _ kv.RwTx) error {
		close(pruning)
		<-ctx.Done()
		return ctx.Err()
	}, noPruned, handOffs{})
	<-pruning
	stopped := make(chan struct{})
	go func() {
		w.stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "stop waits for prune to finish")
	}
}

func TestStartupWriterCommitKeepsBackgroundWorkRunning(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	var pruneCtxErr func() error
	w := startWriter(t.Context(), db, func(ctx context.Context, _ kv.RwTx) error {
		pruneCtxErr = ctx.Err
		return nil
	}, noPruned, handOffs{})
	require.NoError(t, w.commitBatch(func(tx kv.TemporalRwTx) error { return tx.Commit() }))
	require.NoError(t, pruneCtxErr(), "block retirement started by the prune runs on its context")
}
