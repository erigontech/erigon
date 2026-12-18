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
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/shards"
)

// gatedWriterDB holds back the second write transaction, which prunes before the second startup batch commits.
// With commitErr set, that transaction fails its MDBX commit after the batch is flushed into it.
type gatedWriterDB struct {
	kv.TemporalRwDB
	gate      chan error
	writes    int
	commitErr error
}

type failingCommitTx struct {
	kv.TemporalRwTx
	err error
}

func (tx failingCommitTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalRwTx.(freezeblocks.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx failingCommitTx) Commit() error {
	tx.Rollback()
	return tx.err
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
	tx, err := db.TemporalRwDB.BeginTemporalRw(ctx) //nolint:gocritic // wrapper returns the tx to the caller; it owns Rollback
	if err == nil && db.writes == 2 && db.commitErr != nil {
		return failingCommitTx{TemporalRwTx: tx, err: db.commitErr}, nil
	}
	return tx, err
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
	o.db = &gatedWriterDB{TemporalRwDB: pe.db, gate: make(chan error, 1)}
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
	require.Equal(t, last, o.db.writes, "one write transaction per batch")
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

func TestStartupDropsTheBatchWhenItsWriteTxFailsToOpen(t *testing.T) {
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

func TestStartupBatchExecutesWhileThePreviousOneCommits(t *testing.T) {
	const last = 5
	o := newOverlapTest(t, last, func(o *overlapTest, batch uint64) error {
		if batch == 3 {
			require.Equal(t, uint64(1), o.committedBatch(t), "batch 2 must still be uncommitted")
			o.db.gate <- nil
		}
		return nil
	})
	require.NoError(t, o.run())
	require.Equal(t, uint64(last), o.committedBatch(t))
	require.Equal(t, last, o.db.writes, "one write transaction per batch")
}

func TestStartupKeepsTheBatchInCommitWhenTheNextOneFails(t *testing.T) {
	stageErr := errors.New("batch failed")
	o := newOverlapTest(t, 5, func(o *overlapTest, batch uint64) error {
		if batch == 3 {
			o.db.gate <- nil
			return stageErr
		}
		return nil
	})
	require.ErrorIs(t, o.run(), stageErr)
	require.Equal(t, uint64(2), o.committedBatch(t))
	require.Equal(t, []uint64{1, 2}, o.pendingChanges())
}

func TestStartupDropsTheNextBatchWhenACommitFails(t *testing.T) {
	commitErr := errors.New("commit failed")
	for _, afterFlush := range []bool{false, true} {
		for _, nextBatchErr := range []error{nil, errors.New("batch failed")} {
			o := newOverlapTest(t, 5, func(o *overlapTest, batch uint64) error {
				if batch == 3 {
					if afterFlush {
						o.db.gate <- nil
					} else {
						o.db.gate <- commitErr
					}
					return nextBatchErr
				}
				return nil
			})
			if afterFlush {
				o.db.commitErr = commitErr
			}
			require.ErrorIs(t, o.run(), commitErr, "afterFlush=%v nextBatchErr=%v", afterFlush, nextBatchErr)
			require.Equal(t, uint64(1), o.committedBatch(t))
			require.Equal(t, []uint64{1}, o.pendingChanges())
		}
	}
}

func stageProgress(t *testing.T, db kv.RoDB, stage stages.SyncStage) (progress uint64) {
	t.Helper()
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) (err error) {
		progress, err = stages.GetStageProgress(tx, stage)
		return err
	}))
	return progress
}

func TestStartupBatchWriterDropsPruneAndBatchWhenPruneFails(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pruneErr := errors.New("prune failed")
	w := startBatchWriter(t.Context(), db, func(_ context.Context, tx kv.RwTx) error {
		require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, 1))
		return pruneErr
	})
	defer w.stop()
	w.commit(func(tx kv.TemporalRwTx) error {
		if err := stages.SaveStageProgress(tx, stages.Finish, 1); err != nil {
			return err
		}
		return tx.Commit()
	}, false)
	require.ErrorIs(t, w.wait(), pruneErr)
	require.Zero(t, stageProgress(t, db, stages.Execution), "prune changes must not be durable")
	require.Zero(t, stageProgress(t, db, stages.Finish), "the batch must not be durable")
}

func TestStartupBatchWriterStopCancelsPrune(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	pruning := make(chan struct{})
	w := startBatchWriter(t.Context(), db, func(ctx context.Context, _ kv.RwTx) error {
		close(pruning)
		<-ctx.Done()
		return ctx.Err()
	})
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

func TestStartupBatchWriterKeepsBackgroundWorkRunning(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	var pruneCtxErr func() error
	w := startBatchWriter(t.Context(), db, func(ctx context.Context, _ kv.RwTx) error {
		pruneCtxErr = ctx.Err
		return nil
	})
	defer w.stop()
	w.commit(func(tx kv.TemporalRwTx) error { return tx.Commit() }, false)
	require.NoError(t, w.wait())
	require.NoError(t, pruneCtxErr(), "block retirement started by the prune runs on its context")
}
