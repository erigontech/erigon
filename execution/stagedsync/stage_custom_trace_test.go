// Copyright 2024 The Erigon Authors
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

package stagedsync_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/utils/app"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/node/ethconfig"
)

func TestCustomTraceReceiptDomain(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)
	assert := assert.New(t)
	ctx := context.Background()

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	stageCfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	err := stagedsync.StageCustomTraceReset(ctx, m.DB, stageCfg.Produce)
	require.NoError(err)
	require.NoError(m.DB.View(ctx, func(tx kv.Tx) error {
		next, target, found, err := dbstate.ReceiptBackfillProgress(tx, kv.ReceiptDomain)
		require.True(found)
		require.Zero(next)
		require.Greater(target, next)
		return err
	}))

	err = stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log)
	require.NoError(err)

	err = m.DB.ViewTemporal(ctx, func(rtx kv.TemporalTx) error {
		head, err := stages.GetStageProgress(rtx, stages.Execution)
		require.NoError(err)
		last, err := m.BlockReader.TxnumReader().Max(ctx, rtx, head)
		require.NoError(err)
		next, target, found, err := dbstate.ReceiptBackfillProgress(rtx, kv.ReceiptDomain)
		require.NoError(err)
		require.True(found)
		require.Equal(last+1, next)
		require.Equal(next, target)
		progress := rtx.Debug().DomainProgress(kv.ReceiptDomain)
		assert.Greater(progress, uint64(0), "Receipt domain progress should be greater than 0")

		cumGasUsed, _, logIdxAfterTx, err := rawtemporaldb.ReceiptAsOf(rtx, 3)
		require.NoError(err)
		assert.Equal(0, int(cumGasUsed))
		assert.Equal(0, int(logIdxAfterTx))

		cumGasUsed, _, logIdxAfterTx, err = rawtemporaldb.ReceiptAsOf(rtx, 4)
		require.NoError(err)
		assert.Equal(21_000, int(cumGasUsed))
		assert.Equal(0, int(logIdxAfterTx))

		cumGasUsed, _, logIdxAfterTx, err = rawtemporaldb.ReceiptAsOf(rtx, 5)
		require.NoError(err)
		assert.Equal(0, int(cumGasUsed))
		assert.Equal(0, int(logIdxAfterTx))

		return nil
	})
	require.NoError(err)
}

func TestCustomTraceChecksReceiptsWhenBlockIsComplete(t *testing.T) {
	previous := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = previous })

	seed, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	// Block 6 has 32 transfers and crosses both step boundaries.
	const block, stepSize = 6, 20
	for _, tc := range []struct {
		name string
		next uint64
	}{
		{"block_spans_two_more_batches", stepSize},
		{"block_finishes_in_next_batch", 2 * stepSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(seed.Cfg().Genesis), execmoduletester.WithStepSize(stepSize))
			require.NoError(t, m.InsertChain(chain.Slice(0, block)))
			cfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
			require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))

			// The stored receipts on both sides of the checkpoint have inflated
			// but increasing gas. Replaying the next transfer exposes the decrease.
			const inflatedGas = 1_000_000
			liveTx, live := temporaltest.NewTestTxSD(t, m.DB)
			require.NoError(t, rawtemporaldb.AppendReceiptMetadata(live.AsPutDel(liveTx), 0, inflatedGas+1, 0, tc.next))
			require.NoError(t, live.Commit(ctx, liveTx))

			tx, doms := temporaltest.NewTestTxSD(t, m.DB)
			last, err := m.BlockReader.TxnumReader().Max(ctx, tx, block)
			require.NoError(t, err)
			batch, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, last+1)
			require.NoError(t, err)
			require.NoError(t, batch.Replace(ctx, tc.next, last+1))
			w := batch.WriterForBlock(doms, tx, block, chain.Blocks[block-1].Hash())
			require.NoError(t, rawtemporaldb.AppendReceiptMetadata(w, 0, inflatedGas, 0, tc.next-1))
			require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx, m.BlockReader) }))
			require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
				return integrity.ReceiptsNoDupsRange(ctx, block, block+1, tx, m.BlockReader, true)
			}))

			require.ErrorIs(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log), integrity.ErrIntegrity)
			require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
				next, _, _, err := dbstate.ReceiptBackfillProgress(tx, kv.ReceiptDomain)
				require.EqualValues(t, 2*stepSize, next, "only the batch that completes the block must roll back")
				return err
			}))
		})
	}
}

func TestReceiptBackfillStartsAfterActivePublication(t *testing.T) {
	const size = 10
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(size))
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		agg.SetMaintenanceObserver(func(ctx context.Context, event dbstate.MaintenanceEvent) {
			if event.Point == dbstate.MaintenanceFilesBuilt {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		})
		defer agg.StopMaintenance()
		require.NoError(t, db.BuildFiles2(t.Context(), 0, 1, size-1, false))
		<-started
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		checkpoint := func(tx kv.TemporalRwTx) error {
			batch, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, 2*size)
			if err == nil && batch.FirstTxNum() != size {
				return fmt.Errorf("first replay transaction %d, want %d", batch.FirstTxNum(), size)
			}
			return err
		}
		go func() { result <- agg.UpdateReceiptBackfill(ctx, db, checkpoint) }()
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		close(release)
		require.NoError(t, agg.UpdateReceiptBackfill(t.Context(), db, checkpoint))
	})
}

func TestCustomTraceResetRespectsRemainingReceiptFiles(t *testing.T) {
	const size = 5
	for _, tc := range []struct {
		name     string
		filesEnd uint64
	}{{"keep_files", size}, {"remove_files", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dirs := datadir.New(t.TempDir())
			db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(size))
			agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
			agg.EnableDomain(kv.RCacheDomain)
			tx, doms := temporaltest.NewTestTxSD(t, db)
			require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(tx), 1, 21_000, 0, 1))
			hash := common.Hash{1}
			var undo changeset.StateChangeSet
			receipts := &undo.Diffs[kv.ReceiptDomain]
			receipts.DomainUpdate(rawtemporaldb.LogIndexAfterTxKey, 0, nil)
			frozen := receipts.GetDiffSet()
			receipts.DomainUpdate(rawtemporaldb.LogIndexAfterTxKey, 1, []byte{1})
			require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &undo))
			// The cache has a completed step of a longer replay, so publication
			// reserves it even if its files are later removed.
			cache, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.RCacheDomain}, 2*size)
			require.NoError(t, err)
			require.NoError(t, cache.Replace(ctx, size, size))
			require.NoError(t, cache.Finish(ctx, freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())))
			require.NoError(t, doms.Commit(ctx, tx))
			require.NoError(t, db.BuildFiles2(ctx, 0, 1, size-1, false))
			agg.WaitForFiles()
			files := agg.BeginFilesRo()
			require.EqualValues(t, size, files.TxNumsInFiles(kv.ReceiptDomain))
			require.EqualValues(t, size, files.TxNumsInFiles(kv.RCacheDomain))
			files.Close()
			if tc.filesEnd == 0 {
				agg.CloseFilesNoReopen()
				require.NoError(t, app.DeleteStateSnapshots(app.DeleteStateSnapshotsArgs{Dirs: dirs, DomainNames: []string{"receipt", "rcache"}, StepRange: "0+"}))
				require.NoError(t, agg.ReloadFiles())
			}
			require.NoError(t, stagedsync.StageCustomTraceReset(ctx, db, stagedsync.Produce{ReceiptDomain: true}))
			require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
				batch, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, 2*size)
				require.NoError(t, err)
				require.Equal(t, tc.filesEnd, batch.FirstTxNum())
				diff, found, err := changeset.ReadDiffSet(tx, 1, hash)
				require.NoError(t, err)
				require.True(t, found)
				if tc.filesEnd == 0 {
					require.Empty(t, diff[kv.ReceiptDomain])
					require.Zero(t, tx.Debug().TxNumsInFiles(kv.RCacheDomain))
					cache, beginErr := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.RCacheDomain}, 2*size)
					require.NoError(t, beginErr)
					require.EqualValues(t, size, cache.FirstTxNum(), "resetting receipts must keep the receipt cache reservation")
				} else {
					require.Equal(t, frozen, diff[kv.ReceiptDomain])
				}
				return nil
			}))
		})
	}
}

func TestCustomTraceResetKeepsUndoForHiddenReceiptFile(t *testing.T) {
	const size = 5
	ctx := t.Context()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(size))
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	agg.EnableDomain(kv.RCacheDomain)

	hash := common.Hash{1}
	var undo changeset.StateChangeSet
	undo.Diffs[kv.ReceiptDomain].DomainUpdate(rawtemporaldb.LogIndexAfterTxKey, 1, []byte{1})
	undo.Diffs[kv.RCacheDomain].DomainUpdate(rawtemporaldb.ReceiptCacheKey, 1, []byte{2})
	tx, doms := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(tx), 1, 21_000, 0, size+1))
	require.NoError(t, changeset.WriteDiffSet(tx, 1, hash, &undo))
	require.NoError(t, doms.Commit(ctx, tx))
	require.NoError(t, db.BuildFiles2(ctx, 0, 2, 2*size-1, false))
	agg.WaitForFiles()
	agg.CloseFilesNoReopen()
	require.NoError(t, app.DeleteStateSnapshots(app.DeleteStateSnapshotsArgs{Dirs: dirs, DomainNames: []string{"rcache"}, StepRange: "1-2"}))
	require.NoError(t, agg.ReloadFiles())

	files := agg.BeginFilesRo()
	visibleEnd := files.TxNumsInFiles(kv.ReceiptDomain)
	files.Close()
	require.EqualValues(t, size, visibleEnd, "the receipt cache hides the second receipt file")

	for _, resetCache := range []bool{false, true} {
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, db, stagedsync.Produce{ReceiptDomain: true, RCacheDomain: resetCache}))
		require.NoError(t, db.UpdateTemporal(ctx, func(tx kv.TemporalRwTx) error {
			diff, found, err := changeset.ReadDiffSet(tx, 1, hash)
			require.NoError(t, err)
			require.True(t, found)
			require.Equal(t, undo.Diffs[kv.ReceiptDomain].GetDiffSet(), diff[kv.ReceiptDomain], "the receipt file survived")
			if resetCache {
				require.Empty(t, diff[kv.RCacheDomain], "the receipt cache file was removed")
			} else {
				require.Equal(t, undo.Diffs[kv.RCacheDomain].GetDiffSet(), diff[kv.RCacheDomain])
				replay, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, 2*size)
				require.NoError(t, err)
				require.Equal(t, visibleEnd, replay.FirstTxNum(), "receipt-only replay must rebuild the hidden range")
			}
			return nil
		}))
	}
}

func TestCustomTracePublishesFilesAfterCompletedReplay(t *testing.T) {
	t.Run("publish", func(t *testing.T) { testCustomTracePublication(t, false) })
	t.Run("cancel_during_build", func(t *testing.T) { testCustomTracePublication(t, true) })
}

func completedReceiptReplay(t *testing.T) (kv.TemporalRwDB, stagedsync.CustomTraceCfg) {
	t.Helper()
	ctx := t.Context()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(4))
	reader := freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
	cfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, db, dirs, reader, nil, nil, nil, ethconfig.Sync{MaxReorgDepth: 1})

	// The final replay batch committed its receipts and checkpoint before publishing any files.
	// Only the block-to-transaction index is present, so the retry cannot replay blocks.
	tx, doms := temporaltest.NewTestTxSD(t, db)
	const head = 4
	for block := uint64(0); block <= head; block++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, block, block*3+2))
	}
	require.NoError(t, stages.SaveStageProgress(tx, stages.Execution, head))
	const target = (head + 1) * 3
	batch, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, target)
	require.NoError(t, err)
	require.NoError(t, batch.Replace(ctx, target, target))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(batch.WriterForBlock(doms, tx, 1, common.Hash{1}), 1, 21_000, 0, 4))
	require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx, reader) }))
	return db, cfg
}

func testCustomTracePublication(t *testing.T, cancelDuringBuild bool) {
	db, cfg := completedReceiptReplay(t)
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	synctest.Test(t, func(t *testing.T) {
		defer agg.StopMaintenance()
		// Hold the previous batch's step 0 build until the command is waiting for files.
		started, release := make(chan struct{}), make(chan struct{})
		agg.SetMaintenanceObserver(func(ctx context.Context, event dbstate.MaintenanceEvent) {
			if event.Point == dbstate.MaintenanceBuildStarted {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		})
		require.NoError(t, db.BuildFiles2(t.Context(), 0, 1, 3, false))
		synctest.Wait()
		select {
		case <-started:
		default:
			t.Fatal("the previous build did not reach collation")
		}
		agg.SetMaintenanceObserver(nil)
		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- stagedsync.SpawnCustomTrace(cfg, runCtx, log.New()) }()
		synctest.Wait()
		if cancelDuringBuild {
			cancel()
			synctest.Wait()
			assert.Empty(t, result, "the command must drain the running build before returning")
		}
		close(release)
		if cancelDuringBuild {
			require.ErrorIs(t, <-result, context.Canceled)
		} else {
			require.NoError(t, <-result)
		}
	})
	require.NoError(t, db.ViewTemporal(t.Context(), func(tx kv.TemporalTx) error {
		if cancelDuringBuild {
			require.EqualValues(t, 4, tx.Debug().TxNumsInFiles(kv.ReceiptDomain), "only the previous build should publish")
			return nil
		}
		// Block 2 ends at transaction 8. Only the first two four-transaction steps can be published.
		require.Equal(t, uint64(8), tx.Debug().TxNumsInFiles(kv.ReceiptDomain))
		value, found, _, _, err := tx.Debug().GetLatestFromFiles(kv.ReceiptDomain, rawtemporaldb.LogIndexAfterTxKey, 8)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, []byte{1}, value)
		return nil
	}))
}

func TestCustomTraceFinishesFileBuildOnCancel(t *testing.T) {
	db, cfg := completedReceiptReplay(t)
	agg := db.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	agg.SetMaintenanceObserver(func(_ context.Context, event dbstate.MaintenanceEvent) {
		if event.Point == dbstate.MaintenanceBuildStarted {
			cancel()
		}
	})
	require.ErrorIs(t, stagedsync.SpawnCustomTrace(cfg, ctx, log.New()), context.Canceled)
	files := agg.BeginFilesRo()
	defer files.Close()
	require.EqualValues(t, 8, files.TxNumsInFiles(kv.ReceiptDomain))
}

type failPruneDuringBuild struct {
	kv.TemporalRwDB
	dbstate.HasAgg
	err error
}

func (db failPruneDuringBuild) UpdateTemporal(ctx context.Context, f func(kv.TemporalRwTx) error) error {
	if db.Agg().(*dbstate.Aggregator).HasBackgroundFilesBuild2() {
		return db.err
	}
	return db.TemporalRwDB.UpdateTemporal(ctx, f)
}

func TestCustomTraceWaitsForPublicationOnPruneError(t *testing.T) {
	ctx := t.Context()
	seed, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(seed.Cfg().Genesis), execmoduletester.WithStepSize(5))
	agg := m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator)
	agg.SetProduceMod(false)
	require.NoError(t, m.InsertChain(chain.Slice(0, 7)))
	// Make the replay's first step eligible for collation.
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.ChangeSets3) }))
	require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, stagedsync.Produce{ReceiptDomain: true}))

	synctest.Test(t, func(t *testing.T) {
		defer agg.StopMaintenance()
		release := make(chan struct{})
		agg.SetMaintenanceObserver(func(ctx context.Context, event dbstate.MaintenanceEvent) {
			if event.Point == dbstate.MaintenanceFilesBuilt {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
		})
		pruneErr := errors.New("prune interrupted")
		db := failPruneDuringBuild{m.DB, m.DB.(dbstate.HasAgg), pruneErr}
		syncCfg := m.Cfg().Sync
		syncCfg.MaxReorgDepth = 1
		cfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, db, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, syncCfg)
		result := make(chan error, 1)
		go func() { result <- stagedsync.SpawnCustomTrace(cfg, t.Context(), m.Log) }()
		synctest.Wait()
		assert.Empty(t, result, "replay returned before its snapshot was published")
		close(release)
		require.ErrorIs(t, <-result, pruneErr)
		files := agg.BeginFilesRo()
		defer files.Close()
		require.EqualValues(t, 5, files.TxNumsInFiles(kv.ReceiptDomain))
	})
}

type afterReceiptBackfillCommit struct {
	kv.TemporalRwDB
	dbstate.HasAgg
	after  kv.Step
	atStep func() error
}

func (db afterReceiptBackfillCommit) BuildFiles2(ctx context.Context, from, to kv.Step, collateTo uint64, merge bool) error {
	if to == db.after {
		if err := db.atStep(); err != nil {
			return err
		}
	}
	return db.TemporalRwDB.BuildFiles2(ctx, from, to, collateTo, merge)
}

func TestCustomTraceResumesReceiptHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running receipt replay and reorg scenarios")
	}
	saved := statecfg.Schema.RCacheDomain
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema.RCacheDomain = saved })
	seed, chain := rpcdaemontest.CreateTestExecModuleNoInsert(t)
	ctx := t.Context()
	const stepSize, prefixBlocks = 5, 7
	config := func(m *execmoduletester.ExecModuleTester, db kv.TemporalRwDB) stagedsync.CustomTraceCfg {
		return stagedsync.StageCustomTraceCfg([]string{"receipt", "rcache"}, db, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	}
	newNode := func(t *testing.T, size uint64) (*execmoduletester.ExecModuleTester, stagedsync.CustomTraceCfg) {
		t.Helper()
		m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(seed.Cfg().Genesis), execmoduletester.WithStepSize(size))
		m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).SetProduceMod(false)
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return kvcfg.PersistReceipts.ForceWrite(tx, true) }))
		return m, config(m, m.DB)
	}
	freeze := func(t *testing.T, m *execmoduletester.ExecModuleTester, end uint64) {
		t.Helper()
		require.NoError(t, m.DB.BuildFiles2(ctx, 0, kv.Step(end/stepSize), end-1, false))
		m.DB.(dbstate.HasAgg).Agg().(*dbstate.Aggregator).WaitForFiles()
		require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			require.GreaterOrEqual(t, tx.Debug().TxNumsInFiles(kv.StateDomains...), end)
			for _, d := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
				require.Equal(t, end, tx.Debug().TxNumsInFiles(d))
			}
			return nil
		}))
	}
	type receipt struct {
		gas, blobGas uint64
		logIndex     uint32
		cached       []byte
	}
	readHistory := func(t *testing.T, m *execmoduletester.ExecModuleTester) []receipt {
		t.Helper()
		var history []receipt
		require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			head, err := stages.GetStageProgress(tx, stages.Execution)
			if err != nil {
				return err
			}
			last, err := m.BlockReader.TxnumReader().Max(ctx, tx, head)
			if err != nil {
				return err
			}
			for n := uint64(0); n <= last+1; n++ {
				gas, blobGas, logIndex, err := rawtemporaldb.ReceiptAsOf(tx, n)
				if err != nil {
					return err
				}
				cached, _, err := tx.GetAsOf(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, n)
				if err != nil {
					return err
				}
				history = append(history, receipt{gas, blobGas, logIndex, append([]byte(nil), cached...)})
			}
			return nil
		}))
		return history
	}
	reference := func(t *testing.T, frozenLiveEnd uint64) []receipt {
		t.Helper()
		size := uint64(stepSize)
		if frozenLiveEnd == 0 {
			size = 1024 // the reference replays the entire chain in one batch
		}
		m, cfg := newNode(t, size)
		require.NoError(t, m.InsertChain(chain.Slice(0, prefixBlocks)))
		if frozenLiveEnd != 0 {
			freeze(t, m, frozenLiveEnd)
		}
		require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length())))
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
		return readHistory(t, m)
	}
	assertHistory := func(t *testing.T, m *execmoduletester.ExecModuleTester, want []receipt) {
		t.Helper()
		got := readHistory(t, m)
		require.Len(t, got, len(want))
		for n := range got {
			require.Equal(t, want[n], got[n], "before transaction %d", n)
		}
	}
	for _, tc := range []struct {
		name   string
		size   uint64
		reset  bool
		replay bool
		pause  kv.Step
	}{
		{name: "reorg_after_reset", size: 1024, reset: true},
		{name: "reorg_after_replay", size: 1024, reset: true, replay: true},
		{name: "reorg_after_replaying_live_data", size: 1024, replay: true},
		{name: "reorg_after_multiple_batches", size: stepSize, reset: true, replay: true},
		{name: "reorg_during_replay", size: stepSize, reset: true, pause: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const target = 2
			prepare := func(blocks int) *execmoduletester.ExecModuleTester {
				m, cfg := newNode(t, tc.size)
				require.NoError(t, m.InsertChain(chain.Slice(0, blocks)))
				if tc.reset {
					require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
				}
				switch {
				case tc.pause != 0:
					stop := errors.New("pause after replay commit")
					db := afterReceiptBackfillCommit{m.DB, m.DB.(dbstate.HasAgg), tc.pause, func() error { return stop }}
					require.ErrorIs(t, stagedsync.SpawnCustomTrace(config(m, db), ctx, m.Log), stop)
				case tc.replay:
					require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
				}
				return m
			}
			prefix := prepare(target)
			m := prepare(target + 1)
			want := readHistory(t, prefix)
			require.Equal(t, want, readHistory(t, m)[:len(want)])
			replacement, err := prefix.GenerateChainFrom(chain.Blocks[target-1], 2, nil)
			require.NoError(t, err)
			require.NoError(t, prefix.InsertChain(replacement))
			require.NoError(t, m.InsertChain(replacement))
			assertHistory(t, m, readHistory(t, prefix))
		})
	}
	t.Run("healthy_upgrade", func(t *testing.T) {
		m, _ := newNode(t, stepSize)
		settings := fmt.Sprintf("step_size = %d\nsteps_in_frozen_file = 256\n", stepSize)
		require.NoError(t, os.WriteFile(filepath.Join(m.Dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), []byte(settings), 0o644))
		require.NoError(t, m.InsertChain(chain.Slice(0, prefixBlocks)))
		live := readHistory(t, m)
		executionEnd := uint64(len(live) - 1) // readHistory includes the state before transaction zero.
		frozenEnd := executionEnd - executionEnd%stepSize
		require.Greater(t, executionEnd, frozenEnd, "the datadir must have unfrozen receipts")
		freeze(t, m, frozenEnd)

		// A healthy older datadir has receipts above the last file and no backfill checkpoint.
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return tx.ClearTable(kv.TblPruningValsProg)
		}))
		m.ExecModule.Start(ctx, nil)
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
				_, _, found, err := dbstate.ReceiptBackfillProgress(tx, domain)
				require.NoError(t, err)
				require.False(t, found, "startup must not replay %s on a healthy datadir", domain)
			}
			return nil
		}))
		assertHistory(t, m, live)
		require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length())))
		freeze(t, m, frozenEnd+stepSize)
	})
	want := reference(t, 0)
	for _, tc := range []struct {
		name                  string
		frozenEnd, gasAtStart uint64
		liveFile              bool
	}{
		{name: "genesis"},
		{name: "between_transfers", frozenEnd: 20, gasAtStart: 42_000},
		{name: "block_start", frozenEnd: 5},
		{name: "legacy_backfill_after_live_file", frozenEnd: 5, gasAtStart: 21_000, liveFile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, cfg := newNode(t, stepSize)
			require.NoError(t, m.InsertChain(chain.Slice(0, prefixBlocks)))
			expected := want
			if tc.liveFile {
				expected = reference(t, tc.frozenEnd)
			} else if tc.frozenEnd != 0 {
				require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
				require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
			}
			require.Equal(t, tc.gasAtStart, expected[tc.frozenEnd].gas)
			if tc.frozenEnd != 0 {
				freeze(t, m, tc.frozenEnd)
			}
			require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
			if tc.liveFile {
				// An older backfill cleared the mutable receipts without writing a checkpoint.
				require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
					return tx.ClearTable(kv.TblPruningValsProg)
				}))
			}
			require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length())))
			require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
			assertHistory(t, m, expected)
		})
	}

	t.Run("saved_checkpoint", func(t *testing.T) {
		m, cfg := newNode(t, stepSize)
		require.NoError(t, m.InsertChain(chain.Slice(0, prefixBlocks)))
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			next, _, ok, err := dbstate.ReceiptBackfillProgress(tx, kv.ReceiptDomain)
			require.NoError(t, err)
			require.True(t, ok)
			require.NotZero(t, next%stepSize)
			return nil
		}))

		const pauseAt = 95
		require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length()-1)))
		live := readHistory(t, m)
		stop := errors.New("pause after replay commit")
		runWith := func(after kv.Step, f func() error) error {
			db := afterReceiptBackfillCommit{m.DB, m.DB.(dbstate.HasAgg), after, f}
			return stagedsync.SpawnCustomTrace(config(m, db), ctx, m.Log)
		}
		require.ErrorIs(t, runWith(pauseAt/stepSize, func() error { return stop }), stop)
		history := readHistory(t, m)
		require.Greater(t, len(history), pauseAt+1)
		require.Equal(t, want[:pauseAt+1], history[:pauseAt+1], "history through the checkpoint")
		require.Equal(t, live[pauseAt+1:], history[pauseAt+1:], "live history after the checkpoint")
		originalTarget := len(history) - 1
		// Advance the head during the retry. Only the step containing the
		// original target can require extra transactions to replace it safely.
		stopAt := (originalTarget + stepSize - 1) / stepSize * stepSize
		require.NoError(t, runWith(pauseAt/stepSize+1, func() error {
			require.NoError(t, m.InsertChain(chain.Slice(chain.Length()-1, chain.Length())))
			live = readHistory(t, m)
			return nil
		}))
		require.Greater(t, len(live), stopAt)
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
				next, target, _, err := dbstate.ReceiptBackfillProgress(tx, domain)
				require.NoError(t, err)
				require.EqualValues(t, stopAt, next)
				require.Equal(t, next, target)
			}
			return nil
		}))
		history = readHistory(t, m)
		require.Equal(t, want[:stopAt+1], history[:stopAt+1])
		require.Equal(t, live[stopAt+1:], history[stopAt+1:])
		require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
		assertHistory(t, m, want)
	})
}

func TestCustomTraceInvalidProduceMode(t *testing.T) {
	require := require.New(t)
	produce := stagedsync.NewProduce([]string{})

	require.False(produce.ReceiptDomain)
	require.False(produce.RCacheDomain)
	require.False(produce.LogAddr)
	require.False(produce.LogTopic)
	require.False(produce.TraceFrom)
	require.False(produce.TraceTo)

	require.Panics(func() {
		stagedsync.NewProduce([]string{"invalid_mode"})
	}, "Should panic on invalid produce mode")
}

func TestCustomTraceDomainProgressConsistency(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)
	assert := assert.New(t)
	ctx := context.Background()

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	require.NoError(m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		return kvcfg.PersistReceipts.ForceWrite(tx, true)
	}))

	allDomains := []string{
		kv.ReceiptDomain.String(),
		kv.RCacheDomain.String(),
		kv.LogAddrIdx.String(),
		kv.LogTopicIdx.String(),
		kv.TracesFromIdx.String(),
		kv.TracesToIdx.String(),
	}
	stageCfg := stagedsync.StageCustomTraceCfg(allDomains, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	err := stagedsync.StageCustomTraceReset(ctx, m.DB, stageCfg.Produce)
	require.NoError(err)

	err = stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log)
	require.NoError(err)

	err = m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		d := tx.Debug()
		assert.Greater(int(d.DomainProgress(kv.ReceiptDomain)), 0)
		assert.Greater(int(d.DomainProgress(kv.RCacheDomain)), 0)
		assert.Greater(int(d.IIProgress(kv.LogAddrIdx)), 0)
		assert.Greater(int(d.IIProgress(kv.LogTopicIdx)), 0)
		assert.Greater(int(d.IIProgress(kv.TracesFromIdx)), 0)
		assert.Greater(int(d.IIProgress(kv.TracesToIdx)), 0)

		return nil
	})
	require.NoError(err)
}

func TestCustomTraceIndexesBlockRewardRecipients(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)
	ctx := context.Background()

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	coinbaseIndexed := func() []bool {
		var indexed []bool
		require.NoError(m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			execProgress, err := stages.GetStageProgress(tx, stages.Execution)
			require.NoError(err)
			txNumsReader := m.BlockReader.TxnumReader()
			for blockNum := uint64(1); blockNum <= execProgress; blockNum++ {
				header, err := m.BlockReader.HeaderByNumber(ctx, tx, blockNum)
				require.NoError(err)
				blockEndTxNum, err := txNumsReader.Max(ctx, tx, blockNum)
				require.NoError(err)
				it, err := tx.IndexRange(kv.TracesToIdx, header.Coinbase[:], int(blockEndTxNum), int(blockEndTxNum+1), order.Asc, kv.Unlim)
				require.NoError(err)
				indexed = append(indexed, it.HasNext())
				it.Close()
			}
			return nil
		}))
		return indexed
	}

	byExec := coinbaseIndexed()
	require.NotEmpty(byExec)
	for i, ok := range byExec {
		require.True(ok, "exec must index the coinbase of block %d at its block-end txNum", i+1)
	}

	stageCfg := stagedsync.StageCustomTraceCfg([]string{kv.TracesToIdx.String()}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.NoError(stagedsync.StageCustomTraceReset(ctx, m.DB, stageCfg.Produce))
	require.NoError(stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log))

	require.Equal(byExec, coinbaseIndexed())
}

func TestCustomTraceIndexesMatchExec(t *testing.T) {
	if testing.Short() {
		t.Skip("slow test")
	}
	require := require.New(t)
	ctx := context.Background()

	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	tables := []string{
		kv.TblLogAddressKeys, kv.TblLogAddressIdx, kv.TblLogTopicsKeys, kv.TblLogTopicsIdx,
		kv.TblTracesFromKeys, kv.TblTracesFromIdx, kv.TblTracesToKeys, kv.TblTracesToIdx,
	}
	rows := func() map[string][]string {
		rows := make(map[string][]string)
		require.NoError(m.DB.View(ctx, func(tx kv.Tx) error {
			for _, table := range tables {
				if err := tx.ForEach(table, nil, func(k, v []byte) error {
					rows[table] = append(rows[table], string(k)+"/"+string(v))
					return nil
				}); err != nil {
					return err
				}
			}
			return nil
		}))
		return rows
	}

	byExec := rows()
	require.NotEmpty(byExec[kv.TblLogAddressKeys])
	require.NotEmpty(byExec[kv.TblLogTopicsKeys])

	stageCfg := stagedsync.StageCustomTraceCfg([]string{
		kv.LogAddrIdx.String(), kv.LogTopicIdx.String(), kv.TracesFromIdx.String(), kv.TracesToIdx.String(),
	}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.NoError(stagedsync.StageCustomTraceReset(ctx, m.DB, stageCfg.Produce))
	require.Empty(rows()[kv.TblLogAddressKeys])
	require.NoError(stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log))

	require.Equal(byExec, rows())
}
