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
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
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
	require.NoError(stageCfg.RecoverReceiptHistory(ctx, m.Log))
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
	require.NoError(stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log))
}

func TestCustomTracePublishesFilesAfterCompletedReplay(t *testing.T) {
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
	batch, err := dbstate.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, target, dbstate.ReceiptReplayOffline)
	require.NoError(t, err)
	require.NoError(t, batch.Replace(ctx, target, target))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(batch.Reader(tx)), 1, 21_000, 0, 4))
	require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx) }))

	require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, log.New()))
	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		// Block 2 ends at transaction 8. Only the first two four-transaction steps can be published.
		require.Equal(t, uint64(8), tx.Debug().TxNumsInFiles(kv.ReceiptDomain))
		value, found, _, _, err := tx.Debug().GetLatestFromFiles(kv.ReceiptDomain, rawtemporaldb.LogIndexAfterTxKey, 8)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, []byte{1}, value)
		return nil
	}))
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

type receiptReplayBlocks struct {
	dbservices.FullBlockReader
	replace func(*types.Block) *types.Block
}

func (r receiptReplayBlocks) BlockByNumber(ctx context.Context, tx kv.Tx, n uint64) (*types.Block, error) {
	b, err := r.FullBlockReader.BlockByNumber(ctx, tx, n)
	if err != nil || b == nil {
		return b, err
	}
	return r.replace(b), nil
}

func TestCustomTraceResumesReceiptHistory(t *testing.T) {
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
	legacyNode := func(t *testing.T) (*execmoduletester.ExecModuleTester, stagedsync.CustomTraceCfg, uint64) {
		t.Helper()
		m, cfg := newNode(t, stepSize)
		settings := fmt.Sprintf("step_size = %d\nsteps_in_frozen_file = 256\n", stepSize)
		require.NoError(t, os.WriteFile(filepath.Join(m.Dirs.Snap, dbstate.ERIGONDB_SETTINGS_FILE), []byte(settings), 0o644))
		require.NoError(t, m.InsertChain(chain.Slice(0, prefixBlocks)))
		var liveStart uint64
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			last, err := m.BlockReader.TxnumReader().Max(ctx, tx, uint64(prefixBlocks))
			liveStart = last + 1
			return err
		}))
		frozenEnd := liveStart - liveStart%stepSize
		require.Greater(t, liveStart, frozenEnd)
		freeze(t, m, frozenEnd)

		// Older nodes published these files without recording receipt producer ranges.
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return tx.ClearTable(kv.TblPruningValsProg)
		}))
		return m, cfg, liveStart
	}
	assertCheckpoint := func(t *testing.T, m *execmoduletester.ExecModuleTester, end uint64) {
		t.Helper()
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			for _, d := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
				next, target, ok, err := dbstate.ReceiptBackfillProgress(tx, d)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, end, next, "%s checkpoint", d)
				require.Equal(t, next, target)
			}
			return nil
		}))
	}
	t.Run("upgrade_before_live_execution", func(t *testing.T) {
		m, cfg, liveStart := legacyNode(t)
		live := readHistory(t, m)
		// An interrupted legacy backfill left the published files intact but
		// cleared receipt rows above them without saving a checkpoint.
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.TblPruningValsProg) }))
		require.NotEqual(t, live, readHistory(t, m))
		m.ExecModule.Start(ctx, nil, cfg)
		assertHistory(t, m, live)
		assertCheckpoint(t, m, liveStart)
		require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length())))
		freeze(t, m, (liveStart/stepSize+1)*stepSize)
	})
	t.Run("upgrade_with_empty_live_blocks", func(t *testing.T) {
		ref, _, _ := legacyNode(t)
		empty, err := ref.GenerateChainFrom(chain.Blocks[prefixBlocks-1], 4, nil)
		require.NoError(t, err)
		for _, block := range empty.Blocks {
			require.Empty(t, block.Transactions())
		}
		require.NoError(t, ref.InsertChain(empty))
		expected := readHistory(t, ref)

		m, cfg, _ := legacyNode(t)
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.TblPruningValsProg) }))
		require.NoError(t, m.InsertChain(empty))
		require.NotEqual(t, expected, readHistory(t, m))

		m.ExecModule.Start(ctx, nil, cfg)
		end := uint64(len(expected) - 1)
		freeze(t, m, end-end%stepSize)
		m.ExecModule.Start(ctx, nil, cfg)
		assertHistory(t, m, expected)
	})
	t.Run("upgrade_mid_step", func(t *testing.T) {
		m, cfg, liveStart := legacyNode(t)
		require.NoError(t, m.InsertChain(chain.Slice(prefixBlocks, chain.Length())))
		live := readHistory(t, m)
		for _, tc := range []struct {
			wantErr string
			replace func(*types.Block) *types.Block
		}{
			{"nil block", func(*types.Block) *types.Block { return nil }},
			{"receipt root", func(b *types.Block) *types.Block {
				header := b.Header()
				header.ReceiptHash[0] ^= 1
				return b.WithSeal(header)
			}},
		} {
			badInput := cfg
			args := *cfg.ExecArgs
			args.BlockReader = receiptReplayBlocks{args.BlockReader, tc.replace}
			badInput.ExecArgs = &args
			replayCtx, cancel := context.WithTimeout(ctx, time.Minute)
			err := badInput.RecoverReceiptHistory(replayCtx, m.Log)
			ctxErr := replayCtx.Err()
			cancel()
			require.NoError(t, ctxErr)
			require.ErrorContains(t, err, tc.wantErr)
			assertHistory(t, m, live)
		}

		m.ExecModule.Start(ctx, nil, cfg)
		end := (liveStart/stepSize + 1) * stepSize
		freeze(t, m, end)
		assertHistory(t, m, live)
		assertCheckpoint(t, m, end)
		require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			require.Equal(t, end, tx.Debug().TxNumsInFiles(kv.AccountsDomain))
			return nil
		}))
	})
	want := reference(t, 0)
	t.Run("startup_resumes_manual_backfill", func(t *testing.T) {
		m, cfg := newNode(t, stepSize)
		require.NoError(t, m.InsertChain(chain))
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		stop := errors.New("stop after first receipt checkpoint")
		db := afterReceiptBackfillCommit{m.DB, m.DB.(dbstate.HasAgg), 1, func() error { return stop }}
		require.ErrorIs(t, stagedsync.SpawnCustomTrace(config(m, db), ctx, m.Log), stop)

		m.ExecModule.Start(ctx, nil, cfg)
		assertCheckpoint(t, m, uint64(len(want)-1))
		assertHistory(t, m, want)
	})
	t.Run("manual_backfill_resumes_startup", func(t *testing.T) {
		m, cfg := newNode(t, stepSize)
		require.NoError(t, m.InsertChain(chain))
		expected := readHistory(t, m)
		require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { return tx.ClearTable(kv.TblPruningValsProg) }))

		interrupted := cfg
		args := *cfg.ExecArgs
		args.BlockReader = receiptReplayBlocks{args.BlockReader, func(b *types.Block) *types.Block {
			if b.NumberU64() == 3 {
				return nil
			}
			return b
		}}
		interrupted.ExecArgs = &args
		require.ErrorContains(t, interrupted.RecoverReceiptHistory(ctx, m.Log), "nil block 3")
		require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) error {
			next, target, _, err := dbstate.ReceiptBackfillProgress(tx, kv.ReceiptDomain)
			require.Positive(t, next)
			require.Less(t, next, target)
			return err
		}))

		require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
		assertHistory(t, m, expected)
	})
	for _, tc := range []struct {
		name                  string
		frozenEnd, gasAtStart uint64
		liveFile              bool
	}{
		{name: "genesis"},
		{name: "between_transfers", frozenEnd: 20, gasAtStart: 42_000},
		{name: "block_start", frozenEnd: 5},
		{name: "live_file", frozenEnd: 5, gasAtStart: 21_000, liveFile: true},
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
		require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			from, end, err := dbstate.ReceiptReplayRange(tx, kv.ReceiptDomain, uint64(originalTarget))
			require.NoError(t, err)
			require.EqualValues(t, pauseAt, from)
			require.EqualValues(t, originalTarget, end, "the saved target still applies after replay reaches live coverage")
			return nil
		}))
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
