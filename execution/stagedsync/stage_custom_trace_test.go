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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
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

	err = stagedsync.SpawnCustomTrace(stageCfg, ctx, m.Log)
	require.NoError(err)

	err = m.DB.ViewTemporal(ctx, func(rtx kv.TemporalTx) error {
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

// The backfill producer answers the range it is asked for, not only "from where
// my outputs already reach to the head". A refill is a hole below the tip,
// which progress-to-head cannot express.
func TestCustomTraceProducesTheRangeItIsAsked(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	ctx := context.Background()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	cfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))

	require.NoError(t, stagedsync.ProduceCustomTraceRange(ctx, cfg, 1, 6, m.Log))

	progressOf := func() (progress uint64) {
		require.NoError(t, m.DB.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
			progress = tx.Debug().DomainProgress(kv.ReceiptDomain)
			return nil
		}))
		return progress
	}
	asked := progressOf()
	require.Greater(t, asked, uint64(0), "the asked range was produced")

	require.NoError(t, stagedsync.SpawnCustomTrace(cfg, ctx, m.Log))
	require.Greater(t, progressOf(), asked, "and it stopped short of the head")
}

// A caller that did not choose the list - an unwind naming the types it cut -
// may name types this producer does not make. It takes the ones it can and
// leaves the rest, rather than panicking in the caller's goroutine.
func TestProducibleTypesTakesWhatItCanMake(t *testing.T) {
	t.Parallel()
	require.Equal(t, []string{"receipt", "rcache"},
		stagedsync.ProducibleTypes([]string{"receipt", "accounts", "rcache", "commitment"}))
	require.Empty(t, stagedsync.ProducibleTypes([]string{"accounts"}))
}

// Where the files end is not where a refill starts: a hole below that end has
// no file and the end is above it, so building from the end alone leaves the
// run's output in the DB and never on disk.
func TestTheBuildCoversTheHoleAndNotTheFilesAboveIt(t *testing.T) {
	t.Parallel()
	const stepSize = 100

	// A refill of steps 20-30 while files reach step 40.
	require.Equal(t, kv.Step(20),
		stagedsync.BuildFromStep(kv.Step(40), 20*stepSize, stepSize),
		"the build starts at the hole")

	// The stage resumes above where files end, which is where it has always
	// started: the step holding data no file covers yet.
	require.Equal(t, kv.Step(40),
		stagedsync.BuildFromStep(kv.Step(40), 55*stepSize, stepSize),
		"and otherwise at the first step not in files")
}

// A replay reads the state as of each transaction's own position, and a history
// read that finds no record answers from the latest state rather than failing.
// So a range with no state history behind it has to be refused before the run:
// left to itself it produces values for a state it never saw.
func TestARangeWithNoStateHistoryIsRefused(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	cfg := stagedsync.StageCustomTraceCfg([]string{"receipt"}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.NoError(t, stagedsync.StageCustomTraceReset(ctx, m.DB, cfg.Produce))

	var head uint64
	require.NoError(t, m.DB.View(ctx, func(tx kv.Tx) (err error) {
		head, err = stages.GetStageProgress(tx, stages.Execution)
		return err
	}))
	err := stagedsync.ProduceCustomTraceRange(ctx, cfg, head+10, head+20, m.Log)
	require.ErrorIs(t, err, state.ErrPruned, "a range the node has no history for is refused, not replayed")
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

func TestCustomTraceRCacheWithoutPersistedReceiptsReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		return kvcfg.PersistReceipts.ForceWrite(tx, false)
	}))

	stageCfg := stagedsync.StageCustomTraceCfg([]string{kv.RCacheDomain.String()}, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.ErrorContains(t, stagedsync.SpawnCustomTrace(stageCfg, m.Ctx, m.Log), "--prune.include-receipts")
}

func TestCustomTraceWithoutBlockForProgressReturnsError(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)

	// With nothing to produce, the start txnum is past every block.
	stageCfg := stagedsync.StageCustomTraceCfg(nil, m.DB, m.Dirs, m.BlockReader, m.ChainConfig, m.Engine, m.Cfg().Genesis, m.Cfg().Sync)
	require.Error(t, stagedsync.SpawnCustomTrace(stageCfg, m.Ctx, m.Log))
}
