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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	dbstate "github.com/erigontech/erigon/db/state"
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
	next, err := dbstate.AggTx(tx).BeginReceiptBackfill(tx, kv.ReceiptDomain, target)
	require.NoError(t, err)
	_, err = dbstate.AdvanceReceiptBackfill(tx, kv.ReceiptDomain, next, target)
	require.NoError(t, err)
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(tx), 1, 21_000, 0, 4))
	require.NoError(t, doms.Commit(ctx, tx))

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
