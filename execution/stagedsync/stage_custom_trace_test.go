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
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/kvcfg"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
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
