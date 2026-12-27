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

package jsonrpc

import (
	"context"
	"math/big"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/filters"
)

const (
	manyLogsBlocks      = 16
	manyLogsTxsPerBlock = 40
)

// newManyLogsChain has one log per tx, enough of them for a parallel scan. The last block has none,
// so a query up to the block before it does not use the logs cached for the head.
func newManyLogsChain(t *testing.T, txsPerBlock int) (*execmoduletester.ExecModuleTester, filters.FilterCriteria) {
	t.Helper()
	require.Greater(t, manyLogsBlocks*txsPerBlock, logScanMinParallel)
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	emitter := common.Address{0xe1}
	m := execmoduletester.New(t, execmoduletester.WithKey(key), execmoduletester.WithGenesisSpec(&types.Genesis{
		Config: chain.AllProtocolChanges,
		Alloc: types.GenesisAlloc{
			crypto.PubkeyToAddress(key.PublicKey): {Balance: new(big.Int).Exp(big.NewInt(10), big.NewInt(20), nil)},
			emitter:                               {Code: common.FromHex("0x60006000a000"), Balance: new(big.Int)}, // LOG0, no data
		},
	}))
	signer := types.LatestSignerForChainID(m.ChainConfig.ChainID)
	nonce := uint64(0)
	pack, err := m.GenerateChain(manyLogsBlocks+1, func(i int, b *blockgen.BlockGen) {
		if i == manyLogsBlocks {
			return
		}
		for range txsPerBlock {
			txn, err := types.SignTx(types.NewTransaction(nonce, emitter, new(uint256.Int), 50_000, uint256.NewInt(100*common.GWei), nil), *signer, key)
			require.NoError(t, err)
			b.AddTx(txn)
			nonce++
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	return m, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(manyLogsBlocks), Addresses: []common.Address{emitter}}
}

type beginCountDB struct {
	kv.TemporalRoDB
	begins atomic.Int32
}

func (db *beginCountDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	db.begins.Add(1)
	return db.TemporalRoDB.BeginTemporalRo(ctx)
}

func requireManyLogs(t *testing.T, logs types.Logs, txsPerBlock int) {
	t.Helper()
	require.Len(t, logs, manyLogsBlocks*txsPerBlock)
	for i, l := range logs {
		require.EqualValues(t, 1+i/txsPerBlock, l.BlockNumber)
		require.EqualValues(t, i%txsPerBlock, l.TxIndex)
		require.EqualValues(t, i%txsPerBlock, l.Index)
	}
}

// TestGetLogsParallelScanKeepsOrder pins that a large result is read with a helper and is in chain order.
// It does not run in parallel: the other tests could hold every helper slot.
func TestGetLogsParallelScanKeepsOrder(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	db := &beginCountDB{TemporalRoDB: m.DB}
	logs, err := logsOf(newEthApiForTest(newBaseApiForTest(m), db, nil, nil).GetLogs(m.Ctx, crit))
	require.NoError(t, err)
	requireManyLogs(t, logs, manyLogsTxsPerBlock)
	require.Greater(t, db.begins.Load(), int32(1), "no helper opened a read tx")
}

// TestGetLogsParallelScanUnderReadTxLimit pins that a large result needs no read tx but the request's.
func TestGetLogsParallelScanUnderReadTxLimit(t *testing.T) {
	t.Parallel()
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	api := newEthApiForTest(newBaseApiForTest(m), newReadTxLimitDB(m.DB, 1), nil, nil)
	logs, err := logsOf(api.GetLogs(readTxLimitCtx(t, m.Ctx), crit))
	require.NoError(t, err)
	requireManyLogs(t, logs, manyLogsTxsPerBlock)
}

// TestGetLogsParallelScanMaxResults pins that the result cap counts the logs of all the readers.
func TestGetLogsParallelScanMaxResults(t *testing.T) {
	t.Parallel()
	for name, txsPerBlock := range map[string]int{
		"one batch":   manyLogsTxsPerBlock,
		"two batches": (logScanBatch+logScanMinParallel)/manyLogsBlocks + 1,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m, crit := newManyLogsChain(t, txsPerBlock)
			base := newBaseApiForTest(m)
			api := newEthApiForTest(base, m.DB, nil, nil)

			base.getLogsMaxResults = manyLogsBlocks*txsPerBlock - 1
			_, err := api.GetLogs(m.Ctx, crit)
			require.ErrorContains(t, err, errExceedLogResults)

			base.getLogsMaxResults++
			logs, err := logsOf(api.GetLogs(m.Ctx, crit))
			require.NoError(t, err)
			requireManyLogs(t, logs, txsPerBlock)
		})
	}
}

// TestLogChunkQueueStopsOverMaxResults pins that no chunk is read once the result is over the cap.
func TestLogChunkQueueStopsOverMaxResults(t *testing.T) {
	t.Parallel()
	m, _ := newManyLogsChain(t, manyLogsTxsPerBlock)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := newBaseApiForTest(m)
	var matches []logMatch
	for block := uint64(1); block <= manyLogsBlocks; block++ {
		first, err := api._txNumReader.Min(m.Ctx, tx, block)
		require.NoError(t, err)
		for i := range manyLogsTxsPerBlock {
			matches = append(matches, logMatch{txNum: first + 1 + uint64(i), blockNum: block, txIndex: i})
		}
	}
	s := &logScanner{api: api, tx: tx, chainConfig: m.ChainConfig, filter: types.NewLogFilter(nil, nil)}

	const alreadyFound = 100
	q := newLogChunkQueue(matches, alreadyFound, alreadyFound+logScanChunk)
	require.Greater(t, len(q.chunks), 1)
	reads := 0
	for c := q.claim(); c != nil; c = q.claim() {
		require.NoError(t, q.read(m.Ctx, s, c))
		reads++
	}
	require.Equal(t, 1, reads)
}

// TestLogScanHelperRejectsAnotherChain pins that a helper whose tx sees another chain reads nothing.
func TestLogScanHelperRejectsAnotherChain(t *testing.T) {
	t.Parallel()
	m, _ := newManyLogsChain(t, manyLogsTxsPerBlock)
	s := &logScanner{api: newBaseApiForTest(m)}
	q := newLogChunkQueue([]logMatch{{blockNum: manyLogsBlocks}}, 0, 0)
	s.help(m.Ctx, m.DB, manyLogsBlocks, common.Hash{0xff}, q)
	require.Zero(t, q.next.Load(), "the helper claimed a chunk")
}
