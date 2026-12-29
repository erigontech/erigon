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
	"errors"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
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

// newManyLogsChain has one log per tx, enough of them for a parallel scan.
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
	pack, err := m.GenerateChain(manyLogsBlocks, func(_ int, b *blockgen.BlockGen) {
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

// helperReadDB makes the request wait at its first receipt until a helper has read one, or failed to.
type helperReadDB struct {
	kv.TemporalRoDB
	helperErr  error // returned by the receipt reads of the helpers
	begins     atomic.Int32
	helperRead chan struct{}
	once       sync.Once
}

func (db *helperReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return &helperReadTx{TemporalTx: tx, db: db, ctx: ctx, helper: db.begins.Add(1) > 1}, nil
}

type helperReadTx struct {
	kv.TemporalTx
	db     *helperReadDB
	ctx    context.Context
	helper bool
}

func (tx *helperReadTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalTx.(membatchwithdb.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx *helperReadTx) HistorySeek(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if name != kv.RCacheDomain {
		return tx.TemporalTx.HistorySeek(name, k, ts)
	}
	if !tx.helper {
		select {
		case <-tx.db.helperRead:
		case <-tx.ctx.Done():
			return nil, false, tx.ctx.Err()
		}
		return tx.TemporalTx.HistorySeek(name, k, ts)
	}
	defer tx.db.once.Do(func() { close(tx.db.helperRead) })
	if tx.db.helperErr != nil {
		return nil, false, tx.db.helperErr
	}
	return tx.TemporalTx.HistorySeek(name, k, ts)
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

// Not parallel: the other tests could hold every helper slot.
func TestGetLogsParallelScanKeepsOrder(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	for name, helperErr := range map[string]error{
		"helper reads": nil,
		"helper fails": errors.New("helper read failed"),
	} {
		t.Run(name, func(t *testing.T) {
			db := &helperReadDB{TemporalRoDB: m.DB, helperErr: helperErr, helperRead: make(chan struct{})}
			api := newEthApiForTest(newBaseApiForTest(m), db, nil, nil)
			logs, err := logsOf(api.GetLogs(readTxLimitCtx(t, m.Ctx), crit))
			require.NoError(t, err)
			requireManyLogs(t, logs, manyLogsTxsPerBlock)
		})
	}
}

// Not parallel: the other tests could hold every helper slot.
func TestGetLogsParallelScanUnderReadTxLimit(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	var begins atomic.Int64
	db := &countTemporalBeginsDB{TemporalRoDB: newReadTxLimitDB(m.DB, 1), begins: &begins}
	ctx := readTxLimitCtx(t, m.Ctx)
	logs, err := logsOf(newEthApiForTest(newBaseApiForTest(m), db, nil, nil).GetLogs(ctx, crit))
	require.NoError(t, err)
	require.NoError(t, ctx.Err(), "a helper waited for a read tx")
	requireManyLogs(t, logs, manyLogsTxsPerBlock)
	require.Greater(t, begins.Load(), int64(1), "no helper asked for a read tx")
}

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
	require.NoError(t, q.drain(m.Ctx, s))
	require.EqualValues(t, 1, q.next.Load())

	s.maxResults = 1
	q = newLogChunkQueue(matches, 0, s.maxResults)
	require.ErrorContains(t, q.drain(m.Ctx, s), errExceedLogResults)
	require.Nil(t, q.claim(), "a chunk over the cap by itself does not stop the other readers")
}

func TestLogScanHelperRejectsAnotherChain(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	s := &logScanner{api: newBaseApiForTest(m)}
	q := newLogChunkQueue([]logMatch{{blockNum: 1}}, 0, 0)
	s.help(m.Ctx, m.DB, 1, common.Hash{0xff}, q)
	require.Zero(t, q.next.Load(), "the helper claimed a chunk")
}
