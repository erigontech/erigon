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
	"math"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/membatchwithdb"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/rawdb"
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
	if name == kv.RCacheDomain {
		if err := tx.beforeReceipt(); err != nil {
			return nil, false, err
		}
	}
	return tx.TemporalTx.HistorySeek(name, k, ts)
}

// GetAsOf is how a receipt that is not read from the receipt cache starts its re-execution.
func (tx *helperReadTx) GetAsOf(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if err := tx.beforeReceipt(); err != nil {
		return nil, false, err
	}
	return tx.TemporalTx.GetAsOf(name, k, ts)
}

func (tx *helperReadTx) beforeReceipt() error {
	if tx.helper {
		tx.db.once.Do(func() { close(tx.db.helperRead) })
		return tx.db.helperErr
	}
	select {
	case <-tx.db.helperRead:
		return nil
	case <-tx.ctx.Done():
		return tx.ctx.Err()
	}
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
			select {
			case <-db.helperRead:
			default:
				require.Fail(t, "no helper read a receipt")
			}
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

	s.maxResults = 1000
	matches[20].txNum, matches[20].txIndex = math.MaxInt64, manyLogsTxsPerBlock // no such transaction, so its read fails
	q = newLogChunkQueue(matches, s.maxResults-10, s.maxResults)
	require.ErrorContains(t, q.drain(m.Ctx, s), errExceedLogResults, "the chunk goes over the cap before the failed read")
}

func TestLogScanHelperRejectsAnotherChain(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	s := &logScanner{api: newBaseApiForTest(m)}
	q := newLogChunkQueue([]logMatch{{blockNum: 1}}, 0, 0)
	s.help(m.Ctx, m.DB, 1, common.Hash{0xff}, q)
	require.Zero(t, q.next.Load(), "the helper claimed a chunk")
}

func TestGetLogsMissingHeaderOfEmptyBlock(t *testing.T) {
	t.Parallel()
	m := execmoduletester.New(t)
	pack, err := m.GenerateChain(4, func(int, *blockgen.BlockGen) {})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(pack))
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error { return rawdb.TruncateCanonicalHash(tx, 3, false) }))
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = newBaseApiForTest(m).getLogsV3(m.Ctx, nil, tx, 1, 4, filters.FilterCriteria{}, 0, 0)
	require.EqualError(t, err, "header not found: 3")
}

// logIndexTx counts the matches read from the log index, and fails the one at failAt.
type logIndexTx struct {
	kv.TemporalTx
	failAt    int
	read      int
	onReceipt func()
}

var errLogIndex = errors.New("index read failed")

func (tx *logIndexTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalTx.(membatchwithdb.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx *logIndexTx) IndexJoin(q kv.IndexQuery) (stream.U64, error) {
	it, err := tx.TemporalTx.IndexJoin(q)
	return &logIndexStream{U64: it, tx: tx}, err
}

func (tx *logIndexTx) HistorySeek(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if name == kv.RCacheDomain && tx.onReceipt != nil {
		tx.onReceipt()
	}
	return tx.TemporalTx.HistorySeek(name, k, ts)
}

type logIndexStream struct {
	stream.U64
	tx *logIndexTx
}

func (s *logIndexStream) Next() (uint64, error) {
	if s.tx.read++; s.tx.read == s.tx.failAt {
		return 0, errLogIndex
	}
	return s.U64.Next()
}

func TestGetLogsReadsMatchesBeforeIndexError(t *testing.T) {
	t.Parallel()
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = newBaseApiForTest(m).getLogsV3(m.Ctx, nil, &logIndexTx{TemporalTx: tx, failAt: 10}, 1, manyLogsBlocks, crit, 0, 5)
	require.ErrorContains(t, err, errExceedLogResults)
	_, err = newBaseApiForTest(m).getLogsV3(m.Ctx, nil, &logIndexTx{TemporalTx: tx, failAt: 10}, 1, manyLogsBlocks, crit, 0, 0)
	require.ErrorIs(t, err, errLogIndex)
}

func TestGetLogsRemoteReadsEachMatchAtOnce(t *testing.T) {
	t.Parallel()
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	api := newBaseApiForTest(m)
	api.remoteBlocks = true
	var readAtReceipt, want []int
	hooked := &logIndexTx{TemporalTx: tx}
	hooked.onReceipt = func() { readAtReceipt = append(readAtReceipt, hooked.read) }
	logs, err := api.getLogsV3(m.Ctx, m.DB, hooked, 1, manyLogsBlocks, crit, 0, 0)
	require.NoError(t, err)
	requireManyLogs(t, logs, manyLogsTxsPerBlock)
	for i := range logs {
		want = append(want, i+1)
	}
	require.Equal(t, want, slices.Compact(readAtReceipt), "the index moved on before the receipt was read")
}
