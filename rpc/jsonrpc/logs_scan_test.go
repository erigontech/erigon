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
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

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
	m, crit, generate := newManyLogsGenerator(t, txsPerBlock)
	require.NoError(t, m.InsertChain(generate(manyLogsBlocks)))
	return m, crit
}

// newManyLogsGenerator also returns the generator of the chain. Chains that share a number of blocks fork after it.
func newManyLogsGenerator(t *testing.T, txsPerBlock int) (*execmoduletester.ExecModuleTester, filters.FilterCriteria, func(shared int) *blockgen.ChainPack) {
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
	generate := func(shared int) *blockgen.ChainPack {
		nonce := uint64(0)
		pack, err := m.GenerateChain(manyLogsBlocks, func(i int, b *blockgen.BlockGen) {
			if i >= shared {
				b.SetCoinbase(common.Address{0xfe})
			}
			for range txsPerBlock {
				txn, err := types.SignTx(types.NewTransaction(nonce, emitter, new(uint256.Int), 50_000, uint256.NewInt(100*common.GWei), nil), *signer, key)
				require.NoError(t, err)
				b.AddTx(txn)
				nonce++
			}
		})
		require.NoError(t, err)
		return pack
	}
	return m, filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(manyLogsBlocks), Addresses: []common.Address{emitter}}, generate
}

// withLogScanSlots lets one request have n helpers on any machine. At the end every slot must be free again. Tests that
// use it are not parallel.
func withLogScanSlots(t *testing.T, n int64) {
	prev, slots := logScanSlots, semaphore.NewWeighted(n)
	logScanSlots = slots
	t.Cleanup(func() {
		logScanSlots = prev
		require.True(t, slots.TryAcquire(n), "a helper kept its slot")
	})
}

// scanReadDB calls its hooks for every read tx. Its number tells whose it is: 1 is the request, the others are helpers.
type scanReadDB struct {
	kv.TemporalRoDB
	begins        atomic.Int32
	beforeBegin   func(txNumber int32)
	beforeReceipt func(ctx context.Context, txNumber int32) error
	afterRollback func(txNumber int32)
}

func (db *scanReadDB) BeginTemporalRo(ctx context.Context) (kv.TemporalTx, error) {
	number := db.begins.Add(1)
	if db.beforeBegin != nil {
		db.beforeBegin(number)
	}
	tx, err := db.TemporalRoDB.BeginTemporalRo(ctx) //nolint:gocritic
	if err != nil {
		return nil, err
	}
	return &scanReadTx{TemporalTx: tx, db: db, ctx: ctx, number: number}, nil
}

type scanReadTx struct {
	kv.TemporalTx
	db     *scanReadDB
	ctx    context.Context
	number int32
}

func (tx *scanReadTx) Rollback() {
	tx.TemporalTx.Rollback()
	if tx.db.afterRollback != nil {
		tx.db.afterRollback(tx.number)
	}
}

func (tx *scanReadTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalTx.(membatchwithdb.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx *scanReadTx) HistorySeek(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if name == kv.RCacheDomain {
		if err := tx.db.beforeReceipt(tx.ctx, tx.number); err != nil {
			return nil, false, err
		}
	}
	return tx.TemporalTx.HistorySeek(name, k, ts)
}

// GetAsOf is how a receipt that is not read from the receipt cache starts its re-execution.
func (tx *scanReadTx) GetAsOf(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if err := tx.db.beforeReceipt(tx.ctx, tx.number); err != nil {
		return nil, false, err
	}
	return tx.TemporalTx.GetAsOf(name, k, ts)
}

func waitFor(ctx context.Context, events ...<-chan struct{}) error {
	for _, event := range events {
		select {
		case <-event:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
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

func TestGetLogsParallelScanKeepsOrder(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	for name, helperRead := range map[string]func() error{
		"helper reads":  func() error { return nil },
		"helper fails":  func() error { return errors.New("helper read failed") },
		"helper panics": func() error { panic("test crash") },
	} {
		t.Run(name, func(t *testing.T) {
			withLogScanSlots(t, logScanHelpers)
			helped := make(chan struct{})
			markHelped := sync.OnceFunc(func() { close(helped) })
			db := &scanReadDB{TemporalRoDB: m.DB, beforeReceipt: func(ctx context.Context, txNumber int32) error {
				if txNumber == 1 {
					return waitFor(ctx, helped)
				}
				markHelped()
				return helperRead()
			}}
			ctx := readTxLimitCtx(t, m.Ctx)
			logs, err := logsOf(newEthApiForTest(newBaseApiForTest(m), db, nil, nil).GetLogs(ctx, crit))
			require.NoError(t, err)
			requireManyLogs(t, logs, manyLogsTxsPerBlock)
			require.NoError(t, waitFor(ctx, helped), "no helper read a receipt")
		})
	}
}

// The logs must come from the chain the request sees, also when the helpers see another one.
func TestGetLogsParallelScanDuringReorg(t *testing.T) {
	m, crit, generate := newManyLogsGenerator(t, manyLogsTxsPerBlock)
	requested, replacement := generate(manyLogsBlocks), generate(manyLogsBlocks/2)
	require.NoError(t, m.InsertChain(requested))
	withLogScanSlots(t, logScanHelpers)
	var gone atomic.Int32
	helpersGone := make(chan struct{})
	reorg := sync.OnceFunc(func() { assert.NoError(t, m.InsertChain(replacement)) })
	db := &scanReadDB{
		TemporalRoDB: m.DB,
		beforeBegin: func(txNumber int32) {
			if txNumber > 1 {
				reorg()
			}
		},
		beforeReceipt: func(ctx context.Context, txNumber int32) error {
			if txNumber == 1 {
				return waitFor(ctx, helpersGone)
			}
			return nil
		},
		afterRollback: func(txNumber int32) {
			if txNumber > 1 && gone.Add(1) == logScanHelpers {
				close(helpersGone)
			}
		},
	}
	logs, err := logsOf(newEthApiForTest(newBaseApiForTest(m), db, nil, nil).GetLogs(readTxLimitCtx(t, m.Ctx), crit))
	require.NoError(t, err)
	requireManyLogs(t, logs, manyLogsTxsPerBlock)
	for _, l := range logs {
		require.Equal(t, requested.Blocks[l.BlockNumber-1].Hash(), l.BlockHash, "block %d", l.BlockNumber)
	}
}

// A request that passes the limit must not wait for a helper that is still inside a chunk.
func TestGetLogsOverMaxResultsStopsTheHelpers(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	withLogScanSlots(t, 2)
	requestReads, helperStuck, helperDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	markRequestReads := sync.OnceFunc(func() { close(requestReads) })
	var stuck atomic.Int32
	db := &scanReadDB{
		TemporalRoDB: m.DB,
		beforeReceipt: func(ctx context.Context, txNumber int32) error {
			if txNumber == 1 {
				markRequestReads()
				return waitFor(ctx, helperStuck, helperDone)
			}
			if stuck.CompareAndSwap(0, txNumber) {
				close(helperStuck)
			}
			if stuck.Load() == txNumber {
				<-ctx.Done()
				return ctx.Err()
			}
			return waitFor(ctx, requestReads)
		},
		afterRollback: func(txNumber int32) {
			if txNumber > 1 && txNumber != stuck.Load() {
				close(helperDone)
			}
		},
	}
	base := newBaseApiForTest(m)
	base.getLogsMaxResults = 400 // more than two chunks have, less than three have
	ctx := readTxLimitCtx(t, m.Ctx)
	_, err := newEthApiForTest(base, db, nil, nil).GetLogs(ctx, crit)
	require.ErrorContains(t, err, errExceedLogResults)
	require.NoError(t, ctx.Err(), "the request waited for the helper")
}

// A helper that passes the limit must cancel the others, since the request may already wait for them.
func TestGetLogsHelperOverMaxResultsStopsTheOthers(t *testing.T) {
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	withLogScanSlots(t, 2)
	synctest.Test(t, func(t *testing.T) {
		stuckReads, lastReads := make(chan struct{}), make(chan struct{})
		markStuckReads := sync.OnceFunc(func() { close(stuckReads) })
		markLastReads := sync.OnceFunc(func() { close(lastReads) })
		db := &scanReadDB{TemporalRoDB: m.DB, beforeReceipt: func(ctx context.Context, txNumber int32) error {
			switch txNumber {
			case 1:
				return waitFor(ctx, stuckReads, lastReads)
			case 2:
				markStuckReads()
				<-ctx.Done()
				return ctx.Err()
			default:
				markLastReads()
				synctest.Wait()
				return nil
			}
		}}
		base := newBaseApiForTest(m)
		base.getLogsMaxResults = 400 // more than two chunks have, less than three have
		ctx := readTxLimitCtx(t, t.Context())
		_, err := newEthApiForTest(base, db, nil, nil).GetLogs(ctx, crit)
		require.ErrorContains(t, err, errExceedLogResults)
		require.NoError(t, ctx.Err(), "the request waited for the helper")
	})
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

// logIndexTx counts the matches read from the log index, and fails the one at failAt. It also fails
// the read of the canonical hash of block failCanonical.
type logIndexTx struct {
	kv.TemporalTx
	failAt        int
	read          int
	failCanonical uint64
	onReceipt     func()
}

var (
	errLogIndex      = errors.New("index read failed")
	errCanonicalHash = errors.New("canonical hash read failed")
)

func (tx *logIndexTx) BlockFilesRoTx() *blocksnapshots.View {
	return tx.TemporalTx.(membatchwithdb.HasBlockFilesRoTx).BlockFilesRoTx()
}

func (tx *logIndexTx) GetOne(table string, k []byte) ([]byte, error) {
	if table == kv.HeaderCanonical && tx.failCanonical != 0 && binary.BigEndian.Uint64(k) == tx.failCanonical {
		return nil, errCanonicalHash
	}
	return tx.TemporalTx.GetOne(table, k)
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

// GetAsOf is how a receipt that is not read from the receipt cache starts its re-execution.
func (tx *logIndexTx) GetAsOf(name kv.Domain, k []byte, ts uint64) ([]byte, bool, error) {
	if tx.onReceipt != nil {
		tx.onReceipt()
	}
	return tx.TemporalTx.GetAsOf(name, k, ts)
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

func TestGetLogsParallelScanReadsReceiptsBeforeTheLastHeader(t *testing.T) {
	t.Parallel()
	m, crit := newManyLogsChain(t, manyLogsTxsPerBlock)
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	failing := &logIndexTx{TemporalTx: tx, failCanonical: manyLogsBlocks}
	_, err = newBaseApiForTest(m).getLogsV3(m.Ctx, m.DB, failing, 1, manyLogsBlocks, crit, 0, 5)
	require.ErrorContains(t, err, errExceedLogResults)
	_, err = newBaseApiForTest(m).getLogsV3(m.Ctx, m.DB, failing, 1, manyLogsBlocks, crit, 0, 0)
	require.ErrorIs(t, err, errCanonicalHash)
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
