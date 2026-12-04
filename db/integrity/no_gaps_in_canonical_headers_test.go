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

package integrity

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

// everyMarkerMissing answers as a datadir whose canonical markers are all absent, which is the
// shape this check exists to find. Only the three methods the check calls are implemented.
type everyMarkerMissing struct {
	dbservices.FullBlockReader
}

func (everyMarkerMissing) Integrity(context.Context, kv.Getter) error { return nil }
func (everyMarkerMissing) FrozenBlocks() uint64                       { return 0 }
func (everyMarkerMissing) CanonicalHash(context.Context, kv.Getter, uint64) (common.Hash, bool, error) {
	return common.Hash{}, false, nil
}

// A reported gap leaves no hash to read the header with, so the check has to move to the next block
// rather than fall through and read one. Falling through reports the same gap again.
func TestNoGapsInCanonicalHeadersSurvivesReportedGaps(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Headers, 5)
	}))

	err := NoGapsInCanonicalHeaders(ctx, db, everyMarkerMissing{}, false)

	require.Error(t, err, "a run that reported gaps must not come back clean")
	require.Contains(t, err.Error(), string(HeaderNoGaps))
	require.ErrorContains(t, err, "found 4 problem(s)")
}

func TestNoGapsInCanonicalHeadersFailFastStopsAtTheFirstGap(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Headers, 5)
	}))

	err := NoGapsInCanonicalHeaders(ctx, db, everyMarkerMissing{}, true)

	require.ErrorContains(t, err, "canonical marker not found: 1")
}

type cancelOnRead struct {
	everyMarkerMissing
	cancel context.CancelFunc
}

func (r cancelOnRead) CanonicalHash(ctx context.Context, tx kv.Getter, n uint64) (common.Hash, bool, error) {
	r.cancel()
	return r.everyMarkerMissing.CanonicalHash(ctx, tx, n)
}

type segmentsMax struct {
	dbservices.BlockSnapshots
	max uint64
}

func (s segmentsMax) SegmentsMax() uint64 { return s.max }

func (r cancelOnRead) Snapshots() dbservices.BlockSnapshots { return segmentsMax{max: 30_000} }
func (r cancelOnRead) BlockByNumber(context.Context, kv.Tx, uint64) (*types.Block, error) {
	r.cancel()
	return nil, nil
}

// A check stopped by its budget still has to return the problems it found before the deadline.
func TestIntegrityChecksKeepProblemsOnCancel(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Headers, 5)
	}))

	ctx, cancel := context.WithCancel(t.Context())
	err := NoGapsInCanonicalHeaders(ctx, db, cancelOnRead{cancel: cancel}, false)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrIntegrity)

	ctx, cancel = context.WithCancel(t.Context())
	err = SnapBlocksRead(ctx, db, cancelOnRead{cancel: cancel}, 0, 0, false)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrIntegrity)
}

type dbCanonicalBlocks struct {
	dbservices.FullBlockReader
	integrity error
}

func (r dbCanonicalBlocks) Integrity(context.Context, kv.Getter) error { return r.integrity }
func (dbCanonicalBlocks) FrozenBlocks() uint64                         { return 0 }
func (dbCanonicalBlocks) CanonicalHash(_ context.Context, tx kv.Getter, n uint64) (common.Hash, bool, error) {
	hash, err := rawdb.ReadCanonicalHash(tx, n)
	return hash, hash != (common.Hash{}), err
}

var errNoGapsRead = errors.New("read failed")

func legacyTxn(nonce uint64) types.Transaction {
	return types.NewTransaction(nonce, common.Address{2}, uint256.NewInt(1), 21_000, uint256.NewInt(common.GWei), nil)
}

func blobTxn(nonce uint64) types.Transaction {
	to := common.Address{2}
	return &types.BlobTx{
		DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: nonce, To: &to, GasLimit: 21_000},
			ChainID:  *chain.AllProtocolChanges.ChainID,
			FeeCap:   *uint256.NewInt(common.GWei),
			TipCap:   *uint256.NewInt(1),
		},
		MaxFeePerBlobGas:    *uint256.NewInt(1),
		BlobVersionedHashes: []common.Hash{{1}},
	}
}

func storeNoGapsChain(t *testing.T, blocks, txnsPerBlock int, newTxn func(nonce uint64) types.Transaction, wrapped bool) (kv.RwDB, []common.Hash, []types.BaseTxnID) {
	t.Helper()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer := types.LatestSigner(chain.AllProtocolChanges)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	hashes := make([]common.Hash, blocks+1)
	bases := make([]types.BaseTxnID, blocks+1)
	var nonce uint64
	for n := 1; n <= blocks; n++ {
		txns := make(types.Transactions, txnsPerBlock)
		raw := make([][]byte, txnsPerBlock)
		senders := make([]common.Address, txnsPerBlock)
		for i := range txns {
			txns[i], err = types.SignTx(newTxn(nonce), *signer, key)
			require.NoError(t, err)
			nonce++
			var buf bytes.Buffer
			require.NoError(t, txns[i].MarshalBinary(&buf))
			raw[i] = buf.Bytes()
			senders[i] = crypto.PubkeyToAddress(key.PublicKey)
		}
		header := &types.Header{Number: *uint256.NewInt(uint64(n)), TxHash: types.DeriveSha(txns)}
		hashes[n] = header.Hash()
		require.NoError(t, rawdb.WriteHeader(tx, header))
		require.NoError(t, rawdb.WriteCanonicalHash(tx, hashes[n], uint64(n)))
		if wrapped {
			require.NoError(t, rawdb.WriteBody(tx, hashes[n], uint64(n), &types.Body{Transactions: txns}))
		} else {
			_, err = rawdb.WriteRawBody(tx, hashes[n], uint64(n), &types.RawBody{Transactions: raw})
			require.NoError(t, err)
		}
		require.NoError(t, rawdb.WriteSenders(tx, hashes[n], uint64(n), senders))
		body, err := rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(uint64(n), hashes[n]))
		require.NoError(t, err)
		bases[n] = body.BaseTxnID
	}
	require.NoError(t, stages.SaveStageProgress(tx, stages.Headers, uint64(blocks)))
	require.NoError(t, tx.Commit())
	return db, hashes, bases
}

func TestNoGapsInCanonicalHeadersAcceptsMatchingBodies(t *testing.T) {
	for name, tc := range map[string]struct {
		txns    int
		newTxn  func(nonce uint64) types.Transaction
		wrapped bool
	}{
		"three txns":                        {3, legacyTxn, false},
		"no txns":                           {0, legacyTxn, false},
		"blob txns stored without sidecars": {2, blobTxn, false},
		"blob txns stored RLP-wrapped":      {2, blobTxn, true},
	} {
		t.Run(name, func(t *testing.T) {
			db, hashes, _ := storeNoGapsChain(t, 3, tc.txns, tc.newTxn, tc.wrapped)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := tx.Put(kv.Senders, dbutils.BlockBodyKey(1, hashes[1]), []byte{}); err != nil {
					return err
				}
				return tx.Delete(kv.Senders, dbutils.BlockBodyKey(2, hashes[2]))
			}))

			require.NoError(t, NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, true))
		})
	}
}

func moveTxnRow(tx kv.RwTx, from, to []byte) error {
	v, err := tx.GetOne(kv.EthTx, from)
	if err != nil {
		return err
	}
	if err := tx.Put(kv.EthTx, to, bytes.Clone(v)); err != nil {
		return err
	}
	return tx.Delete(kv.EthTx, from)
}

type reportLog struct {
	mu   sync.Mutex
	msgs []string
}

func (l *reportLog) Log(r *log.Record) error {
	if r.Lvl == log.LvlError {
		l.mu.Lock()
		l.msgs = append(l.msgs, r.Msg)
		l.mu.Unlock()
	}
	return nil
}

func (*reportLog) Enabled(context.Context, log.Lvl) bool { return true }

func captureReports(t *testing.T) *reportLog {
	t.Helper()
	prev := log.Root().GetHandler()
	l := &reportLog{}
	log.Root().SetHandler(l)
	t.Cleanup(func() { log.Root().SetHandler(prev) })
	return l
}

func TestNoGapsInCanonicalHeadersReportsBlockProblems(t *testing.T) {
	for name, tc := range map[string]struct {
		damage  func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error
		reports []string
	}{
		"missing row": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[1].At(1)))
		}, []string{"txns 2..2 not found: 1"}},
		"row under the next id": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return moveTxnRow(tx, hexutil.EncodeTs(bases[1].At(2)), hexutil.EncodeTs(bases[1].At(3)))
		}, []string{"txns 3..3 not found: 1"}},
		"surplus row under a longer key": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Put(kv.EthTx, append(hexutil.EncodeTs(bases[1].At(1)), 0), []byte{1})
		}, []string{"txn key 000000000000000200 is not 8 bytes: 1"}},
		"surplus row under a longer key after the last txn": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Put(kv.EthTx, append(hexutil.EncodeTs(bases[1].At(2)), 0), []byte{1})
		}, []string{"txn key 000000000000000300 is not 8 bytes: 1"}},
		"surplus row under a longer key, then a missing row": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			if err := tx.Put(kv.EthTx, append(hexutil.EncodeTs(bases[1].At(1)), 0), []byte{1}); err != nil {
				return err
			}
			return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[1].At(2)))
		}, []string{"txn key 000000000000000200 is not 8 bytes: 1"}},
		"rows end inside the block": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[2].At(2)))
		}, []string{"txns 8..8 not found: 2"}},
		"other txn in place": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			v, err := tx.GetOne(kv.EthTx, hexutil.EncodeTs(bases[2].At(0)))
			if err != nil {
				return err
			}
			return tx.Put(kv.EthTx, hexutil.EncodeTs(bases[1].At(0)), bytes.Clone(v))
		}, []string{"body txns do not match header TxHash: 1"}},
		"other txn in place and a short sender list": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			v, err := tx.GetOne(kv.EthTx, hexutil.EncodeTs(bases[2].At(0)))
			if err != nil {
				return err
			}
			if err := tx.Put(kv.EthTx, hexutil.EncodeTs(bases[1].At(0)), bytes.Clone(v)); err != nil {
				return err
			}
			return rawdb.WriteSenders(tx, hashes[1], 1, []common.Address{{1}, {2}})
		}, []string{"body txns do not match header TxHash: 1", "senders do not match body txns: 1 (40 sender bytes, 3 txns)"}},
		"txn count beyond the table": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: math.MaxUint32})
		}, []string{"txns 9..10 not found: 2", "senders do not match body txns: 2 (60 sender bytes"}},
		"txn count 1": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: 1})
		}, []string{"body txn count 1 is below the 2 system txns: 2"}},
		"txn count 0": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2]})
		}, []string{"body txn count 0 is below the 2 system txns: 2"}},
		"short sender list": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, []string{"senders do not match body txns: 2 (20 sender bytes, 3 txns)"}},
		"truncated sender row": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Put(kv.Senders, dbutils.BlockBodyKey(2, hashes[2]), make([]byte, 3*length.Addr+1))
		}, []string{"senders do not match body txns: 2 (61 sender bytes, 3 txns)"}},
		"missing header": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Delete(kv.Headers, dbutils.HeaderKey(2, hashes[2]))
		}, []string{"header not found: 2"}},
		"missing body": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Delete(kv.BlockBody, dbutils.BlockBodyKey(2, hashes[2]))
		}, []string{"body not found: 2"}},
		"missing header, a missing row and a short sender list": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			if err := tx.Delete(kv.Headers, dbutils.HeaderKey(2, hashes[2])); err != nil {
				return err
			}
			if err := tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[2].At(1))); err != nil {
				return err
			}
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, []string{"header not found: 2", "txns 7..7 not found: 2", "senders do not match body txns: 2 (20 sender bytes, 3 txns)"}},
		"malformed body tail and a short sender list": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			body, err := rlp.EncodeToBytes([]any{uint64(bases[2]), uint32(5), []any{}, []byte{1}})
			if err != nil {
				return err
			}
			if err := tx.Put(kv.BlockBody, dbutils.BlockBodyKey(2, hashes[2]), body); err != nil {
				return err
			}
			if err := tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[2].At(1))); err != nil {
				return err
			}
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, []string{"body not decodable: 2", "txns 7..7 not found: 2", "senders do not match body txns: 2 (20 sender bytes, 3 txns)"}},
		"body txn count 2 under a header with txns": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			if err := rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: 2}); err != nil {
				return err
			}
			return tx.Delete(kv.Senders, dbutils.BlockBodyKey(2, hashes[2]))
		}, []string{"body txns do not match header TxHash: 2"}},
		"undecodable header, then a short sender list in the next block": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			if err := tx.Put(kv.Headers, dbutils.HeaderKey(1, hashes[1]), []byte{0xff}); err != nil {
				return err
			}
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, []string{"header not decodable: 1", "senders do not match body txns: 2 (20 sender bytes, 3 txns)"}},
		"undecodable body, then a short sender list in the next block": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			if err := tx.Put(kv.BlockBody, dbutils.BlockBodyKey(1, hashes[1]), []byte{0xff}); err != nil {
				return err
			}
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, []string{"body not decodable: 1", "senders do not match body txns: 2 (20 sender bytes, 3 txns)"}},
		"undecodable txn": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Put(kv.EthTx, hexutil.EncodeTs(bases[1].At(0)), []byte{0xff})
		}, []string{"txn 1 not decodable: 1"}},
		"undecodable txn and a missing row": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			if err := tx.Put(kv.EthTx, hexutil.EncodeTs(bases[1].At(0)), []byte{0xff}); err != nil {
				return err
			}
			return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[1].At(2)))
		}, []string{"txn 1 not decodable: 1"}},
		"missing row, then an undecodable txn": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			if err := tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[1].At(1))); err != nil {
				return err
			}
			return tx.Put(kv.EthTx, hexutil.EncodeTs(bases[1].At(2)), []byte{0xff})
		}, []string{"txns 2..2 not found: 1"}},
	} {
		t.Run(name, func(t *testing.T) {
			db, hashes, bases := storeNoGapsChain(t, 3, 3, legacyTxn, false)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tc.damage(tx, hashes, bases) }))

			err := NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, true)
			require.ErrorContains(t, err, tc.reports[0])

			reported := captureReports(t)
			err = NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, false)
			require.ErrorIs(t, err, ErrIntegrity)
			require.ErrorContains(t, err, fmt.Sprintf("found %d problem(s)", len(tc.reports)))
			require.Len(t, reported.msgs, len(tc.reports))
			for i, want := range tc.reports {
				require.Contains(t, reported.msgs[i], want)
			}
		})
	}
}

type failingReadDB struct {
	kv.RoDB
	table string
	block uint64
	open  bool
}

func (d failingReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := d.RoDB.BeginRo(ctx)
	return failingReadTx{Tx: tx, db: d}, err
}

type failingReadTx struct {
	kv.Tx
	db failingReadDB
}

func (t failingReadTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == t.db.table && len(key) >= 8 && binary.BigEndian.Uint64(key) == t.db.block {
		return nil, errNoGapsRead
	}
	return t.Tx.GetOne(table, key)
}

func (t failingReadTx) Range(table string, from, to []byte, asc order.By, limit int) (stream.KV, error) {
	rows, err := t.Tx.Range(table, from, to, asc, limit)
	if err != nil || table != t.db.table || binary.BigEndian.Uint64(from) != t.db.block {
		return rows, err
	}
	if t.db.open {
		rows.Close()
		return nil, errNoGapsRead
	}
	return failingRows{rows}, nil
}

type failingRows struct{ stream.KV }

func (failingRows) Next() ([]byte, []byte, error) { return nil, nil, errNoGapsRead }

func TestNoGapsInCanonicalHeadersKeepsProblemsOnReadError(t *testing.T) {
	for name, tc := range map[string]struct {
		table string
		block uint64
		open  bool
	}{
		"next header":                 {kv.Headers, 2, false},
		"next body":                   {kv.BlockBody, 2, false},
		"next senders":                {kv.Senders, 2, false},
		"next canonical marker":       {kv.HeaderCanonical, 2, false},
		"senders of the same block":   {kv.Senders, 1, false},
		"txn rows of the next block":  {kv.EthTx, 6, false},
		"txn range of the next block": {kv.EthTx, 6, true},
	} {
		t.Run(name, func(t *testing.T) {
			db, _, bases := storeNoGapsChain(t, 3, 3, legacyTxn, false)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[1].At(1))) }))
			ro, br := failingReadDB{RoDB: db, table: tc.table, block: tc.block, open: tc.open}, dbCanonicalBlocks{}

			err := NoGapsInCanonicalHeaders(t.Context(), ro, br, false)
			require.ErrorIs(t, err, errNoGapsRead)
			require.ErrorIs(t, err, ErrIntegrity)
			require.ErrorContains(t, err, "found 1 problem(s)")

			err = NoGapsInCanonicalHeaders(t.Context(), ro, br, true)
			require.EqualError(t, err, "txns 2..2 not found: 1")
		})
	}
}

func TestNoGapsInCanonicalHeadersReturnsSetupErrors(t *testing.T) {
	db, _, _ := storeNoGapsChain(t, 3, 3, legacyTxn, false)

	err := NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{integrity: errNoGapsRead}, false)
	require.ErrorIs(t, err, errNoGapsRead)

	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Put(kv.SyncStageProgress, []byte(stages.Headers), []byte{1})
	}))
	err = NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, false)
	require.ErrorContains(t, err, "read Headers stage progress: ")
	require.ErrorContains(t, err, "value must be at least 8 bytes, got 1")
}
