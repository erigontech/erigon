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
	"errors"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain"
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

	require.ErrorContains(t, err, "block 1: canonical marker not found")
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

func copyTxnRow(tx kv.RwTx, from, to uint64) error {
	v, err := tx.GetOne(kv.EthTx, hexutil.EncodeTs(from))
	if err != nil {
		return err
	}
	return tx.Put(kv.EthTx, hexutil.EncodeTs(to), bytes.Clone(v))
}

func TestNoGapsInCanonicalHeadersReportsBlockProblems(t *testing.T) {
	for name, tc := range map[string]struct {
		damage func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error
		want   string
	}{
		"missing row": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Delete(kv.EthTx, hexutil.EncodeTs(bases[2].At(1)))
		}, "block 2: txn 7 not found"},
		"row in the first system slot": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return copyTxnRow(tx, bases[2].At(0), bases[2].U64())
		}, "block 2: txn 5 is in a system txn slot"},
		"row in the last system slot": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return copyTxnRow(tx, bases[2].At(2), bases[2].At(3))
		}, "block 2: txn 9 is in a system txn slot"},
		"other txn in place": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return copyTxnRow(tx, bases[1].At(0), bases[2].At(0))
		}, "block 2: body txns do not match header TxHash"},
		"undecodable txn": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Put(kv.EthTx, hexutil.EncodeTs(bases[2].At(0)), []byte{0xff})
		}, "block 2: txn 6: "},
		"txn count beyond the table": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: math.MaxUint32})
		}, "block 2: txn 9 not found"},
		"txn count 1": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: 1})
		}, "block 2: body txn count 1 is below the 2 system txns"},
		"short sender list": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, "block 2: 20 sender bytes for 3 txns"},
		"truncated sender row": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Put(kv.Senders, dbutils.BlockBodyKey(2, hashes[2]), make([]byte, 3*length.Addr+1))
		}, "block 2: 61 sender bytes for 3 txns"},
		"missing header": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Delete(kv.Headers, dbutils.HeaderKey(2, hashes[2]))
		}, "block 2: header not found"},
		"undecodable header": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Put(kv.Headers, dbutils.HeaderKey(2, hashes[2]), []byte{0xff})
		}, "block 2: rlp: "},
		"missing body": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Delete(kv.BlockBody, dbutils.BlockBodyKey(2, hashes[2]))
		}, "block 2: body not found"},
		"undecodable body": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Put(kv.BlockBody, dbutils.BlockBodyKey(2, hashes[2]), []byte{0xff})
		}, "block 2: rlp: "},
	} {
		t.Run(name, func(t *testing.T) {
			db, hashes, bases := storeNoGapsChain(t, 4, 3, legacyTxn, false)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := tc.damage(tx, hashes, bases); err != nil {
					return err
				}
				return rawdb.WriteSenders(tx, hashes[3], 3, []common.Address{{1}})
			}))

			err := NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, true)
			require.ErrorContains(t, err, tc.want)

			err = NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, false)
			require.ErrorIs(t, err, ErrIntegrity)
			require.ErrorContains(t, err, "found 2 problem(s)")
		})
	}
}

func TestNoGapsInCanonicalHeadersReportsTxnIDOverflow(t *testing.T) {
	for _, base := range []types.BaseTxnID{math.MaxUint64 - 1, math.MaxUint64} {
		db, hashes, _ := storeNoGapsChain(t, 3, 0, legacyTxn, false)
		require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: base, TxCount: 3})
		}))
		require.ErrorContains(t, NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, true), "not found")
	}
}

type failingReadDB struct {
	kv.RoDB
	table string
}

func (d failingReadDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := d.RoDB.BeginRo(ctx)
	return failingReadTx{tx, d.table}, err
}

type failingReadTx struct {
	kv.Tx
	table string
}

func (t failingReadTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == t.table {
		return nil, errNoGapsRead
	}
	return t.Tx.GetOne(table, key)
}

func TestNoGapsInCanonicalHeadersReportsReadErrors(t *testing.T) {
	db, _, _ := storeNoGapsChain(t, 3, 3, legacyTxn, false)
	for _, table := range []string{kv.HeaderCanonical, kv.Headers, kv.EthTx} {
		t.Run(table, func(t *testing.T) {
			ro := failingReadDB{db, table}
			require.ErrorIs(t, NoGapsInCanonicalHeaders(t.Context(), ro, dbCanonicalBlocks{}, true), errNoGapsRead)

			err := NoGapsInCanonicalHeaders(t.Context(), ro, dbCanonicalBlocks{}, false)
			require.ErrorIs(t, err, ErrIntegrity)
			require.ErrorContains(t, err, "found 2 problem(s)")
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
