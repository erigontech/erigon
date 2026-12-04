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
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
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
// rather than fall through and read one. Falling through kills the run on the first problem, which
// is exactly the datadir an operator passes --failFast=false for.
func TestNoGapsInCanonicalHeadersSurvivesReportedGaps(t *testing.T) {
	ctx := context.Background()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Headers, 5)
	}))

	err := NoGapsInCanonicalHeaders(ctx, db, everyMarkerMissing{}, false)

	require.Error(t, err, "a run that reported gaps must not come back clean")
	require.Contains(t, err.Error(), string(HeaderNoGaps))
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
}

func (dbCanonicalBlocks) Integrity(context.Context, kv.Getter) error { return nil }
func (dbCanonicalBlocks) FrozenBlocks() uint64                       { return 0 }
func (dbCanonicalBlocks) CanonicalHash(_ context.Context, tx kv.Getter, n uint64) (common.Hash, bool, error) {
	hash, err := rawdb.ReadCanonicalHash(tx, n)
	return hash, hash != (common.Hash{}), err
}

func storeNoGapsChain(t *testing.T, blocks, txnsPerBlock int) (kv.RwDB, []common.Hash, []types.BaseTxnID) {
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
			txns[i], err = types.SignTx(types.NewTransaction(nonce, common.Address{2}, uint256.NewInt(1), 21_000, uint256.NewInt(common.GWei), nil), *signer, key)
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
		_, err = rawdb.WriteRawBody(tx, hashes[n], uint64(n), &types.RawBody{Transactions: raw})
		require.NoError(t, err)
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
	db, hashes, _ := storeNoGapsChain(t, 2, 3)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteSenders(tx, hashes[2], 2, nil)
	}))

	require.NoError(t, NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, false))
}

func TestNoGapsInCanonicalHeadersReportsTxnProblems(t *testing.T) {
	for name, tc := range map[string]struct {
		damage func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error
		want   string
	}{
		"missing row": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Delete(kv.EthTx, binary.BigEndian.AppendUint64(nil, bases[1].At(1)))
		}, "txn 2 not found, next stored txn is 3: 1"},
		"row under the next id": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			from, to := binary.BigEndian.AppendUint64(nil, bases[1].At(2)), binary.BigEndian.AppendUint64(nil, bases[1].At(3))
			v, err := tx.GetOne(kv.EthTx, from)
			if err != nil {
				return err
			}
			if err := tx.Put(kv.EthTx, to, bytes.Clone(v)); err != nil {
				return err
			}
			return tx.Delete(kv.EthTx, from)
		}, "txn 3 not found, next stored txn is 4: 1"},
		"missing last row of the tip": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			return tx.Delete(kv.EthTx, binary.BigEndian.AppendUint64(nil, bases[2].At(2)))
		}, "txn 8 not found: 2"},
		"other txn in place": {func(tx kv.RwTx, _ []common.Hash, bases []types.BaseTxnID) error {
			v, err := tx.GetOne(kv.EthTx, binary.BigEndian.AppendUint64(nil, bases[2].At(0)))
			if err != nil {
				return err
			}
			return tx.Put(kv.EthTx, binary.BigEndian.AppendUint64(nil, bases[1].At(0)), bytes.Clone(v))
		}, "body txns do not match header TxHash: 1"},
		"txn count beyond the table": {func(tx kv.RwTx, hashes []common.Hash, bases []types.BaseTxnID) error {
			return rawdb.WriteBodyForStorage(tx, hashes[2], 2, &types.BodyForStorage{BaseTxnID: bases[2], TxCount: math.MaxUint32})
		}, "txn 9 not found: 2"},
		"short sender list": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return rawdb.WriteSenders(tx, hashes[2], 2, []common.Address{{1}})
		}, "senders do not match body txns: 2 (20 sender bytes, 3 txns)"},
		"truncated sender row": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Put(kv.Senders, dbutils.BlockBodyKey(2, hashes[2]), make([]byte, length.Addr-1))
		}, "senders do not match body txns: 2 (19 sender bytes, 3 txns)"},
		"missing header": {func(tx kv.RwTx, hashes []common.Hash, _ []types.BaseTxnID) error {
			return tx.Delete(kv.Headers, dbutils.HeaderKey(2, hashes[2]))
		}, "header not found: 2"},
	} {
		t.Run(name, func(t *testing.T) {
			db, hashes, bases := storeNoGapsChain(t, 2, 3)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error { return tc.damage(tx, hashes, bases) }))

			err := NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, true)
			require.EqualError(t, err, tc.want)

			err = NoGapsInCanonicalHeaders(t.Context(), db, dbCanonicalBlocks{}, false)
			require.ErrorIs(t, err, ErrIntegrity)
		})
	}
}

type failingSendersDB struct {
	kv.RoDB
	err error
}

func (d failingSendersDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	tx, err := d.RoDB.BeginRo(ctx)
	return failingSendersTx{Tx: tx, err: d.err}, err
}

type failingSendersTx struct {
	kv.Tx
	err error
}

func (t failingSendersTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.Senders {
		return nil, t.err
	}
	return t.Tx.GetOne(table, key)
}

func TestNoGapsInCanonicalHeadersKeepsProblemsOnReadError(t *testing.T) {
	db, _, bases := storeNoGapsChain(t, 2, 3)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return tx.Delete(kv.EthTx, binary.BigEndian.AppendUint64(nil, bases[1].At(1)))
	}))
	errRead := errors.New("senders unreadable")

	err := NoGapsInCanonicalHeaders(t.Context(), failingSendersDB{RoDB: db, err: errRead}, dbCanonicalBlocks{}, false)

	require.ErrorIs(t, err, errRead)
	require.ErrorIs(t, err, ErrIntegrity)
	require.ErrorContains(t, err, "read senders 2")
}
