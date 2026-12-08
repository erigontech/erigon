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

package stagedsync

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

// txlBlockReader serves the method PruneTxLookup uses; anything else is a nil-panic.
type txlBlockReader struct {
	dbservices.FullBlockReader
	frozen uint64
}

func (r txlBlockReader) CanPruneTo(cur uint64) uint64 {
	return freezeblocks.CanDeleteTo(cur, r.frozen)
}

func txlTxHash(block uint64) common.Hash {
	return sha256.Sum256(binary.BigEndian.AppendUint64(nil, block))
}

func TestPruneTxLookup(t *testing.T) {
	const blocks = uint64(5_000)
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for block := uint64(1); block <= blocks; block++ {
		val := binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, block), block*10)
		require.NoError(t, tx.Put(kv.TxLookup, rawdb.TxLookupKey(block, txlTxHash(block)), val))
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name        string
		ctx         context.Context
		frozen      uint64
		first       uint64 // first block left in the table
		pruneMarker uint64
	}{
		{"nothing in files", t.Context(), 0, 1, 0},
		{"no whole bucket in files", t.Context(), 998, 1, 0},
		{"canceled", canceled, 2_500, 1, 0},
		{"only whole buckets", t.Context(), 2_500, 2_000, 2_000},
		{"more blocks in files", t.Context(), 2_999, 3_000, 3_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &PruneState{ID: stages.TxLookup, ForwardProgress: blocks}
			require.NoError(t, PruneTxLookup(s, tx, TxLookupCfg{blockReader: txlBlockReader{frozen: tc.frozen}}, tc.ctx))
			for block := uint64(1); block <= blocks; block += 37 {
				requireTxLookup(t, tx, block, block >= tc.first)
			}
			requireTxLookup(t, tx, tc.first, true)
			requireTxLookup(t, tx, tc.first-1, false)
			progress, err := stages.GetStagePruneProgress(tx, stages.TxLookup)
			require.NoError(t, err)
			require.Equal(t, tc.pruneMarker, progress)
		})
	}
}

// cancelAfterDeleteTx ends the prune budget after the first DeleteRange call.
type cancelAfterDeleteTx struct {
	kv.TemporalRwTx
	cancel context.CancelFunc
}

func (c cancelAfterDeleteTx) DeleteRange(table string, from, to []byte, limit int) (uint64, error) {
	defer c.cancel()
	return c.TemporalRwTx.(kv.HasDeleteRange).DeleteRange(table, from, to, limit)
}

// A bucket holds thousands of keys on mainnet, so deleting one must not run past the
// prune budget, which is checked only between DeleteRange calls.
func TestPruneTxLookupStopsInsideABucket(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	const txsPerBlock = 3
	for block := uint64(1); block < 2*rawdb.TxLookupBucketBlocks; block++ {
		for i := range uint64(txsPerBlock) {
			hash := sha256.Sum256(binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, block), i))
			require.NoError(t, tx.Put(kv.TxLookup, rawdb.TxLookupKey(block, hash), make([]byte, 16)))
		}
	}
	secondBucket := uint64(rawdb.TxLookupBucketBlocks * txsPerBlock)

	ctx, cancel := context.WithCancel(t.Context())
	s := &PruneState{ID: stages.TxLookup, ForwardProgress: 5_000}
	cfg := TxLookupCfg{blockReader: txlBlockReader{frozen: rawdb.TxLookupBucketBlocks - 1}}
	require.NoError(t, PruneTxLookup(s, cancelAfterDeleteTx{tx, cancel}, cfg, ctx))

	left, err := tx.Count(kv.TxLookup)
	require.NoError(t, err)
	require.Greater(t, left, secondBucket, "the first DeleteRange call deleted the whole bucket")
}

func requireTxLookup(t *testing.T, tx kv.Tx, block uint64, exists bool) {
	t.Helper()
	blockNum, txNum, err := rawdb.ReadTxLookupEntry(tx, txlTxHash(block))
	require.NoError(t, err)
	if !exists {
		require.Nil(t, blockNum, "block %d", block)
		return
	}
	require.NotNil(t, blockNum, "block %d", block)
	require.Equal(t, block, *blockNum)
	require.Equal(t, block*10, *txNum)
}
