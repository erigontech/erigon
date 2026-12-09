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

package execmodule

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/types"
)

func TestPurgeBadBlockWaitsForInsertion(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	block := types.NewBlockWithHeader(&types.Header{Number: *uint256.NewInt(1)}, nil)
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		e := &ExecModule{db: db, blockReader: freezeblocks.NewBlockReader(nil), semaphore: semaphore.NewWeighted(1)}

		// Hold the semaphore for the writer, as InsertBlocks does.
		require.NoError(t, e.semaphore.Acquire(ctx, 1))
		purged := make(chan error, 1)
		go func() { purged <- e.PurgeBadBlock(ctx, block.Hash(), block.NumberU64()) }()
		synctest.Wait()

		err := db.Update(ctx, func(tx kv.RwTx) error { return rawdb.WriteBlock(tx, block) })
		e.semaphore.Release(1)
		require.NoError(t, err)
		require.NoError(t, <-purged)

		bodies, err := e.GetBodiesByHashes(ctx, []common.Hash{block.Hash()})
		require.NoError(t, err)
		require.Equal(t, []*types.RawBody{nil}, bodies)
	})
}

func TestPurgeBadBlockBoundsWaitForBusyModule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := &ExecModule{semaphore: semaphore.NewWeighted(1)}
		require.True(t, e.semaphore.TryAcquire(1))
		defer e.semaphore.Release(1)

		for _, callerTimeout := range []time.Duration{time.Second, 100 * time.Millisecond} {
			ctx, cancel := context.WithTimeout(t.Context(), callerTimeout)
			start := time.Now()
			err := e.PurgeBadBlock(ctx, common.Hash{1}, 1)
			cancel()

			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.Equal(t, min(500*time.Millisecond, callerTimeout), time.Since(start))
		}
	})
}

// Block prune walks kv.Headers, so a bad block whose header is purged must not
// leave its body, senders or transactions behind.
func TestPurgeBadChainDeletesTheWholeBlock(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	e := &ExecModule{db: db, blockReader: freezeblocks.NewBlockReader(nil), logger: log.New()}

	validHash := common.Hash{0x01}
	bad := types.NewBlock(&types.Header{Number: *uint256.NewInt(2), ParentHash: validHash}, []types.Transaction{
		types.NewTransaction(0, common.Address{0x02}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil),
		types.NewTransaction(1, common.Address{0x02}, uint256.NewInt(1), 21_000, uint256.NewInt(1), nil),
	}, nil, nil, nil, nil)
	key := dbutils.BlockBodyKey(bad.NumberU64(), bad.Hash())

	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, rawdb.WriteBlock(tx, bad))
	require.NoError(t, rawdb.WriteSenders(tx, bad.Hash(), bad.NumberU64(), []common.Address{{0x03}, {0x03}}))
	txs, err := tx.Count(kv.EthTx)
	require.NoError(t, err)
	require.NotZero(t, txs)

	require.NoError(t, e.purgeBadChain(ctx, tx, validHash, bad.Hash(), bad.NumberU64()))

	require.Nil(t, rawdb.ReadHeader(tx, bad.Hash(), bad.NumberU64()))
	_, ok, err := rawdb.ReadBodyOnlyTxnByKey(tx, key)
	require.NoError(t, err)
	require.False(t, ok, "body of a purged block must be deleted")
	senders, err := tx.GetOne(kv.Senders, key)
	require.NoError(t, err)
	require.Nil(t, senders, "senders of a purged block must be deleted")
	txs, err = tx.Count(kv.EthTx)
	require.NoError(t, err)
	require.Zero(t, txs, "transactions of a purged block must be deleted")
}
