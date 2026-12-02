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

package state_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state"
)

func TestReceiptBackfillAbortPreservesDataAndCheckpoints(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(5))
	db.(state.HasAgg).Agg().(*state.Aggregator).EnableDomain(kv.RCacheDomain)
	const target = 20
	domains := []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain}
	// The two domains can reach different checkpoints in separate invocations.
	for i, domain := range domains {
		tx, doms := temporaltest.NewTestTxSD(t, db)
		end := uint64((i + 1) * 5)
		batch, err := state.BeginReceiptBackfill(tx, []kv.Domain{domain}, end)
		require.NoError(t, err)
		require.NoError(t, batch.Replace(ctx, end, end))
		putter := doms.AsPutDel(batch.Reader(tx))
		require.NoError(t, putter.DomainPut(domain, []byte{0}, []byte{1}, end-2, nil))
		require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx) }))
	}
	// Both domains also contain newer live values in the range about to be replaced.
	tx, doms := temporaltest.NewTestTxSD(t, db)
	for _, domain := range domains {
		require.NoError(t, doms.DomainPut(domain, tx, []byte{0}, []byte{2}, 11, nil))
		require.NoError(t, doms.DomainPut(domain, tx, []byte{0}, []byte{3}, 13, nil))
	}
	require.NoError(t, doms.Commit(ctx, tx))

	tx, doms = temporaltest.NewTestTxSD(t, db)
	batch, err := state.BeginReceiptBackfill(tx, domains, target)
	require.NoError(t, err)
	require.EqualValues(t, 5, batch.FirstTxNum())
	require.Error(t, batch.Replace(ctx, 12, target), "an unfinished batch must end at a step boundary")
	require.NoError(t, batch.Replace(ctx, 15, target))
	require.True(t, batch.Contains(kv.ReceiptDomain, 5))
	require.False(t, batch.Contains(kv.RCacheDomain, 5))
	require.True(t, batch.Contains(kv.RCacheDomain, 10))
	for _, domain := range domains {
		require.NoError(t, doms.AsPutDel(batch.Reader(tx)).DomainPut(domain, []byte{0}, []byte{4}, 12, nil))
	}
	stop := errors.New("abort after flushing receipts")
	err = doms.Commit(ctx, tx, func(kv.RwTx) error {
		require.NoError(t, batch.Finish(ctx))
		return stop
	})
	require.ErrorIs(t, err, stop)
	tx.Rollback()

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		for i, domain := range domains {
			next, end, ok, err := state.ReceiptBackfillProgress(tx, domain)
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, (i+1)*5, next)
			require.Equal(t, next, end)
			for _, tc := range []struct {
				at   uint64
				want byte
			}{{11, 1}, {12, 2}, {14, 3}} {
				value, _, err := tx.GetAsOf(domain, []byte{0}, tc.at)
				require.NoError(t, err)
				require.Equal(t, []byte{tc.want}, value, "%s before tx %d", domain, tc.at)
			}
		}
		return nil
	}))
}

func TestReceiptBackfillPreservesSparseLiveValues(t *testing.T) {
	ctx := t.Context()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()), temporaltest.WithStepSize(5))
	const end, target = 10, 20
	tx, doms := temporaltest.NewTestTxSD(t, db)
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(tx), 1, 17, 131072, 3))
	require.NoError(t, doms.Commit(ctx, tx))

	tx, doms = temporaltest.NewTestTxSD(t, db)
	batch, err := state.BeginReceiptBackfill(tx, []kv.Domain{kv.ReceiptDomain}, target)
	require.NoError(t, err)
	require.NoError(t, batch.Replace(ctx, end, target))
	require.NoError(t, rawtemporaldb.AppendReceiptMetadata(doms.AsPutDel(batch.Reader(tx)), 1, 42, 262144, 3))
	require.NoError(t, doms.Commit(ctx, tx, func(kv.RwTx) error { return batch.Finish(ctx) }))

	require.NoError(t, db.ViewTemporal(ctx, func(tx kv.TemporalTx) error {
		for _, tc := range []struct{ at, gas, blobGas uint64 }{{end, 42, 262144}, {end + 1, 17, 131072}, {target, 17, 131072}} {
			gas, blobGas, _, err := rawtemporaldb.ReceiptAsOf(tx, tc.at)
			require.NoError(t, err)
			require.Equal(t, tc.gas, gas, "before tx %d", tc.at)
			require.Equal(t, tc.blobGas, blobGas, "before tx %d", tc.at)
		}
		rows, err := tx.Debug().TraceKey(kv.ReceiptDomain, rawtemporaldb.LogIndexAfterTxKey, end, end+1)
		require.NoError(t, err)
		defer rows.Close()
		require.False(t, rows.HasNext(), "an unchanged log index needs no history entry at the boundary")
		return nil
	}))
}
