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

package state

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/types"
)

func TestApplyTxIndexesSkipsReceiptCache(t *testing.T) {
	savedRCache := statecfg.Schema.RCacheDomain
	statecfg.EnableHistoricalRCache()
	t.Cleanup(func() { statecfg.Schema.RCacheDomain = savedRCache })

	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, domains := temporaltest.NewTestTxSD(t, db)
	rs := NewStateV3(domains, true, log.New())
	receipt := &types.Receipt{Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: 21000, GasUsed: 21000}
	require.NoError(t, rs.ApplyTxIndexes(tx, 100, receipt, 0, nil, nil, nil))
	cachedReceipt, _, err := domains.GetLatest(kv.RCacheDomain, tx, rawtemporaldb.ReceiptCacheKey)
	require.NoError(t, err)
	require.NotEmpty(t, cachedReceipt)

	logs := []*types.Log{{Address: common.Address{19: 1}, Topics: []common.Hash{{31: 2}}}}
	const skipReceiptCache = true
	require.NoError(t, rs.ApplyTxIndexes(tx, 101, nil, 0, logs, nil, nil, skipReceiptCache))
	require.NoError(t, domains.Flush(t.Context(), tx))

	got, _, err := tx.GetLatest(kv.RCacheDomain, rawtemporaldb.ReceiptCacheKey, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, cachedReceipt, got)
}

type indexCountingMemBatch struct {
	*dbstate.TemporalMemBatch
	adds    map[indexAddition]int
	failKey []byte
}

type indexAddition struct {
	table kv.InvertedIdx
	key   string
	txNum uint64
}

func (m *indexCountingMemBatch) IndexAdd(table kv.InvertedIdx, key []byte, txNum uint64) error {
	if m.failKey != nil && bytes.Equal(key, m.failKey) {
		m.failKey = nil
		return errors.New("injected IndexAdd failure")
	}
	m.adds[indexAddition{table: table, key: string(key), txNum: txNum}]++
	return m.TemporalMemBatch.IndexAdd(table, key, txNum)
}

func newIndexCountingStateV3(t *testing.T) (kv.TemporalRwTx, *execctx.SharedDomains, *StateV3, *indexCountingMemBatch) {
	t.Helper()
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	indexes := &indexCountingMemBatch{
		TemporalMemBatch: dbstate.NewTemporalMemBatch(tx, db, kvmetrics.NewDomainMetrics()),
		adds:             make(map[indexAddition]int),
	}
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithMemBatch(indexes))
	require.NoError(t, err)
	t.Cleanup(domains.Close)
	return tx, domains, NewStateV3(domains, false, log.New()), indexes
}

func TestApplyTxIndexesAddsEachLogKeyOncePerTx(t *testing.T) {
	tx, domains, rs, indexes := newIndexCountingStateV3(t)

	addr, other := common.Address{19: 1}, common.Address{19: 2}
	sig, to1, to2 := common.Hash{31: 1}, common.Hash{31: 2}, common.Hash{31: 3}
	logs := []*types.Log{
		{Address: addr, Topics: []common.Hash{sig, to1}},
		{Address: addr, Topics: []common.Hash{sig, to2}},
		{Address: other, Topics: []common.Hash{sig}},
	}
	want := map[indexAddition]int{}
	for txNum := uint64(100); txNum < 102; txNum++ {
		require.NoError(t, rs.ApplyTxIndexes(tx, txNum, nil, 0, logs, nil, nil))
		for _, key := range [][]byte{addr[:], other[:]} {
			want[indexAddition{table: kv.LogAddrIdx, key: string(key), txNum: txNum}] = 1
		}
		for _, key := range [][]byte{sig[:], to1[:], to2[:]} {
			want[indexAddition{table: kv.LogTopicIdx, key: string(key), txNum: txNum}] = 1
		}
		require.Equal(t, want, indexes.adds)
	}
	require.NoError(t, domains.Flush(t.Context(), tx))

	txNums := func(idx kv.InvertedIdx, key []byte) []uint64 {
		it, err := tx.IndexRange(idx, key, 0, -1, order.Asc, kv.Unlim)
		require.NoError(t, err)
		defer it.Close()
		got, err := stream.ToArrayU64(it)
		require.NoError(t, err)
		return got
	}
	for _, key := range [][]byte{addr[:], other[:]} {
		require.Equal(t, []uint64{100, 101}, txNums(kv.LogAddrIdx, key))
	}
	for _, key := range [][]byte{sig[:], to1[:], to2[:]} {
		require.Equal(t, []uint64{100, 101}, txNums(kv.LogTopicIdx, key))
	}
}

func TestApplyTxIndexesRetriesFailedLogTopic(t *testing.T) {
	tx, _, rs, indexes := newIndexCountingStateV3(t)

	sig := common.Hash{31: 1}
	logs := []*types.Log{
		{Address: common.Address{19: 1}, Topics: []common.Hash{sig}},
		{Address: common.Address{19: 1}, Topics: []common.Hash{sig}},
	}
	indexes.failKey = sig[:]
	require.Error(t, rs.ApplyTxIndexes(tx, 100, nil, 0, logs, nil, nil))
	require.NoError(t, rs.ApplyTxIndexes(tx, 100, nil, 0, logs, nil, nil))
	require.Equal(t, 1, indexes.adds[indexAddition{table: kv.LogTopicIdx, key: string(sig[:]), txNum: 100}])
}

func TestAddLogIndexesAddsEachKeyOncePerTxForOneIndex(t *testing.T) {
	_, domains, _, indexes := newIndexCountingStateV3(t)

	addr, sig := common.Address{19: 1}, common.Hash{31: 1}
	logs := []*types.Log{
		{Address: addr, Topics: []common.Hash{sig}},
		{Address: addr, Topics: []common.Hash{sig}},
	}
	require.NoError(t, AddLogIndexes(domains, 100, logs, true, false))
	require.NoError(t, AddLogIndexes(domains, 101, logs, false, true))
	require.Equal(t, map[indexAddition]int{
		{table: kv.LogAddrIdx, key: string(addr[:]), txNum: 100}: 1,
		{table: kv.LogTopicIdx, key: string(sig[:]), txNum: 101}: 1,
	}, indexes.adds)
}
