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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	dbstate "github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/kvmetrics"
	"github.com/erigontech/erigon/execution/types"
)

// countingMemBatch counts index additions before storage collapses equal
// (key, txNum) pairs, which would hide repeated additions from index queries.
type countingMemBatch struct {
	*dbstate.TemporalMemBatch
	adds map[kv.InvertedIdx]map[string]int
}

func (m *countingMemBatch) IndexAdd(table kv.InvertedIdx, key []byte, txNum uint64) error {
	if m.adds[table] == nil {
		m.adds[table] = make(map[string]int)
	}
	m.adds[table][string(key)]++
	return m.TemporalMemBatch.IndexAdd(table, key, txNum)
}

func transferLogs(token common.Address, from common.Hash, recipients, n int) []*types.Log {
	transfer := common.Hash{0: 0xdd, 31: 1}
	logs := make([]*types.Log, n)
	for i := range logs {
		to := common.Hash{30: byte(i % recipients >> 8), 31: byte(i % recipients)}
		logs[i] = &types.Log{Address: token, Topics: []common.Hash{transfer, from, to}}
	}
	return logs
}

func TestApplyTxIndexesWritesEachLogKeyOncePerTx(t *testing.T) {
	db := temporaltest.NewTestDB(t, datadir.New(t.TempDir()))
	tx, err := db.BeginTemporalRw(t.Context())
	require.NoError(t, err)
	t.Cleanup(tx.Rollback)
	batch := &countingMemBatch{
		TemporalMemBatch: dbstate.NewTemporalMemBatch(tx, db, kvmetrics.NewDomainMetrics()),
		adds:             make(map[kv.InvertedIdx]map[string]int),
	}
	domains, err := execctx.NewSharedDomains(t.Context(), tx, log.New(), execctx.WithMemBatch(batch))
	require.NoError(t, err)
	t.Cleanup(domains.Close)
	rs := NewStateV3(domains, false, log.New())

	const recipients = 300
	logs := transferLogs(common.Address{19: 1}, common.Hash{0: 0xff}, recipients, 10_000)
	const txs = 2
	for txNum := uint64(100); txNum < 100+txs; txNum++ {
		require.NoError(t, rs.ApplyTxIndexes(tx, txNum, nil, 0, logs, nil, nil))
	}

	require.Equal(t, map[string]int{string(logs[0].Address[:]): txs}, batch.adds[kv.LogAddrIdx])
	require.Len(t, batch.adds[kv.LogTopicIdx], 2+recipients)
	for topic, n := range batch.adds[kv.LogTopicIdx] {
		require.Equal(t, txs, n, "topic %x", topic)
	}
}

type discardIndexAdder struct{}

func (discardIndexAdder) IndexAdd(kv.InvertedIdx, []byte, uint64) error { return nil }

func TestTxIndexesRepeatedLogDoesNotAllocate(t *testing.T) {
	logs := transferLogs(common.Address{19: 1}, common.Hash{0: 0xff}, 1, 8)
	var x TxIndexes
	txNum := uint64(0)
	write := func() {
		txNum++
		require.NoError(t, x.Write(discardIndexAdder{}, txNum, logs, nil, nil, AllTxIndexTables))
	}
	write()
	require.Zero(t, testing.AllocsPerRun(100, write))
}
