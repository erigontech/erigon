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
	"encoding/binary"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

const benchLogsPerBlock = 40

// newGetLogsBenchAPI builds two blocks with benchLogsPerBlock logs each, so block 2 is the head.
func newGetLogsBenchAPI(b *testing.B) (*APIImpl, *execmoduletester.ExecModuleTester) {
	m := newLogsTestModule(b)
	c, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		for k := range benchLogsPerBlock {
			logTopicAt(b, -1, common.Hash{byte(k)})(i, block)
		}
	})
	require.NoError(b, err)
	require.NoError(b, m.InsertChain(c))
	return newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil), m
}

func benchGetLogs(b *testing.B, api *APIImpl, m *execmoduletester.ExecModuleTester, crit func(i uint64) filters.FilterCriteria) {
	b.ReportAllocs()
	var i uint64
	for b.Loop() {
		res, err := api.GetLogs(m.Ctx, crit(i))
		if err != nil {
			b.Fatal(err)
		}
		if _, err := jsonstream.Marshal(res); err != nil {
			b.Fatal(err)
		}
		i++
	}
}

func singleBlock(n int64) filters.FilterCriteria {
	return filters.FilterCriteria{FromBlock: big.NewInt(n), ToBlock: big.NewInt(n)}
}

// BenchmarkGetLogsHeadSameFilter repeats one query on the head block.
func BenchmarkGetLogsHeadSameFilter(b *testing.B) {
	api, m := newGetLogsBenchAPI(b)
	benchGetLogs(b, api, m, func(uint64) filters.FilterCriteria { return singleBlock(2) })
}

// BenchmarkGetLogsHeadDistinctFilters queries the head block with a new filter every time.
func BenchmarkGetLogsHeadDistinctFilters(b *testing.B) {
	api, m := newGetLogsBenchAPI(b)
	benchGetLogs(b, api, m, func(i uint64) filters.FilterCriteria {
		crit := singleBlock(2)
		var topic common.Hash
		binary.BigEndian.PutUint64(topic[24:], i)
		crit.Topics = [][]common.Hash{{common.Hash{0x01}, topic}}
		return crit
	})
}

// BenchmarkGetLogsBelowHead repeats one query on the block below the head.
func BenchmarkGetLogsBelowHead(b *testing.B) {
	api, m := newGetLogsBenchAPI(b)
	benchGetLogs(b, api, m, func(uint64) filters.FilterCriteria { return singleBlock(1) })
}

func BenchmarkRemoteLogsBelowHead(b *testing.B) {
	_, m := newGetLogsBenchAPI(b)
	_, conn := rpcdaemontest.CreateTestGrpcConn(b, m)
	db, _ := remoteHistoryDB(b, m.DB)
	for _, method := range []string{"eth_getLogs", "erigon_getLatestLogs"} {
		b.Run(method, func(b *testing.B) {
			client := &logBlockClient{ETHBACKENDClient: remoteproto.NewETHBACKENDClient(conn)}
			b.ReportAllocs()
			for b.Loop() {
				b.StopTimer()
				query := remoteLogQuery(m, db, client, method, singleBlock(1))
				b.StartTimer()
				logs, err := query()
				if err != nil || len(logs) != benchLogsPerBlock {
					b.Fatalf("got %d logs, err %v", len(logs), err)
				}
			}
			b.ReportMetric(float64(client.total)/float64(b.N), "blocks/op")
		})
	}
}
