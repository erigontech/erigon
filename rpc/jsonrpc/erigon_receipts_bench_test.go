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
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

const latestLogsBenchTxns = 200

func BenchmarkGetLatestLogsManyTxns(b *testing.B) {
	m := execmoduletester.New(
		b,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config:   chain.TestChainBerlinConfig,
			GasLimit: 30_000_000,
			Alloc:    types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	c, err := m.GenerateChain(1, func(i int, block *blockgen.BlockGen) {
		for k := range latestLogsBenchTxns {
			logTopicAt(b, -1, common.Hash{byte(k)})(i, block)
		}
	})
	require.NoError(b, err)
	require.NoError(b, m.InsertChain(c))

	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		res, err := api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if len(res) != latestLogsBenchTxns {
			b.Fatalf("got %d logs, want %d", len(res), latestLogsBenchTxns)
		}
		if _, err := jsonstream.Marshal(res); err != nil {
			b.Fatal(err)
		}
	}
}
