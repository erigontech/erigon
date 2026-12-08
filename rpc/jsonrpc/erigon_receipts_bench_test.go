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
	"testing"

	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

func BenchmarkGetLatestLogsManyTxns(b *testing.B) {
	_, m := newGetLogsBenchAPI(b)
	api := NewErigonAPI(newBaseApiForTest(m), m.DB, nil)
	b.ReportAllocs()
	for b.Loop() {
		res, err := api.GetLatestLogs(m.Ctx, singleBlock(1), filters.LogFilterOptions{})
		if err != nil {
			b.Fatal(err)
		}
		if len(res) != benchLogsPerBlock {
			b.Fatalf("got %d logs, want %d", len(res), benchLogsPerBlock)
		}
		if _, err := jsonstream.Marshal(res); err != nil {
			b.Fatal(err)
		}
	}
}
