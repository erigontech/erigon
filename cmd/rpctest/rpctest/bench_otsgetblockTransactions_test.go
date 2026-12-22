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

package rpctest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBenchOtsGetBlockTransactionsAdvancesAfterRecordedDifference(t *testing.T) {
	var mu sync.Mutex
	var pages []uint64
	erigon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Params []uint64 `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		pages = append(pages, req.Params[1])
		first := len(pages) == 1
		mu.Unlock()
		txs := `[]`
		if first {
			txs = `[{}]`
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":{"fullblock":{"extraData":"a","transactions":%s}}}`, txs)
	}))
	defer erigon.Close()
	geth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"fullblock":{"extraData":"b","transactions":[]}}}`)
	}))
	defer geth.Close()

	record := filepath.Join(t.TempDir(), "record")
	require.NoError(t, BenchOtsGetBlockTransactions(erigon.URL, geth.URL, true, true, 1, 1, record, ""))

	mu.Lock()
	require.Equal(t, []uint64{0, 1}, pages)
	mu.Unlock()
	data, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Equal(t, "Block difference for block=1\nBlock difference for block=1\n", string(data))
}

func TestBenchOtsGetBlockTransactionsReturnsErigonErrors(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"rpc error", `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"failed"}}`, "(Erigon): -32000 failed"},
		{"null result", `{"jsonrpc":"2.0","id":1,"result":null}`, "missing transactions of block (Erigon) 1"},
		{"no full block", `{"jsonrpc":"2.0","id":1,"result":{}}`, "missing transactions of block (Erigon) 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			erigon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, tc.body)
			}))
			defer erigon.Close()

			require.NotPanics(t, func() {
				require.ErrorContains(t, BenchOtsGetBlockTransactions(erigon.URL, "", true, false, 1, 1, "", ""), tc.want)
			})
		})
	}
}

func TestBenchOtsGetBlockTransactionsReturnsGethErrors(t *testing.T) {
	erigon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"fullblock":{"transactions":[]}}}`)
	}))
	defer erigon.Close()
	for _, tc := range []struct{ name, body string }{
		{"null result", `{"jsonrpc":"2.0","id":1,"result":null}`},
		{"no full block", `{"jsonrpc":"2.0","id":1,"result":{}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			geth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, tc.body)
			}))
			defer geth.Close()

			require.ErrorContains(t, BenchOtsGetBlockTransactions(erigon.URL, geth.URL, true, false, 1, 1, "", ""), "missing transactions of block (geth) 1")
		})
	}
}
