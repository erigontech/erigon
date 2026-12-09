// Copyright 2024 The Erigon Authors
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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

// largeResultServer serves the eth API over HTTP for a 24 KB contract whose call returns its own code.
func largeResultServer(tb testing.TB) (serve func(body string) string, getCode, call, want string) {
	// CODESIZE PUSH1 0 PUSH1 0 CODECOPY CODESIZE PUSH1 0 RETURN, then STOP padding.
	code := append([]byte{0x38, 0x60, 0x00, 0x60, 0x00, 0x39, 0x38, 0x60, 0x00, 0xf3}, make([]byte, 24*1024-10)...)
	contract := common.HexToAddress("0xc0de")
	gspec := &types.Genesis{
		Config: chain.TestChainBerlinConfig,
		Alloc:  types.GenesisAlloc{contract: {Balance: new(big.Int), Code: code}},
	}
	m := execmoduletester.New(tb, execmoduletester.WithGenesisSpec(gspec))
	blocks, err := m.GenerateChain(1, func(int, *blockgen.BlockGen) {})
	require.NoError(tb, err)
	require.NoError(tb, m.InsertChain(blocks))

	server := rpc.NewServer(50, false, false, false, log.New(), 100)
	require.NoError(tb, server.RegisterName("eth", EthAPI(newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil))))
	tb.Cleanup(server.Stop)

	serve = func(body string) string {
		rec := httptest.NewRecorder()
		req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, "/", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		server.ServeHTTP(rec, req)
		return rec.Body.String()
	}
	getCode = `{"jsonrpc":"2.0","id":1,"method":"eth_getCode","params":["` + contract.Hex() + `","latest"]}`
	call = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"` + contract.Hex() + `"},"latest"]}`
	want = `{"jsonrpc":"2.0","id":1,"result":"` + hexutil.Encode(code) + `"}`
	return serve, getCode, call, want
}

func TestLargeResultServedWhole(t *testing.T) {
	serve, getCode, call, want := largeResultServer(t)
	require.JSONEq(t, want, serve(getCode))
	require.JSONEq(t, want, serve(call))
}
