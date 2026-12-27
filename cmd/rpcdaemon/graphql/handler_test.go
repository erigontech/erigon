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

package graphql

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
)

func TestGraphQLRequestBodyLimit(t *testing.T) {
	t.Parallel()

	h := CreateHandler(nil)
	send := func(body io.Reader, contentLength int64) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, body)
		req.Header.Set("Content-Type", "application/json")
		req.ContentLength = contentLength
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	small := `{"query":"{__typename}"}`
	rec := send(strings.NewReader(small), int64(len(small)))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	big := small + strings.Repeat(" ", maxRequestBodySize)
	rec = send(strings.NewReader(big), int64(len(big)))
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)

	rec = send(bytes.NewReader([]byte(big)), -1)
	require.NotEqual(t, http.StatusOK, rec.Code, "a body without Content-Length must be cut off at the limit too")
}

type overloadedGraphQLAPI struct{ jsonrpc.GraphQLAPI }

func (overloadedGraphQLAPI) GasPrice(context.Context) (string, error) {
	return "", kv.ErrReadTxLimitExceeded
}

func TestGraphQLReadTxLimitIsServiceUnavailable(t *testing.T) {
	t.Parallel()

	h := CreateHandler([]rpc.API{{Service: overloadedGraphQLAPI{}}})
	query := `{"query":"{gasPrice}"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, strings.NewReader(query))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	require.Equal(t, "1", rec.Header().Get("Retry-After"))
}

func TestGraphQLTransactionBeforeAndAfterMining(t *testing.T) {
	m := execmoduletester.New(t, execmoduletester.WithTxPool())
	txn, err := types.SignTx(types.NewTransaction(0, common.Address{1}, uint256.NewInt(1234), params.TxGas, uint256.NewInt(10*common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	var encoded bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&encoded))
	chain, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
		if i == 1 {
			b.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(chain.Slice(0, 1))) // starts the txpool

	h := CreateHandler(jsonrpc.APIList(m.DB, nil, direct.NewTxPoolClient(m.TxPoolGrpcServer), nil, nil, m.StateCache, m.BlockReader,
		&httpcfg.HttpCfg{GraphQLEnabled: true, Dirs: m.Dirs}, m.Engine, m.Log, nil, nil))
	send := func(query string) string {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, urlPath, strings.NewReader(`{"query":"`+strings.ReplaceAll(query, `"`, `\"`)+`"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Body.String()
	}

	hash := txn.Hash().Hex()
	query := `{transaction(hash:"` + hash + `"){hash value from{address} block{number} index status}}`
	want := func(minedFields string) string {
		return `{"data":{"transaction":{"hash":"` + hash + `","value":"0x4d2","from":{"address":"` + hexutil.Encode(m.Address[:]) + `"},` + minedFields + `}}}`
	}

	require.JSONEq(t, `{"data":{"transaction":null}}`, send(query))
	require.JSONEq(t, `{"data":{"sendRawTransaction":"`+hash+`"}}`, send(`mutation{sendRawTransaction(data:"`+hexutil.Encode(encoded.Bytes())+`")}`))
	require.JSONEq(t, want(`"block":null,"index":null,"status":null`), send(query))

	require.NoError(t, m.InsertChain(chain.Slice(1, 2)))
	require.JSONEq(t, want(`"block":{"number":"0x2"},"index":"0x0","status":"0x1"`), send(query))
}
