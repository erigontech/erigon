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

package engineapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

type npV5Keeper struct {
	payloads []*engine_types.ExecutionPayload
	hashes   [][]common.Hash
	requests [][]hexutil.Bytes
}

func (s *npV5Keeper) NewPayloadV5(ctx context.Context, payload *engine_types.ExecutionPayload,
	expectedBlobHashes []common.Hash, parentBeaconBlockRoot *common.Hash, executionRequests []hexutil.Bytes,
) (*engine_types.PayloadStatus, error) {
	s.payloads = append(s.payloads, payload)
	s.hashes = append(s.hashes, expectedBlobHashes)
	s.requests = append(s.requests, executionRequests)
	return &engine_types.PayloadStatus{Status: engine_types.ValidStatus}, nil
}

func reusePayload(fill byte) *engine_types.ExecutionPayload {
	zero, slot := hexutil.Uint64(0), hexutil.Uint64(1)
	bal := hexutil.Bytes(bytes.Repeat([]byte{fill}, 3<<20))
	return &engine_types.ExecutionPayload{
		LogsBloom:       make([]byte, 256),
		ExtraData:       []byte{fill},
		BaseFeePerGas:   new(hexutil.U256),
		Transactions:    []hexutil.Bytes{bytes.Repeat([]byte{fill}, 1<<20), {fill, fill}},
		Withdrawals:     []*types.Withdrawal{},
		BlobGasUsed:     &zero,
		ExcessBlobGas:   &zero,
		SlotNumber:      &slot,
		BlockAccessList: &bal,
	}
}

// TestNewPayloadV5ReusedBodyKeepsParams checks that the params of a served newPayload do not
// share memory with the request body, which the server reuses for the next request.
func TestNewPayloadV5ReusedBodyKeepsParams(t *testing.T) {
	keeper := &npV5Keeper{}
	srv := rpc.NewServer(1, false, false, true, log.New(), 0)
	defer srv.Stop()
	srv.SetTrustContentLength(true)
	srv.SetReuseBodyBuffer()
	require.NoError(t, srv.RegisterName("engine", keeper))

	serve := func(fill byte) []byte {
		payload, err := json.Marshal(reusePayload(fill))
		require.NoError(t, err)
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"engine_newPayloadV5","params":[%s,[%q],%q,[%q]]}`,
			payload, common.Hash{fill}, common.Hash{0x42}, hexutil.Bytes{fill, fill})
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewReader([]byte(body)))
		r.Header.Set("content-type", "application/json")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		return payload
	}
	first := serve(0xaa)
	serve(0x55)

	got, err := json.Marshal(keeper.payloads[0])
	require.NoError(t, err)
	require.Equal(t, first, got)
	require.Equal(t, []common.Hash{{0xaa}}, keeper.hashes[0])
	require.Equal(t, []hexutil.Bytes{{0xaa, 0xaa}}, keeper.requests[0])
}
