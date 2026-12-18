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

package engineapi_test

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/jwt"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	enginetypes "github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/rpc"
)

func TestIncompletePayloadIsNotInserted(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	eat, err := engineapitester.DefaultEngineApiTester(t.Context(), testlog.Logger(t, log.LvlDebug), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, eat.Close()) })
	eat.Run(t, func(ctx context.Context, t *testing.T, eat engineapitester.EngineApiTester) {
		client, err := rpc.DialHTTPWithClient(eat.EngineApiUrl, &http.Client{Transport: jwt.NewHttpRoundTripper(http.DefaultTransport, eat.JwtSecret)}, log.New())
		require.NoError(t, err)
		defer client.Close()

		built, err := eat.MockCl.BuildNewPayload(ctx)
		require.NoError(t, err)
		// With these values a missing field read as zero does not change the block hash.
		require.Empty(t, built.ExecutionPayload.Transactions)
		require.Zero(t, built.ExecutionPayload.GasUsed)
		encoded, err := json.Marshal(built.ExecutionPayload)
		require.NoError(t, err)
		var complete map[string]any
		require.NoError(t, json.Unmarshal(encoded, &complete))

		for field := range complete {
			for _, renamed := range []string{"", strings.ToUpper(field[:1]) + field[1:]} {
				payload := maps.Clone(complete)
				delete(payload, field)
				if renamed != "" {
					payload[renamed] = complete[field]
				}
				err := client.CallContext(ctx, new(enginetypes.PayloadStatus), "engine_newPayloadV5", payload, []common.Hash{}, built.ParentBeaconBlockRoot, []hexutil.Bytes{})
				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr, "%s missing, key %q", field, renamed)
				require.Equal(t, -32602, rpcErr.ErrorCode(), "%s missing, key %q", field, renamed)
			}
		}
		var block json.RawMessage
		require.NoError(t, client.CallContext(ctx, &block, "eth_getBlockByHash", built.ExecutionPayload.BlockHash, false))
		require.Equal(t, "null", string(block), "an incomplete payload was inserted")

		status, err := eat.MockCl.InsertNewPayload(ctx, built)
		require.NoError(t, err)
		require.Equal(t, enginetypes.ValidStatus, status.Status)
		require.NoError(t, eat.MockCl.UpdateForkChoice(ctx, built))
	})
}
