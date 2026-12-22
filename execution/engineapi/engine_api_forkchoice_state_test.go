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
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/jwt"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/testlog"
	enginetypes "github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/engineapi/engineapitester"
	"github.com/erigontech/erigon/rpc"
)

func TestIncompleteForkchoiceStateChangesNothing(t *testing.T) {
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

		forkchoice := func() (hashes [3]common.Hash) {
			for i, number := range []rpc.BlockNumber{rpc.LatestBlockNumber, rpc.SafeBlockNumber, rpc.FinalizedBlockNumber} {
				block, err := eat.RpcApiClient.GetBlockByNumber(ctx, number, false)
				require.NoError(t, err)
				hashes[i] = block.Hash
			}
			return hashes
		}
		before := forkchoice()
		payload, err := eat.MockCl.BuildNewPayload(ctx)
		require.NoError(t, err)
		status, err := eat.MockCl.InsertNewPayload(ctx, payload)
		require.NoError(t, err)
		require.Equal(t, enginetypes.ValidStatus, status.Status)

		// Non-zero checkpoints, so a handler that applies them before it rejects the request changes the forkchoice.
		validHead := payload.ExecutionPayload.BlockHash
		complete := map[string]any{"headBlockHash": validHead, "safeBlockHash": validHead, "finalizedBlockHash": validHead}
		var response enginetypes.ForkChoiceUpdatedResponse
		for _, head := range []common.Hash{validHead, {0xde}} {
			for _, field := range []string{"safeBlockHash", "finalizedBlockHash"} {
				for _, renamed := range []string{"", strings.ToUpper(field[:1]) + field[1:]} {
					state := maps.Clone(complete)
					state["headBlockHash"] = head
					delete(state, field)
					if renamed != "" {
						state[renamed] = complete[field]
					}
					err := client.CallContext(ctx, &response, "engine_forkchoiceUpdatedV3", state, nil)
					var rpcErr rpc.Error
					require.ErrorAs(t, err, &rpcErr, "head %s, %s missing, key %q", head, field, renamed)
					require.Equal(t, -32602, rpcErr.ErrorCode(), "head %s, %s missing, key %q", head, field, renamed)
				}
			}
		}
		require.Equal(t, before, forkchoice())

		require.NoError(t, client.CallContext(ctx, &response, "engine_forkchoiceUpdatedV3", complete, nil))
		require.Equal(t, enginetypes.ValidStatus, response.PayloadStatus.Status)
		require.Equal(t, [3]common.Hash{validHead, validHead, validHead}, forkchoice())
	})
}
