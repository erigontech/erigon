package engineapi

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/rpc"
)

func TestTheEngineListsAndServesTheProposalLookahead(t *testing.T) {
	e := NewEngineServer(log.New(), &chain.Config{ChainName: "mainnet"}, nil, nil, false, true, false, false, nil, nil, 0, 0)
	client := newEngineInProcClient(t, e)

	var capabilities []string
	require.NoError(t, client.Call(&capabilities, "engine_exchangeCapabilities", []string{}))
	require.Contains(t, capabilities, "engine_proposalLookaheadUpdatedV1")

	ok := []map[string]any{
		{"slot": "0x3", "timestamp": "0x10", "suggestedFeeRecipient": "0x0000000000000000000000000000000000000001", "targetGasLimit": "0x1c9c380"},
		{"slot": "0x7", "timestamp": "0x18", "suggestedFeeRecipient": "0x0000000000000000000000000000000000000002", "targetGasLimit": "0x1c9c380"},
	}
	var res any
	require.NoError(t, client.Call(&res, "engine_proposalLookaheadUpdatedV1", ok))
	require.Nil(t, res)
	require.NoError(t, client.Call(&res, "engine_proposalLookaheadUpdatedV1", []map[string]any{}))

	for name, bad := range map[string]any{
		"missing field":          []map[string]any{{"slot": "0x3", "timestamp": "0x10", "suggestedFeeRecipient": "0x0000000000000000000000000000000000000001"}},
		"short fee recipient":    []map[string]any{{"slot": "0x3", "timestamp": "0x10", "suggestedFeeRecipient": "0x01", "targetGasLimit": "0x1"}},
		"slot not increasing":    []map[string]any{ok[1], ok[0]},
		"proposals not an array": map[string]any{"slot": "0x3"},
	} {
		err := client.Call(&res, "engine_proposalLookaheadUpdatedV1", bad)
		var rpcErr rpc.Error
		require.True(t, errors.As(err, &rpcErr), "%s: %v", name, err)
		require.Equal(t, -32602, rpcErr.ErrorCode(), name)
	}

	tooMany := make([]map[string]any, 257)
	for i := range tooMany {
		tooMany[i] = map[string]any{"slot": hexQ(uint64(i)), "timestamp": hexQ(uint64(100 + i)), "suggestedFeeRecipient": "0x0000000000000000000000000000000000000001", "targetGasLimit": "0x1"}
	}
	err := client.Call(&res, "engine_proposalLookaheadUpdatedV1", tooMany)
	var rpcErr rpc.Error
	require.True(t, errors.As(err, &rpcErr), "%v", err)
	require.Equal(t, -38004, rpcErr.ErrorCode())
}

func hexQ(v uint64) string { return fmt.Sprintf("0x%x", v) }
