// Copyright 2026 The Erigon Authors
// This file is part of Erigon.

package stagedsync_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/engineapi"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync"
	"github.com/erigontech/erigon/rpc"
)

func TestNewPayloadV5ChecksCommittedNonceOnRetry(t *testing.T) {
	for _, tc := range []struct {
		changeNonce         bool
		wantStatus          engine_types.EngineStatus
		wantRunAfterRetries bool
	}{
		{changeNonce: false, wantStatus: engine_types.ValidStatus, wantRunAfterRetries: true},
		{changeNonce: true, wantStatus: engine_types.InvalidStatus, wantRunAfterRetries: false},
	} {
		t.Run(string(tc.wantStatus), func(t *testing.T) {
			genesis, block, ranAfterForcedRetries := stagedsync.NewBALRetryBlock(t, tc.changeNonce)
			m := execmoduletester.New(t,
				execmoduletester.WithGenesisSpec(genesis),
				execmoduletester.WithoutSystemContracts(),
				execmoduletester.WithExecWorkerCount(2),
			)
			require.Equal(t, block.ParentHash(), m.Genesis.Hash())
			ctx := t.Context()
			cfg := m.Cfg()
			downloader := engine_block_downloader.NewEngineBlockDownloader(ctx, m.Log, m.ExecModule, nil, nil, m.ChainConfig, cfg.Sync, nil)
			server := engineapi.NewEngineServer(
				m.Log, m.ChainConfig, m.ExecModule, downloader,
				false, /* caplin */
				false, /* internalCL */
				false, /* proposing */
				true,  /* consuming */
				nil, nil, cfg.FcuTimeout, cfg.Sync.MaxReorgDepth,
			)
			rpcServer := rpc.NewServer(1, false, false, false, m.Log, 0)
			t.Cleanup(rpcServer.Stop)
			require.NoError(t, rpcServer.RegisterAPI(server.API()))
			client := rpc.DialInProc(rpcServer, m.Log)
			t.Cleanup(client.Close)

			payload, err := engine_types.ExecutionPayloadFromBlock(block)
			require.NoError(t, err)
			var status engine_types.PayloadStatus
			err = client.CallContext(ctx, &status, "engine_newPayloadV5",
				payload, []common.Hash{}, block.HeaderNoCopy().ParentBeaconBlockRoot, []hexutil.Bytes{},
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantStatus, status.Status)
			require.Equal(t, tc.wantRunAfterRetries, ranAfterForcedRetries(), "the last transaction should run past the forced retries only in the control case")
		})
	}
}
