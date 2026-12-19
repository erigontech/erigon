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
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

type logBlockClient struct {
	remoteproto.ETHBACKENDClient
	next    remoteproto.ETHBACKENDClient
	calls   int
	wrong   bool
	missing bool
}

func (c *logBlockClient) Block(ctx context.Context, req *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	if req.BlockHeight != 1 {
		return c.ETHBACKENDClient.Block(ctx, req, opts...)
	}
	c.calls++
	if c.missing {
		return &remoteproto.BlockReply{}, nil
	}
	if c.wrong {
		req = &remoteproto.BlockRequest{BlockHeight: 2}
	}
	reply, err := c.ETHBACKENDClient.Block(ctx, req, opts...)
	if c.next != nil {
		c.ETHBACKENDClient = c.next
	}
	return reply, err
}

func remoteLogQuery(m *execmoduletester.ExecModuleTester, db kv.TemporalRoDB, client remoteproto.ETHBACKENDClient, method string) func() (types.Logs, error) {
	backend := rpcservices.NewRemoteBackend(client, db, freezeblocks.NewRemoteBlockReader(client))
	base := NewBaseApi(nil, m.StateCache, backend, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
	crit := singleBlock(1)
	if method == "erigon_getLatestLogs" {
		api := NewErigonAPI(base, db, nil)
		return func() (types.Logs, error) { return api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{}) }
	}
	api := newEthApiForTest(base, db, nil, nil)
	return func() (types.Logs, error) { return logsOf(api.GetLogs(m.Ctx, crit)) }
}

func TestRemoteLogsUseOneBlock(t *testing.T) {
	chain := func(topic byte) (*execmoduletester.ExecModuleTester, remoteproto.ETHBACKENDClient, *types.Block) {
		m := newLogsTestModule(t)
		blocks, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
			for j := range 2 {
				logTopicAt(t, 0, common.Hash{topic, byte(j)})(i, b)
			}
		})
		require.NoError(t, err)
		require.NoError(t, m.InsertChain(blocks))
		_, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
		return m, remoteproto.NewETHBACKENDClient(conn), blocks.Blocks[0]
	}
	m, first, want := chain(1)
	_, second, other := chain(2)
	require.Equal(t, want.ParentHash(), other.ParentHash())
	require.NotEqual(t, want.Hash(), other.Hash())
	db, _ := remoteHistoryDB(t, m.DB)
	for _, method := range []string{"eth_getLogs", "erigon_getLatestLogs"} {
		t.Run(method+"/reorg", func(t *testing.T) {
			client := &logBlockClient{ETHBACKENDClient: first, next: second}
			logs, err := remoteLogQuery(m, db, client, method)()
			require.NoError(t, err)
			require.Len(t, logs, 2)
			for _, l := range logs {
				require.Equal(t, want.Hash(), l.BlockHash)
				require.Equal(t, want.Transactions()[l.TxIndex].Hash(), l.TxHash)
				require.Equal(t, byte(1), l.Topics[0][0])
			}
			require.Equal(t, 1, client.calls)
		})
		t.Run(method+"/missing", func(t *testing.T) {
			client := &logBlockClient{ETHBACKENDClient: first, missing: true}
			_, err := remoteLogQuery(m, db, client, method)()
			require.ErrorContains(t, err, "header not found: 1")
		})
		t.Run(method+"/wrongBlock", func(t *testing.T) {
			client := &logBlockClient{ETHBACKENDClient: first, wrong: true}
			query := remoteLogQuery(m, db, client, method)
			_, err := query()
			require.ErrorContains(t, err, "block hash mismatch")
			client.wrong = false
			logs, err := query()
			require.NoError(t, err)
			require.Len(t, logs, 2)
			require.Equal(t, want.Hash(), logs[0].BlockHash)
			require.Equal(t, 2, client.calls)
		})
	}
}
