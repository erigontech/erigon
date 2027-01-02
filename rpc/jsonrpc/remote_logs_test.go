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
	"math/big"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/rpc/filters"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

type logBlockClient struct {
	remoteproto.ETHBACKENDClient
	next      remoteproto.ETHBACKENDClient
	canonical remoteproto.ETHBACKENDClient
	override  *remoteproto.BlockReply
	onBlock   func() // after the first reply with block 1
	calls     int
	total     int
}

func (c *logBlockClient) CanonicalHash(ctx context.Context, req *remoteproto.CanonicalHashRequest, opts ...grpc.CallOption) (*remoteproto.CanonicalHashReply, error) {
	if c.canonical != nil {
		return c.canonical.CanonicalHash(ctx, req, opts...)
	}
	return c.ETHBACKENDClient.CanonicalHash(ctx, req, opts...)
}

func (c *logBlockClient) Block(ctx context.Context, req *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	c.total++
	if req.BlockHeight != 1 {
		return c.ETHBACKENDClient.Block(ctx, req, opts...)
	}
	c.calls++
	if c.override != nil {
		return c.override, nil
	}
	reply, err := c.ETHBACKENDClient.Block(ctx, req, opts...)
	if c.onBlock != nil && c.calls == 1 {
		c.onBlock()
	}
	if c.next != nil {
		c.ETHBACKENDClient = c.next
	}
	return reply, err
}

func remoteLogBase(m *execmoduletester.ExecModuleTester, db kv.TemporalRoDB, client remoteproto.ETHBACKENDClient) *BaseAPI {
	backend := rpcservices.NewRemoteBackend(client, db, freezeblocks.NewRemoteBlockReader(client))
	return NewBaseApi(nil, m.StateCache, backend, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
}

func remoteLogQuery(m *execmoduletester.ExecModuleTester, db kv.TemporalRoDB, client remoteproto.ETHBACKENDClient, method string, crit filters.FilterCriteria) func() (types.Logs, error) {
	base := remoteLogBase(m, db, client)
	switch method {
	case "erigon_getLogs":
		api := NewErigonAPI(base, db, nil)
		return func() (types.Logs, error) { return api.GetLogs(m.Ctx, crit) }
	case "erigon_getLatestLogs":
		api := NewErigonAPI(base, db, nil)
		return func() (types.Logs, error) { return api.GetLatestLogs(m.Ctx, crit, filters.LogFilterOptions{}) }
	}
	api := newEthApiForTest(base, db, nil, nil)
	return func() (types.Logs, error) { return logsOf(api.GetLogs(m.Ctx, crit)) }
}

func TestRemoteLogsUseOneBlock(t *testing.T) {
	chain := func(topic byte) (*execmoduletester.ExecModuleTester, remoteproto.ETHBACKENDClient, []*types.Block) {
		m := newLogsTestModule(t)
		blocks, err := m.GenerateChain(2, func(i int, b *blockgen.BlockGen) {
			for j := range 2 {
				logTopicAt(t, -1, common.Hash{topic, byte(j)})(i, b)
			}
		})
		require.NoError(t, err)
		require.NoError(t, m.InsertChain(blocks))
		_, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
		return m, remoteproto.NewETHBACKENDClient(conn), blocks.Blocks
	}
	m, first, blocks := chain(1)
	_, second, other := chain(2)
	want := blocks[0]
	require.Equal(t, want.ParentHash(), other[0].ParentHash())
	require.NotEqual(t, want.Hash(), other[0].Hash())
	db, _ := remoteHistoryDB(t, m.DB)
	check := func(t *testing.T, logs types.Logs, b *types.Block, method string) {
		t.Helper()
		require.Len(t, logs, 2)
		for pos, l := range logs {
			i := pos
			if method == "erigon_getLatestLogs" {
				i = len(logs) - 1 - pos
			}
			require.Equal(t, b.Hash(), l.BlockHash)
			require.Equal(t, i, int(l.TxIndex))
			require.Equal(t, b.Transactions()[i].Hash(), l.TxHash)
			require.Equal(t, common.Hash{1, byte(i)}, l.Topics[0])
		}
	}
	t.Run("headCache", func(t *testing.T) {
		client := &logBlockClient{ETHBACKENDClient: first, canonical: second}
		api := newEthApiForTest(remoteLogBase(m, db, client), db, nil, nil)
		logs, err := logsOf(api.GetLogs(m.Ctx, singleBlock(2)))
		require.NoError(t, err)
		check(t, logs, blocks[1], "eth_getLogs")
		head := api.headLogs.Load()
		require.NotNil(t, head)
		require.Equal(t, blocks[1].Hash(), head.hash)
	})
	wrong, err := rlp.EncodeToBytes(other[0])
	require.NoError(t, err)
	short, err := rlp.EncodeToBytes(types.NewBlockFromStorage(want.Hash(), want.Header(), want.Transactions()[:1], nil, nil, nil))
	require.NoError(t, err)
	for _, method := range []string{"eth_getLogs", "erigon_getLogs", "erigon_getLatestLogs"} {
		t.Run(method+"/reorg", func(t *testing.T) {
			client := &logBlockClient{ETHBACKENDClient: first, next: second}
			logs, err := remoteLogQuery(m, db, client, method, singleBlock(1))()
			require.NoError(t, err)
			check(t, logs, want, method)
			require.Equal(t, 1, client.calls)
		})
		t.Run(method+"/view", func(t *testing.T) {
			for i, b := range blocks {
				client := &logBlockClient{ETHBACKENDClient: first, canonical: second}
				query := remoteLogQuery(m, db, client, method, singleBlock(int64(i+1)))
				for range 2 {
					logs, err := query()
					require.NoError(t, err)
					check(t, logs, b, method)
				}
			}
		})
		for _, tc := range []struct {
			name string
			rlp  []byte
			err  string
		}{
			{"missing", nil, "header not found: 1"},
			{"wrongBlock", wrong, "block hash mismatch"},
			{"shortBody", short, "transaction not found at block 1, index 1"},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				client := &logBlockClient{ETHBACKENDClient: first, override: &remoteproto.BlockReply{BlockRlp: tc.rlp}}
				query := remoteLogQuery(m, db, client, method, singleBlock(1))
				_, err := query()
				require.ErrorContains(t, err, tc.err)
				client.override = nil
				logs, err := query()
				require.NoError(t, err)
				check(t, logs, want, method)
				require.Equal(t, 2, client.calls)
			})
		}
	}
}

// TestRemoteLogsReorgDuringLongScan checks that a scan which runs for long returns the logs of one fork, when a reorg
// replaces its blocks meanwhile.
func TestRemoteLogsReorgDuringLongScan(t *testing.T) {
	m := newLogsTestModule(t)
	chain := func(topic byte, length int) *blockgen.ChainPack {
		pack, err := m.GenerateChain(length, logTopicAt(t, -1, common.Hash{topic}))
		require.NoError(t, err)
		return pack
	}
	requested, replacement := chain(1, 3), chain(2, 4)
	require.NoError(t, m.InsertChain(requested))
	// m's exec workers keep goroutines started outside the bubble, so the reorg runs outside it too.
	reorg, reorged := make(chan struct{}), make(chan error)
	go func() {
		<-reorg
		reorged <- m.InsertChain(replacement)
	}()
	synctest.Test(t, func(t *testing.T) {
		_, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
		db, _ := remoteHistoryDB(t, m.DB)
		client := &logBlockClient{ETHBACKENDClient: remoteproto.NewETHBACKENDClient(conn), onBlock: func() {
			reorg <- struct{}{}
			require.NoError(t, <-reorged)
			time.Sleep(time.Hour)
		}}
		logs, err := remoteLogQuery(m, db, client, "eth_getLogs", filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(2)})()
		require.NoError(t, err)
		require.Len(t, logs, 2)
		for i, l := range logs {
			require.Equal(t, requested.Blocks[i].Hash(), l.BlockHash)
			require.Equal(t, common.Hash{1}, l.Topics[0])
		}
	})
}
