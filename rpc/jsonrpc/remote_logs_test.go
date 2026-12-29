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
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcservices"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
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

// onBlockClient runs the next of steps after it returned a block above genesis.
type onBlockClient struct {
	remoteproto.ETHBACKENDClient
	steps []func()
}

func (c *onBlockClient) Block(ctx context.Context, req *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	reply, err := c.ETHBACKENDClient.Block(ctx, req, opts...)
	if req.BlockHeight > 0 && len(c.steps) > 0 {
		step := c.steps[0]
		c.steps = c.steps[1:]
		step()
	}
	return reply, err
}

// TestRemoteLogsRenewedView checks scans whose remote tx is renewed after the first block with logs. A reorg of the
// range fails the scan, which would otherwise return logs of two forks. Other new blocks do not: every scan longer than
// the lifetime of a remote tx sees some.
func TestRemoteLogsRenewedView(t *testing.T) {
	for _, method := range []string{"eth_getLogs", "erigon_getLogs", "erigon_getLatestLogs", "erigon_getLatestLogs/logCount", "erigon_getLatestLogs/blockCount"} {
		for _, tc := range []struct {
			name      string
			reorgFrom int
			end       uint64
			wantErr   bool
			second    string // what happens after the second block with logs
		}{
			{"reorg", 1, 2, true, ""},
			{"reorgOfLastBlock", 2, 2, true, ""},
			{"reorgAboveRange", 3, 2, false, ""},
			{"newBlock", 4, 2, false, ""},
			{"newBlockPastHead", 4, 9, false, ""},
			{"reorgPastHead", 3, 9, true, ""},
			{"undoneReorg", 1, 2, true, "undo"},
			{"reorgInLastBlock", 1, 2, true, "reorg"},
			{"reorgAfterNewBlock", 4, 3, true, "longerReorg"},
		} {
			if method == "eth_getLogs" && tc.end > 3 {
				continue // rejects a range past the head
			}
			if method == "erigon_getLatestLogs/blockCount" && tc.second == "reorg" {
				continue // stops before it reads the second block
			}
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				m := newLogsTestModule(t)
				chain := func(length, from int) *blockgen.ChainPack {
					pack, err := m.GenerateChain(length, func(i int, b *blockgen.BlockGen) {
						topic := common.Hash{1, byte(i)}
						if i+1 >= from {
							topic[0] = 2
						}
						logTopicAt(t, -1, topic)(i, b)
					})
					require.NoError(t, err)
					return pack
				}
				before, after, longer, longerReorg := chain(3, 4), chain(4, tc.reorgFrom), chain(5, 6), chain(5, 1)
				require.NoError(t, m.InsertChain(before))
				synctest.Test(t, func(t *testing.T) {
					_, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
					db, _ := remoteHistoryDB(t, m.DB)
					last := min(tc.end, 3)
					becomes := func(pack *blockgen.ChainPack) func() {
						return func() {
							require.NoError(t, m.InsertChain(pack))
							time.Sleep(remotedbserver.MaxTxTTL + time.Nanosecond)
						}
					}
					client := &onBlockClient{remoteproto.NewETHBACKENDClient(conn), []func(){becomes(after)}}
					switch tc.second {
					case "undo":
						client.steps = append(client.steps, becomes(longer))
					case "longerReorg":
						client.steps = append(client.steps, becomes(longerReorg))
					case "reorg":
						client.steps = []func(){func() {}, becomes(after)}
					}
					crit := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: new(big.Int).SetUint64(tc.end)}
					query := remoteLogQuery(m, db, client, method, crit)
					if strings.HasPrefix(method, "erigon_getLatestLogs") {
						options := filters.LogFilterOptions{BlockCount: 10}
						switch method {
						case "erigon_getLatestLogs/logCount":
							options = filters.LogFilterOptions{LogCount: last}
						case "erigon_getLatestLogs/blockCount":
							options = filters.LogFilterOptions{BlockCount: last - 1}
							last--
						}
						api := NewErigonAPI(remoteLogBase(m, db, client), db, nil)
						query = func() (types.Logs, error) { return api.GetLatestLogs(m.Ctx, crit, options) }
					}

					logs, err := query()
					if tc.wantErr {
						require.ErrorIs(t, err, errBlockNotCanonical)
						return
					}
					require.NoError(t, err)
					require.Len(t, logs, int(last))
					for _, l := range logs {
						require.Equal(t, before.Blocks[l.BlockNumber-1].Hash(), l.BlockHash)
					}
				})
			})
		}
	}
}
