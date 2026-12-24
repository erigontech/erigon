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

package freezeblocks_test

import (
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

type oldNodeClient struct {
	remoteproto.ETHBACKENDClient
}

func (c oldNodeClient) Block(ctx context.Context, in *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	in = proto.Clone(in).(*remoteproto.BlockRequest)
	in.TxnHashesOnly = false
	return c.ETHBACKENDClient.Block(ctx, in, opts...)
}

type countingBackendClient struct {
	remoteproto.ETHBACKENDClient
	calls      int
	replyBytes int
	reply      *remoteproto.BlockReply
}

func (c *countingBackendClient) Block(ctx context.Context, in *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	reply, err := c.ETHBACKENDClient.Block(ctx, in, opts...)
	c.calls++
	c.replyBytes += proto.Size(reply)
	c.reply = reply
	return reply, err
}

type cutHashesClient struct {
	remoteproto.ETHBACKENDClient
}

func (c cutHashesClient) Block(ctx context.Context, in *remoteproto.BlockRequest, opts ...grpc.CallOption) (*remoteproto.BlockReply, error) {
	reply, err := c.ETHBACKENDClient.Block(ctx, in, opts...)
	if err == nil {
		reply.TxnHashes = reply.TxnHashes[:len(reply.TxnHashes)-1]
	}
	return reply, err
}

func TestRemoteBlockTxnHashes(t *testing.T) {
	m := execmoduletester.New(t)
	txns := freezeblocks.MakeBodyRlpTransactions(t)
	withdrawals := []*types.Withdrawal{{Index: 1, Validator: 2, Address: common.Address{3}, Amount: 4}}
	uncles := []*types.Header{{Number: *uint256.NewInt(1), Extra: []byte("uncle")}}
	newBlock := func(num uint64, txns []types.Transaction, uncles []*types.Header, withdrawals []*types.Withdrawal) *types.Block {
		return types.NewBlock(&types.Header{Number: *uint256.NewInt(num), BaseFee: uint256.NewInt(1)}, txns, uncles, nil, withdrawals, nil)
	}
	cases := []struct {
		name    string
		block   *types.Block
		missing bool
	}{
		{name: "transactions before Shanghai", block: newBlock(1, txns, nil, nil)},
		{name: "withdrawals", block: newBlock(2, txns, nil, withdrawals)},
		{name: "empty withdrawals", block: newBlock(3, txns, nil, []*types.Withdrawal{})},
		{name: "uncles", block: newBlock(4, txns, uncles, nil)},
		{name: "no transactions", block: newBlock(5, nil, nil, []*types.Withdrawal{})},
		{name: "missing block", block: newBlock(9, nil, nil, nil), missing: true},
	}
	require.NoError(t, m.DB.Update(t.Context(), func(tx kv.RwTx) error {
		for _, tc := range cases {
			if tc.missing {
				continue
			}
			if err := rawdb.WriteBlock(tx, tc.block); err != nil {
				return err
			}
		}
		return nil
	}))
	ctx, conn := rpcdaemontest.CreateTestGrpcConn(t, m)
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	client := remoteproto.NewETHBACKENDClient(conn)
	for _, node := range []struct {
		name        string
		client      remoteproto.ETHBACKENDClient
		sendsHashes bool
	}{
		{"new node", client, true},
		{"old node", oldNodeClient{client}, false},
	} {
		t.Run(node.name, func(t *testing.T) {
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					hash, num := tc.block.Hash(), tc.block.NumberU64()
					want, wantHashes, wantSize, err := m.BlockReader.BlockTxnHashes(ctx, tx, hash, num)
					require.NoError(t, err)

					counting := &countingBackendClient{ETHBACKENDClient: node.client}
					got, gotHashes, gotSize, err := freezeblocks.NewRemoteBlockReader(counting).BlockTxnHashes(ctx, nil, hash, num)
					require.NoError(t, err)
					require.Equal(t, 1, counting.calls)
					require.Equal(t, wantHashes, gotHashes)
					require.Equal(t, wantSize, gotSize)
					if tc.missing {
						require.Nil(t, want)
						require.Nil(t, got)
						return
					}
					require.Equal(t, node.sendsHashes, counting.reply.Size != 0)
					sentHashes := 0
					if node.sendsHashes {
						sentHashes = len(wantHashes) * length.Hash
					}
					require.Len(t, counting.reply.TxnHashes, sentHashes)
					require.Equal(t, hash, got.Hash())
					require.Empty(t, got.Transactions())
					require.Equal(t, want.Withdrawals(), got.Withdrawals())
					require.Len(t, got.Uncles(), len(want.Uncles()))
					for i, uncle := range want.Uncles() {
						require.Equal(t, uncle.Hash(), got.Uncles()[i].Hash())
					}
				})
			}
		})
	}

	t.Run("cut hashes", func(t *testing.T) {
		_, _, _, err := freezeblocks.NewRemoteBlockReader(cutHashesClient{client}).BlockTxnHashes(ctx, nil, cases[0].block.Hash(), 1)
		require.ErrorContains(t, err, "transaction hashes")
	})
}
