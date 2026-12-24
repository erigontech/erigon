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
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
)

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

func BenchmarkRemoteBlockTxnHashes(b *testing.B) {
	m := execmoduletester.New(b)
	txns := freezeblocks.MakeBodyRlpTransactions(b)
	withdrawals := make([]*types.Withdrawal, 16)
	for i := range withdrawals {
		withdrawals[i] = &types.Withdrawal{Address: common.Address{2}, Amount: 1}
	}
	block := types.NewBlock(&types.Header{Number: *uint256.NewInt(1), BaseFee: uint256.NewInt(1)}, txns, nil, nil, withdrawals, nil)
	require.NoError(b, m.DB.Update(b.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteBlock(tx, block); err != nil {
			return err
		}
		return rawdb.WriteSenders(tx, block.Hash(), 1, make([]common.Address, len(txns)))
	}))
	ctx, conn := rpcdaemontest.CreateTestGrpcConn(b, m)
	client := &countingBackendClient{ETHBACKENDClient: remoteproto.NewETHBACKENDClient(conn)}
	remote := freezeblocks.NewRemoteBlockReader(client)

	b.ReportAllocs()
	for b.Loop() {
		read, txnHashes, _, err := remote.BlockTxnHashes(ctx, nil, block.Hash(), 1)
		if err != nil || read == nil || len(txnHashes) != len(txns) {
			b.Fatal(err, read == nil, len(txnHashes))
		}
	}
	b.ReportMetric(float64(client.replyBytes)/float64(b.N), "reply-B/op")
}
