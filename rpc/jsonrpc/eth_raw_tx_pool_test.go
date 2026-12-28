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
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/gointerfaces/txpoolproto"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

type onePendingTxPool struct {
	stubTxPoolClient
	rlp []byte
}

func (p onePendingTxPool) Transactions(_ context.Context, in *txpoolproto.TransactionsRequest, _ ...grpc.CallOption) (*txpoolproto.TransactionsReply, error) {
	reply := &txpoolproto.TransactionsReply{RlpTxs: make([][]byte, len(in.Hashes))}
	for i := range in.Hashes {
		reply.RlpTxs[i] = p.rlp
	}
	return reply, nil
}

func TestGetRawTransactionByHashReturnsPoolTransaction(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	txn, err := types.SignTx(types.NewTransaction(1000, common.Address{1}, uint256.NewInt(1), params.TxGas, uint256.NewInt(common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	var buf bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&buf))

	api := newEthApiForTest(newBaseApiForTest(m), m.DB, onePendingTxPool{rlp: buf.Bytes()}, nil)

	pending, err := api.GetTransactionByHash(context.Background(), txn.Hash())
	require.NoError(t, err)
	require.NotNil(t, pending, "eth_getTransactionByHash sees the pool transaction")

	raw, err := api.GetRawTransactionByHash(context.Background(), txn.Hash())
	require.NoError(t, err)
	require.Equal(t, hexutil.Bytes(buf.Bytes()), raw, "eth_getRawTransactionByHash must return the pool transaction too")
}

func TestTransactionByHashNotInPool(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiForTest(m)
	hash := common.Hash{1}

	for name, pool := range map[string]txpoolproto.TxpoolClient{
		"unknown hash":                 onePendingTxPool{rlp: []byte{}},
		"empty pool reply":             failingTxPool{},
		"no pool client":               nil,
		"pool disabled, direct client": failingTxPool{err: txpool.ErrPoolDisabled},
		"pool disabled, remote client": failingTxPool{err: status.Error(codes.Unknown, txpool.ErrPoolDisabled.Error())},
		"pool not reachable":           failingTxPool{err: status.Error(codes.Unavailable, "connection refused")},
	} {
		t.Run(name, func(t *testing.T) {
			api := newEthApiForTest(base, m.DB, pool, nil)

			txn, err := api.GetTransactionByHash(t.Context(), hash)
			require.NoError(t, err)
			require.Nil(t, txn)

			raw, err := api.GetRawTransactionByHash(t.Context(), hash)
			require.NoError(t, err)
			require.Nil(t, raw)
		})
	}

	t.Run("pool error", func(t *testing.T) {
		poolErr := errors.New("pool failed")
		api := newEthApiForTest(base, m.DB, failingTxPool{err: poolErr}, nil)

		_, err := api.GetTransactionByHash(t.Context(), hash)
		require.ErrorIs(t, err, poolErr)
		_, err = api.GetRawTransactionByHash(t.Context(), hash)
		require.ErrorIs(t, err, poolErr)
	})
}

func TestPendingTransactionCountWithoutPool(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	base := newBaseApiForTest(m)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	pending := rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)
	want, err := newEthApiForTest(base, m.DB, nil, nil).GetTransactionCount(t.Context(), m.Address, &latest)
	require.NoError(t, err)
	require.NotZero(t, *want)

	for name, pool := range map[string]txpoolproto.TxpoolClient{
		"no pool client":               nil,
		"pool disabled, direct client": failingTxPool{err: txpool.ErrPoolDisabled},
		"pool disabled, remote client": failingTxPool{err: status.Error(codes.Unknown, txpool.ErrPoolDisabled.Error())},
	} {
		t.Run(name, func(t *testing.T) {
			api := newEthApiForTest(base, m.DB, pool, nil)
			got, err := api.GetTransactionCount(t.Context(), m.Address, &pending)
			require.NoError(t, err)
			require.Equal(t, want, got)

			filled, err := api.FillTransaction(t.Context(), ethapi.CallArgs{From: &m.Address, To: &common.Address{1}})
			require.NoError(t, err)
			require.Equal(t, *want, filled.Tx.Nonce)
		})
	}

	t.Run("pool not reachable", func(t *testing.T) {
		poolErr := status.Error(codes.Unavailable, "connection refused")
		api := newEthApiForTest(base, m.DB, failingTxPool{err: poolErr}, nil)
		_, err := api.GetTransactionCount(t.Context(), m.Address, &pending)
		require.ErrorIs(t, err, poolErr)
	})
}
