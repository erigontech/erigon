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
	"github.com/erigontech/erigon/rpc/rpccfg"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

type failingTxPool struct {
	stubTxPoolClient
	err error
}

func (p failingTxPool) Transactions(context.Context, *txpoolproto.TransactionsRequest, ...grpc.CallOption) (*txpoolproto.TransactionsReply, error) {
	return &txpoolproto.TransactionsReply{}, p.err
}

func (p failingTxPool) Nonce(context.Context, *txpoolproto.NonceRequest, ...grpc.CallOption) (*txpoolproto.NonceReply, error) {
	return nil, p.err
}

func TestDebugGetRawTransactionFromPool(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	txn, err := types.SignTx(types.NewTransaction(1000, common.Address{1}, uint256.NewInt(1), params.TxGas, uint256.NewInt(common.GWei), nil), *types.LatestSignerForChainID(m.ChainConfig.ChainID), m.Key)
	require.NoError(t, err)
	var buf bytes.Buffer
	require.NoError(t, txn.MarshalBinary(&buf))

	newAPI := func(pool txpoolproto.TxpoolClient) *DebugAPIImpl {
		api := NewPrivateDebugAPI(newBaseApiForTest(m), m.DB, nil, &rpccfg.DebugApiConfig{})
		api.txPool = pool
		return api
	}

	t.Run("pool transaction", func(t *testing.T) {
		raw, err := newAPI(onePendingTxPool{rlp: buf.Bytes()}).GetRawTransaction(t.Context(), txn.Hash())
		require.NoError(t, err)
		require.Equal(t, hexutil.Bytes(buf.Bytes()), raw)
	})

	t.Run("unknown hash", func(t *testing.T) {
		raw, err := newAPI(onePendingTxPool{rlp: []byte{}}).GetRawTransaction(t.Context(), txn.Hash())
		require.NoError(t, err)
		require.Nil(t, raw)
	})

	t.Run("empty pool reply", func(t *testing.T) {
		raw, err := newAPI(failingTxPool{}).GetRawTransaction(t.Context(), txn.Hash())
		require.NoError(t, err)
		require.Nil(t, raw)
	})

	t.Run("no pool client", func(t *testing.T) {
		raw, err := newAPI(nil).GetRawTransaction(t.Context(), txn.Hash())
		require.NoError(t, err)
		require.Nil(t, raw)
	})

	for name, poolErr := range map[string]error{
		"pool disabled, direct client": txpool.ErrPoolDisabled,
		"pool disabled, remote client": status.Error(codes.Unknown, txpool.ErrPoolDisabled.Error()),
		"pool not reachable":           status.Error(codes.Unavailable, "connection refused"),
	} {
		t.Run(name, func(t *testing.T) {
			raw, err := newAPI(failingTxPool{err: poolErr}).GetRawTransaction(t.Context(), txn.Hash())
			require.NoError(t, err)
			require.Nil(t, raw)
		})
	}

	t.Run("pool error", func(t *testing.T) {
		poolErr := errors.New("pool unavailable")
		_, err := newAPI(failingTxPool{err: poolErr}).GetRawTransaction(t.Context(), txn.Hash())
		require.ErrorIs(t, err, poolErr)
	})
}
