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

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/rpc"
)

type byHashCall struct {
	name string
	call func(hash common.Hash) (any, error)
}

func byHashCalls(ctx context.Context, api *APIImpl) []byHashCall {
	return []byHashCall{
		{"eth_getBlockByHash", func(h common.Hash) (any, error) {
			return api.GetBlockByHash(ctx, rpc.BlockNumberOrHashWithHash(h, true), false)
		}},
		{"eth_getBlockTransactionCountByHash", func(h common.Hash) (any, error) {
			return api.GetBlockTransactionCountByHash(ctx, h)
		}},
		{"eth_getTransactionByBlockHashAndIndex", func(h common.Hash) (any, error) {
			return api.GetTransactionByBlockHashAndIndex(ctx, h, 0)
		}},
		{"eth_getRawTransactionByBlockHashAndIndex", func(h common.Hash) (any, error) {
			return api.GetRawTransactionByBlockHashAndIndex(ctx, h, 0)
		}},
		{"eth_getUncleByBlockHashAndIndex", func(h common.Hash) (any, error) {
			return api.GetUncleByBlockHashAndIndex(ctx, h, 0)
		}},
	}
}

func TestByHashGetters_UnknownHashIsNull(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	for _, c := range byHashCalls(ctx, api) {
		t.Run(c.name, func(t *testing.T) {
			res, err := c.call(common.Hash{0xff})
			require.NoError(t, err)
			require.Nil(t, res)
		})
	}
}

func TestByHashGetters_NonCanonicalHashIsNullWhenCanonicalRequired(t *testing.T) {
	m, _, orphanedChains := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	orphan := orphanedChains[0].Blocks[0].Hash()

	for _, c := range byHashCalls(ctx, api) {
		if c.name == "eth_getBlockTransactionCountByHash" {
			continue // resolves the hash without requiring a canonical block
		}
		t.Run(c.name, func(t *testing.T) {
			res, err := c.call(orphan)
			require.NoError(t, err)
			require.Nil(t, res)
		})
	}
}

func TestByHashGetters_ReportStorageErrors(t *testing.T) {
	m, chainPack, _ := rpcdaemontest.CreateTestExecModule(t)
	ctx := context.Background()
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	hash := chainPack.Blocks[0].Hash()

	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(kv.SyncStageProgress, []byte(stages.Execution), []byte{1})
	}))

	for _, c := range byHashCalls(ctx, api) {
		t.Run(c.name, func(t *testing.T) {
			res, err := c.call(hash)
			require.ErrorContains(t, err, "value must be at least 8 bytes")
			require.Nil(t, res)
		})
	}
}
