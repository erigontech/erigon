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
	"fmt"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// TestGetBlockByNumberLatestEncodesAsUncached pins that the cached head block encodes byte for
// byte as the block marshalled on every request, for full transactions and for hashes.
func TestGetBlockByNumberLatestEncodesAsUncached(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	head := chainBlock(t, m, 2)
	for _, fullTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("fullTx=%t", fullTx), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			want := encodeBlock(t, ethapi.RPCMarshalBlock(head, true, fullTx))
			for range 2 {
				got, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, fullTx)
				require.NoError(t, err)
				require.Equal(t, want, encodeBlock(t, got))
			}
			cached := api.headBlockCache(fullTx).Load()
			require.NotNil(t, cached)
			require.Equal(t, head.Hash(), *cached.Hash)
		})
	}
}

// TestGetBlockHeadServedFromCache pins that the head block is answered from the cache by tag, by
// number and by hash.
func TestGetBlockHeadServedFromCache(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	head := chainBlock(t, m, 2)
	for _, fullTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("fullTx=%t", fullTx), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			// A planted entry whose JSON differs from the real block shows which path answered.
			planted := ethapi.RPCMarshalBlock(chainBlock(t, m, 1), true, fullTx)
			require.NoError(t, planted.PreEncode())
			want := encodeBlock(t, planted)
			planted.Hash = new(head.Hash())
			api.headBlockCache(fullTx).Store(planted)

			byTag, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, fullTx)
			require.NoError(t, err)
			require.Equal(t, want, encodeBlock(t, byTag))
			byNumber, err := api.GetBlockByNumber(m.Ctx, rpc.BlockNumber(2), fullTx)
			require.NoError(t, err)
			require.Equal(t, want, encodeBlock(t, byNumber))
			byHash, err := api.GetBlockByHash(m.Ctx, rpc.BlockNumberOrHashWithHash(head.Hash(), false), fullTx)
			require.NoError(t, err)
			require.Equal(t, want, encodeBlock(t, byHash))
		})
	}
}

// TestGetBlockByNumberHeadNumberFillsCache pins that a query for the number of the head block fills
// the cache as the latest tag does.
func TestGetBlockByNumberHeadNumberFillsCache(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	got, err := api.GetBlockByNumber(m.Ctx, rpc.BlockNumber(2), true)
	require.NoError(t, err)
	require.Same(t, got, api.headBlockCache(true).Load())
	require.Equal(t, encodeBlock(t, ethapi.RPCMarshalBlock(chainBlock(t, m, 2), true, true)), encodeBlock(t, got))
}

// TestGetBlockByNumberBelowHeadIsNotCached pins that only a query for the head block fills the cache.
func TestGetBlockByNumberBelowHeadIsNotCached(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	_, err := api.GetBlockByNumber(m.Ctx, rpc.BlockNumber(1), true)
	require.NoError(t, err)
	_, err = api.GetBlockByHash(m.Ctx, rpc.BlockNumberOrHashWithHash(chainBlock(t, m, 1).Hash(), false), true)
	require.NoError(t, err)
	require.Nil(t, api.headBlockCache(true).Load())
}

// TestGetBlockByNumberLatestConcurrentQueriesShareOneFill pins that concurrent queries on a new
// head block wait for one fill of the cache instead of each building and encoding the block.
func TestGetBlockByNumberLatestConcurrentQueriesShareOneFill(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	for _, fullTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("fullTx=%t", fullTx), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

			const n = 16
			results := make([]*ethapi.RPCBlock, n)
			var start, done sync.WaitGroup
			start.Add(1)
			for i := range n {
				done.Go(func() {
					start.Wait()
					res, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, fullTx)
					assert.NoError(t, err)
					results[i] = res
				})
			}
			start.Done()
			done.Wait()

			for _, res := range results {
				require.Same(t, results[0], res)
			}
		})
	}
}

// TestGetBlockByNumberHeadFillKeepsNewerHead pins that a query that still sees an older head does
// not replace a cached newer head.
func TestGetBlockByNumberHeadFillKeepsNewerHead(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	newer := ethapi.RPCMarshalBlock(chainBlock(t, m, 2), true, true)
	newer.Number = new(hexutil.U256(*uint256.NewInt(3)))
	newer.Hash = &common.Hash{0xaa}
	require.NoError(t, newer.PreEncode())
	api.headBlockCache(true).Store(newer)

	got, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, true)
	require.NoError(t, err)
	require.Equal(t, chainBlock(t, m, 2).Hash(), *got.Hash)
	require.Equal(t, common.Hash{0xaa}, *api.headBlockCache(true).Load().Hash)
}

// TestGetBlockByNumberLatestAfterReorg pins that the cached head is not served once a reorg
// replaces the block at the same height.
func TestGetBlockByNumberLatestAfterReorg(t *testing.T) {
	t.Parallel()
	m := newLogsTestModule(t)
	orig, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x11}))
	require.NoError(t, err)
	fork, err := m.GenerateChain(2, logTopicAt(t, -1, common.Hash{0x22}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(orig))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	before, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, true)
	require.NoError(t, err)
	require.Equal(t, orig.Blocks[1].Hash(), *before.Hash)

	require.NoError(t, m.InsertChain(fork))

	after, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, true)
	require.NoError(t, err)
	require.Equal(t, encodeBlock(t, ethapi.RPCMarshalBlock(chainBlock(t, m, 2), true, true)), encodeBlock(t, after))
	require.Equal(t, fork.Blocks[1].Hash(), *after.Hash)
}

func newHeadBlockTestChain(t *testing.T, blocks int) *execmoduletester.ExecModuleTester {
	t.Helper()
	m := newLogsTestModule(t)
	c, err := m.GenerateChain(blocks, logTopicAt(t, -1, common.Hash{0x11}))
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))
	return m
}

func chainBlock(t *testing.T, m *execmoduletester.ExecModuleTester, num uint64) *types.Block {
	t.Helper()
	tx, err := m.DB.BeginTemporalRo(m.Ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	block, err := m.BlockReader.BlockByNumber(m.Ctx, tx, num)
	require.NoError(t, err)
	require.NotNil(t, block)
	return block
}

func encodeBlock(t *testing.T, b *ethapi.RPCBlock) string {
	t.Helper()
	enc, err := jsonstream.Marshal(b)
	require.NoError(t, err)
	return string(enc)
}
