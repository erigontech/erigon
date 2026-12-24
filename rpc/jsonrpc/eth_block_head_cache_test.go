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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/ethapi"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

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

func TestGetBlockByNumberHeadNumberFillsCache(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)

	got, err := api.GetBlockByNumber(m.Ctx, rpc.BlockNumber(2), true)
	require.NoError(t, err)
	require.Same(t, got, api.headBlockCache(true).Load())
	require.Equal(t, encodeBlock(t, ethapi.RPCMarshalBlock(chainBlock(t, m, 2), true, true)), encodeBlock(t, got))
}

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

func TestGetBlockByNumberLatestConcurrentQueriesShareOneFill(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	head := chainBlock(t, m, 2)
	for _, fullTx := range []bool{true, false} {
		t.Run(fmt.Sprintf("fullTx=%t", fullTx), func(t *testing.T) {
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			synctest.Test(t, func(t *testing.T) {
				fill := ethapi.RPCMarshalBlock(head, true, fullTx)
				release := make(chan struct{})
				go func() {
					_, _, _ = api.headBlockFill.Do(headBlockFillKey(head.Hash(), fullTx), func() (any, error) {
						<-release
						return fill, nil
					})
				}()
				synctest.Wait()

				const n = 4
				results := make([]*ethapi.RPCBlock, n)
				var done sync.WaitGroup
				for i := range n {
					done.Go(func() {
						res, err := api.GetBlockByNumber(t.Context(), rpc.LatestBlockNumber, fullTx)
						assert.NoError(t, err)
						results[i] = res
					})
				}
				synctest.Wait()
				close(release)
				done.Wait()

				for _, res := range results {
					require.Same(t, fill, res)
				}
			})
		})
	}
}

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

func TestGetBlockByHashFrameHeadAfterReorgUsesEstimatedGasPrice(t *testing.T) {
	t.Parallel()
	m, block, _ := framePriceTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	_, err := api.GetBlockByNumber(m.Ctx, rpc.LatestBlockNumber, true)
	require.NoError(t, err)

	header := block.Header()
	header.Coinbase = common.Address{42}
	side := types.NewBlockFromStorage(header.Hash(), header, block.Transactions(), nil, nil, nil)
	require.NoError(t, m.DB.Update(m.Ctx, func(tx kv.RwTx) error {
		if err := rawdb.WriteBlock(tx, side); err != nil {
			return err
		}
		return rawdb.WriteCanonicalHash(tx, side.Hash(), side.NumberU64())
	}))

	got, err := api.GetBlockByHash(m.Ctx, rpc.BlockNumberOrHashWithHash(block.Hash(), false), true)
	require.NoError(t, err)
	require.NotNil(t, got)
	for _, txn := range got.Transactions.([]*ethapi.RPCTransaction) {
		require.Equal(t, block.BaseFee(), (*uint256.Int)(txn.GasPrice))
	}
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

func TestGetBlockByNumberLatestWaiterLeavesOnCancel(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	head := chainBlock(t, m, 2)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		go func() {
			_, _, _ = api.headBlockFill.Do(headBlockFillKey(head.Hash(), true), func() (any, error) {
				<-release
				return (*ethapi.RPCBlock)(nil), nil
			})
		}()
		synctest.Wait()

		ctx, cancel := context.WithCancel(m.Ctx)
		errc := make(chan error, 1)
		go func() {
			_, err := api.GetBlockByNumber(ctx, rpc.LatestBlockNumber, true)
			errc <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-errc:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Error("a query waiting for the shared fill did not leave on cancellation")
		}
		close(release)
	})
}
