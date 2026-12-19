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
	"sync"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

// newTransfersChain returns a tester and n blocks, each sending 1 wei from the
// tester's account to `to`.
func newTransfersChain(t *testing.T, n int) (*execmoduletester.ExecModuleTester, *blockgen.ChainPack, common.Address) {
	t.Helper()
	m := execmoduletester.New(t, execmoduletester.WithChainConfig(chain.TestChainBerlinConfig))
	signer := *types.LatestSignerForChainID(m.ChainConfig.ChainID)
	to := common.Address{1}
	chainPack, err := m.GenerateChain(n, func(i int, gen *blockgen.BlockGen) {
		txn, err := types.SignTx(types.NewTransaction(gen.TxNonce(m.Address), to, uint256.NewInt(1), 21000, uint256.NewInt(common.GWei), nil), signer, m.Key)
		require.NoError(t, err)
		gen.AddTx(txn)
	})
	require.NoError(t, err)
	return m, chainPack, to
}

// leaseReader returns the reader a request at blockNrOrHash gets, released at once.
func leaseReader(t *testing.T, api *APIImpl, blockNrOrHash rpc.BlockNumberOrHash) state.StateReader {
	t.Helper()
	reader, release, err := api.stateReaderAt(t.Context(), api.db, blockNrOrHash)
	require.NoError(t, err)
	release()
	return reader
}

func TestLatestViewPoolFollowsNewHead(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 3)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	for n := 1; n <= 3; n++ {
		require.NoError(t, m.InsertChain(chainPack.Slice(n-1, n)))
		for range 2 {
			balance, err := api.GetBalance(ctx, to, &latest)
			require.NoError(t, err)
			require.Equal(t, uint64(n), balance.ToInt().Uint64(), "balance after block %d", n)
			nonce, err := api.GetTransactionCount(ctx, m.Address, &latest)
			require.NoError(t, err)
			require.Equal(t, uint64(n), uint64(*nonce), "nonce after block %d", n)
		}
	}
}

func TestLatestViewPoolReusesTheViewUntilACommit(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 2)
	require.NoError(t, m.InsertChain(chainPack.Slice(0, 1)))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	first := leaseReader(t, api, latest)
	require.Same(t, first, leaseReader(t, api, latest), "a later read on the same head reuses the view")
	require.NotSame(t, first, leaseReader(t, api, rpc.BlockNumberOrHashWithNumber(1)), "a read by number does not use the pool")
	require.Equal(t, 1, api.latestViews.idleCount())

	require.NoError(t, m.InsertChain(chainPack.Slice(1, 2)))
	require.NotSame(t, first, leaseReader(t, api, latest), "a commit moves the view")
	balance, err := api.GetBalance(t.Context(), to, &latest)
	require.NoError(t, err)
	require.Equal(t, uint64(2), balance.ToInt().Uint64())
}

func TestLatestViewPoolReleasesIdleViews(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 1)
	require.NoError(t, m.InsertChain(chainPack))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	pool := api.latestViews
	pool.maxAge = 50 * time.Millisecond
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	_, err := api.GetBalance(t.Context(), to, &latest)
	require.NoError(t, err)
	require.Equal(t, 1, pool.idleCount())
	require.Eventually(t, func() bool { return pool.idleCount() == 0 }, 5*time.Second, 10*time.Millisecond)
}

func TestLatestViewPoolKeepsTheViewWhileTheHeadStays(t *testing.T) {
	t.Parallel()

	m, chainPack, _ := newTransfersChain(t, 1)
	require.NoError(t, m.InsertChain(chainPack))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	first := leaseReader(t, api, latest)
	time.Sleep(1500 * time.Millisecond)
	require.Same(t, first, leaseReader(t, api, latest), "the head did not move, so the view is still valid")
}

func TestLatestViewPoolClosesViewsWhenTheHeadMoves(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 2)
	require.NoError(t, m.InsertChain(chainPack.Slice(0, 1)))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	pool := api.latestViews
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	_, err := api.GetBalance(t.Context(), to, &latest)
	require.NoError(t, err)
	require.Equal(t, 1, pool.idleCount())

	require.NoError(t, m.InsertChain(chainPack.Slice(1, 2)))
	require.Eventually(t, func() bool { return pool.idleCount() == 0 }, 5*time.Second, 10*time.Millisecond,
		"a view on the old head is closed without waiting for another request")
}

func TestLatestViewPoolDropsOldViewsWhenAViewOnTheOldHeadIsReleased(t *testing.T) {
	t.Parallel()

	m, chainPack, _ := newTransfersChain(t, 2)
	require.NoError(t, m.InsertChain(chainPack.Slice(0, 1)))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	_, releaseA, err := api.stateReaderAt(t.Context(), api.db, latest)
	require.NoError(t, err)
	_, releaseB, err := api.stateReaderAt(t.Context(), api.db, latest)
	require.NoError(t, err)
	releaseA()
	require.Equal(t, 1, api.latestViews.idleCount())

	require.NoError(t, m.InsertChain(chainPack.Slice(1, 2)))
	releaseB()
	require.Zero(t, api.latestViews.idleCount(), "views on the old head do not wait for the sweep")
}

func TestLatestViewPoolHonoursACancelledRequest(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 1)
	require.NoError(t, m.InsertChain(chainPack))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := api.GetBalance(cancelled, to, &latest)
	require.ErrorIs(t, err, context.Canceled, "on an empty pool")
	require.Zero(t, api.latestViews.idleCount())

	_, err = api.GetBalance(t.Context(), to, &latest)
	require.NoError(t, err)
	_, err = api.GetBalance(cancelled, to, &latest)
	require.ErrorIs(t, err, context.Canceled, "with an idle view")
	require.Equal(t, 1, api.latestViews.idleCount(), "the idle view stays for the next request")
}

func TestLatestViewPoolDoesNotHoldUpDatabaseClose(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 1)
	require.NoError(t, m.InsertChain(chainPack))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	_, err := api.GetBalance(t.Context(), to, &latest)
	require.NoError(t, err)
	require.Equal(t, 1, api.latestViews.idleCount())

	closed := make(chan struct{})
	go func() { m.DB.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("database close waits for an idle pooled view")
	}
}

func TestLatestViewPoolConcurrentReads(t *testing.T) {
	t.Parallel()

	m, chainPack, to := newTransfersChain(t, 1)
	require.NoError(t, m.InsertChain(chainPack))
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	latest := rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				balance, err := api.GetBalance(t.Context(), to, &latest)
				if err != nil || balance.ToInt().Uint64() != 1 {
					t.Errorf("GetBalance: balance %v, err %v", balance, err)
					return
				}
			}
		})
	}
	wg.Wait()
	require.LessOrEqual(t, api.latestViews.idleCount(), latestViewPoolMaxIdle)
}
