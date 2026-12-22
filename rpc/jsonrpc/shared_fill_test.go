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

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/singleflight"

	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
)

func TestSharedFillStalledFillTimesOut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var group singleflight.Group
		_, err := sharedFill(t.Context(), &group, "head", func(ctx context.Context) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

// TestGetBlockByNumberLatestAtReadTxLimit pins that a query answers with its own read tx when the
// shared fill gets no read tx slot.
func TestGetBlockByNumberLatestAtReadTxLimit(t *testing.T) {
	t.Parallel()
	m := newHeadBlockTestChain(t, 2)
	api := newEthApiForTest(newBaseApiForTest(m), newReadTxLimitDB(m.DB, 1), nil, nil)

	block, err := api.GetBlockByNumber(readTxLimitCtx(t, m.Ctx), rpc.LatestBlockNumber, true)
	require.NoError(t, err)
	require.Equal(t, chainBlock(t, m, 2).Hash(), *block.Hash)
}

// TestGetLogsHeadAtReadTxLimit pins that a query answers with its own read tx when the shared fill
// gets no read tx slot.
func TestGetLogsHeadAtReadTxLimit(t *testing.T) {
	t.Parallel()
	m := newLatestLogsTestChain(t)
	api := newEthApiForTest(newBaseApiForTest(m), newReadTxLimitDB(m.DB, 1), nil, nil)

	res, err := api.GetLogs(readTxLimitCtx(t, m.Ctx), filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(1)})
	require.NoError(t, err)
	require.Len(t, res.Logs, 3)
}
