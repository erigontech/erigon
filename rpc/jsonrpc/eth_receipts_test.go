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
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/rpcdaemontest"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
)

func logsWithIndexes(n int) types.Logs {
	logs := make(types.Logs, n)
	for i := range logs {
		logs[i] = &types.Log{Index: hexutil.Uint(i)}
	}
	return logs
}

func TestAppendRPCLogs(t *testing.T) {
	const blockTime = 42

	cases := []struct {
		name        string
		logs        types.Logs
		receiptLogs types.Logs
		found       int
		maxResults  int
		wantLen     int
		wantErr     bool
	}{
		{name: "unlimited", receiptLogs: logsWithIndexes(3), maxResults: 0, wantLen: 3},
		{name: "below limit", receiptLogs: logsWithIndexes(3), maxResults: 5, wantLen: 3},
		{name: "at limit", receiptLogs: logsWithIndexes(3), maxResults: 3, wantLen: 3},
		{name: "above limit", receiptLogs: logsWithIndexes(4), maxResults: 3, wantErr: true},
		{name: "limit counts logs appended earlier", logs: logsWithIndexes(2), receiptLogs: logsWithIndexes(2), maxResults: 3, wantErr: true},
		{name: "limit counts logs found elsewhere", receiptLogs: logsWithIndexes(2), found: 2, maxResults: 3, wantErr: true},
		{name: "at limit with logs found elsewhere", receiptLogs: logsWithIndexes(1), found: 2, maxResults: 3, wantLen: 1},
		{name: "over limit with logs found elsewhere", found: 4, maxResults: 3, wantErr: true},
		{name: "nothing to append at limit", logs: logsWithIndexes(2), maxResults: 2, wantLen: 2},
		{name: "cap at math.MaxInt", receiptLogs: logsWithIndexes(3), maxResults: math.MaxInt, wantLen: 3},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := appendRPCLogs(tc.logs, tc.receiptLogs, types.NewLogFilter(nil, nil), blockTime, tc.found, tc.maxResults)
			if tc.wantErr {
				require.Nil(t, got)
				var rpcErr rpc.Error
				require.ErrorAs(t, err, &rpcErr)
				assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
				assert.Equal(t, fmt.Sprintf("%s: %d", errExceedLogResults, tc.maxResults), rpcErr.Error())
				return
			}
			require.NoError(t, err)
			require.Len(t, got, tc.wantLen)
			for i, l := range got[len(tc.logs):] {
				assert.Equal(t, tc.receiptLogs[i].Index, l.Index)
				assert.Equal(t, hexutil.Uint64(blockTime), *l.BlockTimestamp)
			}
		})
	}
}

func TestAppendRPCLogsConvertsOneLogPastTheLimit(t *testing.T) {
	logs := make(types.Logs, 0, 10)
	_, err := appendRPCLogs(logs, logsWithIndexes(10), types.NewLogFilter(nil, nil), 42, 999, 1000)
	require.ErrorContains(t, err, errExceedLogResults)
	require.NotNil(t, logs[:3][1])
	require.Nil(t, logs[:3][2])
}

// Every receipt of every block of the test chain carries the hash of its txn. Some blocks have
// four or more txns, so on amd64 with AVX2 the four-lane keccak kernel runs.
func TestGetBlockReceiptsTxnHashes(t *testing.T) {
	m, _, _ := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	ctx := t.Context()
	tx, err := m.DB.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	head, err := m.BlockReader.CurrentBlock(tx)
	require.NoError(t, err)

	maxTxns := 0
	for num := uint64(1); num <= head.NumberU64(); num++ {
		block, err := m.BlockReader.BlockByNumber(ctx, tx, num)
		require.NoError(t, err)
		want := []common.Hash{}
		for _, txn := range block.Transactions() {
			want = append(want, txn.Hash())
		}
		maxTxns = max(maxTxns, len(want))
		receipts, err := api.GetBlockReceipts(ctx, rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(num)))
		require.NoError(t, err)
		got := []common.Hash{}
		for _, r := range receipts {
			got = append(got, r.TransactionHash)
		}
		require.Equal(t, want, got, "block %d", num)
	}
	require.GreaterOrEqual(t, maxTxns, 4, "no block has four txns")
}

// Receipts are derived from the canonical chain only, so a non-canonical hash has none: it returns null,
// like an unknown hash, unless requireCanonical asks for an error.
func TestGetBlockReceiptsNonCanonicalHash(t *testing.T) {
	m, _, orphanedChain := rpcdaemontest.CreateTestExecModule(t)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	orphaned := orphanedChain[0].Blocks[0].Hash()

	receipts, err := api.GetBlockReceipts(t.Context(), rpc.BlockNumberOrHashWithHash(orphaned, false))
	require.NoError(t, err)
	require.Nil(t, receipts)

	_, err = api.GetBlockReceipts(t.Context(), rpc.BlockNumberOrHashWithHash(orphaned, true))
	require.EqualError(t, err, fmt.Sprintf("hash %x is not currently canonical", orphaned))
}
