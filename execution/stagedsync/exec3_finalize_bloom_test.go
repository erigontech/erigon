// Copyright 2027 The Erigon Authors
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

package stagedsync

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type postApplyLogEngine struct {
	rules.Engine
	log *types.Log
}

func (e *postApplyLogEngine) GetPostApplyMessageFunc() evmtypes.PostApplyMessageFunc {
	return func(ts evmtypes.TransactionState, _, _ accounts.Address, _ *evmtypes.ExecutionResult, _ *chain.Rules) {
		ts.AddLog(e.log)
	}
}

func TestFinalizeTxReceiptBloomCoversLogsAddedAfterTheWorkerRun(t *testing.T) {
	t.Parallel()
	s := senderIsCoinbaseScenario(t, 0, 1_000_000, 21_000, false)
	result := s.buildExecResult()
	result.TxIn = copyReadSet(s.txIn)
	result.TxOut = copyWrites(s.txOut)

	workerLog := &types.Log{Address: common.HexToAddress("0x01"), Topics: []common.Hash{{31: 1}}}
	postApplyLog := &types.Log{Address: common.HexToAddress("0x02"), Topics: []common.Hash{{31: 2}}}
	result.Logs = []*types.Log{workerLog}

	receipt, _, _, err := result.finalize(0, 0, &postApplyLogEngine{log: postApplyLog}, state.NewVersionMap(nil), s.makeReader())
	require.NoError(t, err)
	require.Len(t, receipt.Logs, 2)

	want := types.CreateBloom(types.Receipts{{Logs: []*types.Log{workerLog, postApplyLog}}})
	require.Equal(t, want, receipt.Bloom)
}
