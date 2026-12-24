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
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/filters"
)

// newLargeLogsTestChain returns a chain of two blocks with three txns each; every txn logs one
// topic and 1000 bytes of data.
func newLargeLogsTestChain(t *testing.T) *execmoduletester.ExecModuleTester {
	t.Helper()
	m := execmoduletester.New(
		t,
		execmoduletester.WithGenesisSpec(&types.Genesis{
			Config: chain.TestChainBerlinConfig,
			Alloc:  types.GenesisAlloc{testAddr: {Balance: big.NewInt(1_000_000_000)}},
		}),
		execmoduletester.WithKey(testKey),
	)
	topic := common.Hash{0x11}
	logOnCreate := append(append([]byte{0x7f}, topic[:]...), 0x61, 0x03, 0xe8, 0x60, 0x00, 0xa1, 0x00) // PUSH32 topic PUSH2 1000 PUSH1 0 LOG1 STOP
	signer := types.LatestSignerForChainID(nil)
	c, err := m.GenerateChain(2, func(i int, block *blockgen.BlockGen) {
		for range 3 {
			txn, err := types.SignTx(types.NewContractCreation(block.TxNonce(testAddr), uint256.NewInt(0), 100_000, uint256.NewInt(1), logOnCreate), *signer, testKey)
			require.NoError(t, err)
			block.AddTx(txn)
		}
	})
	require.NoError(t, err)
	require.NoError(t, m.InsertChain(c))
	return m
}

func TestGetLogsMaxBytes(t *testing.T) {
	m := newLargeLogsTestChain(t)
	all := filters.FilterCriteria{FromBlock: big.NewInt(1), ToBlock: big.NewInt(2)}
	byTopic := all
	byTopic.Topics = [][]common.Hash{{{0x11}}}

	getLogs := map[string]func(base *BaseAPI) (types.Logs, error){
		"eth_getLogs without index": func(base *BaseAPI) (types.Logs, error) {
			return logsOf(newEthApiForTest(base, m.DB, nil, nil).GetLogs(m.Ctx, all))
		},
		"eth_getLogs with index": func(base *BaseAPI) (types.Logs, error) {
			return logsOf(newEthApiForTest(base, m.DB, nil, nil).GetLogs(m.Ctx, byTopic))
		},
		"erigon_getLatestLogs": func(base *BaseAPI) (types.Logs, error) {
			return NewErigonAPI(base, m.DB, nil).GetLatestLogs(m.Ctx, all, filters.LogFilterOptions{BlockCount: 2})
		},
	}
	for name, get := range getLogs {
		t.Run(name, func(t *testing.T) {
			unlimited, err := get(newBaseApiForTest(m))
			require.NoError(t, err)
			require.Len(t, unlimited, 6)

			base := newBaseApiForTest(m)
			base.getLogsMaxBytes = 160 << 20
			underLimit, err := get(base)
			require.NoError(t, err)
			require.Equal(t, unlimited, underLimit)

			base = newBaseApiForTest(m)
			base.getLogsMaxBytes = 10_000
			got, err := get(base)
			require.Nil(t, got)
			var rpcErr rpc.Error
			require.ErrorAs(t, err, &rpcErr)
			assert.Equal(t, rpc.ErrCodeInvalidParams, rpcErr.ErrorCode())
			assert.Equal(t, fmt.Sprintf("%s: %d", errExceedLogBytes, 10_000), rpcErr.Error())
		})
	}
}

func TestLogsSizeIsLowerBound(t *testing.T) {
	for _, l := range []*types.Log{
		{},
		{Topics: make([]common.Hash, 4), Data: make([]byte, 1000)},
	} {
		s := logsSize{limit: 1}
		_ = s.add(types.Logs{l})
		encoded, err := json.Marshal(l)
		require.NoError(t, err)
		assert.LessOrEqual(t, s.total, len(encoded), string(encoded))
	}
}
