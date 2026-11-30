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

package exec

import (
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var historicalRewardEscrow = accounts.InternAddress(common.HexToAddress("0xfffffffffffffffffffffffffffffffffffffffe"))

type historicalSystemTxEngine struct {
	rules.Engine
	systemContract accounts.Address
}

func (e historicalSystemTxEngine) IsSystemTransaction(txn types.Transaction, header *types.Header) (bool, error) {
	to := txn.GetTo()
	return to != nil && *to == e.systemContract.Value(), nil
}

func (e historicalSystemTxEngine) ApplySystemTx(txn types.Transaction, ibs *state.IntraBlockState, header *types.Header) error {
	if err := ibs.SubBalance(historicalRewardEscrow, *txn.GetValue(), tracing.BalanceChangeUnspecified); err != nil {
		return err
	}
	return ibs.AddBalance(accounts.InternAddress(header.Coinbase), *txn.GetValue(), tracing.BalanceChangeUnspecified)
}

// asOfTx serves historical state reads from a fixed set of domain values.
type asOfTx struct {
	kv.TemporalTx
	vals map[kv.Domain]map[string][]byte
}

func (tx asOfTx) GetAsOf(domain kv.Domain, key []byte, _ uint64) ([]byte, bool, error) {
	v, ok := tx.vals[domain][string(key)]
	return v, ok, nil
}

// The validator funds a system transaction only through the engine's reward
// move, so replay must apply it as execution does, not as a plain message.
func TestHistoricalTraceWorkerAppliesSystemTx(t *testing.T) {
	// LOG0 with empty data: PUSH1 0, PUSH1 0, LOG0.
	code := hexutil.MustDecode("0x60006000a0")
	systemContract := accounts.InternAddress(common.HexToAddress("0x0000000000000000000000000000000000001000"))
	key, err := crypto.HexToECDSA("b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291")
	require.NoError(t, err)
	validator := crypto.PubkeyToAddress(key.PublicKey)

	cfg := chain.TestChainBerlinConfig
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 10_000_000, Difficulty: *uint256.NewInt(1), Coinbase: validator}
	reward := uint256.NewInt(1_000)
	systemTx, err := types.SignTx(types.NewTransaction(0, systemContract.Value(), reward, math.MaxInt64, uint256.NewInt(0), nil), *types.MakeSigner(cfg, 1, 0), key)
	require.NoError(t, err)

	contractValue := systemContract.Value()
	escrowValue := historicalRewardEscrow.Value()
	tx := asOfTx{vals: map[kv.Domain]map[string][]byte{
		kv.AccountsDomain: {
			string(contractValue[:]): accounts.SerialiseV3(&accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash(code))}),
			string(escrowValue[:]):   accounts.SerialiseV3(&accounts.Account{Balance: *reward}),
		},
		kv.CodeDomain: {string(contractValue[:]): code},
	}}

	engine := historicalSystemTxEngine{Engine: ethash.NewFaker(), systemContract: systemContract}
	w := NewHistoricalTraceWorker(t.Context(), nil, nil, nil, false, &ExecArgs{ChainConfig: cfg, Engine: engine}, log.New())
	defer w.ibs.Close()
	w.ResetTx(tx)

	getHash := func(uint64) (common.Hash, error) { return common.Hash{}, nil }
	result := w.RunTxTask(&TxTask{
		Header:           header,
		Txs:              types.Transactions{systemTx},
		TxNum:            5,
		TxIndex:          0,
		EvmBlockContext:  protocol.NewEVMBlockContext(header, getHash, engine, accounts.NilAddress, cfg),
		Config:           cfg,
		HistoryExecution: true,
	})

	require.NoError(t, result.Err)
	require.Len(t, result.Logs, 1)
	require.Positive(t, result.ExecutionResult.ReceiptGasUsed)
}
