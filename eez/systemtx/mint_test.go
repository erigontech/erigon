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
package systemtx_test

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/config"
	"github.com/erigontech/erigon/eez/protocol"
	"github.com/erigontech/erigon/execution/chain"
	execprotocol "github.com/erigontech/erigon/execution/protocol"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

var (
	sysAddr    = accounts.InternAddress(protocol.SystemAddress)
	nativeAddr = accounts.InternAddress(protocol.NativeSystemAddress)
	eezl2Addr  = accounts.InternAddress(protocol.EEZL2Address)
	coinbase   = accounts.InternAddress(common.HexToAddress("0xc0ffee"))
)

// EEZL2 stand-ins.
var (
	codeStop   = []byte{0x00}
	codeRevert = []byte{0x60, 0x00, 0x60, 0x00, 0xfd} // PUSH1 0 PUSH1 0 REVERT
	codeHalt   = []byte{0xfe}                         // INVALID
	codeLoop   = []byte{0x5b, 0x60, 0x00, 0x56}       // JUMPDEST PUSH1 0 JUMP
)

func eezChainConfig() *chain.Config {
	cfg := chain.TestChainOsakaConfig.Copy()
	cfg.L2 = &config.L2Config{
		RollupID:      1,
		L1ChainID:     7331,
		Registry:      common.HexToAddress("0x01"),
		BlockInterval: 2,
		L1BlockTime:   12,
		BlockGasLimit: 30_000_000,
	}
	return cfg
}

type execEnv struct {
	cfg *chain.Config
	ibs *state.TransactionState
	evm *vm.EVM
}

func newExecEnv(t *testing.T, eezl2Code []byte) *execEnv {
	t.Helper()
	return newExecEnvFor(t, eezChainConfig(), eezl2Addr, eezl2Code, nativeAddr, 0)
}

func newExecEnvFor(t *testing.T, cfg *chain.Config, eezl2 accounts.Address, eezl2Code []byte, sender accounts.Address, senderBalance uint64) *execEnv {
	t.Helper()
	ibs := state.New(state.NewNoopReader())
	t.Cleanup(ibs.Close)
	require.NoError(t, ibs.SetCode(eezl2, eezl2Code, tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.AddBalance(sender, *uint256.NewInt(senderBalance), tracing.BalanceChangeUnspecified))
	blockCtx := evmtypes.BlockContext{
		CanTransfer: execprotocol.CanTransfer,
		Transfer:    misc.Transfer,
		Coinbase:    coinbase,
		GasLimit:    30_000_000,
		BlockNumber: 1,
		Time:        2,
		BaseFee:     *uint256.NewInt(7),
		PrevRanDao:  &common.Hash{},
	}
	return &execEnv{cfg: cfg, ibs: ibs, evm: vm.NewEVM(blockCtx, evmtypes.TxContext{}, ibs, cfg, vm.Config{})}
}

func (e *execEnv) apply(t *testing.T, tx types.Transaction, blockGas uint64) (*evmtypes.ExecutionResult, error) {
	t.Helper()
	baseFee := e.evm.Context.BaseFee
	msg, err := tx.AsMessage(*types.MakeSigner(e.cfg, 1, 2), &baseFee, e.evm.ChainRules())
	require.NoError(t, err)
	e.evm.Reset(execprotocol.NewEVMTxContext(msg), e.ibs)
	return execprotocol.ApplyMessage(e.evm, msg, new(execprotocol.GasPool).AddGas(blockGas), true, false, nil)
}

func (e *execEnv) balance(t *testing.T, addr accounts.Address) uint64 {
	t.Helper()
	b, err := e.ibs.GetBalance(addr)
	require.NoError(t, err)
	return b.Uint64()
}

func (e *execEnv) nonce(t *testing.T, addr accounts.Address) uint64 {
	t.Helper()
	n, err := e.ibs.GetNonce(addr)
	require.NoError(t, err)
	return n
}

// minter is a transaction type that mints its value: 0x45 under rollup0 and
// 0x76 under rollupX v0.0.1.
type minter struct {
	name   string
	cfg    func() *chain.Config
	eezl2  accounts.Address
	sender accounts.Address
	nonce  uint64 // the sender's nonce after one transaction
	gas    uint64 // the gas of a transaction that halts
	tx     func(t *testing.T, chainID uint64, value *uint256.Int) types.Transaction
}

var minters = []minter{
	{
		name: "rollup0 type 0x45", cfg: eezChainConfig, eezl2: eezl2Addr, sender: nativeAddr, gas: 1_000_000,
		tx: func(t *testing.T, chainID uint64, value *uint256.Int) types.Transaction {
			return nativeTx(t, protocol.NativeTx{ChainID: chainID, GasLimit: 1_000_000, To: protocol.EEZL2Address, Value: *value})
		},
	},
	{
		name: "rollupX v0.0.1 type 0x76", cfg: rollupXChainConfig, eezl2: rollupXEEZL2, sender: sysAddr, nonce: 1, gas: protocol.RollupXSystemTxGasCap,
		tx: func(t *testing.T, chainID uint64, value *uint256.Int) types.Transaction {
			return mustNew(t, protocol.SystemTx{ChainID: chainID, To: protocol.RollupXEEZL2Address, Value: *value})
		},
	},
}

func (m minter) env(t *testing.T, code []byte, senderBalance uint64) *execEnv {
	t.Helper()
	return newExecEnvFor(t, m.cfg(), m.eezl2, code, m.sender, senderBalance)
}

// TestMint is the T-EVM-1 mint and rollback set.
func TestMint(t *testing.T) {
	for _, m := range minters {
		for _, tc := range []struct {
			name          string
			code          []byte
			senderBalance uint64
			value         uint64
			failed        bool
			gasUsed       uint64
		}{
			{name: "transfer", code: codeStop, value: 5, gasUsed: 21_000},
			{name: "transfer keeps sender funds", code: codeStop, senderBalance: 10, value: 5, gasUsed: 21_000},
			{name: "zero value", code: codeStop, senderBalance: 10, gasUsed: 21_000},
			{name: "revert", code: codeRevert, value: 5, failed: true, gasUsed: 21_006},
			{name: "revert keeps sender funds", code: codeRevert, senderBalance: 10, value: 5, failed: true, gasUsed: 21_006},
			{name: "halt", code: codeHalt, value: 5, failed: true, gasUsed: m.gas},
			{name: "out of gas", code: codeLoop, senderBalance: 10, value: 5, failed: true, gasUsed: m.gas},
		} {
			t.Run(m.name+"/"+tc.name, func(t *testing.T) {
				env := m.env(t, tc.code, tc.senderBalance)
				res, err := env.apply(t, m.tx(t, env.cfg.ChainID.Uint64(), uint256.NewInt(tc.value)), 30_000_000)
				require.NoError(t, err)
				require.Equal(t, tc.failed, res.Failed())
				require.Equal(t, tc.gasUsed, res.ReceiptGasUsed)
				require.Equal(t, m.nonce, env.nonce(t, m.sender))

				transferred := tc.value
				if tc.failed {
					transferred = 0
				}
				require.Equal(t, tc.senderBalance, env.balance(t, m.sender), "the mint leaves no trace on the sender's balance")
				require.Equal(t, transferred, env.balance(t, m.eezl2))
				require.Zero(t, env.balance(t, coinbase))
			})
		}
	}
}

func TestMintRejects(t *testing.T) {
	for _, m := range minters {
		t.Run(m.name, func(t *testing.T) {
			env := m.env(t, codeStop, 1)
			_, err := env.apply(t, m.tx(t, env.cfg.ChainID.Uint64(), new(uint256.Int).SetAllOne()), 30_000_000)
			require.ErrorIs(t, err, execprotocol.ErrMintOverflow)
			require.Equal(t, uint64(1), env.balance(t, m.sender))
		})
	}

	env := minters[1].env(t, codeStop, 0)
	tx := mustNew(t, protocol.SystemTx{ChainID: env.cfg.ChainID.Uint64(), Nonce: 1, To: protocol.RollupXEEZL2Address, Value: *uint256.NewInt(5)})
	_, err := env.apply(t, tx, 30_000_000)
	require.ErrorIs(t, err, execprotocol.ErrNonceTooHigh)
	require.Zero(t, env.balance(t, sysAddr))
}
