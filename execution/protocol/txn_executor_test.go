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

package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/crypto/kzg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	_ "github.com/erigontech/erigon/execution/tracing/tracers/native"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// newTestEVM creates a minimal EVM suitable for state transition tests.
// Uses NoBaseFee + zero gas prices so no sender balance is required.
func newTestEVM(ts *state.TransactionState, cfg *chain.Config, blockGasLimit uint64) *vm.EVM {
	blockCtx := evmtypes.BlockContext{
		CanTransfer: CanTransfer,
		Transfer:    misc.Transfer,
		GasLimit:    blockGasLimit,
	}
	txCtx := evmtypes.TxContext{}
	return vm.NewEVM(blockCtx, txCtx, ts, cfg, vm.Config{NoBaseFee: true})
}

// newSimpleTransferMsg creates a zero-value transfer message with the given gas limit.
func newSimpleTransferMsg(from, to accounts.Address, gas uint64, checkGas bool) *types.Message {
	return types.NewMessage(
		from, to, 0, uint256.NewInt(0), gas,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		nil, nil,
		false, // checkNonce
		false, // checkTransaction
		checkGas,
		false, // isFree
		nil,   // maxFeePerBlobGas
	)
}

// panicOnBalanceReader panics on the first account read, standing in for a genuine
// infrastructure failure during versioned transition execution.
type panicOnBalanceReader struct {
	*state.NoopReader
}

func (panicOnBalanceReader) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	panic("injected exec panic")
}

// TestExecute_VersionedPanicWrapsErrExecPanic pins that a panic recovered inside
// versioned transition execution surfaces as ErrExecPanic, so downstream (TxTask.Execute)
// can route it operationally rather than condemning the block as invalid.
func TestExecute_VersionedPanicWrapsErrExecPanic(t *testing.T) {
	t.Parallel()
	const blockGasLimit = 30_000_000
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	ts := state.NewWithVersionMap(panicOnBalanceReader{state.NewNoopReader()}, state.NewVersionMap(nil))
	defer ts.Close()
	ts.WithTxContext(0, 0)
	evm := newTestEVM(ts, chain.TestChainOsakaConfig, blockGasLimit)
	msg := newSimpleTransferMsg(sender, recipient, 100_000, true)

	_, err := NewTxnExecutor(evm, msg, new(GasPool).AddGas(blockGasLimit)).Execute(true, false)
	require.ErrorIs(t, err, ErrExecPanic,
		"a panic in versioned execution must surface as ErrExecPanic (operational, not a block verdict)")
}

type nilBlobFeeCapMessage struct {
	*types.Message
}

func (nilBlobFeeCapMessage) MaxFeePerBlobGas() *uint256.Int { return nil }

func eip2780TestAuthorization() (types.Authorization, accounts.Address) {
	auth := types.Authorization{
		ChainID: *uint256.NewInt(7088110746),
		Address: common.Address{180, 125, 156, 99, 77, 80, 241, 96, 13, 77, 247, 103, 233, 71, 76, 37, 160, 48, 52, 40},
		Nonce:   1,
		YParity: 1,
		R:       uint256.Int{11238962557009670571, 14017651393191758745, 18358999445216475025, 5549385460848219779},
		S:       uint256.Int{6390522493159340108, 17630603794136184458, 14442462445950880280, 846710983706847255},
	}
	return auth, accounts.InternAddress(common.HexToAddress("0x8ED5ABe9DE62dB2F266b06b86203f71e4C1e357f"))
}

func eip2780TestConfig(t *testing.T) *chain.Config {
	t.Helper()
	cfg := chain.AllProtocolChanges.Copy()
	cfg.ChainID = uint256.NewInt(7088110746)
	return cfg
}

type codeAccessRecordingReader struct {
	state.StateReader
	accesses []accounts.Address
}

func (r *codeAccessRecordingReader) OnCodeAccess(addr accounts.Address, _ []byte) {
	r.accesses = append(r.accesses, addr)
}

type accountErrorReader struct {
	state.StateReader
	err error
}

func (r *accountErrorReader) ReadAccountData(accounts.Address) (*accounts.Account, error) {
	return nil, r.err
}

// TestEIP7825_GasPoolPreservedOnReject verifies that rejecting a transaction
// above the gas-limit cap does not consume block gas needed by later
// transactions.
func TestEIP7825_GasPoolPreservedOnReject(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	cfg := chain.TestChainOsakaConfig

	t.Run("rejected tx preserves gas pool", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		evm := newTestEVM(ts, cfg, blockGasLimit)
		msg := newSimpleTransferMsg(sender, recipient, params.MaxTxnGasLimit+1, true)
		gp := new(GasPool).AddGas(blockGasLimit)

		st := NewTxnExecutor(evm, msg, gp)
		_, err := st.Execute(true, false)

		require.ErrorIs(t, err, ErrGasLimitTooHigh)
		require.Equal(t, uint64(blockGasLimit), gp.Gas(),
			"gas pool must be unchanged after EIP-7825 rejection")
	})

	t.Run("valid tx debits gas pool normally", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		evm := newTestEVM(ts, cfg, blockGasLimit)
		msg := newSimpleTransferMsg(sender, recipient, params.MaxTxnGasLimit, true)
		gp := new(GasPool).AddGas(blockGasLimit)

		st := NewTxnExecutor(evm, msg, gp)
		result, err := st.Execute(true, false)

		require.NoError(t, err)
		require.NotNil(t, result)
		require.Less(t, gp.Gas(), uint64(blockGasLimit),
			"gas pool must be debited for a valid transaction")
	})

	t.Run("consecutive txs after rejection", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		gp := new(GasPool).AddGas(blockGasLimit)

		evm1 := newTestEVM(ts, cfg, blockGasLimit)
		msg1 := newSimpleTransferMsg(sender, recipient, params.MaxTxnGasLimit+1, true)
		st1 := NewTxnExecutor(evm1, msg1, gp)
		_, err := st1.Execute(true, false)
		require.ErrorIs(t, err, ErrGasLimitTooHigh)

		poolAfterReject := gp.Gas()
		require.Equal(t, uint64(blockGasLimit), poolAfterReject,
			"gas pool must be unchanged after rejected tx")

		evm2 := newTestEVM(ts, cfg, blockGasLimit)
		msg2 := newSimpleTransferMsg(sender, recipient, 100_000, true)
		st2 := NewTxnExecutor(evm2, msg2, gp)
		result, err := st2.Execute(true, false)

		require.NoError(t, err)
		require.NotNil(t, result)
		require.Less(t, gp.Gas(), poolAfterReject,
			"second tx must succeed and debit the gas pool")
	})
}

// TestIntrinsicGasReject_NoStateMutation verifies that EIP-7623 calldata-floor
// rejection reports the effective requirement without changing sender state.
func TestIntrinsicGasReject_NoStateMutation(t *testing.T) {
	t.Parallel()

	const (
		blockGasLimit = 30_000_000
		// 100 zero-byte calldata: execution intrinsic = 21000 + 100*4 = 21400;
		// EIP-7623 floor = 21000 + 100*10 = 22000. A gas limit between the two
		// clears the execution intrinsic check but fails the floor check.
		gasLimit = 21404
	)

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	cfg := chain.TestChainOsakaConfig // Prague active (EIP-7623 floor), Amsterdam inactive

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	initialBalance := uint256.NewInt(1_000_000_000_000_000_000)
	require.NoError(t, ts.AddBalance(sender, *initialBalance, tracing.BalanceChangeUnspecified))

	evm := newTestEVM(ts, cfg, blockGasLimit)
	gasPrice := uint256.NewInt(1_000_000_000)
	msg := types.NewMessage(
		sender, recipient, 0, uint256.NewInt(0), gasLimit,
		gasPrice, gasPrice, gasPrice,
		make([]byte, 100), nil,
		false, // checkNonce
		false, // checkTransaction
		true,  // checkGas
		false, // isFree
		nil,   // maxFeePerBlobGas
	)
	gp := new(GasPool).AddGas(blockGasLimit)

	_, err := NewTxnExecutor(evm, msg, gp).Execute(true, false)
	require.ErrorIs(t, err, ErrIntrinsicGas, "tx below the EIP-7623 floor must be rejected")
	require.ErrorContains(t, err, "have 21404, want 22000")

	nonce, err := ts.GetNonce(sender)
	require.NoError(t, err)
	require.Zero(t, nonce, "sender nonce must not be incremented when the tx is rejected for intrinsic gas")

	balance, err := ts.GetBalance(sender)
	require.NoError(t, err)
	require.Equal(t, *initialBalance, balance, "sender balance must not be debited when the tx is rejected for intrinsic gas")
}

// TestPreCheck_InsufficientFundsBeforeIntrinsicGas verifies geth-compatible
// error precedence when a transaction is both unaffordable and below intrinsic
// gas.
func TestPreCheck_InsufficientFundsBeforeIntrinsicGas(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	cfg := chain.TestChainOsakaConfig

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.AddBalance(sender, *uint256.NewInt(5120), tracing.BalanceChangeUnspecified))

	evm := newTestEVM(ts, cfg, blockGasLimit)
	gasPrice := uint256.NewInt(20)
	msg := types.NewMessage(
		sender, accounts.NilAddress, 0, uint256.NewInt(366), 21000,
		gasPrice, gasPrice, gasPrice,
		nil, nil,
		false, // checkNonce
		false, // checkTransaction
		true,  // checkGas
		false, // isFree
		nil,   // maxFeePerBlobGas
	)
	gp := new(GasPool).AddGas(blockGasLimit)

	_, err := NewTxnExecutor(evm, msg, gp).Execute(true, false)
	require.ErrorIs(t, err, ErrInsufficientFunds, "insufficient funds must take precedence over intrinsic gas")
	require.NotErrorIs(t, err, ErrIntrinsicGas)
}

// TestEIP8037_GasPoolTracksExecutionAndStateIndependently verifies that each gas
// dimension accumulates independently. Summing max(execution, state) per
// transaction can exceed max(total execution, total state).
func TestEIP8037_GasPoolTracksExecutionAndStateIndependently(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 60_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	gp := NewGasPool(blockGasLimit, 0)
	blockCtx := evmtypes.BlockContext{
		CanTransfer: CanTransfer,
		Transfer:    misc.Transfer,
		GasLimit:    blockGasLimit,
	}

	// TX 1: Contract creation — state gas dominates (intrinsic NEW_ACCOUNT
	// state >> execution). Initcode = STOP (0x00): creates account, deploys no code.
	evm1 := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{NoBaseFee: true})
	msg1 := types.NewMessage(
		sender, accounts.NilAddress, 0, uint256.NewInt(0), 300_000,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		[]byte{0x00}, nil,
		false, // checkNonce
		false, // checkTransaction
		true,  // checkGas
		false, // isFree
		nil,   // maxFeePerBlobGas
	)
	st1 := NewTxnExecutor(evm1, msg1, gp)
	result1, err := st1.Execute(true, false)
	require.NoError(t, err)
	require.NotNil(t, result1)

	r1 := result1.BlockExecutionGasUsed
	s1 := result1.BlockStateGasUsed
	t.Logf("TX1 (create): execution=%d, state=%d", r1, s1)
	require.Greater(t, s1, r1, "contract creation must have state gas > execution gas")

	// After TX1: each dimension drops by its own per-tx usage.
	require.Equal(t, blockGasLimit-r1, gp.ExecutionGasAvailable(),
		"execution pool must drop by blockExecutionGasUsed only")
	require.Equal(t, blockGasLimit-s1, gp.StateGasAvailable(),
		"state pool must drop by blockStateGasUsed only")

	// TX 2: 0-value transfer — execution gas only, no state gas.
	evm2 := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{NoBaseFee: true})
	msg2 := newSimpleTransferMsg(sender, recipient, 100_000, true)
	st2 := NewTxnExecutor(evm2, msg2, gp)
	result2, err := st2.Execute(true, false)
	require.NoError(t, err)
	require.NotNil(t, result2)

	r2 := result2.BlockExecutionGasUsed
	s2 := result2.BlockStateGasUsed
	t.Logf("TX2 (transfer): execution=%d, state=%d", r2, s2)
	require.Zero(t, s2, "0-value transfer must not produce state gas")

	// After both TXs: each dimension's remaining budget equals
	// blockGasLimit − Σ (per-tx usage in that dimension), independently.
	totalExecution := r1 + r2
	totalState := s1 + s2
	require.Equal(t, blockGasLimit-totalExecution, gp.ExecutionGasAvailable(),
		"execution pool deduction must equal Σ blockExecutionGasUsed")
	require.Equal(t, blockGasLimit-totalState, gp.StateGasAvailable(),
		"state pool deduction must equal Σ blockStateGasUsed")

	// Neither dimension may be charged max(r, s): if execution were charged
	// max(r1, s1) + max(r2, s2), it would overshoot totalExecution.
	require.NotEqual(t, blockGasLimit-(max(r1, s1)+max(r2, s2)), gp.ExecutionGasAvailable(),
		"execution pool must not be charged Σ max(r_i, s_i) — that is the pre-378d07cb bug")
}

func TestEIP2780AuthorizationChargesAtRuntime(t *testing.T) {
	const blockGasLimit = 1_000_000

	auth, authority := eip2780TestAuthorization()
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	ts := state.New(state.NewNoopReader())
	require.NoError(t, ts.SetNonce(authority, auth.Nonce, tracing.NonceChangeUnspecified))
	evm := newTestEVM(ts, eip2780TestConfig(t), blockGasLimit)
	msg := newSimpleTransferMsg(sender, recipient, 100_000, true)
	msg.SetAuthorizations([]types.Authorization{auth})

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, params.TxBaseEIP2780+params.ColdAccountAccessEIP2780+params.ExecutionPerAuthBaseCostEIP8038+params.AccountWriteCostEIP8038, result.BlockExecutionGasUsed)
	require.Equal(t, uint64(params.StateGasAuthBase), result.BlockStateGasUsed)
	require.Equal(t, result.BlockExecutionGasUsed+result.BlockStateGasUsed, result.ReceiptGasUsed)

	nonce, err := ts.GetNonce(authority)
	require.NoError(t, err)
	require.Equal(t, auth.Nonce+1, nonce)
	delegatedTo, ok, err := ts.GetDelegatedDesignation(authority, false)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, accounts.InternAddress(auth.Address), delegatedTo)
}

func TestECDSADisabledDelegationRejectsOrdinaryTxAndSkipsAuthorization(t *testing.T) {
	const gasLimit = 1_000_000
	auth, authority := eip2780TestAuthorization()
	cfg := eip2780TestConfig(t)
	cfg.BogotaTime = new(uint64)
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	wallet := accounts.InternAddress(common.Address{19: 0x42})
	indicator := types.AddressToECDSADisabledDelegation(wallet)
	require.NoError(t, ts.SetCode(authority, indicator, tracing.CodeChangeSelfDelegation))
	require.NoError(t, ts.SetNonce(authority, auth.Nonce, tracing.NonceChangeUnspecified))
	evm := newTestEVM(ts, cfg, gasLimit)
	recipient := accounts.InternAddress(common.Address{19: 0x30})
	msg := newSimpleTransferMsg(authority, recipient, 100_000, true)
	msg.SetCheckTransaction(true)
	_, err := NewTxnExecutor(evm, msg, NewGasPool(gasLimit, gasLimit)).Execute(true, false)
	require.ErrorIs(t, err, ErrSenderNoEOA)

	msg = newSimpleTransferMsg(accounts.InternAddress(common.Address{19: 0x40}), recipient, 100_000, true)
	msg.SetAuthorizations([]types.Authorization{auth})
	result, err := NewTxnExecutor(evm, msg, NewGasPool(gasLimit, gasLimit)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	got, err := ts.GetCode(authority)
	require.NoError(t, err)
	require.Equal(t, indicator, got)
	nonce, err := ts.GetNonce(authority)
	require.NoError(t, err)
	require.Equal(t, auth.Nonce, nonce)
}

func TestEIP2780AuthorizationOutOfGasRollsBack(t *testing.T) {
	const blockGasLimit = 1_000_000

	auth, authority := eip2780TestAuthorization()
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	gasLimit := params.TxBaseEIP2780 + params.ColdAccountAccessEIP2780 + params.ExecutionPerAuthBaseCostEIP8038 + params.AccountWriteCostEIP8038 + params.StateGasAuthBase - 1

	ts := state.New(state.NewNoopReader())
	require.NoError(t, ts.SetNonce(authority, auth.Nonce, tracing.NonceChangeUnspecified))
	evm := newTestEVM(ts, eip2780TestConfig(t), blockGasLimit)
	msg := newSimpleTransferMsg(sender, recipient, gasLimit, true)
	msg.SetAuthorizations([]types.Authorization{auth})

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrRuntimeOutOfGas)
	require.Equal(t, gasLimit, result.ReceiptGasUsed)
	require.Equal(t, gasLimit, result.BlockExecutionGasUsed)
	require.Zero(t, result.BlockStateGasUsed)

	nonce, err := ts.GetNonce(authority)
	require.NoError(t, err)
	require.Equal(t, auth.Nonce, nonce)
	_, ok, err := ts.GetDelegatedDesignation(authority, false)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestEIP2780AuthorizationOutOfGasProducesCallTrace(t *testing.T) {
	const blockGasLimit = 1_000_000

	auth, authority := eip2780TestAuthorization()
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	gasLimit := params.TxBaseEIP2780 + params.ColdAccountAccessEIP2780 + params.ExecutionPerAuthBaseCostEIP8038 + params.AccountWriteCostEIP8038 + params.StateGasAuthBase - 1

	for _, tracerName := range []string{"callTracer", "flatCallTracer"} {
		t.Run(tracerName, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetNonce(authority, auth.Nonce, tracing.NonceChangeUnspecified))

			tracer, err := tracers.New(tracerName, &tracers.Context{}, json.RawMessage("{}"))
			require.NoError(t, err)
			ts.SetHooks(tracer.Hooks)
			blockCtx := evmtypes.BlockContext{
				CanTransfer: CanTransfer,
				Transfer:    misc.Transfer,
				GasLimit:    blockGasLimit,
			}
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, eip2780TestConfig(t), vm.Config{
				NoBaseFee: true,
				Tracer:    tracer.Hooks,
			})
			msg := newSimpleTransferMsg(sender, recipient, gasLimit, true)
			msg.SetAuthorizations([]types.Authorization{auth})
			tx := types.NewTransaction(0, recipient.Value(), uint256.NewInt(0), gasLimit, uint256.NewInt(0), nil)

			tracer.OnTxStart(evm.GetVMContext(), tx, sender)
			result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
			require.NoError(t, err)
			require.ErrorIs(t, result.Err, vm.ErrRuntimeOutOfGas)
			tracer.EmitTxEnd(&types.Receipt{GasUsed: result.ReceiptGasUsed}, result.TxnGasUsage, nil)

			trace, err := tracer.GetResult()
			require.NoError(t, err)
			require.Contains(t, string(trace), `"error":"runtime: out of gas"`)
		})
	}
}

func TestEIP2780TopLevelCallTraceStartsBeforeStateChanges(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	for _, tc := range []struct {
		name       string
		value      uint64
		tracerCfg  string
		wantTxLogs bool
	}{
		{name: "zero value", tracerCfg: "{}"},
		{name: "value transfer log", value: 1, tracerCfg: `{"withLog":true}`, wantTxLogs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(tc.value), tracing.BalanceChangeUnspecified))

			tracer, err := tracers.New("callTracer", &tracers.Context{}, json.RawMessage(tc.tracerCfg))
			require.NoError(t, err)
			ts.SetHooks(tracer.Hooks)
			blockCtx := evmtypes.BlockContext{
				CanTransfer: CanTransfer,
				Transfer:    misc.Transfer,
				GasLimit:    blockGasLimit,
			}
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.AllProtocolChanges, vm.Config{
				NoBaseFee: true,
				Tracer:    tracer.Hooks,
			})
			value := uint256.NewInt(tc.value)
			msg := types.NewMessage(
				sender, recipient, 0, value, blockGasLimit,
				uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
				nil, nil, false, false, true, false, nil,
			)
			tx := types.NewTransaction(0, recipient.Value(), value, blockGasLimit, uint256.NewInt(0), nil)

			tracer.OnTxStart(evm.GetVMContext(), tx, sender)
			var result *evmtypes.ExecutionResult
			require.NotPanics(t, func() {
				result, err = NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
			})
			require.NoError(t, err)
			require.NoError(t, result.Err)
			tracer.EmitTxEnd(&types.Receipt{GasUsed: result.ReceiptGasUsed}, result.TxnGasUsage, nil)

			trace, err := tracer.GetResult()
			require.NoError(t, err)
			if tc.wantTxLogs {
				require.Contains(t, string(trace), `"logs"`)
			}
		})
	}
}

func TestEIP2780RecipientStartsWarm(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetCode(recipient, []byte{byte(vm.ADDRESS), byte(vm.BALANCE), byte(vm.STOP)}, tracing.CodeChangeUnspecified))

	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := newSimpleTransferMsg(sender, recipient, 100_000, true)
	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(
		t,
		params.TxBaseEIP2780+params.ColdAccountAccessEIP2780+vm.GasQuickStep+params.WarmStorageReadCostEIP2929,
		result.BlockExecutionGasUsed,
	)
}

func TestEIP2780DelegationTargetAccessUsesWarmCost(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	accessList := types.AccessList{{Address: delegatedTo.Value()}}

	ts := state.New(state.NewNoopReader())
	require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))
	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := types.NewMessage(
		sender, recipient, 0, uint256.NewInt(0), 100_000,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		nil, accessList, false, false, true, false, nil,
	)

	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		AccessListLen: 1,
		IsEIP2:        true,
		IsEIP2028:     true,
		IsEIP7623:     true,
		IsEIP7976:     true,
		IsEIP7981:     true,
		IsEIP2780:     true,
	})
	require.False(t, overflow)

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, intrinsic.ExecutionGas+params.WarmStorageReadCostEIP2929, result.BlockExecutionGasUsed)
	require.Zero(t, result.BlockStateGasUsed)
}

func TestECDSADisabledDelegationTargetIsChargedLikeEIP7702(t *testing.T) {
	const blockGasLimit = 1_000_000
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = new(uint64)
	used := func(code []byte) uint64 {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		require.NoError(t, ts.SetCode(recipient, code, tracing.CodeChangeUnspecified))
		evm := newTestEVM(ts, cfg, blockGasLimit)
		msg := newSimpleTransferMsg(sender, recipient, 100_000, true)
		result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
		require.NoError(t, err)
		require.NoError(t, result.Err)
		return result.BlockExecutionGasUsed
	}
	enabled := used(types.AddressToDelegation(delegatedTo))
	require.Equal(t, used(nil)+params.ColdAccountAccessCostEIP8038, enabled, "the delegate's access is charged")
	require.Equal(t, enabled, used(types.AddressToECDSADisabledDelegation(delegatedTo)))
}

func TestEIP2780DelegationTargetIsNotReadWhenAccessChargeRunsOutOfGas(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	reader := &codeAccessRecordingReader{StateReader: state.NewNoopReader()}
	ts := state.New(reader)
	require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(delegatedTo, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))

	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		IsEIP2:    true,
		IsEIP2028: true,
		IsEIP7623: true,
		IsEIP7976: true,
		IsEIP7981: true,
		IsEIP2780: true,
	})
	require.False(t, overflow)
	gasLimit := intrinsic.ExecutionGas + params.ColdAccountAccessEIP2780 - 1
	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := newSimpleTransferMsg(sender, recipient, gasLimit, true)

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrRuntimeOutOfGas)
	require.Contains(t, reader.accesses, recipient)
	require.NotContains(t, reader.accesses, delegatedTo)
}

func TestEIP2780RecipientRuntimeOutOfGasPrecedesTransfer(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	value := uint256.NewInt(1)
	intrinsic := params.TxBaseEIP2780 +
		params.ColdAccountAccessEIP2780 +
		params.TxValueCostEIP2780
	gasLimit := intrinsic + params.StateGasNewAccount - 1

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetBalance(sender, *value, tracing.BalanceChangeUnspecified))

	var logs int
	ts.SetHooks(&tracing.Hooks{
		OnLog: func(*types.Log) {
			logs++
		},
	})
	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := types.NewMessage(
		sender, recipient, 0, value, gasLimit,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		nil, nil, false, false, true, false, nil,
	)

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrRuntimeOutOfGas)
	require.Zero(t, logs)
}

func TestEIP2780CalldataFloorBindsBlockExecutionGas(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	data := make([]byte, 128)
	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data:      data,
		IsEIP2:    true,
		IsEIP2028: true,
		IsEIP7623: true,
		IsEIP7976: true,
		IsEIP7981: true,
		IsEIP2780: true,
	})
	require.False(t, overflow)
	require.Greater(t, intrinsic.FloorGasCost, intrinsic.ExecutionGas)

	ts := state.New(state.NewNoopReader())
	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := types.NewMessage(
		sender, recipient, 0, uint256.NewInt(0), 100_000,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		data, nil, false, false, true, false, nil,
	)

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, intrinsic.FloorGasCost, result.ReceiptGasUsed)
	require.Equal(t, intrinsic.FloorGasCost, result.BlockExecutionGasUsed)
	require.Zero(t, result.BlockStateGasUsed)
}

func TestGasRefundWithCalldataFloor(t *testing.T) {
	for _, test := range []struct {
		name       string
		dataLen    int
		gasLimit   uint64
		noRefunds  bool
		gasBailout bool
		wantRefund uint64
	}{
		{name: "capped", dataLen: 4096, gasLimit: 1_000_000, wantRefund: 8719},
		{name: "uncapped", dataLen: 8192, gasLimit: 1_000_000, wantRefund: 10000},
		{name: "no refunds", dataLen: 4096, gasLimit: 1_000_000, noRefunds: true},
		{name: "gas bailout", dataLen: 4096, gasLimit: 1_000_000, gasBailout: true},
		{name: "capped with state gas", dataLen: 4096, gasLimit: params.MaxTxnGasLimit + 100_000, wantRefund: 8719},
		{name: "uncapped with state gas", dataLen: 8192, gasLimit: params.MaxTxnGasLimit + 100_000, wantRefund: 10000},
		{name: "no refunds with state gas", dataLen: 4096, gasLimit: params.MaxTxnGasLimit + 100_000, noRefunds: true},
		{name: "gas bailout with state gas", dataLen: 4096, gasLimit: params.MaxTxnGasLimit + 100_000, gasBailout: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
			recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(recipient, []byte{
				byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE),
				byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.SSTORE),
				byte(vm.STOP),
			}, tracing.CodeChangeUnspecified))
			var changes []gasChange
			evm := gasTracingEVM(ts, chain.AllProtocolChanges, &changes)
			msg := types.NewMessage(
				sender, recipient, 0, uint256.NewInt(0), test.gasLimit,
				uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
				make([]byte, test.dataLen), nil, false, false, true, false, nil,
			)
			executor := NewTxnExecutor(evm, msg, NewGasPool(test.gasLimit, 0))
			result, err := executor.Execute(!test.noRefunds, test.gasBailout)
			require.NoError(t, err)
			require.NoError(t, result.Err)
			require.Equal(t, result.MaxGasUsed, result.ReceiptGasUsed)
			require.Equal(t, result.ReceiptGasUsed, result.BlockExecutionGasUsed)
			require.Zero(t, result.BlockStateGasUsed)
			require.EqualValues(t, 10_000, ts.GetRefund())
			require.Equal(t, test.wantRefund, result.GasRefund)
			var txnChanges []gasChange
			for _, change := range changes {
				if change.reason == tracing.GasChangeTxRefunds || change.reason == tracing.GasChangeTxDataFloor || change.reason == tracing.GasChangeTxLeftOverReturned {
					txnChanges = append(txnChanges, change)
				}
			}
			gasLeft := executor.gasRemaining
			if test.gasLimit > params.MaxTxnGasLimit {
				require.EqualValues(t, 100_000, gasLeft.State)
			}
			var wantChanges []gasChange
			if !test.noRefunds && !test.gasBailout {
				old := gasLeft
				gasLeft.Execution += test.wantRefund
				wantChanges = append(wantChanges, gasChange{
					old:    old,
					new:    gasLeft,
					reason: tracing.GasChangeTxRefunds,
				})
			}
			old := gasLeft
			gasLeft.Execution = test.gasLimit - result.ReceiptGasUsed - gasLeft.State
			wantChanges = append(wantChanges, gasChange{
				old:    old,
				new:    gasLeft,
				reason: tracing.GasChangeTxDataFloor,
			})
			if !test.noRefunds && !test.gasBailout {
				wantChanges = append(wantChanges, gasChange{
					old:    gasLeft,
					reason: tracing.GasChangeTxLeftOverReturned,
				})
			}
			require.Equal(t, wantChanges, txnChanges)
		})
	}
}

// TestBlockGasWithoutRefunds checks that up to Osaka a transaction run without
// refunds counts what its block counts, while a gas bailout counts its whole limit.
func TestBlockGasWithoutRefunds(t *testing.T) {
	setThenClear := []byte{
		byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.PUSH1), 0, byte(vm.PUSH1), 0, byte(vm.SSTORE),
		byte(vm.STOP),
	}
	const gasLimit, floorData = uint64(1_000_000), uint64(4096)
	for _, test := range []struct {
		name   string
		config *chain.Config
		code   []byte
		data   []byte
		// want is the block's count given the gas used before refunds.
		want func(used uint64) uint64
	}{
		{
			// The refund takes the count below a transaction's 21000.
			name:   "refund capped at half before London",
			config: chain.TestChainBerlinConfig,
			code:   []byte{byte(vm.PUSH1), 0, byte(vm.SELFDESTRUCT)},
			want:   func(used uint64) uint64 { return used - used/params.RefundQuotient },
		},
		{
			name:   "refund capped at a fifth",
			config: chain.TestChainOsakaConfig,
			code:   setThenClear,
			want:   func(used uint64) uint64 { return used - used/params.RefundQuotientEIP3529 },
		},
		{
			name:   "calldata floor",
			config: chain.TestChainOsakaConfig,
			code:   []byte{byte(vm.STOP)},
			data:   bytes.Repeat([]byte{1}, int(floorData)),
			want: func(uint64) uint64 {
				return params.TxGas + 4*floorData*params.TxTotalCostFloorPerToken
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			run := func(refunds, gasBailout bool) *evmtypes.ExecutionResult {
				sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
				recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
				ibs := state.New(state.NewNoopReader())
				t.Cleanup(ibs.Close)
				require.NoError(t, ibs.SetCode(recipient, test.code, tracing.CodeChangeUnspecified))
				msg := types.NewMessage(
					sender, recipient, 0, uint256.NewInt(0), gasLimit,
					uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
					test.data, nil, false, false, true, false, nil,
				)
				result, err := NewTxnExecutor(newTestEVM(ibs, test.config, gasLimit), msg, NewGasPool(gasLimit, 0)).Execute(refunds, gasBailout)
				require.NoError(t, err)
				require.NoError(t, result.Err)
				return result
			}
			without := run(false, false)
			require.Equal(t, test.want(without.ReceiptGasUsed), without.BlockExecutionGasUsed)
			require.Equal(t, run(true, false).BlockExecutionGasUsed, without.BlockExecutionGasUsed)
			require.Equal(t, gasLimit, run(true, true).BlockExecutionGasUsed)
			require.Equal(t, gasLimit, run(false, true).BlockExecutionGasUsed)
		})
	}
}

// TestEIP8037IntrinsicGasCapWithoutCheckGas verifies that the EIP-8037 cap on
// max(intrinsic gas, calldata floor) also applies to messages that skip the gas
// limit caps (CheckGas false, as in eth_estimateGas), but not to read-only calls
// that lift the execution gas cap (eth_call).
func TestEIP8037IntrinsicGasCapWithoutCheckGas(t *testing.T) {
	t.Parallel()
	const gasLimit = 30_000_000
	accessList := func(n int) types.AccessList {
		al := make(types.AccessList, n)
		for i := range al {
			al[i].Address = common.BigToAddress(big.NewInt(int64(0xAA000000 + i)))
		}
		return al
	}
	for _, test := range []struct {
		name       string
		data       []byte
		accessList types.AccessList
		wantErr    bool
	}{
		// EIP-7981: 4,010 addresses take the intrinsic gas to 16,776,800, one more to 16,780,980.
		{name: "access list at cap", accessList: accessList(4010)},
		{name: "access list above cap", accessList: accessList(4011), wantErr: true},
		// EIP-7976: 300,000 calldata bytes take the floor to 19,215,000.
		{name: "calldata floor above cap", data: bytes.Repeat([]byte{1}, 300_000), wantErr: true},
	} {
		for _, skipExecutionGasCap := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/skipExecutionGasCap=%v", test.name, skipExecutionGasCap), func(t *testing.T) {
				t.Parallel()
				sender := accounts.InternAddress(common.HexToAddress("0x1000"))
				recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(gasLimit), tracing.BalanceChangeUnspecified))
				msg := types.NewMessage(sender, recipient, 0, uint256.NewInt(0), gasLimit,
					uint256.NewInt(1), uint256.NewInt(1), uint256.NewInt(1), test.data,
					test.accessList, false, false, false, false, nil)
				msg.SetSkipExecutionGasCap(skipExecutionGasCap)
				gp := NewGasPool(gasLimit, 0)
				executor := NewTxnExecutor(newTestEVM(ts, chain.AllProtocolChanges, gasLimit), msg, gp)
				intrinsic, overflow := intrinsicGas(msg, executor.evm.ChainRules(), false)
				require.False(t, overflow)
				require.Equal(t, test.wantErr, max(intrinsic.ExecutionGas, intrinsic.FloorGasCost) > params.MaxTxnGasLimit)

				result, err := executor.Execute(true, false)
				if !test.wantErr || skipExecutionGasCap {
					require.NoError(t, err)
					require.NoError(t, result.Err)
					return
				}
				require.ErrorIs(t, err, ErrIntrinsicGas)
				require.Equal(t, uint64(gasLimit), gp.Gas())
				balance, err := ts.GetBalance(sender)
				require.NoError(t, err)
				require.Equal(t, *uint256.NewInt(gasLimit), balance)
			})
		}
	}
}

// TestEIP8037SkipExecutionGasCap verifies that a message that lifts the execution gas cap (read-only RPC calls)
// gets its whole gas limit as execution gas, reserves it in the execution dimension of the block gas pool, and
// is charged the same gas as a capped message for the same work.
func TestEIP8037SkipExecutionGasCap(t *testing.T) {
	t.Parallel()
	const gasLimit = 30_000_000
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	// Returns the gas left at entry if it is at least 20M, reverts otherwise:
	//   GAS PUSH4 20000000 DUP2 LT PUSH1 0x11 JUMPI PUSH0 MSTORE PUSH1 0x20 PUSH0 RETURN JUMPDEST PUSH0 PUSH0 REVERT
	gasLeft := accounts.InternAddress(common.HexToAddress("0x2000"))
	// Writes a new slot: PUSH1 1 PUSH1 1 SSTORE STOP
	sstore := accounts.InternAddress(common.HexToAddress("0x3000"))
	run := func(t *testing.T, to accounts.Address, skip bool, gp *GasPool) (*evmtypes.ExecutionResult, error) {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(gasLimit), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetCode(gasLeft, common.FromHex("0x5a6301312d0081106011575f5260205ff35b5f5ffd"), tracing.CodeChangeUnspecified))
		require.NoError(t, ts.SetCode(sstore, common.FromHex("0x600160015500"), tracing.CodeChangeUnspecified))
		msg := types.NewMessage(sender, to, 0, uint256.NewInt(0), gasLimit,
			uint256.NewInt(1), uint256.NewInt(1), uint256.NewInt(1), nil, nil, false, false, false, false, nil)
		msg.SetSkipExecutionGasCap(skip)
		return NewTxnExecutor(newTestEVM(ts, chain.AllProtocolChanges, gasLimit), msg, gp).Execute(true, false)
	}

	t.Run("execution gas", func(t *testing.T) {
		t.Parallel()
		result, err := run(t, gasLeft, false, NewGasPool(gasLimit, 0))
		require.NoError(t, err)
		require.ErrorIs(t, result.Err, vm.ErrExecutionReverted)

		result, err = run(t, gasLeft, true, NewGasPool(gasLimit, 0))
		require.NoError(t, err)
		require.NoError(t, result.Err)
		require.Greater(t, new(uint256.Int).SetBytes(result.ReturnData).Uint64(), params.MaxTxnGasLimit)
	})
	t.Run("block gas pool reservation", func(t *testing.T) {
		t.Parallel()
		// The capped message reserves MaxTxnGasLimit of execution gas, which fits; the uncapped one reserves its
		// whole gas limit, which does not.
		_, err := run(t, sstore, false, NewBlockGasPool(20_000_000, gasLimit, 0))
		require.NoError(t, err)
		_, err = run(t, sstore, true, NewBlockGasPool(20_000_000, gasLimit, 0))
		require.ErrorIs(t, err, ErrGasLimitReached)
	})
	t.Run("state gas without a reservoir", func(t *testing.T) {
		t.Parallel()
		// The uncapped message has no state gas reservoir, so the state gas spills into execution gas, and the
		// gas charged is the same.
		capped, err := run(t, sstore, false, NewGasPool(gasLimit, 0))
		require.NoError(t, err)
		require.NoError(t, capped.Err)
		uncapped, err := run(t, sstore, true, NewGasPool(gasLimit, 0))
		require.NoError(t, err)
		require.NoError(t, uncapped.Err)
		require.Equal(t, capped.ReceiptGasUsed, uncapped.ReceiptGasUsed)
		require.Equal(t, capped.MaxGasUsed, uncapped.MaxGasUsed)
	})
}

func TestGasChangeTxReturn(t *testing.T) {
	for _, test := range []struct {
		name     string
		config   *chain.Config
		gasLimit uint64
		fail     bool
	}{
		{name: "pre-amsterdam", config: chain.TestChainOsakaConfig, gasLimit: 100_000},
		{name: "state reservoir", config: chain.AllProtocolChanges, gasLimit: params.MaxTxnGasLimit + 100_000},
		{name: "exceptional halt", config: chain.AllProtocolChanges, gasLimit: 100_000, fail: true},
		{name: "exceptional halt with state reservoir", config: chain.AllProtocolChanges, gasLimit: params.MaxTxnGasLimit + 100_000, fail: true},
	} {
		for _, hook := range []string{"v1", "v2"} {
			t.Run(test.name+"/"+hook, func(t *testing.T) {
				const initialBalance = 30_000_000
				sender := accounts.InternAddress(common.HexToAddress("0x1000"))
				recipient := accounts.InternAddress(common.HexToAddress("0x2000"))
				ts := state.New(state.NewNoopReader())
				defer ts.Close()
				require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(initialBalance), tracing.BalanceChangeUnspecified))
				code := []byte{byte(vm.STOP)}
				if test.fail {
					code = []byte{byte(vm.INVALID)}
				}
				require.NoError(t, ts.SetCode(recipient, code, tracing.CodeChangeUnspecified))
				var changes []gasChange
				evm := gasTracingEVM(ts, test.config, &changes)
				if hook == "v1" {
					hooks := evm.Config().Tracer
					record := hooks.OnGasChangeV2
					hooks.OnGasChangeV2 = nil
					hooks.OnGasChange = func(old, new uint64, reason tracing.GasChangeReason) {
						record(mdgas.MdGas{Execution: old}, mdgas.MdGas{Execution: new}, reason)
					}
				}
				msg := types.NewMessage(sender, recipient, 0, uint256.NewInt(0), test.gasLimit,
					uint256.NewInt(1), uint256.NewInt(1), uint256.NewInt(1), nil, nil, false, false, true, false, nil)
				executor := NewTxnExecutor(evm, msg, NewGasPool(initialBalance, 0))
				result, err := executor.Execute(true, false)
				require.NoError(t, err)
				if test.fail {
					require.Error(t, result.Err)
				} else {
					require.NoError(t, result.Err)
				}
				require.Zero(t, result.GasRefund)
				if test.gasLimit > params.MaxTxnGasLimit {
					require.EqualValues(t, 100_000, executor.gasRemaining.State)
				}
				var txnChanges []gasChange
				for _, change := range changes {
					if change.reason == tracing.GasChangeTxRefunds || change.reason == tracing.GasChangeTxDataFloor || change.reason == tracing.GasChangeTxLeftOverReturned {
						txnChanges = append(txnChanges, change)
					}
				}
				gasLeft := executor.gasRemaining
				require.Equal(t, test.gasLimit-result.ReceiptGasUsed, gasLeft.Total())
				if hook == "v1" {
					gasLeft.State = 0
				}
				wantChanges := []gasChange{{old: gasLeft, new: gasLeft, reason: tracing.GasChangeTxRefunds}}
				if executor.gasRemaining.Total() != 0 {
					wantChanges = append(wantChanges, gasChange{old: gasLeft, reason: tracing.GasChangeTxLeftOverReturned})
				}
				require.Equal(t, wantChanges, txnChanges)
				balance, err := ts.GetBalance(sender)
				require.NoError(t, err)
				require.Equal(t, *uint256.NewInt(initialBalance - result.ReceiptGasUsed), balance)
			})
		}
	}
}

func TestApplyTransactionTxEndV2(t *testing.T) {
	for _, test := range []struct {
		name       string
		noReceipts bool
	}{
		{name: "receipt"},
		{name: "without receipt", noReceipts: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const blockGasLimit = 1_000_000
			sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
			recipient := common.HexToAddress("0x2222222222222222222222222222222222222222")
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(accounts.InternAddress(recipient), []byte{
				byte(vm.PUSH1), 1, byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP),
			}, tracing.CodeChangeUnspecified))
			txn := &types.LegacyTx{CommonTx: types.CommonTx{GasLimit: 200_000, To: &recipient}}
			txn.SetSender(sender)
			var received mdgas.TxnGasUsage
			var receivedReceipt *types.Receipt
			var completionErr error
			var calls int
			cfg := vm.Config{NoBaseFee: true, NoReceipts: test.noReceipts, Tracer: &tracing.Hooks{
				OnTxEndV2: func(receipt *types.Receipt, txnGasUsage mdgas.TxnGasUsage, err error) {
					completionErr = err
					received = txnGasUsage
					receivedReceipt = receipt
					calls++
				},
			}}
			evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
			var gasUsed GasUsed
			receipt, err := applyTransaction(chain.AllProtocolChanges, nil, NewGasPool(blockGasLimit, 0), ts,
				&types.Header{GasLimit: blockGasLimit}, txn, &gasUsed, evm, cfg, nil)
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			require.NoError(t, completionErr)
			require.EqualValues(t, params.StateGasPerStorageSet, received.BlockStateGasUsed)
			require.Equal(t, mdgas.TxnGasUsage{
				BlockExecutionGasUsed: gasUsed.BlockExecution,
				BlockStateGasUsed:     params.StateGasPerStorageSet,
			}, received)
			require.Equal(t, receipt, receivedReceipt)
			if test.noReceipts {
				require.Nil(t, receipt)
			} else {
				require.NotNil(t, receipt)
				require.Equal(t, gasUsed.Receipt, receipt.GasUsed)
			}
		})
	}
}

func TestEIP2780ContractCreationRuntimeOutOfGasKeepsSenderNonce(t *testing.T) {
	const blockGasLimit = 1_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data:               []byte{0x00},
		IsContractCreation: true,
		IsEIP2:             true,
		IsEIP2028:          true,
		IsEIP3860:          true,
		IsEIP7623:          true,
		IsEIP7976:          true,
		IsEIP7981:          true,
		IsEIP2780:          true,
	})
	require.False(t, overflow)
	gasLimit := intrinsic.ExecutionGas + params.StateGasNewAccount - 1

	ts := state.New(state.NewNoopReader())
	evm := newTestEVM(ts, chain.AllProtocolChanges, blockGasLimit)
	msg := types.NewMessage(
		sender, accounts.NilAddress, 0, uint256.NewInt(0), gasLimit,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		[]byte{0x00}, nil, false, false, true, false, nil,
	)

	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.ErrorIs(t, result.Err, vm.ErrRuntimeOutOfGas)
	require.Equal(t, gasLimit, result.ReceiptGasUsed)
	require.Equal(t, gasLimit, result.BlockExecutionGasUsed)
	require.Zero(t, result.BlockStateGasUsed)

	nonce, err := ts.GetNonce(sender)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)
	created := accounts.InternAddress(types.CreateAddress(sender.Value(), 0))
	exists, err := ts.Exist(created)
	require.NoError(t, err)
	require.False(t, exists)
}

func TestEIP2780ContractCreationNonceReadErrorIsExecutionFailure(t *testing.T) {
	t.Parallel()
	const blockGasLimit = 1_000_000
	const gasLimit = 100_000
	backendErr := errors.New("nonce read failed")
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	versionMap := state.NewVersionMap(nil)
	versionMap.WriteBalance(sender, state.Version{TxIndex: 0}, *uint256.NewInt(1), true)
	statedb := state.NewWithVersionMap(
		&accountErrorReader{StateReader: state.NewNoopReader(), err: backendErr},
		versionMap,
	)
	defer statedb.Close()
	statedb.WithTxContext(1, 1)
	evm := newTestEVM(statedb, chain.AllProtocolChanges, blockGasLimit)
	msg := types.NewMessage(
		sender,
		accounts.NilAddress,
		0,
		uint256.NewInt(0),
		gasLimit,
		uint256.NewInt(0),
		uint256.NewInt(0),
		uint256.NewInt(0),
		[]byte{byte(vm.STOP)},
		nil,
		false,
		false,
		true,
		false,
		nil,
	)
	executor := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0))
	executor.noFeeBurnAndTip = true
	result, err := executor.Execute(true, false)
	require.Nil(t, result)
	require.ErrorIs(t, err, backendErr)
	require.ErrorIs(t, err, ErrTxnExecutionFailed)
}

func TestEIP2780ContractCreationFrameStartsAfterRuntimeCharge(t *testing.T) {
	t.Parallel()
	const blockGasLimit = 1_000_000
	const frameGas = 1_000
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	initCode := []byte{byte(vm.STOP)}
	intrinsic, overflow := mdgas.IntrinsicGas(mdgas.IntrinsicGasCalcArgs{
		Data:               initCode,
		IsContractCreation: true,
		IsEIP2:             true,
		IsEIP2028:          true,
		IsEIP3860:          true,
		IsEIP7623:          true,
		IsEIP7976:          true,
		IsEIP7981:          true,
		IsEIP2780:          true,
	})
	require.False(t, overflow)
	gasLimit := intrinsic.ExecutionGas + params.StateGasNewAccount + frameGas
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	var enteredGas uint64
	hooks := &tracing.Hooks{
		OnEnter: func(depth int, typ byte, _ accounts.Address, _ accounts.Address, _ bool, _ []byte, gas uint64, _ uint256.Int, _ []byte) {
			if depth == 0 && vm.OpCode(typ) == vm.CREATE {
				enteredGas = gas
			}
		},
	}
	blockCtx := evmtypes.BlockContext{
		CanTransfer: CanTransfer,
		Transfer:    misc.Transfer,
		GasLimit:    blockGasLimit,
	}
	evm := vm.NewEVM(
		blockCtx,
		evmtypes.TxContext{},
		ts,
		chain.AllProtocolChanges,
		vm.Config{
			NoBaseFee: true,
			Tracer:    hooks,
		},
	)
	msg := types.NewMessage(
		sender,
		accounts.NilAddress,
		0,
		uint256.NewInt(0),
		gasLimit,
		uint256.NewInt(0),
		uint256.NewInt(0),
		uint256.NewInt(0),
		initCode,
		nil,
		false,
		false,
		true,
		false,
		nil,
	)
	result, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.Equal(t, uint64(frameGas), enteredGas)
}

func TestContractCreationDoesNotWarmZeroAddressDelegationTarget(t *testing.T) {
	t.Parallel()

	const blockGasLimit = uint64(1_000_000)
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetCode(accounts.ZeroAddress, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))

	evm := newTestEVM(ts, chain.TestChainOsakaConfig, blockGasLimit)
	msg := types.NewMessage(
		sender, accounts.NilAddress, 0, uint256.NewInt(0), 100_000,
		uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
		[]byte{byte(vm.STOP)}, nil, false, false, true, false, nil,
	)
	result, err := NewTxnExecutor(evm, msg, new(GasPool).AddGas(blockGasLimit)).Execute(true, false)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.False(t, ts.AddressInAccessList(delegatedTo))
}

// TestPreCheckErrorOrdering_GasBeforeFeeCap asserts the geth-aligned
// validation ordering: a tx that fails both block-gas inclusion AND
// EIP-1559 fee-cap must produce ErrGasLimitReached, not ErrFeeCapTooLow.
//
// Regression test for the parallel-exec gap that prompted PR #21237: the
// parallel worker constructs a per-tx gas pool (trace_worker.go:121) so
// preCheck's gp-branch is a no-op (tx.gas vs tx.gas) under parallel and
// the fee-cap check fires first, mis-classifying the failure for
// EEST/Hive mappers (expected GAS_ALLOWANCE_EXCEEDED, got
// INSUFFICIENT_MAX_FEE_PER_GAS).
//
// The fix routes the same check through CheckBlockGasInclusion against
// the block-level pool, so the ordering is preserved on both paths.
func TestPreCheckErrorOrdering_GasBeforeFeeCap(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000
	cfg := chain.TestChainAuraConfig // London rules active

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	t.Run("tx-gas > block-gas-limit AND fee-cap < baseFee returns ErrGasLimitReached", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		blockCtx := evmtypes.BlockContext{
			CanTransfer: CanTransfer,
			Transfer:    misc.Transfer,
			GasLimit:    blockGasLimit,
			BaseFee:     *uint256.NewInt(100), // non-zero baseFee
		}
		evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, cfg, vm.Config{})

		// feeCap=1, baseFee=100 -> would fail ErrFeeCapTooLow
		// gas=blockGasLimit+1 -> must fail ErrGasLimitReached first
		msg := types.NewMessage(
			sender, recipient, 0, uint256.NewInt(0), blockGasLimit+1,
			uint256.NewInt(1), uint256.NewInt(1), uint256.NewInt(1),
			nil, nil,
			false, false, true, false, nil,
		)
		gp := new(GasPool).AddGas(blockGasLimit)

		st := NewTxnExecutor(evm, msg, gp)
		_, err := st.Execute(true, false)

		require.ErrorIs(t, err, ErrGasLimitReached,
			"gas-pool inclusion must reject before fee-cap")
		require.NotErrorIs(t, err, ErrFeeCapTooLow,
			"fee-cap error must not leak past the gas-pool reject")
	})

	t.Run("CheckBlockGasInclusion rejects execution contribution > execution pool", func(t *testing.T) {
		gp := new(GasPool).AddGas(blockGasLimit)
		require.ErrorIs(t, CheckBlockGasInclusion(gp, blockGasLimit+1, 0, 0), ErrGasLimitReached)
	})

	t.Run("CheckBlockGasInclusion accepts contribution <= reservoirs", func(t *testing.T) {
		gp := new(GasPool).AddGas(blockGasLimit)
		require.NoError(t, CheckBlockGasInclusion(gp, blockGasLimit, 0, 0))
		require.NoError(t, CheckBlockGasInclusion(gp, blockGasLimit-1, 0, 0))
	})

	t.Run("CheckBlockGasInclusion is a no-op for nil gp", func(t *testing.T) {
		require.NoError(t, CheckBlockGasInclusion(nil, blockGasLimit*1000, blockGasLimit*1000, blockGasLimit*1000))
	})

	t.Run("CheckBlockGasInclusion rejects state contribution > state pool", func(t *testing.T) {
		gp := NewGasPool(100_000, 0)
		require.ErrorIs(t, CheckBlockGasInclusion(gp, 50_000, 200_000, 0), ErrGasLimitReached)
	})

	t.Run("CheckBlockGasInclusion rejects execution contribution > execution pool (Amsterdam shape)", func(t *testing.T) {
		gp := NewGasPool(100_000, 0)
		require.ErrorIs(t, CheckBlockGasInclusion(gp, 200_000, 50_000, 0), ErrGasLimitReached)
	})

	t.Run("CheckBlockGasInclusion accepts when both contributions fit", func(t *testing.T) {
		gp := NewGasPool(100_000, 0)
		require.NoError(t, CheckBlockGasInclusion(gp, 50_000, 80_000, 0))
	})

	t.Run("CheckBlockGasInclusion rejects blob gas > blob pool", func(t *testing.T) {
		gp := NewGasPool(100_000, params.GasPerBlob) // budget for one blob
		require.ErrorIs(t, CheckBlockGasInclusion(gp, 50_000, 50_000, 2*params.GasPerBlob), ErrBlobGasLimitReached)
		require.NoError(t, CheckBlockGasInclusion(gp, 50_000, 50_000, params.GasPerBlob))
	})
}

// TestBlobGasPreservedOnReject verifies that blob gas is reserved only after
// preCheck succeeds, while a valid blob transaction still consumes the pool.
func TestBlobGasPreservedOnReject(t *testing.T) {
	t.Parallel()

	const (
		blockGasLimit = 30_000_000
		blockBlobGas  = 6 * params.GasPerBlob
		txBlobGas     = 2 * params.GasPerBlob // two blob hashes
	)

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	cfg := chain.TestChainOsakaConfig // Cancun active -> blob path

	newBlobMsg := func(gas uint64) *types.Message {
		m := types.NewMessage(
			sender, recipient, 0, uint256.NewInt(0), gas,
			uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			nil, nil,
			false, false, true, false,
			uint256.NewInt(1), // maxFeePerBlobGas
		)
		m.SetBlobVersionedHashes([]common.Hash{
			{kzg.BlobCommitmentVersionKZG},
			{kzg.BlobCommitmentVersionKZG},
		})
		return m
	}

	t.Run("rejected tx preserves blob pool", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		evm := newTestEVM(ts, cfg, blockGasLimit)
		gp := new(GasPool).AddGas(blockGasLimit).AddBlobGas(blockBlobGas)

		_, err := NewTxnExecutor(evm, newBlobMsg(100_000), gp).Execute(true, false)

		require.ErrorIs(t, err, ErrInsufficientFunds)
		require.Equal(t, uint64(blockBlobGas), gp.BlobGas(),
			"blob-gas pool must be unchanged after a rejected tx")
	})

	t.Run("valid blob tx consumes blob pool", func(t *testing.T) {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		require.NoError(t, ts.AddBalance(sender, *uint256.NewInt(1_000_000_000_000_000_000), tracing.BalanceChangeUnspecified))
		evm := newTestEVM(ts, cfg, blockGasLimit)
		gp := new(GasPool).AddGas(blockGasLimit).AddBlobGas(blockBlobGas)

		_, err := NewTxnExecutor(evm, newBlobMsg(100_000), gp).Execute(true, false)

		require.NoError(t, err)
		require.Equal(t, uint64(blockBlobGas-txBlobGas), gp.BlobGas(),
			"a valid blob tx must consume its blob gas from the pool")
	})
}

func TestPreCheck_NilMaxFeePerBlobGas(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	blockCtx := evmtypes.BlockContext{
		CanTransfer: CanTransfer,
		Transfer:    misc.Transfer,
		GasLimit:    blockGasLimit,
		BaseFee:     *uint256.NewInt(1),
		BlobBaseFee: *uint256.NewInt(1),
	}
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, vm.Config{})
	msg := types.NewMessage(
		sender, recipient, 0, uint256.NewInt(0), 100_000,
		uint256.NewInt(1), uint256.NewInt(1), uint256.NewInt(1),
		nil, nil,
		false, false, true, false, nil,
	)
	msg.SetBlobVersionedHashes([]common.Hash{{1}})
	gp := new(GasPool).AddGas(blockGasLimit).AddBlobGas(params.GasPerBlob)

	_, err := NewTxnExecutor(evm, nilBlobFeeCapMessage{msg}, gp).Execute(true, false)
	require.ErrorIs(t, err, ErrMaxFeePerBlobGas)
}

// With NoBaseFee a blob call with no blob fee cap pays no blob fee, even when the blob fee
// at the blob base fee would overflow; without NoBaseFee the cap check rejects it.
func TestPreCheck_NilMaxFeePerBlobGasNoBaseFee(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	for _, blobBaseFee := range []*uint256.Int{uint256.NewInt(2), new(uint256.Int).Lsh(uint256.NewInt(1), 239)} {
		for _, noBaseFee := range []bool{true, false} {
			t.Run(fmt.Sprintf("blobBaseFee=%s/noBaseFee=%t", blobBaseFee.Hex(), noBaseFee), func(t *testing.T) {
				t.Parallel()

				blockCtx := evmtypes.BlockContext{
					CanTransfer: CanTransfer,
					Transfer:    misc.Transfer,
					GasLimit:    blockGasLimit,
					BlobBaseFee: *blobBaseFee,
				}
				ibs := state.New(state.NewNoopReader())
				defer ibs.Close()
				evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ibs, chain.TestChainOsakaConfig, vm.Config{NoBaseFee: noBaseFee})
				msg := types.NewMessage(
					sender, recipient, 0, uint256.NewInt(0), 100_000,
					uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
					nil, nil,
					false, false, true, false, nil,
				)
				msg.SetBlobVersionedHashes([]common.Hash{{1}})
				gp := new(GasPool).AddGas(blockGasLimit).AddBlobGas(params.GasPerBlob)

				_, err := NewTxnExecutor(evm, nilBlobFeeCapMessage{msg}, gp).Execute(true, false)
				if !noBaseFee {
					require.ErrorIs(t, err, ErrMaxFeePerBlobGas)
					return
				}
				require.NoError(t, err)
				balance, err := ibs.GetBalance(sender)
				require.NoError(t, err)
				require.True(t, balance.IsZero(), "balance %s", balance.Hex())
			})
		}
	}
}

// TestType4Prereq_NoStateMutationOnReject verifies that SetCode prerequisites
// take precedence over insufficient funds and a gas limit below the intrinsic
// cost. Rejection must preserve the sender's balance and nonce.
func TestType4Prereq_NoStateMutationOnReject(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	cfg := chain.TestChainBerlinConfig // pre-Prague: type-4 not allowed

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	initialBalance := uint256.NewInt(1)
	require.NoError(t, ts.AddBalance(sender, *initialBalance, tracing.BalanceChangeUnspecified))

	evm := newTestEVM(ts, cfg, 30_000_000)
	gasPrice := uint256.NewInt(1_000_000_000)
	msg := types.NewMessage(
		sender, recipient, 0, uint256.NewInt(0), 1_000,
		gasPrice, gasPrice, gasPrice,
		nil, nil,
		false, false, true, false, nil,
	)
	msg.SetAuthorizations([]types.Authorization{{}})

	gp := new(GasPool).AddGas(30_000_000)
	_, err := NewTxnExecutor(evm, msg, gp).Execute(true, false)
	require.EqualError(t, err, "SetCode transaction not allowed before Prague fork")

	nonce, nErr := ts.GetNonce(sender)
	require.NoError(t, nErr)
	require.Zero(t, nonce, "nonce must be untouched on a type-4 prerequisite rejection")

	bal, bErr := ts.GetBalance(sender)
	require.NoError(t, bErr)
	require.Equal(t, *initialBalance, bal, "balance must be untouched on a type-4 prerequisite rejection")
}

// TestMaxInitCodeSizeReject_NoStateMutation verifies that EIP-3860 initcode-size
// rejection occurs before fees are debited or the sender nonce is incremented.
func TestMaxInitCodeSizeReject_NoStateMutation(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	cfg := chain.TestChainOsakaConfig // Shanghai active -> EIP-3860 initcode limit

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	initialBalance := uint256.NewInt(1_000_000_000_000_000_000)
	require.NoError(t, ts.AddBalance(sender, *initialBalance, tracing.BalanceChangeUnspecified))

	evm := newTestEVM(ts, cfg, blockGasLimit)
	gasPrice := uint256.NewInt(1)
	// One byte over the EIP-3860 limit, with ample gas to clear intrinsic gas.
	initcode := make([]byte, params.MaxInitCodeSize+1)
	msg := types.NewMessage(
		sender, accounts.NilAddress, 0, uint256.NewInt(0), 1_000_000,
		gasPrice, gasPrice, gasPrice,
		initcode, nil,
		false, false, true, false, nil,
	)
	gp := new(GasPool).AddGas(blockGasLimit)

	_, err := NewTxnExecutor(evm, msg, gp).Execute(true, false)
	require.ErrorIs(t, err, vm.ErrMaxInitCodeSizeExceeded)

	nonce, nErr := ts.GetNonce(sender)
	require.NoError(t, nErr)
	require.Zero(t, nonce, "nonce must be untouched on an oversized-initcode rejection")

	bal, bErr := ts.GetBalance(sender)
	require.NoError(t, bErr)
	require.Equal(t, *initialBalance, bal, "balance must be untouched on an oversized-initcode rejection")
}

func TestExecute_NilMaxFeePerBlobGas(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	for _, tc := range []struct {
		name     string
		withBlob bool
	}{
		{name: "without blob"},
		{name: "with blob", withBlob: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := newSimpleTransferMsg(sender, recipient, 100_000, false)
			blobGas := uint64(0)
			if tc.withBlob {
				msg.SetBlobVersionedHashes([]common.Hash{{0x01}})
				blobGas = params.GasPerBlob
			}

			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			evm := newTestEVM(ts, chain.TestChainOsakaConfig, 30_000_000)
			gp := new(GasPool).AddGas(30_000_000).AddBlobGas(blobGas)

			var err error
			require.NotPanics(t, func() {
				_, err = NewTxnExecutor(evm, nilBlobFeeCapMessage{msg}, gp).Execute(true, false)
			})
			require.NoError(t, err)
		})
	}
}

// TestPreCheckNonceMismatchError pins the message text and the errors.Is
// identity that block assembly and eth_simulate match on. The sender address
// carries letters so the pinned text also covers EIP-55 casing.
func TestPreCheckNonceMismatchError(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0xdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	preCheckWithNonce := func(t *testing.T, stateNonce, msgNonce uint64) error {
		t.Helper()
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		require.NoError(t, ts.SetNonce(sender, stateNonce, tracing.NonceChangeGenesis))

		evm := newTestEVM(ts, chain.TestChainOsakaConfig, 30_000_000)
		msg := types.NewMessage(
			sender, recipient, msgNonce, uint256.NewInt(0), 100_000,
			uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			nil, nil,
			true,  // checkNonce
			false, // checkTransaction
			false, // checkGas
			false, // isFree
			nil,   // maxFeePerBlobGas
		)
		st := NewTxnExecutor(evm, msg, new(GasPool).AddGas(30_000_000))
		_, err := st.preCheck(false, mdgas.IntrinsicGasCalcResult{})
		return err
	}

	t.Run("nonce too high", func(t *testing.T) {
		err := preCheckWithNonce(t, 3, 7)
		require.ErrorIs(t, err, ErrNonceTooHigh)
		require.NotErrorIs(t, err, ErrNonceTooLow)
		require.Equal(t,
			"nonce too high: address 0xDeaDbeefdEAdbeefdEadbEEFdeadbeEFdEaDbeeF, tx: 7 state: 3",
			err.Error())
	})

	t.Run("nonce too low", func(t *testing.T) {
		err := preCheckWithNonce(t, 7, 3)
		require.ErrorIs(t, err, ErrNonceTooLow)
		require.NotErrorIs(t, err, ErrNonceTooHigh)
		require.Equal(t,
			"nonce too low: address 0xDeaDbeefdEAdbeefdEadbEEFdeadbeEFdEaDbeeF, tx: 3 state: 7",
			err.Error())
	})

	t.Run("matching nonce passes", func(t *testing.T) {
		require.NoError(t, preCheckWithNonce(t, 5, 5))
	})
}

// runPreCheckMsg executes msg against cfg and returns the resulting error.
func runPreCheckMsg(t *testing.T, cfg *chain.Config, msg *types.Message, blobGas uint64) error {
	t.Helper()
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := newTestEVM(ts, cfg, 30_000_000)
	gp := new(GasPool).AddGas(30_000_000).AddBlobGas(blobGas)
	_, err := NewTxnExecutor(evm, msg, gp).Execute(true, false)
	return err
}

// TestPreCheckAccessListRequiresBerlin pins that a message carrying an access
// list is rejected before EIP-2930 activates. Typed transactions are already
// gated by AccessListTx.AsMessage, but eth_call builds its Message directly.
func TestPreCheckAccessListRequiresBerlin(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	preBerlin := chain.TestChainBerlinConfig.Copy()
	preBerlin.BerlinBlock = nil

	newMsg := func(al types.AccessList) *types.Message {
		return types.NewMessage(
			sender, recipient, 0, uint256.NewInt(0), 100_000,
			uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			nil, al,
			false, false, false, false, nil,
		)
	}
	populated := types.AccessList{{
		Address:     common.HexToAddress("0x3333333333333333333333333333333333333333"),
		StorageKeys: []common.Hash{{0x01}},
	}}

	t.Run("populated access list pre-Berlin is rejected", func(t *testing.T) {
		require.ErrorIs(t, runPreCheckMsg(t, preBerlin, newMsg(populated), 0), types.ErrAccessListPreBerlin)
	})

	t.Run("empty but present access list pre-Berlin is rejected", func(t *testing.T) {
		require.ErrorIs(t, runPreCheckMsg(t, preBerlin, newMsg(types.AccessList{}), 0), types.ErrAccessListPreBerlin)
	})

	t.Run("absent access list pre-Berlin is accepted", func(t *testing.T) {
		require.NoError(t, runPreCheckMsg(t, preBerlin, newMsg(nil), 0))
	})

	t.Run("access list from Berlin on is accepted", func(t *testing.T) {
		require.NoError(t, runPreCheckMsg(t, chain.TestChainBerlinConfig, newMsg(populated), 0))
	})
}

// TestPreCheckDynamicFeeArgsRequireLondon pins that a message built from call
// arguments naming maxFeePerGas or maxPriorityFeePerGas is rejected before
// EIP-1559 activates, even with zero values. DynamicFeeTransaction.AsMessage
// gates signed transactions, but eth_call builds its Message directly.
func TestPreCheckDynamicFeeArgsRequireLondon(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))

	london := chain.TestChainBerlinConfig.Copy()
	london.LondonBlock = common.NewUint64(0)

	// run executes the message for a funded sender, so a priced message can only
	// fail on its fee fields.
	run := func(t *testing.T, cfg *chain.Config, gasPrice, feeCap, tipCap uint64, dynamicFeeArgs bool) error {
		t.Helper()
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		require.NoError(t, ts.AddBalance(sender, *uint256.NewInt(1e18), tracing.BalanceChangeUnspecified))
		msg := types.NewMessage(
			sender, recipient, 0, uint256.NewInt(0), 100_000,
			uint256.NewInt(gasPrice), uint256.NewInt(feeCap), uint256.NewInt(tipCap),
			nil, nil,
			false, false, false, false, nil,
		)
		msg.SetDynamicFeeArgs(dynamicFeeArgs)
		evm := newTestEVM(ts, cfg, 30_000_000)
		_, err := NewTxnExecutor(evm, msg, new(GasPool).AddGas(30_000_000)).Execute(true, false)
		return err
	}

	t.Run("priced dynamic fees pre-London are rejected", func(t *testing.T) {
		err := run(t, chain.TestChainBerlinConfig, 1_000_000_000, 2_000_000_000, 1_000_000_000, true)
		require.ErrorIs(t, err, types.ErrDynamicFeePreLondon)
	})

	t.Run("zero dynamic fees pre-London are rejected", func(t *testing.T) {
		err := run(t, chain.TestChainBerlinConfig, 0, 0, 0, true)
		require.ErrorIs(t, err, types.ErrDynamicFeePreLondon)
	})

	t.Run("priced gas price pre-London is accepted", func(t *testing.T) {
		require.NoError(t, run(t, chain.TestChainBerlinConfig, 1_000_000_000, 1_000_000_000, 1_000_000_000, false))
	})

	t.Run("zero gas price pre-London is accepted", func(t *testing.T) {
		require.NoError(t, run(t, chain.TestChainBerlinConfig, 0, 0, 0, false))
	})

	t.Run("priced dynamic fees from London on are accepted", func(t *testing.T) {
		require.NoError(t, run(t, london, 1_000_000_000, 2_000_000_000, 1_000_000_000, true))
	})

	t.Run("zero dynamic fees from London on are accepted", func(t *testing.T) {
		require.NoError(t, run(t, london, 0, 0, 0, true))
	})
}

// TestPreCheckBlobPrerequisites pins the EIP-4844 structural rules for messages
// that carry blob hashes without having been decoded as a BlobTx.
func TestPreCheckBlobPrerequisites(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	validHash := common.Hash{kzg.BlobCommitmentVersionKZG}

	newMsg := func(to accounts.Address, hashes []common.Hash) *types.Message {
		msg := types.NewMessage(
			sender, to, 0, uint256.NewInt(0), 100_000,
			uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			nil, nil,
			false, false, false, false, nil,
		)
		msg.SetBlobVersionedHashes(hashes)
		return msg
	}

	t.Run("blob hashes pre-Cancun are rejected", func(t *testing.T) {
		err := runPreCheckMsg(t, chain.TestChainBerlinConfig, newMsg(recipient, []common.Hash{validHash}), params.GasPerBlob)
		require.ErrorIs(t, err, types.ErrBlobTxnPreCancun)
	})

	t.Run("blob contract creation is rejected", func(t *testing.T) {
		err := runPreCheckMsg(t, chain.TestChainOsakaConfig, newMsg(accounts.NilAddress, []common.Hash{validHash}), params.GasPerBlob)
		require.ErrorIs(t, err, types.ErrNilToFieldTx)
	})

	t.Run("empty but present blob hash list is rejected", func(t *testing.T) {
		err := runPreCheckMsg(t, chain.TestChainOsakaConfig, newMsg(recipient, []common.Hash{}), 0)
		require.ErrorIs(t, err, types.ErrBlobTxnEmptyBlobs)
	})

	t.Run("wrong versioned hash version byte is rejected", func(t *testing.T) {
		err := runPreCheckMsg(t, chain.TestChainOsakaConfig, newMsg(recipient, []common.Hash{{0x02}}), params.GasPerBlob)
		require.ErrorIs(t, err, types.ErrBlobTxnInvalidVersionedHash)
	})

	t.Run("absent blob hashes are accepted", func(t *testing.T) {
		require.NoError(t, runPreCheckMsg(t, chain.TestChainOsakaConfig, newMsg(recipient, nil), 0))
	})

	t.Run("well formed blob hashes are accepted", func(t *testing.T) {
		require.NoError(t, runPreCheckMsg(t, chain.TestChainOsakaConfig, newMsg(recipient, []common.Hash{validHash}), params.GasPerBlob))
	})
}

// Callers that build no block access list, such as eth_call, skip recording accesses with NoBAL.
func TestNoBALSkipsAccessRecording(t *testing.T) {
	t.Parallel()

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	coinbase := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	entries := map[string]func(*TxnExecutor) error{
		"Execute": func(st *TxnExecutor) error { _, err := st.Execute(true, false); return err },
	}
	for name, apply := range entries {
		for _, noBAL := range []bool{false, true} {
			ts := state.New(state.NewNoopReader())
			blockCtx := evmtypes.BlockContext{CanTransfer: CanTransfer, Transfer: misc.Transfer, GasLimit: 30_000_000, Coinbase: coinbase}
			evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, vm.Config{NoBaseFee: true, NoBAL: noBAL})
			require.NoError(t, apply(NewTxnExecutor(evm, newSimpleTransferMsg(sender, recipient, 21_000, false), new(GasPool).AddGas(30_000_000))))
			require.Equal(t, !noBAL, ts.AccessedAddr(recipient), "%s NoBAL=%v", name, noBAL)
			require.Equal(t, !noBAL, ts.AccessedAddr(coinbase), "%s NoBAL=%v: Prepare marks the coinbase", name, noBAL)
			ts.Close()
		}
	}
}

type serviceTxEngine struct {
	rules.EngineReader
	service bool
}

func (e *serviceTxEngine) IsServiceTransaction(accounts.Address, rules.SystemCall) bool {
	return e.service
}

// A re-executed tx reuses its message, so the service-tx decision must be taken
// again on every application rather than stay on the message.
func TestApplyMessage_ServiceTxDecisionNotKeptOnReusedMessage(t *testing.T) {
	t.Parallel()

	const blockGasLimit = 30_000_000
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	msg := newSimpleTransferMsg(sender, recipient, 21000, true)
	engine := &serviceTxEngine{}

	apply := func(service bool) error {
		ts := state.New(state.NewNoopReader())
		defer ts.Close()
		blockCtx := evmtypes.BlockContext{CanTransfer: CanTransfer, Transfer: misc.Transfer, GasLimit: blockGasLimit, BaseFee: *uint256.NewInt(1)}
		evm := vm.NewEVM(blockCtx, evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, vm.Config{})
		engine.service = service
		_, err := ApplyMessage(evm, msg, new(GasPool).AddGas(blockGasLimit), true, false, engine)
		return err
	}

	require.NoError(t, apply(true))
	require.ErrorIs(t, apply(false), ErrFeeCapTooLow)
}

type accountsReader struct {
	*state.NoopReader
	accounts map[accounts.Address]*accounts.Account
}

func (r accountsReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	return r.accounts[addr], nil
}

// A transfer to a code-less recipient that validation credits skips the frame, but a call tracer
// still sees its top-level CALL, and the trace index records it with and without hooks.
func TestRecipientCreditedAtValidationReportsCallToTracer(t *testing.T) {
	const blockGasLimit = 1_000_000
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	run := func(hooks *tracing.Hooks) (froms, tos map[accounts.Address]struct{}) {
		existing := accounts.NewAccount()
		ts := state.New(accountsReader{accounts: map[accounts.Address]*accounts.Account{recipient: &existing}})
		defer ts.Close()
		evm := vm.NewEVM(evmtypes.BlockContext{CanTransfer: CanTransfer, Transfer: misc.Transfer, GasLimit: blockGasLimit},
			evmtypes.TxContext{}, ts, chain.TestChainOsakaConfig, vm.Config{NoBaseFee: true, Tracer: hooks})
		msg := types.NewMessage(sender, recipient, 0, uint256.NewInt(5), blockGasLimit,
			uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0), nil, nil, false, false, true, false, nil)
		evm.RecordTraceAddresses()
		result, err := ApplyMessageChargeSenderAtValidation(evm, msg, NewGasPool(blockGasLimit, 0), nil)
		require.NoError(t, err)
		require.NoError(t, result.Err)
		balance, err := ts.GetBalance(recipient)
		require.NoError(t, err)
		require.True(t, balance.IsZero(), "the run credited the recipient; validation must do it")
		return evm.TakeTraceAddresses()
	}

	type frame struct {
		depth    int
		typ      byte
		to       accounts.Address
		value    uint256.Int
		exitSeen bool
	}
	var frames []frame
	hooks := &tracing.Hooks{
		OnEnter: func(depth int, typ byte, _, to accounts.Address, _ bool, _ []byte, _ uint64, value uint256.Int, _ []byte) {
			frames = append(frames, frame{depth: depth, typ: typ, to: to, value: value})
		},
		OnExit: func(depth int, _ []byte, _ uint64, err error, reverted bool) {
			require.Equal(t, 0, depth)
			require.NoError(t, err)
			require.False(t, reverted)
			frames[len(frames)-1].exitSeen = true
		},
	}
	wantFroms, wantTos := map[accounts.Address]struct{}{sender: {}}, map[accounts.Address]struct{}{recipient: {}}
	froms, tos := run(hooks)
	require.Equal(t, []frame{{depth: 0, typ: byte(vm.CALL), to: recipient, value: *uint256.NewInt(5), exitSeen: true}}, frames)
	require.Equal(t, wantFroms, froms)
	require.Equal(t, wantTos, tos)
	froms, tos = run(nil)
	require.Equal(t, wantFroms, froms)
	require.Equal(t, wantTos, tos)
}

// TestApplyTransactionTxEndSeesTxWrites pins that a tracer reading state at tx end sees the tx's own writes.
func TestApplyTransactionTxEndSeesTxWrites(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(key.PublicKey))
	to := common.HexToAddress("0x2222222222222222222222222222222222222222")
	coinbase := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	cfg := chain.TestChainOsakaConfig
	signer := types.MakeSigner(cfg, 1, 0)
	txn, err := types.SignTx(types.NewTransaction(0, to, uint256.NewInt(7), 100_000, uint256.NewInt(0), nil), *signer, key)
	require.NoError(t, err)
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	ts.WithTxContext(1, 0)
	require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(1e18), tracing.BalanceChangeUnspecified))
	var balance uint256.Int
	var nonce uint64
	hooks := &tracing.Hooks{OnTxEndV2: func(*types.Receipt, mdgas.TxnGasUsage, error) {
		balance, err = ts.GetBalance(accounts.InternAddress(to))
		require.NoError(t, err)
		nonce, err = ts.GetNonce(sender)
		require.NoError(t, err)
	}}
	header := &types.Header{Number: *uint256.NewInt(1), GasLimit: 30_000_000, BaseFee: uint256.NewInt(0)}
	_, err = ApplyTransaction(cfg, func(uint64) (common.Hash, error) { return common.Hash{}, nil }, nil, coinbase,
		NewGasPool(header.GasLimit, 0), ts, header, txn, &GasUsed{}, vm.Config{Tracer: hooks, NoBaseFee: true})
	require.NoError(t, err)
	require.Equal(t, uint64(7), balance.Uint64())
	require.Equal(t, uint64(1), nonce)
}

// A precompile frame that cannot pay the precompile gas fails and reverts the transfer, so the
// call writes nothing to the recipient.
func TestPrecompileCallRunsOutOfGas(t *testing.T) {
	rules := &chain.Rules{IsHomestead: true, IsIstanbul: true, IsBerlin: true, IsPrague: true, IsOsaka: true}
	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	ecrecover := accounts.InternAddress(common.BytesToAddress([]byte{1}))
	plain := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	call := func(to accounts.Address, gas uint64) Message {
		return types.NewMessage(sender, to, 0, uint256.NewInt(1), gas, uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			nil, nil, false, false, true, false, nil)
	}
	require.True(t, PrecompileCallRunsOutOfGas(call(ecrecover, params.TxGas), rules))
	require.True(t, PrecompileCallRunsOutOfGas(call(ecrecover, params.TxGas+params.EcrecoverGas-1), rules))
	require.False(t, PrecompileCallRunsOutOfGas(call(ecrecover, params.TxGas+params.EcrecoverGas), rules))
	require.False(t, PrecompileCallRunsOutOfGas(call(plain, params.TxGas), rules))

	sha256 := accounts.InternAddress(common.BytesToAddress([]byte{2}))
	words := make([]byte, 64)
	hash := func(gas uint64) Message {
		return types.NewMessage(sender, sha256, 0, uint256.NewInt(1), gas, uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
			words, nil, false, false, true, false, nil)
	}
	// From Prague the calldata floor leaves execution more gas than this precompile price, so the boundary needs earlier rules.
	beforeFloor := &chain.Rules{IsHomestead: true, IsIstanbul: true, IsBerlin: true}
	need := params.TxGas + uint64(len(words))*params.TxDataZeroGas + params.Sha256BaseGas + 2*params.Sha256PerWordGas
	require.True(t, PrecompileCallRunsOutOfGas(hash(need-1), beforeFloor), "the per-word price counts")
	require.False(t, PrecompileCallRunsOutOfGas(hash(need), beforeFloor))
}

// Before Prague, EIP-3607 rejects senders whose code matches the EIP-7702
// delegation indicator just as it rejects senders with any other code.
func TestSenderWithDelegationDesignatorIsNotEOABeforePrague(t *testing.T) {
	const blockGasLimit = 1_000_000
	const gasLimit = 100_000

	sender := accounts.InternAddress(common.HexToAddress("0x1111111111111111111111111111111111111111"))
	recipient := accounts.InternAddress(common.HexToAddress("0x2222222222222222222222222222222222222222"))
	delegatedTo := accounts.InternAddress(common.HexToAddress("0x3333333333333333333333333333333333333333"))
	cancun := chain.TestChainOsakaConfig.Copy()
	cancun.PragueTime = nil
	cancun.OsakaTime = nil

	for _, tc := range []struct {
		name   string
		config *chain.Config
		prague bool
	}{
		{"cancun", cancun, false},
		{"prague", chain.TestChainOsakaConfig, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			require.NoError(t, ts.SetCode(sender, types.AddressToDelegation(delegatedTo), tracing.CodeChangeUnspecified))

			evm := newTestEVM(ts, tc.config, blockGasLimit)
			msg := types.NewMessage(
				sender, recipient, 0, uint256.NewInt(0), gasLimit,
				uint256.NewInt(0), uint256.NewInt(0), uint256.NewInt(0),
				nil, nil,
				false, // checkNonce
				true,  // checkTransaction
				true,  // checkGas
				false, // isFree
				nil,   // maxFeePerBlobGas
			)
			_, err := NewTxnExecutor(evm, msg, NewGasPool(blockGasLimit, 0)).Execute(true, false)
			if tc.prague {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrSenderNoEOA)
		})
	}
}
