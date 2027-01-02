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
	"encoding/binary"
	"fmt"
	"math"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestFrameValidationStopsAfterPayment(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, ts.SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	tx.Fees.TipCap.SetUint64(2)
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: 10_000}},
	}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit() * 2)
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, result.Payer)
	require.Equal(t, uint256.NewInt(tx.GetGasLimit()*2), &result.MaxCost)
	require.Equal(t, uint256.NewInt(10_000_000), &result.PayerBalance)
	nonce, err := ts.GetNonce(sender)
	require.NoError(t, err)
	require.Zero(t, nonce, "validation must not commit approval")
}

func TestFrameValidationRejectsVerifyAfterPayment(t *testing.T) {
	tx := &types.FrameTransaction{
		SenderAddress: common.Address{1},
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth},
			{Mode: types.FrameVerify},
		},
	}
	require.ErrorIs(t, ValidateFrameTransactionPrefix(tx), errFrameValidationPrefix)
}

// A separate-payer (paymaster) prefix is structurally valid: execution approval
// by the sender followed by payment approval by the payer. The public-mempool
// policy that admits only self-paying frames lives in the pool, not here.
func TestFrameValidationAcceptsSeparatePayerStructure(t *testing.T) {
	payer := common.Address{2}
	tx := &types.FrameTransaction{
		SenderAddress: common.Address{1},
		Frames: []types.Frame{
			{Mode: types.FrameVerify, Flags: types.FrameApproveExecution},
			{Mode: types.FrameVerify, Target: &payer, Flags: types.FrameApprovePayment},
		},
	}
	require.NoError(t, ValidateFrameTransactionPrefix(tx))
	require.True(t, FrameHasSeparatePayer(tx))
}

// A payment VERIFY frame must follow the sender's execution-only approval; an
// execution-only prefix with no payer is not a complete validation prefix.
func TestFrameValidationRejectsExecutionWithoutPayer(t *testing.T) {
	tx := &types.FrameTransaction{
		SenderAddress: common.Address{1},
		Frames:        []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveExecution}},
	}
	require.ErrorIs(t, ValidateFrameTransactionPrefix(tx), errFrameValidationPrefix)
	require.False(t, FrameHasSeparatePayer(tx))
}

func TestFrameValidationRejectsPartialApproval(t *testing.T) {
	for _, flags := range []uint8{0, types.FrameApproveExecution, types.FrameApprovePayment} {
		tx := &types.FrameTransaction{
			SenderAddress: common.Address{1},
			Frames:        []types.Frame{{Mode: types.FrameVerify, Flags: flags}},
		}
		require.ErrorIs(t, ValidateFrameTransactionPrefix(tx), errFrameValidationPrefix, "flags %d", flags)
	}
}

func TestFrameValidationProofTarget(t *testing.T) {
	contract := common.Address{2}
	tx := &types.FrameTransaction{
		SenderAddress: common.Address{1},
		Frames: []types.Frame{
			{Mode: types.FrameProof, Target: &types.FrameSecp256k1Verifier},
			{Mode: types.FrameVerify, Flags: types.FrameApproveBoth},
		},
	}
	require.NoError(t, ValidateFrameTransactionPrefix(tx))
	tx.Frames[0].Target = &contract
	require.ErrorIs(t, ValidateFrameTransactionPrefix(tx), errFrameValidationPrefix)
}

func TestFrameValidationExpiryPrefix(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		mutate  func(expiry *types.Frame)
		wantErr bool
	}{
		{"well-formed", func(*types.Frame) {}, false},
		{"seven-byte deadline", func(expiry *types.Frame) { expiry.Data = expiry.Data[:7] }, true},
		{"nine-byte deadline", func(expiry *types.Frame) { expiry.Data = append(expiry.Data, 0) }, true},
		{"nonzero flags", func(expiry *types.Frame) { expiry.Flags = types.FrameApproveExecution }, true},
		{"nonzero state gas", func(expiry *types.Frame) { expiry.Limits.State = 1 }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tx := &types.FrameTransaction{
				SenderAddress: common.Address{1},
				Frames: []types.Frame{
					{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, 1)},
					{Mode: types.FrameVerify, Flags: types.FrameApproveBoth},
				},
			}
			tc.mutate(&tx.Frames[0])
			err := ValidateFrameTransactionPrefix(tx)
			if tc.wantErr {
				require.ErrorIs(t, err, errFrameValidationPrefix)
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestFrameValidationSharedExecutionBudget(t *testing.T) {
	payer := common.Address{2}
	tx := &types.FrameTransaction{
		SenderAddress: common.Address{1},
		Frames: []types.Frame{
			{Mode: types.FrameDefault, Limits: mdgas.MdGas{Execution: 1_000}},
			{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: maxFrameValidationExecutionGas - 2_000}},
			{Mode: types.FrameVerify, Target: &payer, Flags: types.FrameApprovePayment, Limits: mdgas.MdGas{Execution: 1_000}},
		},
	}
	require.NoError(t, ValidateFrameTransactionPrefix(tx))
	tx.Frames[2].Limits.Execution++
	require.ErrorContains(t, ValidateFrameTransactionPrefix(tx), "exceeds gas limit")
}

func TestRecentRootPrefixBlockExecutionAndPoolAdmission(t *testing.T) {
	evm, tx := frameTestEnv(t)
	verifier := common.HexToAddress("0x8272D9679689Ea2f307140CdF9002D27dC00Ffff")
	state := evm.TransactionState()
	readSlot := program.New().Op(vm.SLOTNUM, vm.POP).Push0().Op(vm.SLOAD, vm.POP).Bytes()
	approve := program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, state.SetCode(accounts.InternAddress(verifier), readSlot, tracing.CodeChangeUnspecified))
	require.NoError(t, state.SetCode(accounts.InternAddress(tx.SenderAddress), approve, tracing.CodeChangeUnspecified))
	oneRootReference := make([]byte, 72)
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Target: &verifier, Data: oneRootReference, Limits: mdgas.MdGas{Execution: 20_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
	}
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
	require.ErrorIs(t, ValidateFrameTransactionPrefix(tx), errFrameValidationPrefix)
}

func TestFrameValidationPolicy(t *testing.T) {
	t.Parallel()
	for name, code := range map[string][]byte{
		"timestamp":       program.New().Op(vm.TIMESTAMP, vm.POP).Bytes(),
		"slot number":     program.New().Op(vm.SLOTNUM, vm.POP).Bytes(),
		"gas observation": program.New().Op(vm.GAS, vm.POP).Bytes(),
		"empty helper":    program.New().DelegateCall(uint256.NewInt(1_000), common.HexToAddress("0x2000"), 0, 0, 0, 0).Op(vm.POP).Bytes(),
	} {
		t.Run(name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			sender := accounts.InternAddress(tx.SenderAddress)
			require.NoError(t, ts.SetCode(sender, append(code, 0x60, 3, 0x5f, 0x5f, 0xaa), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
			_, err := ValidateFrameTransaction(evm, tx)
			require.Error(t, err)
		})
	}
}

func TestFrameValidationPrecompileCodeHash(t *testing.T) {
	for _, tc := range []struct {
		name    string
		balance uint64
	}{
		{"empty", 0},
		{"funded", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			precompile := common.BytesToAddress([]byte{1})
			ts := evm.TransactionState()
			require.NoError(t, ts.SetBalance(accounts.InternAddress(precompile), *uint256.NewInt(tc.balance), tracing.BalanceChangeUnspecified))
			code := program.New().Push(precompile).Op(vm.EXTCODEHASH, vm.POP).
				Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
			_, err := ValidateFrameTransaction(evm, tx)
			require.ErrorContains(t, err, "opcode EXTCODEHASH is not allowed in frame validation")
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestFrameValidationVerifyFrameCalls(t *testing.T) {
	identity := common.BytesToAddress([]byte{4})
	ecrecover := common.BytesToAddress([]byte{1})
	helper := common.HexToAddress("0x2000")
	gas := uint256.NewInt(3_000)
	for _, tc := range []struct {
		name   string
		code   *program.Program
		banned vm.OpCode // zero if the pool admits the code
	}{
		{"identity static call", program.New().StaticCall(gas, identity, 0, 0, 0, 0).Op(vm.POP), 0},
		{"gas before identity static call", program.New().Push0().Push0().Push0().Push0().Push(identity).Op(vm.GAS, vm.STATICCALL, vm.POP), 0},
		{"stateful precompile static call", program.New().StaticCall(gas, ecrecover, 0, 0, 0, 0).Op(vm.POP), vm.STATICCALL},
		{"contract static call", program.New().StaticCall(gas, helper, 0, 0, 0, 0).Op(vm.POP), vm.STATICCALL},
		{"precompile call", program.New().Call(gas, identity, 0, 0, 0, 0, 0).Op(vm.POP), vm.CALL},
		{"precompile call code", program.New().CallCode(gas, identity, 0, 0, 0, 0, 0).Op(vm.POP), vm.CALLCODE},
		{"contract delegate call", program.New().DelegateCall(gas, helper, 0, 0, 0, 0).Op(vm.POP), vm.DELEGATECALL},
		{"gas before call", program.New().Push0().Push0().Push0().Push0().Push0().Push(identity).Op(vm.GAS, vm.CALL, vm.POP), vm.GAS},
		{"precompile size", program.New().Push(identity).Op(vm.EXTCODESIZE, vm.POP), vm.EXTCODESIZE},
		{"precompile copy", program.New().ExtcodeCopy(identity, 0, 0, 1), vm.EXTCODECOPY},
		{"contract hash", program.New().Push(helper).Op(vm.EXTCODEHASH, vm.POP), vm.EXTCODEHASH},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			require.NoError(t, ts.SetCode(accounts.InternAddress(helper), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			tc.code.Push(3).Push0().Push0().Op(vm.APPROVE)
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), tc.code.Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
			_, err := ValidateFrameTransaction(evm, tx)
			if tc.banned == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, fmt.Sprintf("opcode %s is not allowed in frame validation", tc.banned))
			}
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestFrameValidationRejectsExecutionGasUsedRead(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	stateGasUsed, executionGasUsed := 11, 10
	code := program.New().Push(stateGasUsed).Push0().Op(vm.FRAMEPARAM, vm.POP).
		Push(executionGasUsed).Push0().Op(vm.FRAMEPARAM, vm.POP).
		Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, math.MaxUint64), Limits: mdgas.MdGas{Execution: 5_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}},
	}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "opcode FRAMEPARAM is not allowed in frame validation")
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
}

func TestFrameValidationDeploymentReadsExecutionGasUsed(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	prependCode(t, ts, factory, program.New().Push(frameParamExecutionGasUsed).Push0().Op(vm.FRAMEPARAM, vm.POP).Bytes())
	expiry := types.Frame{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: binary.BigEndian.AppendUint64(nil, math.MaxUint64), Limits: mdgas.MdGas{Execution: 5_000}}
	tx.Frames = append([]types.Frame{expiry}, tx.Frames...)
	_, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
}

func TestSenderAsProofVerifierWithUnexecutedSetSelfDelegate(t *testing.T) {
	evm, tx := frameTestEnv(t)
	// Empty calldata enters VERIFY at JUMPDEST. The proof's nonempty calldata stops before it.
	code := program.New().Op(vm.CALLDATASIZE, vm.ISZERO).Push(6).Op(vm.JUMPI, vm.STOP, vm.JUMPDEST).
		Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE, vm.STOP, vm.SETSELFDELEGATE).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		(types.FrameClaim{Verifier: tx.SenderAddress, Key: hb(common.Hash{1})}).ProofFrame(nil, 5_000),
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 5_000}},
	}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorIs(t, err, errFrameValidationPrefix)
	result, err := applyFrameTest(t, evm, tx)
	require.NoError(t, err)
	require.NoError(t, result.Err)
}

func TestECDSADisabledSenderCannotVerifyItsOwnProof(t *testing.T) {
	evm, tx := frameTestEnv(t)
	sender := accounts.InternAddress(tx.SenderAddress)
	wallet := accounts.InternAddress(common.HexToAddress("0x4545"))
	require.NoError(t, evm.TransactionState().SetCode(sender, types.AddressToECDSADisabledDelegation(wallet), tracing.CodeChangeSelfDelegation))
	tx.Frames = []types.Frame{
		(types.FrameClaim{Verifier: tx.SenderAddress, Key: hb(common.Hash{1})}).ProofFrame(nil, 10_000),
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 5_000}},
	}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorIs(t, err, errFrameValidationPrefix)
	_, err = applyFrameTest(t, evm, tx)
	require.ErrorContains(t, err, "verification frame 0 failed")
	require.ErrorIs(t, err, vm.ErrExecutionReverted)
}

func TestFrameValidationSignerShares(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	owner := crypto.PubkeyToAddress(key.PublicKey)
	ecdsaDisabledDelegation := types.AddressToECDSADisabledDelegation(accounts.ZeroAddress)
	for _, tc := range []struct {
		name                         string
		canonical, rejected, invalid bool
		gas                          uint64
		code                         []byte
	}{
		{name: "other digest", gas: 5900},
		{name: "canonical digest", canonical: true, gas: 5900},
		{name: "rejected code", rejected: true, gas: 5900, code: []byte{byte(vm.STOP)}},
		{name: "delegation", gas: 5900, code: types.AddressToDelegation(accounts.ZeroAddress)},
		{name: "ECDSA-disabled delegation", rejected: true, gas: 5900, code: ecdsaDisabledDelegation},
		{name: "unpaid read", gas: 5899},
		{name: "invalid recovery", invalid: true, gas: 5900},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The sender's VERIFY frame cannot call ECRECOVER, so the deployment frame does.
			evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
			ibs := evm.TransactionState()
			digest := crypto.Keccak256Hash([]byte("other digest"))
			if tc.canonical {
				digest = tx.SigningHash(nil)
			}
			input := signedEcrecoverInput(t, key, digest)
			if tc.invalid {
				input[63] = 0
			}
			if tc.code != nil {
				require.NoError(t, ibs.SetCode(accounts.InternAddress(owner), tc.code, tracing.CodeChangeUnspecified))
			}
			code := program.New().Mstore(input, 0)
			for range 2 {
				code.StaticCall(uint256.NewInt(tc.gas), common.HexToAddress("0x01"), 0, len(input), len(input), 32).Op(vm.POP)
			}
			prependCode(t, ibs, factory, code.Bytes())
			result, err := ValidateFrameTransaction(evm, tx)
			require.NoError(t, err)
			if tc.invalid || tc.gas < 5900 {
				require.Empty(t, result.Signers)
				return
			}
			require.Equal(t, []FrameSignerDependency{{Address: owner, CodeAllowed: !tc.rejected, Canonical: tc.canonical}}, result.Signers)
			require.NotContains(t, result.Dependencies, owner, "signer-only reads must not become helper code dependencies")
		})
	}
}

// A coded separate payer (the sender approves execution, the payer approves
// payment) validates as a paymaster: Payer is the payer and Paymaster is set.
func TestFrameValidationPaymasterDetected(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	payer := common.HexToAddress("0x2000")
	require.NoError(t, ts.SetBalance(accounts.InternAddress(payer), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(payer), program.New().Push(types.FrameApprovePayment).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveExecution).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	tx.Fees.TipCap.SetUint64(2)
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: 30_000}},
		{Mode: types.FrameVerify, Target: &payer, Flags: types.FrameApprovePayment, Limits: mdgas.MdGas{Execution: 30_000}},
	}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit() * 2)
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.True(t, result.Paymaster, "a coded separate payer is a paymaster")
	require.Equal(t, payer, result.Payer)
}

// A self-paying frame (one VERIFY frame approving both) is not a paymaster.
func TestFrameValidationSelfPayingNotPaymaster(t *testing.T) {
	t.Parallel()
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	tx.Fees.TipCap.SetUint64(2)
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 30_000}}}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit() * 2)
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.False(t, result.Paymaster)
	require.Equal(t, tx.SenderAddress, result.Payer)
}

func TestFrameValidationZeroDeadline(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	evm, tx := frameTestEnv(t)
	evm.Context.Time = 1
	tx.SenderAddress = crypto.PubkeyToAddress(key.PublicKey)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: make([]byte, 8), Limits: mdgas.MdGas{Execution: 5_000}}, {Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	prependSenderProof(t, tx, key)
	_, err = ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "expired")
}

func TestFrameValidationExpiryBeforeDeployment(t *testing.T) {
	evm, tx, _ := frameFactoryTestEnv(t, vm.CREATE, 0)
	deadline := evm.Context.Time + 1
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	expiry := types.Frame{
		Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier,
		Data: binary.BigEndian.AppendUint64(nil, deadline), Limits: mdgas.MdGas{Execution: 5_000},
	}
	tx.Frames = append([]types.Frame{expiry}, tx.Frames...)
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, deadline, result.Deadline)
}

func TestFrameValidationExpiryHelper(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	prependCode(t, ts, factory, program.New().StaticCall(uint256.NewInt(2_000), types.FrameExpiryVerifier, 0, 8, 0, 0).Op(vm.POP).Bytes())
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "TIMESTAMP")
}

func TestFrameValidationDeploymentTransientWrite(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	prependCode(t, evm.TransactionState(), factory, program.New().Push(1).Push0().Op(vm.TSTORE).Bytes())
	_, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
}

func TestFrameValidationVerifyTransientWrite(t *testing.T) {
	evm, tx := frameTestEnv(t)
	code := program.New().Tstore(0, 1).Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorIs(t, err, vm.ErrWriteProtection)
}

func TestFrameValidationHelperStorage(t *testing.T) {
	for _, op := range []vm.OpCode{vm.SLOAD, vm.TLOAD} {
		t.Run(op.String(), func(t *testing.T) {
			evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
			ts := evm.TransactionState()
			helper := common.HexToAddress("0x3000")
			require.NoError(t, ts.SetCode(accounts.InternAddress(helper), program.New().Push0().Op(op, vm.POP, vm.STOP).Bytes(), tracing.CodeChangeUnspecified))
			prependCode(t, ts, factory, program.New().StaticCall(uint256.NewInt(3_000), helper, 0, 0, 0, 0).Op(vm.POP).Bytes())
			_, err := ValidateFrameTransaction(evm, tx)
			if op == vm.SLOAD {
				require.ErrorContains(t, err, "SLOAD")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestFrameValidationExpiryNeedsVerifyMode(t *testing.T) {
	evm, tx := frameTestEnv(t)
	evm.Context.Time = 1
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameDefault, Target: &types.FrameExpiryVerifier, Data: make([]byte, 8), Limits: mdgas.MdGas{Execution: 5_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
	}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "TIMESTAMP")
}

func frameFactoryTestEnv(t *testing.T, creation vm.OpCode, endowment uint64) (*vm.EVM, *types.FrameTransaction, common.Address) {
	t.Helper()
	evm, tx := frameTestEnv(t)
	factory := common.HexToAddress("0x2000")
	runtime := program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	initcode := program.New().ReturnData(runtime).Bytes()
	if creation == vm.CREATE {
		tx.SenderAddress = types.CreateAddress(factory, 1)
	} else {
		tx.SenderAddress = types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initcode)))
	}
	ts := evm.TransactionState()
	from := accounts.InternAddress(factory)
	require.NoError(t, ts.SetBalance(accounts.InternAddress(tx.SenderAddress), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetNonce(from, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, ts.SetBalance(from, *uint256.NewInt(endowment), tracing.BalanceChangeUnspecified))
	code := program.New().Mstore(initcode, 0)
	if creation == vm.CREATE2 {
		code.Push0()
	}
	code.Push(len(initcode)).Push0().Push(endowment).Op(creation, vm.POP, vm.STOP)
	require.NoError(t, ts.SetCode(from, code.Bytes(), tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameDefault, Target: &factory, Limits: mdgas.MdGas{Execution: 80_000, State: 400_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
	}
	return evm, tx, factory
}

// prependCode runs prefix before the existing code at addr, which must not contain jumps.
func prependCode(t *testing.T, ts *state.TransactionState, addr common.Address, prefix []byte) {
	t.Helper()
	code, err := ts.GetCode(accounts.InternAddress(addr))
	require.NoError(t, err)
	require.NoError(t, ts.SetCode(accounts.InternAddress(addr), append(prefix, code...), tracing.CodeChangeUnspecified))
}

func TestFrameValidationDeploymentEndowment(t *testing.T) {
	for _, creation := range []vm.OpCode{vm.CREATE, vm.CREATE2} {
		t.Run(creation.String(), func(t *testing.T) {
			evm, tx, _ := frameFactoryTestEnv(t, creation, 1)
			_, err := ValidateFrameTransaction(evm, tx)
			require.ErrorContains(t, err, "value transfer")
			result, err := applyFrameTest(t, evm, tx)
			require.NoError(t, err)
			require.NoError(t, result.Err)
		})
	}
}

func TestFrameValidationDeploymentOverExistingCode(t *testing.T) {
	evm, tx, _ := frameFactoryTestEnv(t, vm.CREATE2, 0)
	runtime := program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), runtime, tracing.CodeChangeUnspecified))
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "deployment frame sender already has code")
}

func TestFrameValidationCreationNonces(t *testing.T) {
	for _, creation := range []vm.OpCode{vm.CREATE, vm.CREATE2} {
		t.Run(creation.String(), func(t *testing.T) {
			evm, tx, factory := frameFactoryTestEnv(t, creation, 0)
			result, err := ValidateFrameTransaction(evm, tx)
			require.NoError(t, err)
			want := FrameCreationNonce{Address: factory, MinNonce: 1, MaxNonce: 1}
			if creation == vm.CREATE2 {
				want.MinNonce, want.MaxNonce = 0, math.MaxUint64-1
			}
			require.Equal(t, []FrameCreationNonce{want}, result.CreationNonces)
		})
	}
}

func TestFrameValidationCreationNonceOverflow(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetNonce(accounts.InternAddress(factory), math.MaxUint64-1, tracing.NonceChangeUnspecified))
	// The factory installs the sender code, then repeats the CREATE2, which fails on nonce overflow.
	code, err := ts.GetCode(accounts.InternAddress(factory))
	require.NoError(t, err)
	prependCode(t, ts, factory, code[:len(code)-1])
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, []FrameCreationNonce{{Address: factory, MinNonce: math.MaxUint64 - 1, MaxNonce: math.MaxUint64 - 1}}, result.CreationNonces)
}

// The validation policy rejects the attempt even if the opcode itself would fail.
func TestFrameValidationRejectsSetSelfDelegateAttempt(t *testing.T) {
	evm, tx := frameTestEnv(t)
	code := program.New().Push0().Op(vm.SETSELFDELEGATE).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "opcode SETSELFDELEGATE is not allowed in frame validation")
}

func TestFrameValidationRejectsFaultingSetSelfDelegateAttempt(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	helper := common.HexToAddress("0x3000")
	// A forbidden opcode invalidates the prefix even if the caller ignores the failed call.
	require.NoError(t, ts.SetCode(accounts.InternAddress(helper), program.New().Push0().Op(vm.SETSELFDELEGATE).Bytes(), tracing.CodeChangeContractCreation))
	prependCode(t, ts, factory, program.New().StaticCall(uint256.NewInt(100), helper, 0, 0, 0, 0).Op(vm.POP).Bytes())
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "opcode SETSELFDELEGATE is not allowed in frame validation")
}

func TestFrameValidationAllowsECDSADisabledSender(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	wallet := accounts.InternAddress(common.HexToAddress("0x2000"))
	code := program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, ts.SetCode(sender, types.AddressToECDSADisabledDelegation(wallet), tracing.CodeChangeSelfDelegation))
	require.NoError(t, ts.SetCode(wallet, code, tracing.CodeChangeContractCreation))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}}}
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Contains(t, result.Dependencies, wallet.Value())
}

func TestFrameValidationRejectsDelegatedHelper(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	helper := accounts.InternAddress(common.HexToAddress("0x3000"))
	require.NoError(t, ts.SetCode(helper, []byte{byte(vm.STOP)}, tracing.CodeChangeContractCreation))
	prependCode(t, ts, factory, program.New().Push(helper.Value()).Op(vm.EXTCODESIZE, vm.POP).Bytes())
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Contains(t, result.Dependencies, helper.Value())

	require.NoError(t, ts.SetCode(helper, types.AddressToECDSADisabledDelegation(accounts.InternAddress(factory)), tracing.CodeChangeSelfDelegation))
	_, err = ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "delegated validation target")
}

func TestFrameValidationRejectsDelegatedDeploymentTarget(t *testing.T) {
	evm, tx, factory := frameFactoryTestEnv(t, vm.CREATE2, 0)
	ts := evm.TransactionState()
	implementation := accounts.InternAddress(common.HexToAddress("0x3000"))
	code, err := ts.GetCode(accounts.InternAddress(factory))
	require.NoError(t, err)
	require.NoError(t, ts.SetCode(implementation, code, tracing.CodeChangeContractCreation))
	require.NoError(t, ts.SetCode(accounts.InternAddress(factory), types.AddressToDelegation(implementation), tracing.CodeChangeAuthorization))
	_, err = ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "delegated validation target")
}

func TestFrameValidationAllowsSetSelfDelegateDeployingSender(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	factory := common.HexToAddress("0x2000")
	wallet := accounts.InternAddress(common.HexToAddress("0x4000"))
	// The sender's initcode installs an ECDSA-disabled delegation to the wallet.
	initcode := program.New().Push(wallet.Value()).Op(vm.SETSELFDELEGATE).Bytes()
	tx.SenderAddress = types.CreateAddress2(factory, [32]byte{}, accounts.InternCodeHash(crypto.Keccak256Hash(initcode)))
	from := accounts.InternAddress(factory)
	require.NoError(t, ts.SetBalance(accounts.InternAddress(tx.SenderAddress), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ts.SetNonce(from, 1, tracing.NonceChangeUnspecified))
	// Once deployed, the sender follows its delegation to the wallet, which approves.
	require.NoError(t, ts.SetCode(wallet, program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeContractCreation))
	factoryCode := program.New().Mstore(initcode, 0).Push0().Push(len(initcode)).Push0().Push0().Op(vm.CREATE2, vm.POP, vm.STOP)
	require.NoError(t, ts.SetCode(from, factoryCode.Bytes(), tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameDefault, Target: &factory, Limits: mdgas.MdGas{Execution: 80_000, State: 400_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}},
	}
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, tx.SenderAddress, result.Payer)
}

func TestFrameValidationRejectsSetSelfDelegateDeployingNonSender(t *testing.T) {
	evm, tx, _ := frameFactoryTestEnv(t, vm.CREATE2, 0)
	// The deploy frame runs SETSELFDELEGATE with the factory, not tx.sender, as the
	// execution-context address, so the deploy-frame exception does not apply.
	prependCode(t, evm.TransactionState(), common.HexToAddress("0x2000"), program.New().Push0().Op(vm.SETSELFDELEGATE).Bytes())
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "opcode SETSELFDELEGATE is not allowed in frame validation")
}
