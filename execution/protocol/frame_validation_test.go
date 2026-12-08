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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/binary"
	"math"
	"math/big"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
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

func TestFrameValidationKeyedNonceDependency(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	manager := accounts.InternAddress(types.FrameNonceManager)
	require.NoError(t, ts.SetNonce(manager, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, ts.SetCode(manager, common.FromHex("60006000fd"), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	tx.NonceKeys = []uint256.Int{{1}}
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000, State: 97_920}}}
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Contains(t, result.Dependencies, types.FrameNonceManager)
	sequence, err := ts.GetState(accounts.InternAddress(types.FrameNonceManager), accounts.InternKey(types.FrameNonceSlot(tx.SenderAddress, tx.NonceKeys[0])))
	require.NoError(t, err)
	require.True(t, sequence.IsZero(), "validation must not consume the key")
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

func TestFrameValidationCodeAccess(t *testing.T) {
	precompile := common.BytesToAddress([]byte{1})
	helper := common.HexToAddress("0x2000")
	for name, code := range map[string]*program.Program{
		"precompile call": program.New().StaticCall(uint256.NewInt(3_000), precompile, 0, 0, 0, 0).Op(vm.POP),
		"precompile size": program.New().Push(precompile).Op(vm.EXTCODESIZE, vm.POP),
		"precompile copy": program.New().ExtcodeCopy(precompile, 0, 0, 1),
		"contract hash":   program.New().Push(helper).Op(vm.EXTCODEHASH, vm.POP),
	} {
		t.Run(name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			require.NoError(t, ts.SetCode(accounts.InternAddress(helper), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			code.Push(3).Push0().Push0().Op(vm.APPROVE)
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code.Bytes(), tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
			_, err := ValidateFrameTransaction(evm, tx)
			require.NoError(t, err)
		})
	}
}

func TestFrameValidationSetCodeFrom(t *testing.T) {
	helper := common.HexToAddress("0x2000")
	for _, tc := range []struct {
		name       string
		helperCode []byte
		wantErr    bool
		proxy      bool
	}{
		{"mutable helper", []byte{byte(vm.STOP), byte(vm.SETCODEFROM)}, true, false},
		{"push immediate", []byte{byte(vm.PUSH1), byte(vm.SETCODEFROM)}, false, false},
		{"dupn immediate", []byte{byte(vm.DUPN), byte(vm.SETCODEFROM)}, false, false},
		{"swapn immediate", []byte{byte(vm.SWAPN), byte(vm.SETCODEFROM)}, false, false},
		{"exchange immediate", []byte{byte(vm.EXCHANGE), byte(vm.DELEGATECALL)}, false, false},
		{"push data after dupn", []byte{byte(vm.DUPN), byte(vm.PUSH1), byte(vm.SETCODEFROM)}, false, false},
		{"push data after swapn", []byte{byte(vm.SWAPN), byte(vm.PUSH1), byte(vm.CALLCODE)}, false, false},
		{"push data after exchange", []byte{byte(vm.EXCHANGE), byte(vm.PUSH1), byte(vm.DELEGATECALL)}, false, false},
		{"proxy helper", []byte{byte(vm.STOP), byte(vm.DELEGATECALL)}, false, true},
		{"mutable proxy helper", []byte{byte(vm.DELEGATECALL), byte(vm.SETCODEFROM)}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			require.NoError(t, ts.SetCode(accounts.InternAddress(helper), tc.helperCode, tracing.CodeChangeUnspecified))
			senderCode := program.New().Push(helper).Op(vm.EXTCODESIZE, vm.POP).
				Push(3).Push0().Push0().Op(vm.APPROVE, vm.STOP, vm.SETCODEFROM).Bytes()
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), senderCode, tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}}}
			result, err := ValidateFrameTransaction(evm, tx)
			if tc.wantErr {
				require.ErrorContains(t, err, "mutable validation target")
			} else {
				require.NoError(t, err)
				require.Contains(t, result.Dependencies, helper)
				if tc.proxy {
					require.Equal(t, []common.Address{helper}, result.ProxyDependencies)
				} else {
					require.Empty(t, result.ProxyDependencies)
				}
			}
		})
	}
}

func TestFrameValidationSenderCodeIsNotProxyDependency(t *testing.T) {
	evm, tx := frameTestEnv(t)
	code := program.New().Push(3).Push0().Push0().Op(vm.APPROVE, vm.DELEGATECALL).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}}}
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Empty(t, result.ProxyDependencies)
}

func TestFrameValidationEcrecoverDependency(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	owner := crypto.PubkeyToAddress(key.PublicKey)
	hash := crypto.Keccak256Hash([]byte("frame validation"))
	signature, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	input := make([]byte, 128)
	copy(input, hash[:])
	input[63] = signature[64] + 27
	copy(input[64:], signature[:64])
	precompile := common.HexToAddress("0x01")
	target := accounts.InternAddress(common.HexToAddress("0x2000"))
	code := program.New().Mstore(input, 0).
		StaticCall(uint256.NewInt(6_100), precompile, 0, 128, 0, 32).Op(vm.POP).
		Push0().Op(vm.MLOAD).Push(owner).Op(vm.EQ).Push(types.FrameApproveBoth).Op(vm.MUL).
		Push0().Push0().Op(vm.APPROVE).Bytes()
	for name, ownerCode := range map[string][]byte{
		"empty code": nil,
		"delegation": types.AddressToDelegation(target),
	} {
		t.Run(name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ts := evm.TransactionState()
			require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(accounts.InternAddress(owner), ownerCode, tracing.CodeChangeUnspecified))
			require.NoError(t, ts.SetCode(target, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}}}
			result, err := ValidateFrameTransaction(evm, tx)
			require.NoError(t, err)
			require.ElementsMatch(t, []common.Address{tx.SenderAddress, precompile}, result.Dependencies)
			require.Equal(t, []FrameSignerDependency{{Address: owner, CodeAllowed: true}}, result.Signers)

			require.NoError(t, ts.SetCode(accounts.InternAddress(owner), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			_, err = ValidateFrameTransaction(evm, tx)
			require.Error(t, err)
		})
	}
}

func TestFrameValidationSignerShares(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	owner := crypto.PubkeyToAddress(key.PublicKey)
	for _, tc := range []struct {
		name                                            string
		canonical, paymaster, sender, rejected, invalid bool
		deploy, revert                                  bool
		gas                                             uint64
	}{
		{name: "other digest", gas: 6100},
		{name: "canonical digest", canonical: true, gas: 6100},
		{name: "paymaster other digest", paymaster: true, gas: 6100},
		{name: "paymaster canonical digest", paymaster: true, canonical: true, gas: 6100},
		{name: "sender excluded", sender: true, gas: 6100},
		{name: "deployment canonical", deploy: true, canonical: true, gas: 6100},
		{name: "reverted helper", revert: true, gas: 6100},
		{name: "rejected code", rejected: true, gas: 6100},
		{name: "unpaid read", gas: 6099},
		{name: "invalid recovery", invalid: true, gas: 6100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evm, tx := frameTestEnv(t)
			ibs := evm.TransactionState()
			if tc.sender {
				tx.SenderAddress = owner
				require.NoError(t, ibs.SetBalance(accounts.InternAddress(owner), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
			}
			target, flags := tx.SenderAddress, uint8(types.FrameApproveBoth)
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: flags, Limits: mdgas.MdGas{Execution: 30_000}}}
			if tc.paymaster {
				target, flags = common.HexToAddress("0x2000"), types.FrameApprovePayment
				tx.Frames[0].Flags = types.FrameApproveExecution
				tx.Frames = append(tx.Frames, types.Frame{Mode: types.FrameVerify, Flags: flags, Target: &target, Limits: mdgas.MdGas{Execution: 30_000}})
				require.NoError(t, ibs.SetBalance(accounts.InternAddress(target), *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
				require.NoError(t, ibs.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveExecution).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
			}
			if tc.deploy || tc.revert {
				target = common.HexToAddress("0x2000")
				approve := program.New()
				if tc.deploy {
					tx.Frames = append([]types.Frame{{Mode: types.FrameDefault, Target: &target, Limits: mdgas.MdGas{Execution: 30_000}}}, tx.Frames...)
				} else {
					approve.StaticCall(uint256.NewInt(20_000), target, 0, 0, 0, 0).Op(vm.POP)
				}
				approve.Push(types.FrameApproveBoth).Push0().Push0().Op(vm.APPROVE)
				require.NoError(t, ibs.SetCode(accounts.InternAddress(tx.SenderAddress), approve.Bytes(), tracing.CodeChangeUnspecified))
			}
			digest := crypto.Keccak256Hash([]byte("other digest"))
			if tc.canonical {
				digest = tx.SigningHash(nil)
			}
			signature, err := crypto.Sign(digest[:], key)
			require.NoError(t, err)
			input := make([]byte, 128)
			copy(input, digest[:])
			input[63] = signature[64] + 27
			copy(input[64:], signature[:64])
			if tc.invalid {
				input[63] = 0
			}
			if tc.rejected {
				require.NoError(t, ibs.SetCode(accounts.InternAddress(owner), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			}
			code := program.New().Mstore(input, 0)
			for range 2 {
				code.StaticCall(uint256.NewInt(tc.gas), common.HexToAddress("0x01"), 0, 128, 128, 32).Op(vm.POP)
			}
			switch {
			case tc.deploy:
				code.Op(vm.STOP)
			case tc.revert:
				code.Push0().Push0().Op(vm.REVERT)
			default:
				code.Push(flags).Push0().Push0().Op(vm.APPROVE)
			}
			require.NoError(t, ibs.SetCode(accounts.InternAddress(target), code.Bytes(), tracing.CodeChangeUnspecified))
			result, err := ValidateFrameTransaction(evm, tx)
			require.NoError(t, err)
			if tc.sender || tc.invalid || tc.gas < 6100 {
				require.Empty(t, result.Signers)
				return
			}
			require.Equal(t, []FrameSignerDependency{{Address: owner, CodeAllowed: !tc.rejected, Canonical: tc.canonical, Paymaster: tc.paymaster}}, result.Signers)
			require.NotContains(t, result.Dependencies, owner, "signer-only reads must not become helper code dependencies")
		})
	}
}

func TestFrameValidationZeroDeadline(t *testing.T) {
	evm, tx := frameTestEnv(t)
	evm.Context.Time = 1
	ts := evm.TransactionState()
	sender := accounts.InternAddress(tx.SenderAddress)
	require.NoError(t, ts.SetCode(sender, []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Target: &types.FrameExpiryVerifier, Data: make([]byte, 8), Limits: mdgas.MdGas{Execution: 5_000}}, {Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}}}
	_, err := ValidateFrameTransaction(evm, tx)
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
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(types.FrameExpiryVerifier), frameExpiryCode, tracing.CodeChangeUnspecified))
	code := program.New().StaticCall(uint256.NewInt(2_000), types.FrameExpiryVerifier, 0, 8, 0, 0).Op(vm.POP).Push(3).Push(0).Push(0).Op(vm.APPROVE).Bytes()
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "TIMESTAMP")
}

func TestFrameValidationDeploymentTransientWrite(t *testing.T) {
	evm, tx := frameTestEnv(t)
	code := []byte{0x60, 0x0a, 0xb0, 0x60, 12, 0x57, 0x60, 1, 0x60, 0, 0x5d, 0, 0x5b, 0x60, 3, 0x5f, 0x5f, 0xaa}
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{
		{Mode: types.FrameDefault, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
	}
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
			evm, tx := frameTestEnv(t)
			helper := common.HexToAddress("0x2000")
			require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(helper), program.New().Push0().Op(op, vm.POP, vm.STOP).Bytes(), tracing.CodeChangeUnspecified))
			code := program.New().StaticCall(uint256.NewInt(3_000), helper, 0, 0, 0, 0).Op(vm.POP).Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
			require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
			tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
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
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), []byte{0x60, 3, 0x5f, 0x5f, 0xaa}, tracing.CodeChangeUnspecified))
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
	require.NoError(t, ts.SetNonce(accounts.InternAddress(factory), math.MaxUint64, tracing.NonceChangeUnspecified))
	// A failed CREATE2 can be ignored when the sender code is already installed.
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, []FrameCreationNonce{{Address: factory, MinNonce: math.MaxUint64, MaxNonce: math.MaxUint64}}, result.CreationNonces)
}

// The validation policy rejects the attempt even if the opcode itself would fail.
func TestFrameValidationRejectsSetCodeFromAttempt(t *testing.T) {
	evm, tx := frameTestEnv(t)
	code := program.New().Push0().Op(vm.SETCODEFROM, vm.POP).Push(3).Push0().Push0().Op(vm.APPROVE).Bytes()
	require.NoError(t, evm.TransactionState().SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 10_000}}}
	_, err := ValidateFrameTransaction(evm, tx)
	require.ErrorContains(t, err, "opcode SETCODEFROM is not allowed in frame validation")
}

func TestFrameValidationDelegateIsProxyDependency(t *testing.T) {
	evm, tx := frameTestEnv(t)
	ts := evm.TransactionState()
	delegate := common.HexToAddress("0x2000")
	code := program.New().Push(3).Push0().Push0().Op(vm.APPROVE, vm.DELEGATECALL).Bytes()
	require.NoError(t, ts.SetCode(accounts.InternAddress(delegate), code, tracing.CodeChangeUnspecified))
	delegation := types.AddressToDelegation(accounts.InternAddress(delegate))
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), delegation, tracing.CodeChangeAuthorization))
	tx.Frames = []types.Frame{{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 20_000}}}
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, []common.Address{delegate}, result.ProxyDependencies)
}

func canonicalPaymasterEnv(t *testing.T, code, payData []byte) (*vm.EVM, *types.FrameTransaction, common.Address) {
	t.Helper()
	evm, tx := frameTestEnv(t)
	ibs := evm.TransactionState()
	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	signer, payer := crypto.PubkeyToAddress(key.PublicKey), common.HexToAddress("0x2000")
	payerAddress := accounts.InternAddress(payer)
	require.NoError(t, ibs.SetCode(accounts.InternAddress(tx.SenderAddress), program.New().Push(types.FrameApproveExecution).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.SetCode(payerAddress, code, tracing.CodeChangeUnspecified))
	require.NoError(t, ibs.SetBalance(payerAddress, *uint256.NewInt(10_000_000), tracing.BalanceChangeUnspecified))
	require.NoError(t, ibs.SetState(payerAddress, accounts.InternKey(common.Hash{}), *new(uint256.Int).SetBytes(signer[:])))
	require.NoError(t, ibs.SetState(payerAddress, canonicalPaymasterWithdrawalSlot, *uint256.NewInt(123)))
	tx.Signatures = []types.FrameSignature{
		{Scheme: types.FrameSignatureArbitrary},
		{Scheme: types.FrameSignatureSecp256k1, Signer: signer[:], Signature: make([]byte, 65)},
	}
	tx.Frames = []types.Frame{
		{Mode: types.FrameVerify, Flags: types.FrameApproveExecution, Limits: mdgas.MdGas{Execution: 1_000}},
		{Mode: types.FrameVerify, Flags: types.FrameApprovePayment, Target: &payer, Data: payData, Limits: mdgas.MdGas{Execution: 15_000}},
	}
	tx.Fees.MaxFee.SetUint64(tx.GetGasLimit())
	hash := tx.SigningHash(nil)
	sig, err := crypto.Sign(hash[:], key)
	require.NoError(t, err)
	tx.Signatures[1].Signature = append([]byte{sig[64]}, sig[:64]...)
	return evm, tx, payer
}

func TestFrameValidationCanonicalPaymaster(t *testing.T) {
	t.Parallel()
	evm, tx, payer := canonicalPaymasterEnv(t, canonicalPaymasterCode, nil)
	result, err := ValidateFrameTransaction(evm, tx)
	require.NoError(t, err)
	require.Equal(t, payer, result.Payer)
	require.True(t, result.Paymaster)
	require.True(t, result.CanonicalPaymaster)
	require.Empty(t, result.ProxyDependencies)
	require.Equal(t, common.HexToHash("0x9ba61d8f9c407b55a09e03489d1199cdb58c5e4faa924bba7d468156c41cafa8"), canonicalPaymasterCodeHash.Value())
	require.Equal(t, uint256.NewInt(123), &result.PendingWithdrawal)
	require.Equal(t, uint256.NewInt(10_000_000), &result.PayerBalance)
}

func TestFrameValidationCanonicalPaymasterRejections(t *testing.T) {
	t.Parallel()
	t.Run("code mismatch", func(t *testing.T) {
		evm, tx, _ := canonicalPaymasterEnv(t, append(slices.Clone(canonicalPaymasterCode), byte(vm.STOP)), nil)
		_, err := ValidateFrameTransaction(evm, tx)
		require.ErrorContains(t, err, "opcode SLOAD is not allowed in frame validation")
	})
	t.Run("unauthorized signer", func(t *testing.T) {
		evm, tx, payer := canonicalPaymasterEnv(t, canonicalPaymasterCode, nil)
		require.NoError(t, evm.TransactionState().SetState(accounts.InternAddress(payer), accounts.InternKey(common.Hash{}), *uint256.NewInt(0x4000)))
		_, err := ValidateFrameTransaction(evm, tx)
		require.ErrorIs(t, err, vm.ErrExecutionReverted)
	})
}

func TestFrameValidationCanonicalPaymasterTickets(t *testing.T) {
	t.Parallel()
	const released = 5
	ticket := func(n byte) []byte { return append(make([]byte, 32), n) }
	for name, tc := range map[string]struct {
		data  []byte
		valid bool
	}{
		"below released":  {data: ticket(released - 1), valid: true},
		"at released":     {data: ticket(released)},
		"truncated":       {data: ticket(0)[:32]},
		"trailing byte":   {data: append(ticket(0), 0)},
		"no ticket given": {valid: true},
	} {
		t.Run(name, func(t *testing.T) {
			evm, tx, payer := canonicalPaymasterEnv(t, canonicalPaymasterCode, tc.data)
			ts, slot := evm.TransactionState(), accounts.InternKey(common.Hash{})
			packed, err := ts.GetState(accounts.InternAddress(payer), slot)
			require.NoError(t, err)
			packed.Or(&packed, new(uint256.Int).Lsh(uint256.NewInt(released), 160))
			require.NoError(t, ts.SetState(accounts.InternAddress(payer), slot, packed))
			result, err := ValidateFrameTransaction(evm, tx)
			if !tc.valid {
				require.ErrorIs(t, err, vm.ErrExecutionReverted)
				return
			}
			require.NoError(t, err)
			require.True(t, result.CanonicalPaymaster)
		})
	}
}

func TestFrameValidationCanonicalPaymasterSchemes(t *testing.T) {
	t.Parallel()
	t.Run("p256", func(t *testing.T) {
		evm, tx, payer := canonicalPaymasterEnv(t, canonicalPaymasterCode, nil)
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		pub := make([]byte, 64)
		key.X.FillBytes(pub[:32])
		key.Y.FillBytes(pub[32:])
		signer := common.BytesToAddress(crypto.Keccak256(pub)[12:])
		require.NoError(t, evm.TransactionState().SetState(accounts.InternAddress(payer), accounts.InternKey(common.Hash{}), *new(uint256.Int).SetBytes(signer[:])))
		tx.Signatures[1] = types.FrameSignature{Scheme: types.FrameSignatureP256, Signer: signer[:], Signature: make([]byte, 128)}
		hash := tx.SigningHash(nil)
		r, s, err := ecdsa.Sign(rand.Reader, key, hash[:])
		require.NoError(t, err)
		if n := key.Curve.Params().N; s.Cmp(new(big.Int).Rsh(n, 1)) > 0 {
			s.Sub(n, s)
		}
		r.FillBytes(tx.Signatures[1].Signature[:32])
		s.FillBytes(tx.Signatures[1].Signature[32:64])
		copy(tx.Signatures[1].Signature[64:], pub)
		result, err := ValidateFrameTransaction(evm, tx)
		require.NoError(t, err)
		require.True(t, result.CanonicalPaymaster)
	})
	t.Run("arbitrary", func(t *testing.T) {
		evm, tx, _ := canonicalPaymasterEnv(t, canonicalPaymasterCode, nil)
		tx.Signatures[1] = types.FrameSignature{Scheme: types.FrameSignatureArbitrary, Signature: []byte{1}}
		_, err := ValidateFrameTransaction(evm, tx)
		require.ErrorIs(t, err, vm.ErrExecutionReverted)
	})
}
