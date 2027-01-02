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

package tracetest

import (
	"crypto/ecdsa"
	"encoding/json"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/tracing/tracers"
	debugtracer "github.com/erigontech/erigon/execution/tracing/tracers/debug"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestPrestateTracerLegacyReadsSenderAndRecipientBeforeTheTx(t *testing.T) {
	senderKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	recipientKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	sender := accounts.InternAddress(crypto.PubkeyToAddress(senderKey.PublicKey))
	recipient := accounts.InternAddress(crypto.PubkeyToAddress(recipientKey.PublicKey))
	contract := accounts.InternAddress(common.HexToAddress("0x8000"))
	delegate := common.HexToAddress("0x7000")
	chainID := *chain.AllProtocolChanges.ChainID
	sign := func(t *testing.T, key *ecdsa.PrivateKey, nonce uint64) types.Authorization {
		t.Helper()
		auth, err := types.SignAuthorization(key, chainID, delegate, nonce)
		require.NoError(t, err)
		return auth
	}
	setCodeTx := func(to accounts.Address, auths ...types.Authorization) types.Transaction {
		toValue := to.Value()
		return &types.SetCodeTransaction{DynamicFeeTransaction: types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{Nonce: 5, GasLimit: 1_000_000, To: &toValue}, ChainID: chainID,
			TipCap: *uint256.NewInt(10), FeeCap: *uint256.NewInt(10),
		}, Authorizations: auths}
	}
	legacyTx := func(to accounts.Address, value uint64) types.Transaction {
		return types.NewTransaction(5, to.Value(), uint256.NewInt(value), 1_000_000, uint256.NewInt(10), nil)
	}

	frameTx := func(target accounts.Address) func(t *testing.T) types.Transaction {
		return func(t *testing.T) types.Transaction {
			to := target.Value()
			return &types.FrameTransaction{ChainID: chainID, SenderAddress: sender.Value(), Nonce: 5, Frames: []types.Frame{
				{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
				{Mode: types.FrameSender, Target: &to, Value: *uint256.NewInt(1000), Limits: mdgas.MdGas{Execution: 50_000, State: params.StateGasNewAccount}},
			}}
		}
	}
	approveCode := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetCode(sender, program.New().Push(3).Push0().Push0().Op(vm.APPROVE).Bytes(), tracing.CodeChangeUnspecified))
	}

	setDelegateCode := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetCode(accounts.InternAddress(delegate), []byte{byte(vm.PUSH0), byte(vm.SLOAD), byte(vm.STOP)}, tracing.CodeChangeUnspecified))
	}
	delegateRecipient := func(t *testing.T, ts *state.TransactionState) {
		setDelegateCode(t, ts)
		require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
	}
	recipientSignsAt3 := func(t *testing.T, ts *state.TransactionState) {
		require.NoError(t, ts.SetNonce(recipient, 3, tracing.NonceChangeUnspecified))
		setDelegateCode(t, ts)
	}
	created := accounts.InternAddress(types.CreateAddress(sender.Value(), 5))
	create := func(code ...byte) func(t *testing.T) types.Transaction {
		return func(t *testing.T) types.Transaction {
			return types.NewContractCreation(5, uint256.NewInt(0), 1_000_000, uint256.NewInt(10), code)
		}
	}
	funded := accounts.InternAddress(common.HexToAddress("0x6000"))
	absent := accounts.InternAddress(common.HexToAddress("0x5000"))
	authority := accounts.InternAddress(common.HexToAddress("0x4000"))
	empty := accounts.InternAddress(common.HexToAddress("0x3000"))
	recipientCreates := accounts.InternAddress(types.CreateAddress(recipient.Value(), 1))
	recipientCreates2 := accounts.InternAddress(types.CreateAddress2(recipient.Value(), common.Hash{}, accounts.InternCodeHash(crypto.Keccak256Hash([]byte{0}))))
	recipientCreates2Empty := accounts.InternAddress(types.CreateAddress2(recipient.Value(), common.Hash{}, accounts.InternCodeHash(crypto.Keccak256Hash(nil))))
	cancun := chain.AllProtocolChanges.Copy()
	cancun.PragueTime, cancun.OsakaTime, cancun.AmsterdamTime = nil, nil, nil
	verifier := accounts.InternAddress(types.FrameSecp256k1Verifier)

	for _, tt := range []struct {
		name   string
		code   []byte // the code of contract
		setup  func(t *testing.T, ts *state.TransactionState)
		tx     func(t *testing.T) types.Transaction
		read   []accounts.Address
		sload  map[accounts.Address]uint64 // slot 0 values the tx reads
		absent []accounts.Address
		fails  bool
		config *chain.Config // Bogota when nil
	}{
		{
			name:  "a call with value reverts",
			code:  []byte{byte(vm.PUSH0), byte(vm.PUSH0), byte(vm.REVERT)},
			tx:    func(t *testing.T) types.Transaction { return legacyTx(contract, 1000) },
			read:  []accounts.Address{sender, contract},
			fails: true,
		},
		{
			name: "a contract reads the sender's balance",
			code: []byte{byte(vm.CALLER), byte(vm.BALANCE), byte(vm.POP), byte(vm.STOP)},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 1000) },
			read: []accounts.Address{sender, contract},
		},
		{
			name: "the sender sends value to itself",
			tx:   func(t *testing.T) types.Transaction { return legacyTx(sender, 1000) },
			read: []accounts.Address{sender},
		},
		{
			name: "the recipient signs an authorization",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetNonce(recipient, 3, tracing.NonceChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 3)) },
			read: []accounts.Address{sender, recipient},
		},
		{
			name:  "a frame sends value to a contract",
			code:  []byte{byte(vm.STOP)},
			setup: approveCode,
			tx:    frameTx(contract),
			read:  []accounts.Address{sender, contract},
		},
		{
			name:   "a frame sends value to an absent account",
			setup:  approveCode,
			tx:     frameTx(recipient),
			read:   []accounts.Address{sender},
			absent: []accounts.Address{recipient},
		},
		{
			name:  "a call to a delegated account",
			setup: delegateRecipient,
			tx:    func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:  []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			sload: map[accounts.Address]uint64{recipient: 0},
		},
		{
			name: "a call to an account delegated to a funded account without code",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(accounts.InternAddress(delegate), *uint256.NewInt(9), tracing.BalanceChangeUnspecified))
				require.NoError(t, ts.SetNonce(accounts.InternAddress(delegate), 2, tracing.NonceChangeUnspecified))
				require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read: []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
		},
		{
			name: "an ECDSA-disabled delegation before Bogota is code, not a delegation",
			setup: func(t *testing.T, ts *state.TransactionState) {
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(recipient, types.AddressToECDSADisabledDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the EVM runs the marker as code
			config: chain.AllProtocolChanges,
		},
		{
			name:   "a delegation before Prague is code, not a delegation",
			setup:  delegateRecipient,
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the EVM runs the designator as code
			config: cancun,
		},
		{
			name:  "a failed charge for the delegate's access runs no delegate",
			setup: delegateRecipient,
			tx: func(t *testing.T) types.Transaction {
				return types.NewTransaction(5, recipient.Value(), uint256.NewInt(0), 16_000, uint256.NewInt(10), nil)
			},
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true, // the gas left after the intrinsic 15,000 cannot pay the delegate's access
		},
		{
			name: "a call to a protocol verifier ignores its stored delegation",
			code: program.New().Call(nil, verifier.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(verifier, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:   []accounts.Address{sender, contract},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "the frame transaction root runs no delegate",
			setup: func(t *testing.T, ts *state.TransactionState) {
				approveCode(t, ts)
				setDelegateCode(t, ts)
				require.NoError(t, ts.SetCode(vm.FrameEntryPoint, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:     frameTx(contract),
			read:   []accounts.Address{sender},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "a skipped frame runs no delegate",
			code: []byte{byte(vm.INVALID)},
			setup: func(t *testing.T, ts *state.TransactionState) {
				approveCode(t, ts)
				delegateRecipient(t, ts)
			},
			tx: func(t *testing.T) types.Transaction {
				failing, skipped := contract.Value(), recipient.Value()
				return &types.FrameTransaction{ChainID: chainID, SenderAddress: sender.Value(), Nonce: 5, Frames: []types.Frame{
					{Mode: types.FrameVerify, Flags: types.FrameApproveBoth, Limits: mdgas.MdGas{Execution: 1_000}},
					{Mode: types.FrameSender, Target: &failing, Flags: types.FrameAtomicBatch, Limits: mdgas.MdGas{Execution: 10_000}},
					{Mode: types.FrameSender, Target: &skipped, Limits: mdgas.MdGas{Execution: 10_000}},
				}}
			},
			read:   []accounts.Address{sender},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
			fails:  true,
		},
		{
			name:  "a contract calls a delegated account",
			code:  program.New().Call(nil, recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: delegateRecipient,
			tx:    func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:  []accounts.Address{sender, contract, recipient, accounts.InternAddress(delegate)},
		},
		{
			name: "a creation at an address that holds a balance",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(created, *uint256.NewInt(9), tracing.BalanceChangeUnspecified))
			},
			tx:   create(byte(vm.SELFBALANCE), byte(vm.POP), byte(vm.STOP)),
			read: []accounts.Address{sender, created},
		},
		{
			name: "a creation collides with an address that holds only a nonce",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetNonce(created, 1, tracing.NonceChangeUnspecified))
			},
			tx:    create(byte(vm.STOP)),
			read:  []accounts.Address{sender, created},
			fails: true,
		},
		{
			name: "a creation collides with an address that holds only code",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(created, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
			},
			tx:    create(byte(vm.STOP)),
			read:  []accounts.Address{sender, created},
			fails: true,
		},
		{
			name:   "a creation at an absent address",
			tx:     create(byte(vm.STOP)),
			read:   []accounts.Address{sender},
			absent: []accounts.Address{created},
		},
		{
			name: "SELFDESTRUCT pays an existing empty beneficiary",
			code: program.New().Selfdestruct(empty.Value()).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.CreateAccount(empty, false))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, empty},
		},
		{
			name: "a nested CREATE runs out of state gas after it reads an empty destination",
			code: program.New().Call(uint256.NewInt(32_100), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Push0().Push0().Push0().Op(vm.CREATE).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetNonce(recipient, 1, tracing.NonceChangeUnspecified))
				require.NoError(t, ts.CreateAccount(recipientCreates, false))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, recipientCreates},
		},
		{
			name: "a nested CREATE2 of one byte past memory runs out of state gas after it reads an empty destination",
			code: program.New().Call(uint256.NewInt(32_100), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Push0().Push(1).Push0().Push0().Op(vm.CREATE2).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.CreateAccount(recipientCreates2, false))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, recipientCreates2},
		},
		{
			name: "a nested CREATE2 of empty init code far past memory runs out of state gas after it reads an empty destination",
			code: program.New().Call(uint256.NewInt(32_100), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Push0().Push0().Push(1<<32).Push0().Op(vm.CREATE2).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.CreateAccount(recipientCreates2Empty, false))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, recipientCreates2Empty},
		},
		{
			name: "a nested CREATE2 of one byte more than 1 MiB past memory runs out of state gas after it reads an empty destination",
			code: program.New().Call(uint256.NewInt(2_227_816), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Push0().Push(1).Push(1<<20+32).Push0().Op(vm.CREATE2).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.CreateAccount(recipientCreates2, false))
			},
			tx: func(t *testing.T) types.Transaction {
				return types.NewTransaction(5, contract.Value(), uint256.NewInt(0), 3_000_000, uint256.NewInt(10), nil)
			},
			read: []accounts.Address{sender, contract, recipient, recipientCreates2},
		},
		{
			name: "a nested CREATE2 names more memory than its gas pays for",
			code: program.New().Call(uint256.NewInt(32_100), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Push0().Push(1<<32).Push0().Push0().Op(vm.CREATE2).Bytes(), tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient},
		},
		{
			name:   "SELFDESTRUCT pays an absent beneficiary",
			code:   program.New().Selfdestruct(absent.Value()).Bytes(),
			tx:     func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:   []accounts.Address{sender, contract},
			absent: []accounts.Address{absent},
		},
		{
			name: "SELFDESTRUCT runs out of gas",
			code: program.New().Call(uint256.NewInt(100), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Selfdestruct(funded.Value()).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetBalance(funded, *uint256.NewInt(3), tracing.BalanceChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, funded},
		},
		{
			name: "SSTORE runs out of gas on the price of clearing a cold slot",
			code: program.New().Call(uint256.NewInt(3004), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Sstore(0, 0).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetState(recipient, accounts.InternKey(common.Hash{}), *uint256.NewInt(5)))
			},
			tx:    func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read:  []accounts.Address{sender, contract, recipient},
			sload: map[accounts.Address]uint64{recipient: 5},
		},
		{
			name: "CALL runs out of gas on the price of a cold delegation",
			code: program.New().Call(uint256.NewInt(4000), recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, program.New().Call(uint256.NewInt(0), authority.Value(), 0, 0, 0, 0, 0).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, authority},
		},
		{
			name: "SELFDESTRUCT without a stack operand",
			code: program.New().Call(nil, recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, []byte{byte(vm.SELFDESTRUCT)}, tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient},
		},
		{
			name: "CALL without stack operands",
			code: program.New().Call(nil, recipient.Value(), 0, 0, 0, 0, 0).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, []byte{byte(vm.CALL)}, tracing.CodeChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient},
		},
		{
			name: "a contract reads the balance of a beneficiary its child paid by SELFDESTRUCT",
			code: program.New().Call(nil, recipient.Value(), 0, 0, 0, 0, 0).Push(delegate).Op(vm.BALANCE).Bytes(),
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(recipient, *uint256.NewInt(4), tracing.BalanceChangeUnspecified))
				require.NoError(t, ts.SetCode(recipient, program.New().Selfdestruct(delegate).Bytes(), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetBalance(accounts.InternAddress(delegate), *uint256.NewInt(3), tracing.BalanceChangeUnspecified))
			},
			tx:   func(t *testing.T) types.Transaction { return legacyTx(contract, 0) },
			read: []accounts.Address{sender, contract, recipient, accounts.InternAddress(delegate)},
		},
		{
			name:  "the recipient signs an authorization and runs the new delegate",
			setup: recipientSignsAt3,
			tx:    func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 3)) },
			read:  []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			sload: map[accounts.Address]uint64{recipient: 0},
		},
		{
			name:   "an authorization with a stale nonce installs no delegate",
			setup:  recipientSignsAt3,
			tx:     func(t *testing.T) types.Transaction { return setCodeTx(recipient, sign(t, recipientKey, 2)) },
			read:   []accounts.Address{sender, recipient},
			absent: []accounts.Address{accounts.InternAddress(delegate)},
		},
		{
			name: "a delegation to a delegation is followed one hop",
			setup: func(t *testing.T, ts *state.TransactionState) {
				require.NoError(t, ts.SetCode(recipient, types.AddressToDelegation(accounts.InternAddress(delegate)), tracing.CodeChangeUnspecified))
				require.NoError(t, ts.SetCode(accounts.InternAddress(delegate), types.AddressToDelegation(contract), tracing.CodeChangeUnspecified))
			},
			tx:     func(t *testing.T) types.Transaction { return legacyTx(recipient, 0) },
			read:   []accounts.Address{sender, recipient, accounts.InternAddress(delegate)},
			absent: []accounts.Address{contract},
			fails:  true, // the EVM runs the delegate's designator as code
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ts := committedState(t, func(ts *state.TransactionState) {
				require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(1_000_000_000), tracing.BalanceChangeUnspecified))
				require.NoError(t, ts.SetNonce(sender, 5, tracing.NonceChangeUnspecified))
				require.NoError(t, ts.SetBalance(contract, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
				if tt.code != nil {
					require.NoError(t, ts.SetCode(contract, tt.code, tracing.CodeChangeUnspecified))
				}
				if tt.setup != nil {
					tt.setup(t, ts)
				}
			})
			before := map[accounts.Address]account{}
			for _, addr := range tt.read {
				balance, err := ts.GetBalance(addr)
				require.NoError(t, err)
				nonce, err := ts.GetNonce(addr)
				require.NoError(t, err)
				code, err := ts.GetCode(addr)
				require.NoError(t, err)
				before[addr] = account{Balance: balance.Hex(), Nonce: nonce, Code: common.Bytes2Hex(code)}
			}
			tx := tt.tx(t)
			tx.SetSender(sender)

			var pre prestateTrace
			tracer := newTracer(t, "prestateTracerLegacy", "{}")
			var out json.RawMessage
			if tt.config != nil {
				out = traceTransactionOn(t, tt.config, ts, tx, sender, tracer, tt.fails)
			} else {
				out = traceTransaction(t, ts, tx, sender, tracer, tt.fails)
			}
			require.NoError(t, json.Unmarshal(out, &pre))
			for _, addr := range tt.absent {
				require.NotContains(t, pre, addr)
			}
			for addr, want := range tt.sload {
				require.Contains(t, pre[addr].Storage, common.Hash{}, "%x", addr)
				require.Equal(t, common.Hash(uint256.NewInt(want).Bytes32()), pre[addr].Storage[common.Hash{}], "%x", addr)
			}
			for addr, want := range before {
				got := pre[addr]
				require.NotNil(t, got, "%x", addr)
				require.Equal(t, want, account{Balance: got.Balance, Nonce: got.Nonce, Code: common.Bytes2Hex(common.FromHex(got.Code))}, "%x", addr)
			}
		})
	}
}

func TestPrestateTracerLegacyReadsDelegateUnderWrappers(t *testing.T) {
	sender := accounts.InternAddress(common.HexToAddress("0x1000"))
	authority := accounts.InternAddress(common.HexToAddress("0x2000"))
	delegate := accounts.InternAddress(common.HexToAddress("0x3000"))
	trace := func(t *testing.T, tracer *tracers.Tracer) json.RawMessage {
		ts := state.New(state.NewNoopReader())
		t.Cleanup(ts.Close)
		require.NoError(t, ts.SetBalance(sender, *uint256.NewInt(1_000_000_000), tracing.BalanceChangeUnspecified))
		require.NoError(t, ts.SetCode(authority, types.AddressToDelegation(delegate), tracing.CodeChangeUnspecified))
		require.NoError(t, ts.SetCode(delegate, []byte{byte(vm.STOP)}, tracing.CodeChangeUnspecified))
		tx := types.NewTransaction(0, authority.Value(), uint256.NewInt(0), 1_000_000, uint256.NewInt(10), nil)
		tx.SetSender(sender)
		return traceTransaction(t, ts, tx, sender, tracer, false)
	}
	t.Run("mux tracer", func(t *testing.T) {
		var mux struct{ PrestateTracerLegacy prestateTrace }
		require.NoError(t, json.Unmarshal(trace(t, newTracer(t, "muxTracer", `{"prestateTracerLegacy":{}}`)), &mux))
		require.Contains(t, mux.PrestateTracerLegacy, delegate)
	})
	t.Run("debug tracer", func(t *testing.T) {
		var pre prestateTrace
		require.NoError(t, json.Unmarshal(trace(t, debugtracer.New(t.TempDir(), debugtracer.WithWrappedTracer(newTracer(t, "prestateTracerLegacy", "{}")))), &pre))
		require.Contains(t, pre, delegate)
	})
}

// committedState returns a state whose reads see the writes of seed as committed
// before the transaction, as storage gas pricing needs. Seeding before EIP-161
// keeps an empty account that seed creates.
func committedState(t *testing.T, seed func(ts *state.TransactionState)) *state.TransactionState {
	t.Helper()
	versionMap := state.NewVersionMap(nil)
	seeded := state.NewWithVersionMap(state.NewVersionedStateReader(0, state.ReadSet{}, versionMap, state.NewNoopReader()), versionMap)
	seeded.WithTxContext(0, 0)
	seed(seeded)
	writes, err := seeded.FinalizedWrites(new(evmtypes.BlockContext).Rules(&chain.Config{ChainID: chain.AllProtocolChanges.ChainID}))
	require.NoError(t, err)
	seeded.FlushWritesToVersionMap(writes)
	seeded.Close()
	ts := state.NewWithVersionMap(state.NewVersionedStateReader(1, state.ReadSet{}, versionMap, state.NewNoopReader()), versionMap)
	ts.WithTxContext(0, 1)
	t.Cleanup(ts.Close)
	return ts
}
