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

package vm

import (
	"fmt"
	"slices"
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
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

type ecrecoverAccessReader struct {
	state.NoopReader
	code         map[accounts.Address][]byte
	accountReads map[accounts.Address]int
	codeReads    map[accounts.Address]int
}

func (r *ecrecoverAccessReader) ReadAccountCodeSize(addr accounts.Address) (int, error) {
	return len(r.code[addr]), nil
}

func (r *ecrecoverAccessReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	r.accountReads[addr]++
	code, ok := r.code[addr]
	if !ok {
		return nil, nil
	}
	account := accounts.NewAccount()
	account.Nonce = 1
	account.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	return &account, nil
}

func (r *ecrecoverAccessReader) ReadAccountCode(addr accounts.Address) ([]byte, error) {
	r.codeReads[addr]++
	return r.code[addr], nil
}

func TestRunPrecompiledEcrecoverState(t *testing.T) {
	fixtures, err := loadJson("ecRecover")
	require.NoError(t, err)
	index := slices.IndexFunc(fixtures, func(f precompiledTest) bool { return f.Name == "ValidKey" })
	require.NotEqual(t, -1, index)
	input, expected := common.FromHex(fixtures[index].Input), common.FromHex(fixtures[index].Expected)
	signer := accounts.InternAddress(common.BytesToAddress(expected))
	precompile := accounts.InternAddress(common.HexToAddress("0x01"))
	ecdsaDisabledDelegation := types.AddressToECDSADisabledDelegation(accounts.ZeroAddress)
	for _, fork := range []struct {
		name   string
		bogota bool
	}{
		{name: "osaka"},
		{name: "bogota", bogota: true},
	} {
		t.Run(fork.name, func(t *testing.T) {
			ts := state.New(state.NewNoopReader())
			defer ts.Close()
			p := Precompiles(&chain.Rules{IsOsaka: true, IsBogota: fork.bogota})[precompile]
			for _, tc := range []struct {
				name    string
				code    []byte
				output  []byte
				gasUsed uint64
			}{
				{name: "regular code", code: []byte{byte(STOP)}, gasUsed: 5900},
				{name: "empty code", output: expected, gasUsed: 3000},
				{name: "delegation", code: types.AddressToDelegation(accounts.ZeroAddress), output: expected, gasUsed: 3000},
				{name: "ECDSA-disabled delegation", code: ecdsaDisabledDelegation, gasUsed: 3000},
				{name: "regular code again", code: []byte{byte(STOP)}, gasUsed: 3000},
			} {
				t.Run(tc.name, func(t *testing.T) {
					require.NoError(t, ts.SetCode(signer, tc.code, tracing.CodeChangeUnspecified))
					initial := mdgas.MdGas{Execution: 10_000, State: 50_000}
					output, remaining, err := RunPrecompiledContract(p, input, initial, ts, nil)
					require.NoError(t, err)
					wantOutput, gasUsed := tc.output, tc.gasUsed
					if !fork.bogota {
						wantOutput, gasUsed = expected, 3000
					}
					require.Equal(t, wantOutput, output)
					require.Equal(t, mdgas.MdGas{Execution: initial.Execution - gasUsed, State: initial.State}, remaining)
					if fork.bogota && precompileCacheEnabled {
						cached, ok := p.(*cachedStatefulPrecompile)
						require.True(t, ok, "stateful precompile must preserve caching")
						require.True(t, cachedPrecompileHit(cached.cachedPrecompile, input))
					}
				})
			}
		})
	}
}

func TestRunPrecompiledEcrecoverOutOfGas(t *testing.T) {
	fixtures, err := loadJson("ecRecover")
	require.NoError(t, err)
	index := slices.IndexFunc(fixtures, func(f precompiledTest) bool { return f.Name == "ValidKey" })
	require.NotEqual(t, -1, index)
	input := common.FromHex(fixtures[index].Input)
	signer := accounts.InternAddress(common.BytesToAddress(common.FromHex(fixtures[index].Expected)))
	precompile := accounts.InternAddress(common.HexToAddress("0x01"))
	for _, implementation := range []struct {
		name string
		p    PrecompiledContract
	}{
		{name: "uncached", p: &ecrecoverAccountCode{}},
		{name: "fork table", p: Precompiles(&chain.Rules{IsBogota: true})[precompile]},
	} {
		t.Run(implementation.name, func(t *testing.T) {
			_, err := implementation.p.Run(input)
			require.NoError(t, err)
			if cached, ok := implementation.p.(*cachedStatefulPrecompile); ok {
				require.True(t, cachedPrecompileHit(cached.cachedPrecompile, input))
			}
			for _, tc := range []struct {
				name      string
				gas       uint64
				remaining uint64
				warm      bool
			}{
				{name: "base out of gas", gas: 2799, remaining: 2799},
				{name: "empty after base", gas: 2800},
				{name: "cold check out of gas", gas: 5899, remaining: 3099},
				{name: "warm check out of gas", gas: 2999, remaining: 199, warm: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ts := state.New(state.NewNoopReader())
					defer ts.Close()
					if tc.warm {
						ts.AddAddressToAccessList(signer)
					}
					initial := mdgas.MdGas{Execution: tc.gas, State: 50_000}
					output, remaining, err := RunPrecompiledContract(implementation.p, input, initial, ts, nil)
					require.ErrorIs(t, err, ErrOutOfGas)
					require.Empty(t, output)
					require.Equal(t, mdgas.MdGas{Execution: tc.remaining, State: initial.State}, remaining)
				})
			}
		})
	}
}

func TestEcrecoverVouchedSignature(t *testing.T) {
	// The four input words are hash=1, v=27, r=1, s=256. Since the last byte
	// is zero, right-padding the 127-byte input restores the original signature.
	var input [128]byte
	input[31], input[63], input[95], input[126] = 1, 27, 1, 1
	expected := common.HexToHash("0x8a13d55f8375c74c150994d2f5528592cbe03673")
	signer := accounts.InternAddress(common.BytesToAddress(expected[:]))
	slot := state.TransientKey(crypto.Keccak256Hash(input[:]).U256())

	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	require.NoError(t, ts.SetCode(signer, []byte{byte(STOP)}, tracing.CodeChangeUnspecified))
	ts.AddAddressToAccessList(signer)
	precompile := Precompiles(&chain.Rules{IsBogota: true})[accounts.InternAddress(common.HexToAddress("0x01"))]
	check := func(data, want []byte) {
		t.Helper()
		got, left, err := RunPrecompiledContract(precompile, data, mdgas.MdGas{Execution: 3000}, ts, nil)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Zero(t, left)
	}

	value := new(uint256.Int).Lsh(uint256.NewInt(1), 255)
	ts.SetVouch(accounts.ZeroAddress, &slot, value)
	check(input[:], nil)

	snapshot := ts.PushSnapshot()
	ts.SetVouch(signer, &slot, value)
	check(input[:], expected[:])
	check(input[:127], expected[:])
	check(append(slices.Clone(input[:]), 0xff), expected[:])

	// Flipping the recovery parity and replacing s with n-s recovers the same signer.
	// The changed signature has a different vouch key, so the original vouch does not apply.
	other := input
	other[63] = 28
	s := uint256.MustFromBig(crypto.S256().Params().N)
	s.SubUint64(s, 256).WriteToSlice(other[96:])
	recovered, err := (&ecrecover{}).Run(other[:])
	require.NoError(t, err)
	require.Equal(t, expected[:], recovered)
	check(other[:], nil)

	ts.RevertToSnapshot(snapshot, ErrExecutionReverted)
	ts.PopSnapshot(snapshot)
	check(input[:], nil)
}

func TestEcrecoverAccountAccess(t *testing.T) {
	fixtures, err := loadJson("ecRecover")
	require.NoError(t, err)
	index := slices.IndexFunc(fixtures, func(f precompiledTest) bool { return f.Name == "ValidKey" })
	require.NotEqual(t, -1, index)
	input, expected := common.FromHex(fixtures[index].Input), common.FromHex(fixtures[index].Expected)
	signer := accounts.InternAddress(common.BytesToAddress(expected))
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	coinbase := accounts.InternAddress(common.HexToAddress("0x2000"))
	target := accounts.InternAddress(common.HexToAddress("0x3000"))
	precompile := accounts.InternAddress(common.HexToAddress("0x01"))
	contractCode := []byte{byte(STOP)}
	delegationCode := types.AddressToDelegation(target)
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)

	for _, tc := range []struct {
		name     string
		input    []byte
		code     []byte
		gas      uint64
		warm     bool
		revert   bool
		wantRead bool
		output   []byte
		err      error
	}{
		{name: "unpaid cold check", input: input, code: contractCode, gas: 5899, err: ErrOutOfGas},
		{name: "unpaid warm check", input: input, code: contractCode, gas: 2999, warm: true, err: ErrOutOfGas},
		{name: "failed recovery", code: contractCode, gas: 2800},
		{name: "absent signer", input: input, gas: 5900, wantRead: true, output: expected},
		{name: "empty code", input: input, code: []byte{}, gas: 5900, wantRead: true, output: expected},
		{name: "rejected code", input: input, code: contractCode, gas: 5900, wantRead: true},
		{name: "reverted cold read", input: input, code: contractCode, gas: 5900, wantRead: true, revert: true},
		{name: "reverted warm read", input: input, code: contractCode, gas: 3000, warm: true, wantRead: true, revert: true},
		{name: "delegation", input: input, code: delegationCode, gas: 5900, wantRead: true, output: expected},
		{name: "ECDSA-disabled delegation", input: input, code: types.AddressToECDSADisabledDelegation(target), gas: 5900, wantRead: true},
		{name: "delegation prefix only", input: input, code: delegationCode[:3], gas: 5900, wantRead: true},
		{name: "short delegation", input: input, code: delegationCode[:22], gas: 5900, wantRead: true},
		{name: "long delegation", input: input, code: append(slices.Clone(delegationCode), 0), gas: 5900, wantRead: true},
		{name: "max-size code", input: input, code: make([]byte, params.MaxCodeSize), gas: 5900, wantRead: true},
		{name: "delegation-size code", input: input, code: make([]byte, types.DelegateDesignationCodeSize), gas: 5900, wantRead: true},
		{name: "reverted delegation", input: input, code: delegationCode, gas: 5900, wantRead: true, output: expected, revert: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := &ecrecoverAccessReader{
				code:         map[accounts.Address][]byte{target: contractCode},
				accountReads: make(map[accounts.Address]int),
				codeReads:    make(map[accounts.Address]int),
			}
			if tc.code != nil {
				reader.code[signer] = tc.code
			}
			ts := state.New(reader)
			defer ts.Close()
			ts.WithTxContext(1, 0)
			evm := NewEVM(evmtypes.BlockContext{Coinbase: coinbase}, evmtypes.TxContext{}, ts, config, Config{})
			var accessList types.AccessList
			if tc.warm {
				accessList = types.AccessList{{Address: signer.Value()}}
			}
			ts.Prepare(evm.ChainRules(), caller, coinbase, precompile, ActivePrecompiles(evm.ChainRules()), accessList)
			require.Zero(t, reader.accountReads[signer])
			require.Zero(t, reader.codeReads[signer])
			require.Equal(t, tc.warm, ts.AddressInAccessList(signer))

			snapshot := ts.PushSnapshot()
			output, _, _, err := evm.StaticCall(caller, precompile, tc.input, mdgas.MdGas{Execution: tc.gas})
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, tc.output, output)
			require.Equal(t, tc.warm || tc.wantRead, ts.AddressInAccessList(signer))
			if tc.revert {
				ts.RevertToSnapshot(snapshot, ErrExecutionReverted)
			}
			ts.PopSnapshot(snapshot)

			require.Equal(t, tc.wantRead, reader.accountReads[signer] > 0, "signer account read")
			require.Equal(t, tc.wantRead && len(tc.code) == types.DelegateDesignationCodeSize, reader.codeReads[signer] > 0, "signer code read")
			require.Equal(t, tc.warm || (tc.wantRead && !tc.revert), ts.AddressInAccessList(signer))
			require.Zero(t, reader.accountReads[target])
			require.Zero(t, reader.codeReads[target])
			require.False(t, ts.AddressInAccessList(target))

			io := state.NewVersionedIO(1)
			io.RecordReads(state.Version{TxIndex: 0}, ts.Reads())
			io.RecordWrites(state.Version{TxIndex: 0}, ts.Writes())
			want := types.BlockAccessList{{Address: precompile.Value()}, {Address: coinbase.Value()}}
			if tc.wantRead {
				want = append(want, types.AccountChanges{Address: signer.Value()})
			}
			require.Equal(t, want, io.AsBlockAccessList())
		})
	}
}

// A nested call without a tracer takes the stateful path too: a signer with code gives an empty result after
// the code size check, and the cold check costs 5,900 gas in all.
func TestNestedEcrecoverRejectsSignerWithCode(t *testing.T) {
	fixtures, err := loadJson("ecRecover")
	require.NoError(t, err)
	index := slices.IndexFunc(fixtures, func(f precompiledTest) bool { return f.Name == "ValidKey" })
	require.NotEqual(t, -1, index)
	input := common.FromHex(fixtures[index].Input)
	signer := accounts.InternAddress(common.BytesToAddress(common.FromHex(fixtures[index].Expected)))
	caller := accounts.InternAddress(common.HexToAddress("0x1000"))
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)

	for _, tc := range []struct {
		gas     uint64
		success byte
	}{{gas: 5899}, {gas: 5900, success: 1}} {
		t.Run(fmt.Sprint(tc.gas), func(t *testing.T) {
			// STATICCALL(gas, 0x01, 0, 128, 0, 0), then return the status and RETURNDATASIZE
			code := []byte{
				byte(CALLDATASIZE), byte(PUSH0), byte(PUSH0), byte(CALLDATACOPY),
				byte(PUSH0), byte(PUSH0), byte(PUSH1), 128, byte(PUSH0), byte(PUSH1), 1, byte(PUSH2), byte(tc.gas >> 8), byte(tc.gas), byte(STATICCALL),
				byte(PUSH0), byte(MSTORE), byte(RETURNDATASIZE), byte(PUSH1), 32, byte(MSTORE),
				byte(PUSH1), 64, byte(PUSH0), byte(RETURN),
			}
			reader := &ecrecoverAccessReader{
				code:         map[accounts.Address][]byte{signer: {byte(STOP)}, caller: code},
				accountReads: make(map[accounts.Address]int),
				codeReads:    make(map[accounts.Address]int),
			}
			ts := state.New(reader)
			defer ts.Close()
			ts.WithTxContext(1, 0)
			evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, config, Config{})
			prepareTx(evm, ts, caller)

			out, _, _, err := evm.Call(accounts.ZeroAddress, caller, input, mdgas.MdGas{Execution: 1_000_000}, uint256.Int{}, false)
			require.NoError(t, err)
			require.Equal(t, tc.success, out[31], "status")
			require.Zero(t, out[63], "return data size")
			require.Zero(t, reader.codeReads[signer], "code that is not delegation-sized is not read")
		})
	}
}

func TestResolveCallCodeDelegationToPrecompile(t *testing.T) {
	config := chain.AllProtocolChanges.Copy()
	config.BogotaTime = new(uint64)
	precompile := accounts.InternAddress(common.HexToAddress("0x01"))
	contract := accounts.InternAddress(common.HexToAddress("0x3000"))
	toPrecompile := accounts.InternAddress(common.HexToAddress("0x4000"))
	toContract := accounts.InternAddress(common.HexToAddress("0x5000"))
	contractCode := []byte{byte(STOP)}

	ts := state.New(state.NewNoopReader())
	t.Cleanup(ts.Close)
	// The precompile address also carries code, to show that following a
	// delegation to it disables dispatch rather than running that code.
	require.NoError(t, ts.SetCode(precompile, contractCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(contract, contractCode, tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(toPrecompile, types.AddressToDelegation(precompile), tracing.CodeChangeUnspecified))
	require.NoError(t, ts.SetCode(toContract, types.AddressToDelegation(contract), tracing.CodeChangeUnspecified))
	evm := NewEVM(evmtypes.BlockContext{}, evmtypes.TxContext{}, ts, config, Config{})

	code, err := evm.resolveCallCode(toPrecompile)
	require.NoError(t, err)
	require.Empty(t, code.Bytes)

	code, err = evm.resolveCallCode(toContract)
	require.NoError(t, err)
	require.Equal(t, contractCode, code.Bytes)
}
