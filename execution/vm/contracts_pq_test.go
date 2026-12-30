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

package vm_test

import (
	"bytes"
	"crypto/rand"
	"testing"

	"github.com/cloudflare/circl/sign/mldsa/mldsa65"
	"github.com/cloudflare/circl/sign/slhdsa"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

const hookeTime = 1_800_000_000

type pqPrecompileCase struct {
	name                 string
	addr                 accounts.Address
	gas                  uint64
	inputSize            int
	publicKey, signature []byte
}

func pqPrecompileCases(t *testing.T, message []byte) []pqPrecompileCase {
	t.Helper()
	mlPublic, mlPrivate, err := mldsa65.GenerateKey(rand.Reader)
	require.NoError(t, err)
	mlSignature := make([]byte, mldsa65.SignatureSize)
	require.NoError(t, mldsa65.SignTo(mlPrivate, message, nil, false, mlSignature))

	slhPublic, slhPrivate, err := slhdsa.GenerateKey(rand.Reader, slhdsa.SHA2_128s)
	require.NoError(t, err)
	slhPublicBytes, err := slhPublic.MarshalBinary()
	require.NoError(t, err)
	slhSignature, err := slhdsa.SignDeterministic(&slhPrivate, slhdsa.NewMessage(message), nil)
	require.NoError(t, err)

	return []pqPrecompileCase{
		{"MLDSA65Verify", accounts.InternAddress(common.BytesToAddress([]byte{0x71})), 9_000, 5293, mlPublic.Bytes(), mlSignature},
		{"SLHDSASHA2128sVerify", accounts.InternAddress(common.BytesToAddress([]byte{0x72})), 30_000, 7920, slhPublicBytes, slhSignature},
	}
}

func newHookeEVM(t *testing.T, time uint64) *vm.EVM {
	t.Helper()
	cfg := &chain.Config{
		ChainID:               uint256.NewInt(97),
		HomesteadBlock:        common.NewUint64(0),
		TangerineWhistleBlock: common.NewUint64(0),
		SpuriousDragonBlock:   common.NewUint64(0),
		ByzantiumBlock:        common.NewUint64(0),
		ConstantinopleBlock:   common.NewUint64(0),
		PetersburgBlock:       common.NewUint64(0),
		IstanbulBlock:         common.NewUint64(0),
		BerlinBlock:           common.NewUint64(0),
		LondonBlock:           common.NewUint64(0),
		JennerTime:            common.NewUint64(hookeTime - 1000),
		HookeTime:             common.NewUint64(hookeTime),
		Parlia:                &chain.ParliaConfig{},
	}
	blockContext := evmtypes.BlockContext{
		CanTransfer: func(evmtypes.IntraBlockState, accounts.Address, uint256.Int) (bool, error) { return true, nil },
		Transfer: func(evmtypes.IntraBlockState, accounts.Address, accounts.Address, uint256.Int, bool, *chain.Rules) error {
			return nil
		},
		BlockNumber: 1,
		Time:        time,
	}
	ibs := state.New(state.NewNoopReader())
	t.Cleanup(ibs.Close)
	return vm.NewEVM(blockContext, evmtypes.TxContext{}, ibs, cfg, vm.Config{})
}

func TestPQPrecompilesBeforeHookeAreEmptyAccounts(t *testing.T) {
	evm := newHookeEVM(t, hookeTime-1)
	caller := accounts.InternAddress(common.Address{1})
	for _, tc := range pqPrecompileCases(t, crypto.Keccak256([]byte("hooke"))) {
		t.Run(tc.name, func(t *testing.T) {
			require.NotContains(t, vm.ActivePrecompiles(evm.ChainRules()), tc.addr)
			ret, gas, _, err := evm.StaticCall(caller, tc.addr, nil, mdgas.MdGas{Execution: tc.gas})
			require.NoError(t, err)
			require.Empty(t, ret)
			require.Equal(t, tc.gas, gas.Execution)
		})
	}
}

// A malformed input or a wrong signature returns 32 zero bytes and still costs
// the full gas; only running out of gas is an error.
func TestPQPrecompilesVerify(t *testing.T) {
	evm := newHookeEVM(t, hookeTime)
	caller := accounts.InternAddress(common.Address{1})
	message := crypto.Keccak256([]byte("hooke"))
	valid := make([]byte, 32)
	valid[31] = 1
	invalid := make([]byte, 32)

	for _, tc := range pqPrecompileCases(t, message) {
		t.Run(tc.name, func(t *testing.T) {
			require.Contains(t, vm.ActivePrecompiles(evm.ChainRules()), tc.addr)
			input := bytes.Join([][]byte{tc.publicKey, message, tc.signature}, nil)
			require.Len(t, input, tc.inputSize)

			ret, gas, _, err := evm.StaticCall(caller, tc.addr, input, mdgas.MdGas{Execution: tc.gas})
			require.NoError(t, err)
			require.Equal(t, valid, ret)
			require.Zero(t, gas.Execution)

			wrongMessage := bytes.Clone(input)
			wrongMessage[len(tc.publicKey)] ^= 1
			for name, in := range map[string][]byte{
				"empty":         nil,
				"short":         input[:len(input)-1],
				"long":          append(bytes.Clone(input), 0),
				"wrong message": wrongMessage,
			} {
				ret, gas, _, err := evm.StaticCall(caller, tc.addr, in, mdgas.MdGas{Execution: tc.gas})
				require.NoError(t, err, name)
				require.Equal(t, invalid, ret, name)
				require.Zero(t, gas.Execution, name)
			}

			_, gas, _, err = evm.StaticCall(caller, tc.addr, input, mdgas.MdGas{Execution: tc.gas - 1})
			require.ErrorIs(t, err, vm.ErrOutOfGas)
			require.Zero(t, gas.Execution)
		})
	}
}
