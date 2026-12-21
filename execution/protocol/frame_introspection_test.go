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
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm"
	"github.com/erigontech/erigon/execution/vm/program"
)

func TestFrameIntrospection(t *testing.T) {
	t.Parallel()
	txparam := vm.OpCode(0xb0)
	frameparam := vm.OpCode(0xb3)
	word := func(p *program.Program) []byte { return p.Push0().Op(vm.MSTORE).Return(0, 32).Bytes() }
	key, msg := common.HexToHash("0x1"), common.HexToHash("0x2")
	recorded := types.EncodeFrameClaim(key[:], msg[:])
	hasClaim := func(verifier any, claim []byte, length int) []byte {
		return word(program.New().Mstore(claim, 0).Push(length).Push0().Push(verifier).Op(vm.HASCLAIM))
	}
	zeroMessage := types.EncodeFrameClaim(key[:], make([]byte, 32))
	for name, test := range map[string]struct {
		code  []byte
		value uint256.Int
	}{
		"tx type":         {word(program.New().Push(0).Op(txparam)), *uint256.NewInt(6)},
		"nonce":           {word(program.New().Push(1).Op(txparam)), *uint256.NewInt(7)},
		"sender":          {word(program.New().Push(2).Op(txparam)), *uint256.NewInt(0x1000)},
		"priority fee":    {word(program.New().Push(3).Op(txparam)), *uint256.NewInt(1)},
		"max fee":         {word(program.New().Push(4).Op(txparam)), *uint256.NewInt(2)},
		"blobs":           {word(program.New().Push(7).Op(txparam)), *uint256.NewInt(1)},
		"frames":          {word(program.New().Push(9).Op(txparam)), *uint256.NewInt(2)},
		"current frame":   {word(program.New().Push(10).Op(txparam)), *uint256.NewInt(1)},
		"recorded claim":  {hasClaim(0x2000, recorded, len(recorded)), *uint256.NewInt(1)},
		"other verifier":  {hasClaim(0x2001, recorded, len(recorded)), uint256.Int{}},
		"wide verifier":   {hasClaim(common.HexToHash("0x010000000000000000000000000000000000002000"), recorded, len(recorded)), uint256.Int{}},
		"zero message":    {hasClaim(0x2000, zeroMessage, len(zeroMessage)), uint256.Int{}},
		"trailing byte":   {hasClaim(0x2000, recorded, len(recorded)+1), uint256.Int{}},
		"short length":    {hasClaim(0x2000, recorded, len(recorded)-1), uint256.Int{}},
		"state pool":      {word(program.New().Push(11).Op(txparam)), *uint256.NewInt(888)},
		"target":          {word(program.New().Push(0).Push(0).Op(frameparam)), *uint256.NewInt(0x1000)},
		"execution limit": {word(program.New().Push(1).Push(0).Op(frameparam)), *uint256.NewInt(55)},
		"mode":            {word(program.New().Push(2).Push(0).Op(frameparam)), *uint256.NewInt(2)},
		"flags":           {word(program.New().Push(3).Push(0).Op(frameparam)), *uint256.NewInt(1)},
		"data length":     {word(program.New().Push(4).Push(0).Op(frameparam)), *uint256.NewInt(2)},
		"status":          {word(program.New().Push(5).Push(0).Op(frameparam)), *uint256.NewInt(1)},
		"scope":           {word(program.New().Push(6).Push(0).Op(frameparam)), *uint256.NewInt(1)},
		"atomic":          {word(program.New().Push(7).Push(0).Op(frameparam)), uint256.Int{}},
		"value":           {word(program.New().Push(8).Push(0).Op(frameparam)), *uint256.NewInt(9)},
		"state limit":     {word(program.New().Push(9).Push(0).Op(frameparam)), *uint256.NewInt(66)},
		"execution used":  {word(program.New().Push(10).Push(0).Op(frameparam)), *uint256.NewInt(11)},
		"state used":      {word(program.New().Push(11).Push(0).Op(frameparam)), *uint256.NewInt(12)},
		"data load":       {word(program.New().Push(0).Push(0).Op(vm.OpCode(0xb1))), *new(uint256.Int).SetBytes(append([]byte{0xab, 0xcd}, make([]byte, 30)...))},
		"data copy":       {program.New().Push(0).Push(32).Push(1).Push0().Op(vm.OpCode(0xb2)).Return(0, 32).Bytes(), *new(uint256.Int).SetBytes(append([]byte{0xcd}, make([]byte, 31)...))},
	} {
		t.Run(name, func(t *testing.T) {
			evm, _ := introspectionEnv(t, test.code)
			got, _, err := evm.ExecuteTransactionFrame()
			require.NoError(t, err)
			want := test.value.Bytes32()
			require.Equal(t, want[:], got)
		})
	}
	t.Run("zero message selects the signing hash", func(t *testing.T) {
		evm, tx := introspectionEnv(t, hasClaim(0x2000, zeroMessage, len(zeroMessage)))
		claimKey, claimMsg := common.HexToHash("0x1"), tx.SigningHash(nil)
		evm.FrameContext.RecordClaim(types.NewFrameClaim(common.HexToAddress("0x2000"), claimKey[:], claimMsg[:]))
		got, _, err := evm.ExecuteTransactionFrame()
		require.NoError(t, err)
		want := uint256.NewInt(1).Bytes32()
		require.Equal(t, want[:], got)
	})
	t.Run("signing hash", func(t *testing.T) {
		evm, tx := introspectionEnv(t, word(program.New().Push(8).Op(txparam)))
		got, _, err := evm.ExecuteTransactionFrame()
		require.NoError(t, err)
		want := tx.SigningHash(nil)
		require.Equal(t, want[:], got)
	})
	for _, selector := range []int{5, 6, 12, 13, 14, 15, 16} {
		t.Run(fmt.Sprintf("undefined selector %d", selector), func(t *testing.T) {
			evm, _ := introspectionEnv(t, word(program.New().Push(selector).Op(txparam)))
			_, _, err := evm.ExecuteTransactionFrame()
			require.ErrorIs(t, err, vm.ErrFrameParameter)
		})
	}
}

func TestUndefinedFrameOpcodes(t *testing.T) {
	for _, opcode := range []vm.OpCode{0xb6, 0xb7} {
		t.Run(fmt.Sprintf("0x%02x", byte(opcode)), func(t *testing.T) {
			evm, _ := introspectionEnv(t, program.New().Push0().Push0().Push0().Push0().Op(opcode).Bytes())
			_, _, err := evm.ExecuteTransactionFrame()
			var invalidOpcode *vm.ErrInvalidOpCode
			require.ErrorAs(t, err, &invalidOpcode)
		})
	}
}

func TestHasClaimGas(t *testing.T) {
	for _, tc := range []struct {
		length uint64
		gas    uint64 // HASCLAIM alone
	}{
		{0, 3},
		{types.FrameClaimMinSize - 1, 3}, // no memory access
		{types.FrameClaimMaxSize + 1, 3},
		{types.FrameClaimMinSize, 3 + 3*3 + 3*3}, // three words, three words of memory
		{types.FrameClaimMaxSize, 3 + 3*5 + 3*5}, // five words, five words of memory
	} {
		evm, tx := introspectionEnv(t, program.New().Push(tc.length).Push0().Push0().Op(vm.HASCLAIM).Bytes())
		evm.TransactionState().AddAddressToAccessList(accounts.InternAddress(tx.SenderAddress))
		_, left, err := evm.ExecuteTransactionFrame()
		require.NoError(t, err)
		require.EqualValues(t, 100+3+2*2+tc.gas, tx.Frames[1].Limits.Execution-left, "length %d", tc.length)
	}
}

func introspectionEnv(t *testing.T, code []byte) (*vm.EVM, *types.FrameTransaction) {
	t.Helper()
	evm, tx := frameTestEnv(t)
	tx.Nonce = 7
	tx.Fees = types.FrameFees{TipCap: *uint256.NewInt(1), MaxFee: *uint256.NewInt(2)}
	tx.BlobVersionedHashes = []common.Hash{{1}}
	tx.Frames = []types.Frame{
		{Mode: types.FrameSender, Flags: 1, Value: *uint256.NewInt(9), Limits: mdgas.MdGas{Execution: 55, State: 66}, Data: []byte{0xab, 0xcd}},
		{Mode: types.FrameSender, Limits: mdgas.MdGas{Execution: 20_000, State: 888}},
	}
	ts := evm.TransactionState()
	require.NoError(t, ts.SetCode(accounts.InternAddress(tx.SenderAddress), code, tracing.CodeChangeUnspecified))
	evm.FrameContext = ts.NewFrameContext(tx, *uint256.NewInt(777))
	claimKey, claimMsg := common.HexToHash("0x1"), common.HexToHash("0x2")
	evm.FrameContext.RecordClaim(types.NewFrameClaim(common.HexToAddress("0x2000"), claimKey[:], claimMsg[:]))
	evm.FrameContext.Index = 1
	evm.FrameContext.Receipts[0] = types.FrameReceipt{Status: 1, GasUsed: mdgas.MdGas{Execution: 11, State: 12}}
	return evm, tx
}
