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
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

// EIP-8163 reserves EXTENSION (0xae) as a mnemonic but requires it to behave as
// INVALID on L1: it has no operation in any jump table, even with every fork active.
func TestExtensionOpcodeIsInvalid(t *testing.T) {
	ts := state.New(state.NewNoopReader())
	defer ts.Close()
	evm := NewEVM(gasTraceBlockContext(), evmtypes.TxContext{}, ts, chain.AllProtocolChanges, Config{})
	callee := accounts.InternAddress(common.Address{19: 0x30})
	require.NoError(t, ts.SetCode(callee, []byte{byte(EXTENSION)}, tracing.CodeChangeContractCreation))

	_, _, _, err := evm.Call(accounts.ZeroAddress, callee, nil, mdgas.MdGas{Execution: 100_000}, uint256.Int{}, false)
	var invalid *ErrInvalidOpCode
	require.ErrorAs(t, err, &invalid)
	require.True(t, invalid.Undefined())
	require.Equal(t, EXTENSION, invalid.opcode)
}
