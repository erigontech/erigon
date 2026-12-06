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

package calltracer

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestEnterV2PreservesCallIndexes(t *testing.T) {
	from := accounts.ZeroAddress
	to := accounts.InternAddress(common.HexToAddress("0x1000"))
	gas := mdgas.MdGas{Execution: 100, State: 50}
	var calls int
	ct := NewCallTracer(&tracing.Hooks{OnEnterV2: func(_ int, _ byte, caller, target accounts.Address, _ bool, _ []byte, got mdgas.MdGas, _ uint256.Int, _ []byte) {
		calls++
		require.Equal(t, from, caller)
		require.Equal(t, to, target)
		require.Equal(t, gas, got)
	}})
	ct.Tracer().EmitEnter(0, 0xf1, from, to, false, nil, gas, uint256.Int{}, nil)
	require.Equal(t, 1, calls)
	require.Contains(t, ct.Froms(), from)
	require.Contains(t, ct.Tos(), to)
}

func TestEnterV2RecordsRepeatedPairAfterReset(t *testing.T) {
	from := accounts.InternAddress(common.HexToAddress("0x2000"))
	to := accounts.InternAddress(common.HexToAddress("0x1000"))
	other := accounts.InternAddress(common.HexToAddress("0x3000"))
	ct := NewCallTracer(nil)
	ct.OnEnterV2(from, to)
	ct.OnEnterV2(from, to)
	ct.OnEnterV2(to, other)
	ct.OnEnterV2(from, to)
	ct.OnEnterV2(other, from)
	require.Len(t, ct.Froms(), 3)
	require.Len(t, ct.Tos(), 3)
	ct.Reset()
	ct.OnEnterV2(to, other)
	ct.OnEnterV2(other, from) // the last pair before Reset
	require.Equal(t, map[accounts.Address]struct{}{to: {}, other: {}}, ct.Froms())
	require.Equal(t, map[accounts.Address]struct{}{other: {}, from: {}}, ct.Tos())
}

func TestEnterV2RecordsNilPairAfterFirstCall(t *testing.T) {
	from := accounts.InternAddress(common.HexToAddress("0x2000"))
	to := accounts.InternAddress(common.HexToAddress("0x1000"))
	ct := NewCallTracer(nil)
	ct.OnEnterV2(from, to)
	ct.OnEnterV2(accounts.NilAddress, accounts.NilAddress)
	require.Contains(t, ct.Froms(), accounts.NilAddress)
	require.Contains(t, ct.Tos(), accounts.NilAddress)
}
