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

package state

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// R9: the balance absolute/relative indicator lives in accountValues, next to the lifecycle
// facts. Default (zero value) is absolute, so existing behaviour is unchanged.

// eqAccountValues treats a change of the relative indicator as a real change, so the write-side
// no-bump dedup does not collapse an absolute and a relative record at one version.
func TestAccountValues_RelativeBalanceInEquality(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	absolute := accountValues{account: &acc}
	relative := accountValues{account: &acc, relativeBalance: true}

	require.False(t, eqAccountValues(absolute, relative), "absolute and relative records differ")
	require.True(t, eqAccountValues(relative, relative), "a record equals itself") //nolint:gocritic
	require.False(t, absolute.relativeBalance, "absolute is the zero-value default")
}

// A ValuesPath cell carries the indicator through a version-map write and read.
func TestAccountValues_RelativeBalanceRoundTrips(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xf01d05"))
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(9)
	vm := NewVersionMap(nil)

	ws := newWriteSet(&VersionedWrite[accountValues]{
		WriteHeader: WriteHeader{Address: x, Path: ValuesPath, Version: Version{TxIndex: 0}},
		Val:         accountValues{account: &acc, relativeBalance: true},
	})
	vm.FlushWrites(ws, false)
	vm.MarkWritesValidated(ws, nil)

	got, _, ok := readFloorRecord(vm, x, 1)
	require.True(t, ok)
	require.True(t, got.relativeBalance, "the ValuesPath cell carries the relative indicator")
}
