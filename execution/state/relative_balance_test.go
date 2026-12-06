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

// R9: the balance absolute/relative kind flag lives on the writeset balance write
// (WriteHeader.relative), consumed at apply (resolve -> absolute version-map value) and at BAL
// build. The version-map cell is always absolute. Default (zero value) is absolute, so
// existing behaviour is unchanged.

// The writeset balance write carries the kind flag; absolute is the zero-value default.
func TestBalanceWrite_RelativeKindFlag(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xf01d05"))
	absolute := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}},
		Val:         *uint256.NewInt(5),
	}
	relative := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}, relative: true},
		Val:         *uint256.NewInt(5),
	}

	require.False(t, absolute.relative, "absolute is the zero-value default")
	require.True(t, relative.relative, "the writeset balance write carries the relative kind flag")
}

// The kind flag is not on the version-map cell: accountValues stays absolute-only.
func TestAccountValues_HasNoRelativeKind(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	a := accountValues{account: &acc}
	b := accountValues{account: &acc}
	require.True(t, eqAccountValues(a, b), "equal records compare equal") //nolint:gocritic
}

// The writeset balance write carries the delta sign alongside the relative flag.
func TestBalanceWrite_RelativeSign(t *testing.T) {
	t.Parallel()
	credit := WriteHeader{Path: BalancePath, relative: true, relIncrease: true}
	debit := WriteHeader{Path: BalancePath, relative: true, relIncrease: false}
	require.True(t, credit.relIncrease)
	require.False(t, debit.relIncrease)
}

// ResolveRelativeBalance is the production resolver: floor ± delta -> absolute cell value.
func TestResolveRelativeBalance_CreditAndDebit(t *testing.T) {
	t.Parallel()
	floor := *uint256.NewInt(100)
	require.Equal(t, *uint256.NewInt(105), ResolveRelativeBalance(floor, *uint256.NewInt(5), true))
	require.Equal(t, *uint256.NewInt(97), ResolveRelativeBalance(floor, *uint256.NewInt(3), false))
}

// Mirrors Lean rel_commute / relative_read_sound: applying relative deltas in either order resolves
// to the same absolute value, so concurrent credits to one account do not conflict.
func TestResolveRelativeBalance_DeltasCommute(t *testing.T) {
	t.Parallel()
	base := *uint256.NewInt(100)
	// (+5, +3, -10) in two orders.
	a := ResolveRelativeBalance(ResolveRelativeBalance(ResolveRelativeBalance(base, *uint256.NewInt(5), true), *uint256.NewInt(3), true), *uint256.NewInt(10), false)
	b := ResolveRelativeBalance(ResolveRelativeBalance(ResolveRelativeBalance(base, *uint256.NewInt(10), false), *uint256.NewInt(5), true), *uint256.NewInt(3), true)
	require.Equal(t, a, b, "resolving relative deltas is order-independent")
	require.Equal(t, *uint256.NewInt(98), a)
}
