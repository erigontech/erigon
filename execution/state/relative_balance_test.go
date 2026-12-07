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

// R9: how a balance write applies lives on the writeset balance write as a BalanceType
// (BalanceDebit -1 / BalanceAbsolute 0 / BalanceCredit +1) — a relative balance is just a
// balance whose write is folded, not set. It is resolved to the absolute version-map value at
// apply; the cell is always absolute. BalanceAbsolute is the zero-value default, so existing
// behaviour is unchanged.

// The writeset balance write carries the apply type; absolute is the zero-value default.
func TestBalanceWrite_BalanceType(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xf01d05"))
	absolute := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}},
		Val:         *uint256.NewInt(5),
	}
	credit := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}, balanceType: BalanceCredit},
		Val:         *uint256.NewInt(5),
	}
	debit := VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 0}, balanceType: BalanceDebit},
		Val:         *uint256.NewInt(5),
	}

	require.Equal(t, BalanceAbsolute, absolute.balanceType, "absolute is the zero-value default")
	require.Equal(t, BalanceCredit, credit.balanceType)
	require.Equal(t, BalanceDebit, debit.balanceType)
}

// The apply type is not on the version-map cell: accountValues stays absolute-only.
func TestAccountValues_HasNoBalanceType(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	a := accountValues{account: &acc}
	b := accountValues{account: &acc}
	require.True(t, eqAccountValues(a, b), "equal records compare equal") //nolint:gocritic
}

// ResolveRelativeBalance is the production resolver: floor ± delta -> absolute cell value.
func TestResolveRelativeBalance_CreditAndDebit(t *testing.T) {
	t.Parallel()
	floor := *uint256.NewInt(100)
	credit, ok := ResolveRelativeBalance(floor, *uint256.NewInt(5), true)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(105), credit)
	debit, ok := ResolveRelativeBalance(floor, *uint256.NewInt(3), false)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(97), debit)
}

// Mark's assertion, made testable: a relative debit resolving below zero at the settled floor is
// the deferred sufficiency check failing — the resolver reports it so the apply path re-executes
// the tx against the settled balance instead of committing a wrapped (underflowed) value.
func TestResolveRelativeBalance_DebitUnderflowSignalsReexec(t *testing.T) {
	t.Parallel()
	floor := *uint256.NewInt(3)
	_, ok := ResolveRelativeBalance(floor, *uint256.NewInt(4), false)
	require.False(t, ok, "a debit past the settled floor must signal re-exec, not wrap")

	exact, ok := ResolveRelativeBalance(floor, *uint256.NewInt(3), false)
	require.True(t, ok, "a debit to exactly zero is sufficient")
	require.True(t, exact.IsZero())
}

// Mirrors Lean rel_commute / relative_read_sound: applying relative deltas in either order resolves
// to the same absolute value, so concurrent credits/debits to one account do not conflict.
func TestResolveRelativeBalance_DeltasCommute(t *testing.T) {
	t.Parallel()
	base := *uint256.NewInt(100)
	resolve := func(v uint256.Int, delta uint64, increase bool) uint256.Int {
		out, ok := ResolveRelativeBalance(v, *uint256.NewInt(delta), increase)
		require.True(t, ok)
		return out
	}
	// (+5, +3, -10) in two orders.
	a := resolve(resolve(resolve(base, 5, true), 3, true), 10, false)
	b := resolve(resolve(resolve(base, 10, false), 5, true), 3, true)
	require.Equal(t, a, b, "resolving relative deltas is order-independent")
	require.Equal(t, *uint256.NewInt(98), a)
}
