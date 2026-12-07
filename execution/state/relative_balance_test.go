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

	"github.com/erigontech/erigon/execution/types/accounts"
)

// R9: how a balance write applies lives on the writeset balance write as a BalanceType
// (BalanceDebit -1 / BalanceAbsolute 0 / BalanceCredit +1) — a relative balance is just a
// balance whose write is folded, not set. It is resolved to the absolute version-map value at
// apply; the cell is always absolute. BalanceAbsolute is the zero-value default, so existing
// behaviour is unchanged.

// The relative balance kind lives on the account record (accountValues), not on the
// type-agnostic WriteHeader nor the balance cell: the record the reader consults for the
// original balance says how to interpret it. Absolute is the zero-value default.
func TestAccountValues_BalanceType(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	absolute := accountValues{account: &acc}
	credit := accountValues{account: &acc, balanceType: BalanceCredit}
	debit := accountValues{account: &acc, balanceType: BalanceDebit}

	require.Equal(t, BalanceAbsolute, absolute.balanceType, "absolute is the zero-value default")
	require.Equal(t, BalanceCredit, credit.balanceType)
	require.Equal(t, BalanceDebit, debit.balanceType)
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

// combineBalanceDelta nets signed relative deltas on one write-set entry (the sidecar-map
// replacement): same sign adds, opposite signs subtract toward the larger's sign.
func TestCombineBalanceDelta(t *testing.T) {
	t.Parallel()
	n := func(x uint64) uint256.Int { return *uint256.NewInt(x) }
	for _, tc := range []struct {
		name     string
		cur      BalanceType
		curVal   uint64
		bt       BalanceType
		amount   uint64
		wantType BalanceType
		wantVal  uint64
	}{
		{"credit+credit", BalanceCredit, 5, BalanceCredit, 3, BalanceCredit, 8},
		{"debit+debit", BalanceDebit, 5, BalanceDebit, 3, BalanceDebit, 8},
		{"credit-debit stays credit", BalanceCredit, 5, BalanceDebit, 3, BalanceCredit, 2},
		{"credit-debit crosses to debit", BalanceCredit, 3, BalanceDebit, 5, BalanceDebit, 2},
		{"debit-credit crosses to credit", BalanceDebit, 3, BalanceCredit, 5, BalanceCredit, 2},
		{"credit-debit nets zero keeps credit", BalanceCredit, 5, BalanceDebit, 5, BalanceCredit, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotType, gotVal := combineBalanceDelta(tc.cur, n(tc.curVal), tc.bt, n(tc.amount))
			require.Equal(t, tc.wantType, gotType)
			require.Equal(t, n(tc.wantVal), gotVal)
		})
	}
}

func flushRelDelta(vm *VersionMap, addr accounts.Address, ver Version, amount uint256.Int, bt BalanceType) {
	ws := &WriteSet{}
	vw := ws.newVWAccountValues()
	vw.WriteHeader = WriteHeader{Address: addr, Path: ValuesPath, Version: ver}
	acc := accounts.NewAccount()
	acc.Balance = amount
	vw.Val = accountValues{account: &acc, balanceType: bt}
	ws.SetAccountValues(addr, vw)
	vm.FlushWrites(ws, true)
}

// A relative balance change is an account-record write (delta in account.Balance, kind in
// balanceType). The version map sums the deltas strictly below the read point; the read path adds
// the original balance. Credits and debits are kept apart so the caller applies the underflow check.
func TestRelativeBalanceDelta_SumsBelowReadPoint(t *testing.T) {
	t.Parallel()
	addr := getAddress(20)
	vm := NewVersionMap(nil)
	flushRelDelta(vm, addr, Version{TxIndex: 1}, *uint256.NewInt(50), BalanceCredit)
	flushRelDelta(vm, addr, Version{TxIndex: 3}, *uint256.NewInt(30), BalanceCredit)
	flushRelDelta(vm, addr, Version{TxIndex: 5}, *uint256.NewInt(20), BalanceDebit)

	credit, debit, ok := vm.RelativeBalanceDelta(addr, 6)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(80), credit, "credits below tx6 sum (tx1+tx3)")
	require.Equal(t, *uint256.NewInt(20), debit, "debit below tx6 (tx5)")

	c2, d2, ok2 := vm.RelativeBalanceDelta(addr, 4)
	require.True(t, ok2)
	require.Equal(t, *uint256.NewInt(80), c2, "only deltas strictly below the read point")
	require.True(t, d2.IsZero(), "the tx5 debit is not below tx4")

	_, _, ok3 := vm.RelativeBalanceDelta(addr, 1)
	require.False(t, ok3, "nothing strictly below tx1")
}

// readBalance resolves relative account-record deltas onto the committed base (the original
// balance): readFloorRecord skips the relative records so acBalance yields the base, and the
// deltas are summed on top. This is the resolve-on-read fix — the credit is visible to the reader.
func TestReadBalance_ResolvesRelativeDeltasOntoCommittedBase(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xBA, 0x1a})
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(100)
	reader := &staticAccountReader{addr: addr, acc: &acc}
	ts, vm := newNoMaterializeTS(reader)
	defer ts.Close()

	flushRelDelta(vm, addr, Version{TxIndex: 1}, *uint256.NewInt(50), BalanceCredit)
	flushRelDelta(vm, addr, Version{TxIndex: 3}, *uint256.NewInt(30), BalanceCredit)
	flushRelDelta(vm, addr, Version{TxIndex: 4}, *uint256.NewInt(20), BalanceDebit)

	startNoMaterializeTx(ts, vm, 5)
	got, _, _, err := readBalance(ts, addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(160), got, "100 base + 50 + 30 credits − 20 debit")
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
