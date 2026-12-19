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
	"math/rand"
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

// avRecord builds an accountValues carrying a's fields; a non-nil (zero) address marks it present.
func avRecord(a *accounts.Account, bt BalanceType) accountValues {
	var av accountValues
	av.setAccount(accounts.ZeroAddress, a)
	av.balanceType = bt
	return av
}

func TestAccountValues_BalanceType(t *testing.T) {
	t.Parallel()
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	absolute := avRecord(&acc, BalanceAbsolute)
	credit := avRecord(&acc, BalanceCredit)
	debit := avRecord(&acc, BalanceDebit)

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
	vw.Val = avRecord(&acc, bt)
	ws.SetAccountValues(addr, vw)
	vm.FlushWrites(ws, true)
}

// flushAbsAccount flushes an absolute account record (the resolved tx-origin barrier a flip or
// in-order apply writes) carrying balance as the resolved value.
func flushAbsAccount(vm *VersionMap, addr accounts.Address, ver Version, balance uint256.Int) {
	ws := &WriteSet{}
	vw := ws.newVWAccountValues()
	vw.WriteHeader = WriteHeader{Address: addr, Path: ValuesPath, Version: ver}
	acc := accounts.NewAccount()
	acc.Balance = balance
	vw.Val = avRecord(&acc, BalanceAbsolute)
	ws.SetAccountValues(addr, vw)
	vm.FlushWrites(ws, true)
}

// An absolute account record is the resolved tx-origin barrier: it already incorporates every
// delta below it, so RelativeBalanceDelta must stop the descent there and sum only the raw deltas
// above it. Summing past the barrier would double-count the deltas it already folded in (and would
// be wrong after an absolute SetBalance/read barrier). The matching e.Balance cell the flip/apply
// writes at the same tx is the resolve base (see TestReadBalance_* for that coherence).
func TestRelativeBalanceDelta_StopsAtAbsoluteBarrier(t *testing.T) {
	t.Parallel()
	addr := getAddress(22)
	vm := NewVersionMap(nil)
	flushRelDelta(vm, addr, Version{TxIndex: 1}, *uint256.NewInt(50), BalanceCredit)
	flushAbsAccount(vm, addr, Version{TxIndex: 3}, *uint256.NewInt(200))
	flushRelDelta(vm, addr, Version{TxIndex: 5}, *uint256.NewInt(30), BalanceCredit)
	flushRelDelta(vm, addr, Version{TxIndex: 6}, *uint256.NewInt(20), BalanceDebit)

	credit, debit, dep, inFlight, ok := vm.RelativeBalanceDelta(addr, 7, -1)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(30), credit, "only the tx5 credit is above the tx3 barrier")
	require.Equal(t, *uint256.NewInt(20), debit, "only the tx6 debit is above the tx3 barrier")
	require.Equal(t, 6, dep, "the dependency is the highest contributing record (tx6)")
	require.False(t, inFlight)

	// Below the barrier the tx1 credit is still summed (no absolute cuts it off).
	cBelow, _, _, _, okBelow := vm.RelativeBalanceDelta(addr, 2, -1)
	require.True(t, okBelow)
	require.Equal(t, *uint256.NewInt(50), cBelow, "the tx1 credit is below tx2, no barrier under it")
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

	credit, debit, dep, inFlight, ok := vm.RelativeBalanceDelta(addr, 6, -1)
	require.True(t, ok)
	require.Equal(t, *uint256.NewInt(80), credit, "credits below tx6 sum (tx1+tx3)")
	require.Equal(t, *uint256.NewInt(20), debit, "debit below tx6 (tx5)")
	require.Equal(t, 5, dep, "the dependency is the highest contributing record (tx5)")
	require.False(t, inFlight, "Done records are not in flight")

	c2, d2, _, _, ok2 := vm.RelativeBalanceDelta(addr, 4, -1)
	require.True(t, ok2)
	require.Equal(t, *uint256.NewInt(80), c2, "only deltas strictly below the read point")
	require.True(t, d2.IsZero(), "the tx5 debit is not below tx4")

	_, _, _, _, ok3 := vm.RelativeBalanceDelta(addr, 1, -1)
	require.False(t, ok3, "nothing strictly below tx1")
}

// An in-flight (Estimate) delta record makes the resolve a dependency: the reader pauses on it like
// any in-flight read, rather than summing a speculative credit.
func TestRelativeBalanceDelta_PausesOnEstimate(t *testing.T) {
	t.Parallel()
	addr := getAddress(21)
	vm := NewVersionMap(nil)
	ws := &WriteSet{}
	vw := ws.newVWAccountValues()
	vw.WriteHeader = WriteHeader{Address: addr, Path: ValuesPath, Version: Version{TxIndex: 2}}
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(10)
	vw.Val = avRecord(&acc, BalanceCredit)
	ws.SetAccountValues(addr, vw)
	vm.FlushWrites(ws, false) // Estimate

	_, _, dep, inFlight, ok := vm.RelativeBalanceDelta(addr, 3, -1)
	require.True(t, ok)
	require.True(t, inFlight, "an Estimate delta record is in flight")
	require.Equal(t, 2, dep)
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

// TestRelativeResolve_VariedBlocks checks the resolve invariant across many generated blocks with
// varied content — a committed base, a random mix of credits and debits over 1..20 txs, read at
// every point — against a serial reference fold (base + Σ(credits<R) − Σ(debits<R)). This is the
// empirical counterpart to the Lean chain_eq_flat / foldl_step_allRelative theorems: the parallel
// resolve must equal the serial result for every read point of every block shape.
func TestRelativeResolve_VariedBlocks(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(42))
	for blk := range 80 {
		addr := getAddress(100 + blk)
		base := uint64(rng.Intn(5000))
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(base)
		reader := &staticAccountReader{addr: addr, acc: &acc}
		ts, vm := newNoMaterializeTS(reader)

		n := 1 + rng.Intn(20)
		type op struct {
			amt    uint64
			credit bool
		}
		ops := make([]op, n+1) // ops[v] is tx v's delta, v in 1..n
		running := base
		for v := 1; v <= n; v++ {
			credit := rng.Intn(2) == 0 || running == 0
			var amt uint64
			if credit {
				amt = uint64(rng.Intn(5000))
				running += amt
			} else {
				amt = uint64(rng.Intn(int(running) + 1)) // bounded so the serial balance stays ≥ 0
				running -= amt
			}
			ops[v] = op{amt, credit}
			bt := BalanceCredit
			if !credit {
				bt = BalanceDebit
			}
			flushRelDelta(vm, addr, Version{TxIndex: v}, *uint256.NewInt(amt), bt)
		}

		for r := 1; r <= n+1; r++ {
			want := base
			for v := 1; v < r; v++ {
				if ops[v].credit {
					want += ops[v].amt
				} else {
					want -= ops[v].amt
				}
			}
			startNoMaterializeTx(ts, vm, r)
			got, _, _, err := readBalance(ts, addr)
			require.NoError(t, err)
			require.Equalf(t, *uint256.NewInt(want), got, "block %d, read at tx %d", blk, r)
		}
		ts.Close()
	}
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
