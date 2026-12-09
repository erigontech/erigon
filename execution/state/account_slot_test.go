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
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type accountSlotRun struct {
	values []any
	reads  ReadSet
}

// runAccountSlot runs reads on a fresh account of tx 2 with the account slot on and off.
// Another address has a version-map entry, so the map is not on its empty fast path.
func runAccountSlot(t *testing.T, enabled bool, reads func(ts *TransactionState, vm *VersionMap, addr accounts.Address) []any) accountSlotRun {
	t.Helper()
	prev := accountSlot
	accountSlot = enabled
	t.Cleanup(func() { accountSlot = prev })

	addr := accounts.InternAddress(common.HexToAddress("0xa11ce"))
	reader := newAccountStateReader(addr)
	acc := reader.accounts[addr]
	acc.Nonce = 7
	acc.Incarnation = 3
	acc.CodeHash = accounts.InternCodeHash(common.HexToHash("0xc0de"))

	vm := NewVersionMap(nil)
	vm.WriteBalance(accounts.InternAddress(common.HexToAddress("0xb0b")), Version{TxIndex: 0}, *uint256.NewInt(1), true)
	ts := newAmsterdamIBS(reader, vm, 2)
	t.Cleanup(ts.Close)
	return accountSlotRun{values: reads(ts, vm, addr), reads: ts.Reads()}
}

func readAccountFields(t *testing.T, ts *TransactionState, addr accounts.Address) []any {
	t.Helper()
	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	codeHash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	incarnation, err := ts.GetIncarnation(addr)
	require.NoError(t, err)
	return []any{balance, nonce, codeHash, incarnation}
}

func requireSameAsSlowPath(t *testing.T, reads func(ts *TransactionState, vm *VersionMap, addr accounts.Address) []any) accountSlotRun {
	t.Helper()
	slow := runAccountSlot(t, false, reads)
	fast := runAccountSlot(t, true, reads)
	require.Equal(t, slow.values, fast.values)
	require.Equal(t, slow.reads, fast.reads)
	return fast
}

func TestAccountSlot_FieldReads(t *testing.T) {
	got := requireSameAsSlowPath(t, func(ts *TransactionState, _ *VersionMap, addr accounts.Address) []any {
		first := readAccountFields(t, ts, addr)
		return append(first, readAccountFields(t, ts, addr)...)
	})
	want := []any{*uint256.NewInt(100), uint64(7), accounts.InternCodeHash(common.HexToHash("0xc0de")), uint64(3)}
	require.Equal(t, append(want, want...), got.values)

	addr := accounts.InternAddress(common.HexToAddress("0xa11ce"))
	origin := ReadHeader{Source: MapRead, Version: Version{TxIndex: originIndex}, fromRecord: true}
	balance, ok := got.reads.GetBalance(addr)
	require.True(t, ok)
	require.Equal(t, origin, balance.ReadHeader)
	nonce, ok := got.reads.GetNonce(addr)
	require.True(t, ok)
	require.Equal(t, origin, nonce.ReadHeader)
	codeHash, ok := got.reads.GetCodeHash(addr)
	require.True(t, ok)
	require.Equal(t, origin, codeHash.ReadHeader)
	incarnation, ok := got.reads.GetIncarnation(addr)
	require.True(t, ok)
	require.Equal(t, origin, incarnation.ReadHeader)
}

// A lower tx flushes the account after the first read: later reads see its cells.
func TestAccountSlot_LowerTxFlushAfterFirstRead(t *testing.T) {
	got := requireSameAsSlowPath(t, func(ts *TransactionState, vm *VersionMap, addr accounts.Address) []any {
		balance, err := ts.GetBalance(addr)
		require.NoError(t, err)
		vm.WriteNonce(addr, Version{TxIndex: 1}, 8, true)
		vm.WriteIncarnation(addr, Version{TxIndex: 1}, 4, true)
		return append([]any{balance}, readAccountFields(t, ts, addr)...)
	})
	require.Equal(t, uint64(8), got.values[2])
	require.Equal(t, uint64(4), got.values[4])
	addr := accounts.InternAddress(common.HexToAddress("0xa11ce"))
	nonce, _ := got.reads.GetNonce(addr)
	require.Equal(t, ReadHeader{Source: MapRead, Version: Version{TxIndex: 1}}, nonce.ReadHeader)
}

func TestAccountSlot_OwnWritesAndIncarnationChange(t *testing.T) {
	got := requireSameAsSlowPath(t, func(ts *TransactionState, _ *VersionMap, addr accounts.Address) []any {
		_, err := ts.GetBalance(addr)
		require.NoError(t, err)
		require.NoError(t, ts.SetNonce(addr, 9, tracing.NonceChangeUnspecified))
		require.NoError(t, ts.SetIncarnation(addr, 5))
		require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(1), tracing.BalanceChangeUnspecified))
		return readAccountFields(t, ts, addr)
	})
	require.Equal(t, *uint256.NewInt(101), got.values[0])
	require.Equal(t, uint64(9), got.values[1])
	require.Equal(t, uint64(5), got.values[3])
}
