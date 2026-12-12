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
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Characterization suite for the cell-store rule-bearing cluster (see cell_store_rules.md).
// Each test pins an observable OUTCOME (resolved value / read validity), not the mechanism, so
// the representation is free to change while these stay green. Tests note which rule they
// confirm or refine.

// R1 + R7: a pre-existing account's cell-less field read resolves to the baseline and stays
// valid while no cell appears below it; a lower-tx cell below the reader makes it stale. The
// baseline sits at origin, distinct from any in-block tx version, so version-only validation
// separates it from a cell read.
func TestR1_PreexistingFieldReadBindsBaseline_StaleOnCellBelow(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xbeef"))
	acc := accounts.NewAccount()
	acc.Nonce = 5
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
	vm := NewVersionMap(nil)

	ts := NewWithVersionMap(base, vm)
	ts.WithTxContext(1, 2)
	v, err := ts.GetNonce(x)
	require.NoError(t, err)
	require.Equal(t, uint64(5), v, "cell-less nonce read resolves to the baseline")
	reads := ts.Reads()
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, *reads, validateEqualVersion, false, ""),
		"a baseline read is valid while no cell appears below it")

	lower := newWriteSet(&VersionedWrite[uint64]{
		WriteHeader: WriteHeader{Address: x, Path: NoncePath, Version: Version{TxIndex: 1}},
		Val:         9,
	})
	vm.FlushWrites(lower, false)
	vm.MarkWritesValidated(lower, nil)
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, *reads, validateEqualVersion, false, ""),
		"a nonce cell appearing below invalidates the baseline read")
	ts.Close()

	ts2 := NewWithVersionMap(base, vm)
	defer ts2.Close()
	ts2.WithTxContext(1, 2)
	v2, err := ts2.GetNonce(x)
	require.NoError(t, err)
	require.Equal(t, uint64(9), v2, "a fresh read now resolves to the override cell")
}

// createSurvivingEOA runs tx 0 as a fresh EOA creation that receives a balance, so EIP-161 does
// not remove it. The creation writes the account record and balance but no nonce or incarnation
// cell (both are zero on a fresh create), so a later tx's nonce/incarnation read is cell-less.
func createSurvivingEOA(t *testing.T, vm *VersionMap, reader StateReader, x accounts.Address) *WriteSet {
	t.Helper()
	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 0)
	ts.SetVersion(1)
	require.NoError(t, ts.CreateAccount(x, false))
	require.NoError(t, ts.AddBalance(x, *uint256.NewInt(1000), tracing.BalanceChangeUnspecified))
	ts.EndTransaction()
	writes := finalizedWrites(t, ts, &chain.Rules{IsSpuriousDragon: true})
	vm.FlushWrites(writes, false)
	vm.MarkWritesValidated(writes, nil)
	return writes
}

// R6 + R1: a cell-less field (nonce, incarnation) of an in-block-created account that survives
// reads its fresh-create zero and validates — the same observable outcome as a genuinely-absent
// account's field read. The field was never written, so the account's existence does not change
// the value: fresh-create zero == origin-absent zero.
func TestR6_CreatedSurvivingAccountCellLessFieldReadsZeroAndValidates(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xc5ea01"))
	reader := &emptyReader{}
	vm := NewVersionMap(nil)
	createSurvivingEOA(t, vm, reader, x)

	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)

	n, err := ts.GetNonce(x)
	require.NoError(t, err)
	require.Equal(t, uint64(0), n, "a created account's cell-less nonce reads the fresh-create zero")
	inc, err := ts.GetIncarnation(x)
	require.NoError(t, err)
	require.Equal(t, uint64(0), inc, "a fresh EOA's cell-less incarnation reads zero")

	require.Equal(t, VersionValid, vm.ValidateReadSet(2, *ts.Reads(), validateEqualVersion, false, ""),
		"the cell-less field reads of a surviving created account validate")
}

// R6 + R4/R7: the dependency a created account's cell-less field read carries is on the field
// cell — a nonce cell written below the reader (between the creation and the read) supersedes the
// fresh-create zero and invalidates the earlier cell-less read.
func TestR6_CreatedAccountCellLessNonceInvalidatedByNonceCellBelow(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xc5ea02"))
	reader := &emptyReader{}
	vm := NewVersionMap(nil)
	createSurvivingEOA(t, vm, reader, x)

	ts := NewWithVersionMap(reader, vm)
	defer ts.Close()
	ts.WithTxContext(1, 2)
	n, err := ts.GetNonce(x)
	require.NoError(t, err)
	require.Equal(t, uint64(0), n)
	reads := ts.Reads()
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, *reads, validateEqualVersion, false, ""))

	below := newWriteSet(&VersionedWrite[uint64]{
		WriteHeader: WriteHeader{Address: x, Path: NoncePath, Version: Version{TxIndex: 1}},
		Val:         9,
	})
	vm.FlushWrites(below, false)
	vm.MarkWritesValidated(below, nil)

	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, *reads, validateEqualVersion, false, ""),
		"a nonce cell written below the reader invalidates the cell-less read")
}

// R4: a field read resolves to the override cell, while the account record keeps its baseline
// value — the two are distinct sources at distinct versions, not one shared value.
func TestResolutionCellOverridesRecord(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5eed"))
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	vm := NewVersionMap(nil)

	ts := NewWithVersionMap(base, vm)
	ts.WithTxContext(1, 1)
	ts.SetVersion(0)
	require.NoError(t, ts.CreateAccount(x, true))
	require.NoError(t, ts.SetNonce(x, 1, tracing.NonceChangeContractCreator))
	require.NoError(t, ts.SetCode(x, nil, tracing.CodeChangeContractCreation))
	require.NoError(t, ts.AddBalance(x, *uint256.NewInt(7), tracing.BalanceChangeUnspecified))
	writes, err := ts.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
	require.NoError(t, err)
	ts.Close()

	vm.FlushWrites(writes, false)
	vm.MarkWritesValidated(writes, nil)

	cellNonce, _, ok := vm.ReadNonce(x, 2)
	require.True(t, ok)
	require.Equal(t, uint64(1), cellNonce, "a nonce read resolves to the override cell")

	rec, _, ok := vm.ReadAccountValues(x, 2)
	require.True(t, ok)
	require.Equal(t, uint64(0), rec.Nonce, "the account record keeps its baseline nonce")
}
