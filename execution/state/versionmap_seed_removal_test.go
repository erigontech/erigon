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
	"errors"
	"fmt"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/btree"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// TestSeedEmptyRemovals pins the write-side artifact: stamping the EIP-161 removal into
// the BAL seed makes GetAccount read a touched-empty account as absent with no read-side
// rules, while respecting the committed base for untouched fields (a balance-only zeroing
// of an account whose base nonce is non-zero is NOT empty and must survive).
func TestSeedEmptyRemovals(t *testing.T) {
	t.Parallel()

	emptied := accounts.InternAddress(common.HexToAddress("0xe3111"))  // drained to empty
	survives := accounts.InternAddress(common.HexToAddress("0x5a71e")) // balance 0 but base nonce 5

	bal := types.BlockAccessList{
		{Address: emptied.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}},
		{Address: survives.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}},
	}

	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	emptiedBase := accounts.NewAccount() // nonce 0, EmptyCodeHash — becomes empty when balance is 0
	reader.accounts[emptied] = &emptiedBase
	survivesBase := accounts.NewAccount()
	survivesBase.Nonce = 5 // untouched by the BAL, keeps the account non-empty
	reader.accounts[survives] = &survivesBase

	vm := NewVersionMap(bal)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))

	// GetAccount reads the seeded removal deterministically — no SetRules.
	_, ok, _ := vm.View(1, reader).GetAccount(emptied)
	require.False(t, ok, "a touched account drained to empty is removed via the seeded self-destruct")

	acc, ok, _ := vm.View(1, reader).GetAccount(survives)
	require.True(t, ok, "a balance-zeroed account with a non-zero base nonce is NOT empty and survives")
	require.Equal(t, uint64(5), acc.Nonce)
}

// An account whose last BAL change sets a non-zero balance, nonce or code cannot be empty,
// and one with only storage changes runs code, so seeding needs no committed-base read for either.
func TestSeedEmptyRemovalsSkipsBaseReadForProvenNonEmpty(t *testing.T) {
	t.Parallel()
	addr := func(s string) accounts.Address { return accounts.InternAddress(common.HexToAddress(s)) }
	funded, nonced, coded, stored := addr("0xf1"), addr("0xf2"), addr("0xf3"), addr("0xf4")
	bal := types.BlockAccessList{
		{Address: funded.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(3)}, {Index: 2, Value: *uint256.NewInt(7)}}},
		{Address: nonced.Value(), NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}}},
		{Address: coded.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: []byte{0x60}}}},
		{Address: stored.Value(), StorageChanges: []types.SlotChanges{{Slot: accounts.InternKey(common.Hash{31: 1}), Changes: []*types.StorageChange{{Index: 1, Value: *uint256.NewInt(9)}}}}},
	}
	require.NoError(t, bal.Validate())
	reader := &countingAccountReader{}

	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	require.Zero(t, reader.reads)
}

// A non-zero value cleared by a later change does not prove the account non-empty: seeding
// reads the base and removes the account.
func TestSeedEmptyRemovalsReadsBaseWhenLastChangeClears(t *testing.T) {
	t.Parallel()
	addr := func(s string) accounts.Address { return accounts.InternAddress(common.HexToAddress(s)) }
	drained, renonced, uncoded := addr("0xc1"), addr("0xc2"), addr("0xc3")
	bal := types.BlockAccessList{
		{Address: drained.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(7)}, {Index: 2, Value: uint256.Int{}}}},
		{Address: renonced.Value(), NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}, {Index: 2, Value: 0}}},
		{Address: uncoded.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: []byte{0x60}}, {Index: 2}}},
	}
	reader := &countingAccountReader{}

	vm := NewVersionMap(bal)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	require.Equal(t, 3, reader.reads)
	for _, a := range []accounts.Address{drained, renonced, uncoded} {
		_, ok, _ := vm.View(2, reader).GetAccount(a)
		require.False(t, ok, a)
	}
}

// TestSeedAddresses pins the DB-free existence seed. The BAL carries no address record, so
// a block-created account (absent in the committed base) has only field cells; the address
// existence read consults the AddressPath (not the field cells), so unseeded it reads absent
// and the EIP-161 withhold path stamps a spurious removal. SeedAddresses marks existence
// straight from the BAL — no base reader — marking the AddressPath AccountFromBAL so the
// authoritative value still defers to the committed base.
func TestSeedAddresses(t *testing.T) {
	t.Parallel()

	created := accounts.InternAddress(common.HexToAddress("0xc0ffee")) // absent in base, created this block
	existing := accounts.InternAddress(common.HexToAddress("0xe5157")) // present in base, only touched

	bal := types.BlockAccessList{
		{
			Address:      created.Value(),
			NonceChanges: []*types.NonceChange{{Index: 3, Value: 1}},
			CodeChanges:  []*types.CodeChange{{Index: 3, Bytecode: []byte{0x60, 0x00}}},
		},
		{
			Address:        existing.Value(),
			BalanceChanges: []*types.BalanceChange{{Index: 2, Value: *uint256.NewInt(7)}},
		},
	}

	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	existingBase := accounts.NewAccount()
	existingBase.Nonce = 9
	reader.accounts[existing] = &existingBase // `created` is intentionally absent from the base

	vm := NewVersionMap(bal)

	// Before seeding the BAL leaves only field cells, so the created account's address
	// read is absent even though it exists — the bug SeedAddresses fixes.
	if _, _, ok := vm.ReadAddress(created, 5); ok {
		t.Fatal("precondition: a BAL-created account's address read should be absent before SeedAddresses")
	}

	vm.SeedAddresses() // no base reader: existence comes from the BAL alone

	if _, _, ok := vm.ReadAddress(created, 5); !ok {
		t.Fatal("SeedAddresses marks a BAL-created account present with no base lookup")
	}
	if _, _, ok := vm.ReadAddress(existing, 5); !ok {
		t.Fatal("a touched base-present account also reads present")
	}

	// The marker is AccountFromBAL, so the authoritative value defers to the base: a
	// base-present account keeps its untouched base nonce, not the seed's zeroed marker.
	ex := NewVersionedAccountView(existing, 6, vm, reader).Account()
	require.NotNil(t, ex)
	require.Equal(t, uint64(9), ex.Nonce, "a base-present account's untouched nonce resolves from the base")

	cr := NewVersionedAccountView(created, 6, vm, reader).Account()
	require.NotNil(t, cr)
	require.Equal(t, uint64(1), cr.Nonce, "a created account composes from its field cells")
}

// TestSeedAddressesDoesNotLeakLaterCode pins the CREATE2-onto-funded fix: an account funded
// (balance) at an early tx and given code at a later tx must, before the deploying tx,
// compose with empty code. Seeding existence must not drag the later CodeHash into earlier
// reads — the collision that made the proposer and validator disagree.
func TestSeedAddressesDoesNotLeakLaterCode(t *testing.T) {
	t.Parallel()

	proxy := accounts.InternAddress(common.HexToAddress("0xc0ffee")) // funded early, CREATE2'd later

	bal := types.BlockAccessList{
		{
			Address:        proxy.Value(),
			BalanceChanges: []*types.BalanceChange{{Index: 2, Value: *uint256.NewInt(256_000)}},
			NonceChanges:   []*types.NonceChange{{Index: 5, Value: 1}},
			CodeChanges:    []*types.CodeChange{{Index: 5, Bytecode: []byte{0x60, 0x00}}},
		},
	}

	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}} // proxy absent in base

	vm := NewVersionMap(bal)
	vm.SeedAddresses()

	// Compose after funding (BAL index 2 → TxIndex 1) but before the code deploy (index 5
	// → TxIndex 4): the funded, still-codeless account the CREATE2 collision check must see.
	acc := NewVersionedAccountView(proxy, 3, vm, reader).Account()
	require.NotNil(t, acc, "the funded proxy exists before the deploying tx")
	require.Equal(t, *uint256.NewInt(256_000), acc.Balance)
	require.Equal(t, accounts.EmptyCodeHash, acc.CodeHash, "reads before the deploy must not see the later CREATE2 code")
}

func TestAuthoritativeAddressWriteDropsBALSource(t *testing.T) {
	t.Parallel()

	a := accounts.InternAddress(common.HexToAddress("0xacc5"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance = *uint256.NewInt(100)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{a: &baseAcc}}
	written := accounts.NewAccount()
	written.Nonce = 9
	written.Balance = *uint256.NewInt(7)
	marker := written

	flushOverMarker := func(vm *VersionMap, complete bool) *VersionMap {
		vm.WriteAddressExists(a, Version{TxIndex: 0}, &marker)
		ws := &WriteSet{}
		ws.SetAddress(a, &VersionedWrite[*accounts.Account]{WriteHeader: WriteHeader{Address: a, Path: AddressPath, Version: Version{TxIndex: 0}}, Val: &written})
		vm.FlushWrites(ws, complete)
		return vm
	}
	other := accounts.InternAddress(common.HexToAddress("0x07e5"))
	cases := map[string]func() *VersionMap{
		"pooled marker cell": func() *VersionMap {
			prev := NewVersionMap(nil)
			prev.WriteAddressExists(a, Version{TxIndex: 0}, &marker)
			prev.Delete(a, AddressPath, accounts.NilKey, 0, false)
			vm := NewVersionMap(nil)
			vm.WriteAddress(a, Version{TxIndex: 0}, &written, true)
			return vm
		},
		"marker at the same txIdx": func() *VersionMap {
			vm := NewVersionMap(nil)
			vm.WriteAddressExists(a, Version{TxIndex: 0}, &marker)
			vm.WriteAddress(a, Version{TxIndex: 0}, &written, true)
			return vm
		},
		"equal-value flush over a marker": func() *VersionMap {
			return flushOverMarker(NewVersionMap(nil), true)
		},
		"equal-value estimate flush over a marker on a BAL block": func() *VersionMap {
			bal := types.BlockAccessList{{Address: other.Value(), NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}}}}
			return flushOverMarker(NewVersionMap(bal), false)
		},
	}
	for name, build := range cases {
		t.Run(name, func(t *testing.T) {
			got, ok, _ := build().View(1, reader).GetAccount(a)
			require.True(t, ok)
			require.Equal(t, uint64(9), got.Nonce)
			require.Equal(t, *uint256.NewInt(7), got.Balance)
		})
	}
}

// TestEstimateFlushReplacesBALAddressMarker pins that the creating tx's in-flight flush may
// replace its Done existence marker with an Estimate (the marker value is a placeholder),
// and that its complete flush then publishes the tx value as Done.
func TestEstimateFlushReplacesBALAddressMarker(t *testing.T) {
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })

	a := accounts.InternAddress(common.HexToAddress("0xacc5"))
	other := accounts.InternAddress(common.HexToAddress("0x07e5"))
	marker := accounts.NewAccount()
	marker.Balance = *uint256.NewInt(7)
	inFlight := accounts.NewAccount()

	vm := NewVersionMap(types.BlockAccessList{{Address: other.Value(), NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}}}})
	vm.WriteAddressExists(a, Version{TxIndex: 0}, &marker)
	ws := &WriteSet{}
	ws.SetAddress(a, &VersionedWrite[*accounts.Account]{WriteHeader: WriteHeader{Address: a, Path: AddressPath, Version: Version{TxIndex: 0}}, Val: &inFlight})

	vm.FlushWrites(ws, false)
	_, res, ok := vm.ReadAddress(a, 1)
	require.True(t, ok)
	require.Equal(t, MVReadResultDependency, res.Status())

	vm.FlushWrites(ws, true)
	got, res, ok := vm.ReadAddress(a, 1)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, inFlight.Balance, got.Balance)
}

// TestEstimateFlushKeepsBALSeededCode pins that the deploying tx's in-flight flush of the
// code its BAL entry already seeded leaves the seeded Done code cells in place.
func TestEstimateFlushKeepsBALSeededCode(t *testing.T) {
	prevAssert := dbg.AssertEnabled
	dbg.AssertEnabled = true
	t.Cleanup(func() { dbg.AssertEnabled = prevAssert })

	a := accounts.InternAddress(common.HexToAddress("0xc0de"))
	bytecode := []byte{0x60, 0x00}
	vm := NewVersionMap(types.BlockAccessList{{Address: a.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: bytecode}}}})
	code := accounts.NewCode(bytecode)
	v := Version{TxIndex: 0}
	ws := &WriteSet{}
	ws.SetCode(a, &VersionedWrite[accounts.Code]{WriteHeader: WriteHeader{Address: a, Path: CodePath, Version: v}, Val: code})
	ws.SetCodeSize(a, &VersionedWrite[int]{WriteHeader: WriteHeader{Address: a, Path: CodeSizePath, Version: v}, Val: code.Len()})

	vm.FlushWrites(ws, false)
	got, res, ok := vm.ReadCode(a, 1)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, code.Hash, got.Hash)
	size, res, ok := vm.ReadCodeSize(a, 1)
	require.True(t, ok)
	require.Equal(t, MVReadResultDone, res.Status())
	require.Equal(t, len(bytecode), size)
}

func TestBALMarkedAccountReadsCommittedBaseOncePerBlock(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xba5e"))
	acc := accounts.NewAccount()
	acc.Nonce = 1
	acc.Balance = *uint256.NewInt(100)
	reader := &countingAccountReader{staticAccountReader: staticAccountReader{addr: a, acc: &acc}}
	bal := types.BlockAccessList{{Address: a.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(50)}}}}
	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	for txIndex := 1; txIndex <= 5; txIndex++ {
		startNoMaterializeTx(ibs, vm, txIndex)
		_, err := ibs.GetCodeHash(a)
		require.NoError(t, err)
		exists, err := ibs.Exist(a)
		require.NoError(t, err)
		require.True(t, exists)
		ibs.PublishOrigins()
	}
	require.Equal(t, 1, reader.reads)
}

func TestSeedEmptyRemovals_BaseReadErrorFails(t *testing.T) {
	t.Parallel()

	addr := accounts.InternAddress([20]byte{0xe2})
	bal := types.BlockAccessList{{Address: addr.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	vm := NewVersionMap(bal)
	boom := errors.New("boom")
	require.ErrorIs(t, vm.SeedEmptyRemovals(true, false, &failingBaseReader{err: boom}), boom)
}

// A drained account reads as absent until a refund or re-creation makes it
// visible again. Only the refund supplies an explicit balance.
func TestSeedEmptyRemovals_DrainThenRefund(t *testing.T) {
	t.Parallel()

	recreated := accounts.InternAddress(common.HexToAddress("0xd7a1"))
	refunded := accounts.InternAddress(common.HexToAddress("0xd7a2"))
	bal := types.BlockAccessList{
		{
			Address:        recreated.Value(),
			BalanceChanges: []*types.BalanceChange{{Index: 1}},
			NonceChanges:   []*types.NonceChange{{Index: 2, Value: 1}},
			CodeChanges: []*types.CodeChange{
				{Index: 0, Bytecode: []byte{0x00}},
				{Index: 1},
				{Index: 2, Bytecode: []byte{0x60, 0x00}},
			},
		},
		{Address: refunded.Value(), BalanceChanges: []*types.BalanceChange{
			{Index: 1},
			{Index: 2, Value: *uint256.NewInt(7)},
		}},
	}
	require.NoError(t, bal.Validate())
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	for _, addr := range []accounts.Address{refunded, recreated} {
		base := accounts.NewAccount()
		base.Balance = *uint256.NewInt(5)
		reader.accounts[addr] = &base
	}

	vm := NewVersionMap(bal)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))

	_, ok, _ := vm.View(1, reader).GetAccount(refunded)
	require.False(t, ok, "drained to empty at index 1: absent before the re-fund")
	acc, ok, _ := vm.View(2, reader).GetAccount(refunded)
	require.True(t, ok, "funded again at index 2: present at block end")
	require.Equal(t, *uint256.NewInt(7), acc.Balance)

	_, ok, _ = vm.View(1, reader).GetAccount(recreated)
	require.False(t, ok, "drained to empty at index 1")
	acc, ok, _ = vm.View(2, reader).GetAccount(recreated)
	require.True(t, ok, "re-created at index 2: present at block end")
	require.Equal(t, uint64(1), acc.Nonce)
	requireZeroBalanceSeed(t, vm.load(recreated).Balance, 2-1)
}

func TestSeedEmptyRemovalsRevivalIndexes(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xd7a3"))
	other := accounts.InternAddress(common.HexToAddress("0xd7a4"))
	bal := types.BlockAccessList{{
		Address: addr.Value(),
		BalanceChanges: []*types.BalanceChange{
			{Index: 0},
			{Index: 4, Value: *uint256.NewInt(7)},
			{Index: 6},
			{Index: 9, Value: *uint256.NewInt(5)},
			{Index: 11},
		},
		StorageChanges: []types.SlotChanges{
			{Slot: accounts.InternKey(common.Hash{31: 1}), Changes: []*types.StorageChange{{Index: 3}, {Index: 9}}},
			{Slot: accounts.InternKey(common.Hash{31: 2}), Changes: []*types.StorageChange{{Index: 2}, {Index: 10}}},
		},
		NonceChanges: []*types.NonceChange{{Index: 13, Value: 1}},
		CodeChanges:  []*types.CodeChange{{Index: 13, Bytecode: []byte{0x00}}},
	}, {
		Address: other.Value(),
		BalanceChanges: []*types.BalanceChange{
			{Index: 2},
			{Index: 4, Value: *uint256.NewInt(3)},
			{Index: 6},
			{Index: 8, Value: *uint256.NewInt(1)},
			{Index: 11},
			{Index: 13, Value: *uint256.NewInt(2)},
		},
		NonceChanges: []*types.NonceChange{{Index: 2, Value: 1}, {Index: 6, Value: 0}},
		StorageChanges: []types.SlotChanges{{
			Slot:    accounts.InternKey(common.Hash{31: 1}),
			Changes: []*types.StorageChange{{Index: 5, Value: *uint256.NewInt(1)}, {Index: 7, Value: *uint256.NewInt(2)}},
		}},
	}}
	require.NoError(t, bal.Validate())
	vm := NewVersionMap(bal)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, &emptyReader{}))

	balances := vm.load(addr).Balance
	require.Equal(t, 7, balances.Len())
	for _, index := range []int{0, 6, 11} {
		cell := requireDoneCell(t, balances, index-1, 0)
		require.Equal(t, ValueDeleted, cell.valStatus)
	}
	for _, index := range []int{2, 13} {
		requireZeroBalanceSeed(t, balances, index-1)
	}
	shared := requireDoneCell(t, balances, 9-1, 0)
	require.Equal(t, *uint256.NewInt(5), shared.Value)

	otherBalances := vm.load(other).Balance
	require.Equal(t, ValueChanged, requireDoneCell(t, otherBalances, 2-1, 0).valStatus, "nonzero nonce keeps the account alive")
	require.Equal(t, ValueDeleted, requireDoneCell(t, otherBalances, 6-1, 0).valStatus)
	requireZeroBalanceSeed(t, otherBalances, 7-1)
	require.Equal(t, *uint256.NewInt(1), requireDoneCell(t, otherBalances, 8-1, 0).Value)
}

func seedRemovalsForFundedAccount(t *testing.T, changes types.AccountChanges) (*VersionMap, accounts.Address) {
	t.Helper()
	addr := accounts.InternAddress(common.HexToAddress("0xd7b1"))
	changes.Address = addr.Value()
	bal := types.BlockAccessList{changes}
	require.NoError(t, bal.Validate())
	vm := NewVersionMap(bal)
	require.NoError(t, vm.SeedEmptyRemovals(true, false, newAccountStateReader(addr)))
	return vm, addr
}

func TestSeedEmptyRemovalsRevivalByOneField(t *testing.T) {
	t.Parallel()
	for name, changes := range map[string]types.AccountChanges{
		"nonce": {NonceChanges: []*types.NonceChange{{Index: 2, Value: 1}}},
		"code":  {CodeChanges: []*types.CodeChange{{Index: 2, Bytecode: []byte{0x00}}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			changes.BalanceChanges = []*types.BalanceChange{{Index: 1}}
			vm, addr := seedRemovalsForFundedAccount(t, changes)
			balances := vm.load(addr).Balance
			require.Equal(t, ValueDeleted, requireDoneCell(t, balances, 0, 0).valStatus)
			requireZeroBalanceSeed(t, balances, 1)
		})
	}
}

func TestSeedEmptyRemovalsWriteAtRemovalIndex(t *testing.T) {
	t.Parallel()
	vm, addr := seedRemovalsForFundedAccount(t, types.AccountChanges{
		BalanceChanges: []*types.BalanceChange{{Index: 1}, {Index: 3}, {Index: 5, Value: *uint256.NewInt(7)}},
		StorageChanges: []types.SlotChanges{{
			Slot: accounts.InternKey(common.Hash{31: 1}),
			Changes: []*types.StorageChange{
				{Index: 1, Value: *uint256.NewInt(1)}, {Index: 3}, {Index: 5, Value: *uint256.NewInt(2)},
			},
		}},
	})
	balances := vm.load(addr).Balance
	require.Equal(t, 3, balances.Len())
	require.Equal(t, ValueDeleted, requireDoneCell(t, balances, 0, 0).valStatus)
	require.Equal(t, ValueDeleted, requireDoneCell(t, balances, 2, 0).valStatus)
	require.Equal(t, *uint256.NewInt(7), requireDoneCell(t, balances, 4, 0).Value)
}

func TestSeedEmptyRemovalsFinalStorageWrite(t *testing.T) {
	t.Parallel()
	vm, addr := seedRemovalsForFundedAccount(t, types.AccountChanges{
		BalanceChanges: []*types.BalanceChange{{Index: 1}},
		StorageChanges: []types.SlotChanges{{
			Slot:    accounts.InternKey(common.Hash{31: 1}),
			Changes: []*types.StorageChange{{Index: 2, Value: *uint256.NewInt(1)}},
		}},
	})
	require.Equal(t, map[derivedRemovalKey]struct{}{{addr, 0}: {}, {addr, 1}: {}}, vm.derivedRemovals)
	balances := vm.load(addr).Balance
	require.Equal(t, ValueDeleted, requireDoneCell(t, balances, 0, 0).valStatus)
	require.Equal(t, ValueDeleted, requireDoneCell(t, balances, 1, 0).valStatus)
}

type countedBALChange struct {
	index uint32
	reads *int
}

func (c countedBALChange) GetIndex() uint32 {
	(*c.reads)++
	return c.index
}

func TestRecordBALRevivalsSkipsUnrelatedChanges(t *testing.T) {
	t.Parallel()
	var reads int
	changes := make([]countedBALChange, 256)
	for i := range changes {
		changes[i] = countedBALChange{index: uint32(2 * i), reads: &reads}
	}
	removals := []balRemoval{{index: 7, nextWriteIndex: 8}, {index: 127, nextWriteIndex: 130}}
	recordBALRevivals(removals, changes)
	require.False(t, removals[0].seedZeroBalance)
	require.True(t, removals[1].seedZeroBalance)
	require.Equal(t, uint32(128), removals[1].nextWriteIndex)
	require.Less(t, reads, 32, "a linear scan would read 65 changes to reach index 128")
}

func TestHasAmbiguousBaseAccount(t *testing.T) {
	t.Parallel()
	addr := func(s string) accounts.Address { return accounts.InternAddress(common.HexToAddress(s)) }
	empty, absent, funded, storageHolder, contract := addr("0xe1"), addr("0xa1"), addr("0xf1"), addr("0x51"), addr("0xc1")
	emptyAcc, systemAcc, fundedAcc := accounts.NewAccount(), accounts.NewAccount(), accounts.NewAccount()
	fundedAcc.Balance = *uint256.NewInt(1)
	storageHolderAcc := fundedAcc
	storageHolderAcc.Incarnation = FirstContractIncarnation
	contractAcc := storageHolderAcc
	contractAcc.CodeHash = accounts.InternCodeHash(common.HexToHash("0xc0de"))
	codeless := addr("0xec")
	codelessAcc := storageHolderAcc
	codelessAcc.Nonce = 1
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{
		empty: &emptyAcc, params.SystemAddress: &systemAcc, funded: &fundedAcc, storageHolder: &storageHolderAcc, contract: &contractAcc, codeless: &codelessAcc,
	}}
	listed := func(a accounts.Address) types.AccountChanges { return types.AccountChanges{Address: a.Value()} }
	changed := listed(empty)
	changed.BalanceChanges = []*types.BalanceChange{{Index: 2, Value: *uint256.NewInt(1)}}
	for _, tc := range []struct {
		name         string
		eip161, aura bool
		bal          types.BlockAccessList
		want         bool
	}{
		{"empty", true, false, types.BlockAccessList{listed(empty)}, true},
		{"empty with a change", true, false, types.BlockAccessList{changed}, true},
		{"absent and funded", true, false, types.BlockAccessList{listed(absent), listed(funded)}, false},
		{"before EIP-161", false, false, types.BlockAccessList{listed(empty)}, false},
		{"Aura system address", true, true, types.BlockAccessList{listed(params.SystemAddress)}, false},
		{"system address", true, false, types.BlockAccessList{listed(params.SystemAddress)}, true},
		{"no nonce and no code with a contract incarnation", true, false, types.BlockAccessList{listed(storageHolder)}, true},
		{"contract with no nonce", true, false, types.BlockAccessList{listed(contract)}, false},
		{"before EIP-161, no nonce and no code with a contract incarnation", false, false, types.BlockAccessList{listed(storageHolder)}, true},
		{"a nonce and no code with a contract incarnation", true, false, types.BlockAccessList{listed(codeless)}, false},
	} {
		got, err := NewVersionMap(tc.bal).HasAmbiguousBaseAccount(tc.eip161, tc.aura, reader)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, tc.name)
	}
}

// A BAL existence marker at the index that drains the account is not a revival.
func TestSeededRemovalAtMarkerIndexStaysAbsent(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance = *uint256.NewInt(5)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &baseAcc}}
	bal := types.BlockAccessList{{Address: x.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}}
	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))

	lc, _, _, _ := vm.AccountLifecycleAt(x, 1)
	require.Equal(t, LifecycleAbsent, lc)
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 1)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	require.False(t, exists)
}

// seededRemovalOfPrefundedAccount returns a version map seeded with the access list of a block in
// which tx 0 creates and destroys the prefunded x and tx 1 re-creates it.
func seededRemovalOfPrefundedAccount(t *testing.T) (accounts.Address, *accountStateReader, *VersionMap) {
	t.Helper()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance = *uint256.NewInt(5)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &baseAcc}}
	vm := NewVersionMap(types.BlockAccessList{{
		Address:        x.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}},
		NonceChanges:   []*types.NonceChange{{Index: 2, Value: 1}},
		CodeChanges:    []*types.CodeChange{{Index: 2, Bytecode: []byte{0x00}}},
	}})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	return x, reader, vm
}

// redestruct puts the seeded destruct of x at txIdx back in flight, as the runs of the destroying
// tx can: the first run keeps the seed, the second drops the destruct (the flush deletes its
// cell), and the third writes it again.
func redestruct(vm *VersionMap, x accounts.Address, txIdx int) *WriteSet {
	var removal *WriteSet
	for _, inc := range []Incarnation{0, 2} {
		if inc > 0 {
			vm.Delete(x, SelfDestructPath, accounts.NilKey, txIdx, false)
		}
		removal = &WriteSet{}
		removal.SetContractRemoval(x, Version{TxIndex: txIdx, Incarnation: inc})
		vm.FlushWrites(removal, false)
	}
	return removal
}

// The destroying tx's in-flight flush of the removal the access list seeded keeps the seed
// Done, so a later tx that reads the account does not wait for the destroying tx.
func TestInFlightFlushOfTheSeededRemovalKeepsItDone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		remove func(*WriteSet, accounts.Address, Version)
	}{
		{"contract removal", (*WriteSet).SetContractRemoval},
		{"empty removal", (*WriteSet).SetEmptyRemoval},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			x, reader, vm := seededRemovalOfPrefundedAccount(t)
			removal := &WriteSet{}
			tc.remove(removal, x, Version{TxIndex: 0, Incarnation: 1})
			vm.FlushWrites(removal, false)
			_, res, _ := vm.ReadSelfDestruct(x, 1)
			require.Equal(t, MVReadResultDone, res.Status())
			_, res, _ = vm.ReadBalance(x, 1)
			require.Equal(t, MVReadResultDone, res.Status())

			ibs := NewWithVersionMap(reader, vm)
			defer ibs.Close()
			ibs.SetTxContext(1, 1)
			exists, err := ibs.Exist(x)
			require.NoError(t, err)
			require.False(t, ibs.HadInvalidRead(), "tx 1 waits for tx %d", ibs.DepTxIndex())
			require.False(t, exists)

			vm.MarkWritesValidated(removal, nil)
			vm.MarkWritesComplete(removal)
			require.Equal(t, VersionValid, validateReads(vm, ibs, 1))
		})
	}
}

// Only a seeded destruct keeps its version: the same destruct over a validated one that an
// earlier run of the tx left is a new version.
func TestReflushedDestructOfAnEarlierRunTakesTheNewVersion(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	other := accounts.InternAddress(common.HexToAddress("0x07e5"))
	vm := NewVersionMap(types.BlockAccessList{{Address: other.Value(), NonceChanges: []*types.NonceChange{{Index: 1, Value: 1}}}})
	run0 := &WriteSet{}
	run0.SetEmptyRemoval(x, Version{TxIndex: 0})
	vm.FlushWrites(run0, false)
	vm.MarkWritesValidated(run0, nil)

	run1 := &WriteSet{}
	run1.SetEmptyRemoval(x, Version{TxIndex: 0, Incarnation: 1})
	vm.FlushWrites(run1, false)
	vm.MarkWritesComplete(run1)
	_, res, _ := vm.ReadSelfDestruct(x, 1)
	require.Equal(t, Incarnation(1), res.Incarnation())
}

// Tx 0 creates and destroys the prefunded x, tx 1 re-creates it. Tx 1 reads x while the
// removal is still the seeded Done cell, and the destruct goes back in flight before tx 1 asks
// for the account: x must stay absent, so the re-creation pays for a new account. Validation
// rejects the attempt, as the seed it read is replaced.
func TestDestructObservedBeforeItsInFlightFlushKeepsTheAccountAbsent(t *testing.T) {
	t.Parallel()
	x, reader, vm := seededRemovalOfPrefundedAccount(t)
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 1)
	balance, err := ibs.GetBalance(x)
	require.NoError(t, err)
	require.True(t, balance.IsZero())

	removal := redestruct(vm, x, 0)

	empty, err := ibs.Empty(x)
	require.NoError(t, err)
	require.True(t, empty)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	require.False(t, exists)

	vm.MarkWritesValidated(removal, nil)
	require.Equal(t, VersionInvalid, validateReads(vm, ibs, 1))
}

// Tx 1 reads x as absent while the seeded destruct of tx 0 holds. The read is anchored on that
// destruct, so it is invalid once the destruct is withdrawn or replaced, also when it is the
// only read: the existence marker the access list seeded at the same version records an
// account that exists.
func TestAbsentAccountReadIsInvalidOnceItsDestructIsGone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*VersionMap, accounts.Address)
	}{
		{"withdrawn", func(vm *VersionMap, x accounts.Address) {
			for _, path := range []AccountPath{SelfDestructPath, BalancePath} {
				vm.Delete(x, path, accounts.NilKey, 0, false)
			}
		}},
		{"replaced", func(vm *VersionMap, x accounts.Address) {
			vm.MarkWritesValidated(redestruct(vm, x, 0), nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			x, reader, vm := seededRemovalOfPrefundedAccount(t)
			exists, absentRead := existenceRead(t, reader, vm, x, 1)
			require.False(t, exists)
			require.Equal(t, VersionValid, vm.ValidateReadSet(1, absentRead, validateEqualVersion, false, ""))

			tc.change(vm, x)
			require.Equal(t, VersionInvalid, vm.ValidateReadSet(1, absentRead, validateEqualVersion, false, ""))
		})
	}
}

// Tx 1 reads x as present from the existence marker while the seeded destruct of tx 0 is
// withdrawn. The marker has the version of that destruct, so the read is invalid once a run of
// tx 0 removes x again, also when it is the only read. A destruct that keeps the balance
// (EIP-8246) leaves x alive, so the read stays valid.
func TestPresentAccountReadFromTheMarkerIsInvalidOnceItsDestructReturns(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		keepBalance bool
	}{
		{"balance moved out", false},
		{"balance kept", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			x, reader, vm := seededRemovalOfPrefundedAccount(t)
			for _, path := range []AccountPath{SelfDestructPath, BalancePath} {
				vm.Delete(x, path, accounts.NilKey, 0, false)
			}
			exists, presentRead := existenceRead(t, reader, vm, x, 1)
			require.True(t, exists)
			require.Equal(t, VersionValid, vm.ValidateReadSet(1, presentRead, validateEqualVersion, false, ""))

			createAndDestroyInTx0(t, reader, vm, x, tc.keepBalance)
			existsOnRerun, _ := existenceRead(t, reader, vm, x, 1)
			require.Equal(t, tc.keepBalance, existsOnRerun)
			valid := vm.ValidateReadSet(1, presentRead, validateEqualVersion, false, "") == VersionValid
			require.Equal(t, existsOnRerun, valid, "the read stays valid only while a re-run still finds x")
		})
	}
}

// A credit of x by tx 1, written after tx 0 removed x again, revives x for a read from the
// marker only once it is sealed: until then it can be withdrawn, and a withdrawn credit does not
// re-validate a tx that read only the account's existence.
func TestPresentAccountReadFromTheMarkerNeedsASealedRevival(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance = *uint256.NewInt(5)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &baseAcc}}
	vm := NewVersionMap(types.BlockAccessList{{
		Address:        x.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}},
	}})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	for _, path := range []AccountPath{SelfDestructPath, BalancePath} {
		vm.Delete(x, path, accounts.NilKey, 0, false)
	}
	exists, presentRead := existenceRead(t, reader, vm, x, 2)
	require.True(t, exists)
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, presentRead, validateEqualVersion, false, ""))

	createAndDestroyInTx0(t, reader, vm, x, false)
	credit := &WriteSet{}
	credit.SetBalance(x, &VersionedWrite[uint256.Int]{
		WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 1, Incarnation: 1}},
		Val:         *uint256.NewInt(7),
	})
	vm.FlushWrites(credit, false)
	vm.MarkWritesValidated(credit, nil)
	require.False(t, presentRead.DependsOn(WriteHeader{Address: x, Path: BalancePath}))
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, presentRead, validateEqualVersion, false, ""))
	rerun := NewWithVersionMap(reader, vm)
	defer rerun.Close()
	rerun.SetTxContext(1, 2)
	existsOnRerun, err := rerun.Exist(x)
	require.NoError(t, err)
	require.True(t, existsOnRerun)
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, rerun.Reads(), validateEqualVersion, false, ""), "a re-run validates, so the rule does not loop")

	vm.MarkWritesComplete(credit)
	require.Equal(t, VersionValid, vm.ValidateReadSet(2, presentRead, validateEqualVersion, false, ""))
}

// existenceRead runs Exist(x) in tx txIdx and returns its result with the read it recorded.
func existenceRead(t *testing.T, reader StateReader, vm *VersionMap, x accounts.Address, txIdx int) (bool, ReadSet) {
	t.Helper()
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, txIdx)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	reads := ibs.Reads()
	read, ok := reads.GetAddress(x)
	require.True(t, ok)
	return exists, ReadSet{address: map[accounts.Address]VersionedRead[AccountView]{x: read}}
}

// createAndDestroyInTx0 is a later run of tx 0 that deploys a contract at x and self-destructs it.
func createAndDestroyInTx0(t *testing.T, reader StateReader, vm *VersionMap, x accounts.Address, keepBalance bool) {
	t.Helper()
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 0)
	ibs.SetVersion(2)
	require.NoError(t, ibs.CreateAccount(x, true))
	if !keepBalance {
		require.NoError(t, ibs.SetBalance(x, uint256.Int{}, tracing.BalanceChangeUnspecified))
	}
	_, err := ibs.Selfdestruct(x, true)
	require.NoError(t, err)
	writes, err := ibs.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
	require.NoError(t, err)
	vm.FlushWrites(writes, false)
	vm.MarkWritesValidated(writes, nil)
}

// As above, but tx 1 credits x in the window: the credit creates a fresh account instead of
// reloading the pre-block one.
func TestCreditAfterObservedDestructCreatesAFreshAccount(t *testing.T) {
	t.Parallel()
	x, reader, vm := seededRemovalOfPrefundedAccount(t)
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 1)
	_, err := ibs.GetBalance(x)
	require.NoError(t, err)

	redestruct(vm, x, 0)

	require.NoError(t, ibs.AddBalance(x, *uint256.NewInt(1), tracing.BalanceChangeTransfer))
	balance, err := ibs.GetBalance(x)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(1), balance)
}

// As above, but tx 1 funds x again between two destructs, so its account cell lies below the
// destruct of tx 2 that tx 3 reads; it is not a re-creation by the destroying tx.
func TestRepeatedDestructObservedBeforeItsInFlightFlushKeepsTheAccountAbsent(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1f"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance = *uint256.NewInt(5)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &baseAcc}}
	bal := types.BlockAccessList{{
		Address: x.Value(),
		BalanceChanges: []*types.BalanceChange{
			{Index: 1, Value: uint256.Int{}},
			{Index: 2, Value: *uint256.NewInt(1)},
			{Index: 3, Value: uint256.Int{}},
		},
		NonceChanges: []*types.NonceChange{{Index: 4, Value: 1}},
		CodeChanges:  []*types.CodeChange{{Index: 4, Bytecode: []byte{0x00}}},
	}}
	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	funded := accounts.NewAccount()
	funded.Balance = *uint256.NewInt(1)
	vm.WriteAddress(x, Version{TxIndex: 1}, &funded, true)

	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 3)
	balance, err := ibs.GetBalance(x)
	require.NoError(t, err)
	require.True(t, balance.IsZero())

	redestruct(vm, x, 2)

	empty, err := ibs.Empty(x)
	require.NoError(t, err)
	require.True(t, empty)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	require.False(t, exists)
}

// TestVersionedReaderServesBALMarkedAccountFromOrigin pins that a versioned reader over an
// empty read set (the fee calculation) answers a BAL-marked account from its stored origin
// instead of reading the committed base again for every tx.
func TestVersionedReaderServesBALMarkedAccountFromOrigin(t *testing.T) {
	a := accounts.InternAddress(common.HexToAddress("0xc0ba5e"))
	acc := accounts.NewAccount()
	acc.Nonce = 3
	acc.Balance = *uint256.NewInt(100)
	reader := &countingAccountReader{staticAccountReader: staticAccountReader{addr: a, acc: &acc}}
	bal := types.BlockAccessList{{Address: a.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(50)}}}}
	vm := NewVersionMap(bal)
	vm.SeedAddresses()
	SeedOrigin(vm, a, &acc)

	for txIndex := 1; txIndex <= 3; txIndex++ {
		got, err := NewVersionedStateReader(txIndex, ReadSet{}, vm, reader).ReadAccountData(a)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, uint64(3), got.Nonce)
		require.Equal(t, *uint256.NewInt(50), got.Balance, "txIndex %d: the BAL balance cell overlays the origin", txIndex)
	}
	require.Zero(t, reader.reads, "the stored origin answers every tx")
}

// SeedEmptyRemovals derives removals from the access list and the pre-block state, each with a deleted
// balance. It is the tx's final write, as the cells of the access list are. When a re-run of the tx
// drops a balance write that an earlier run made there, the deleted balance is back as Done, also when
// the earlier run wrote an equal value, which kept the cell Done and rewrote its status. A change takes
// the re-run's incarnation, so that a reader of the earlier run's cell is invalid.
func TestDropWritePutsBackADerivedRemoval(t *testing.T) {
	t.Parallel()
	prefunded := func(t *testing.T) (accounts.Address, *VersionMap) {
		x, _, vm := seededRemovalOfPrefundedAccount(t)
		return x, vm
	}
	uncoded := func(t *testing.T) (accounts.Address, *VersionMap) {
		x := accounts.InternAddress(common.HexToAddress("0xc3"))
		vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: []byte{0x60}}, {Index: 2}}}})
		vm.SeedAddresses()
		require.NoError(t, vm.SeedEmptyRemovals(true, false, &countingAccountReader{}))
		return x, vm
	}
	// Seeding derives a removal at tx 0, then a zero balance of a revival at tx 1 and a removal at tx 1,
	// as the code change at index 2 revives the account without a balance change and leaves it empty.
	removedTwice := func(t *testing.T) (accounts.Address, *VersionMap) {
		x := accounts.InternAddress(common.HexToAddress("0xc4"))
		acc := accounts.NewAccount()
		acc.Balance = *uint256.NewInt(5)
		reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
		vm := NewVersionMap(types.BlockAccessList{{
			Address:        x.Value(),
			BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}},
			CodeChanges:    []*types.CodeChange{{Index: 2}},
		}})
		vm.SeedAddresses()
		require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
		return x, vm
	}
	for _, tc := range []struct {
		name    string
		seed    func(*testing.T) (accounts.Address, *VersionMap)
		txIdx   int
		balance uint64
	}{
		{"the access list has a zero balance", prefunded, 0, 5},
		{"over an equal balance", prefunded, 0, 0},
		{"the access list has no balance", uncoded, 1, 5},
		{"at the tx of a revival", removedTwice, 1, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			x, vm := tc.seed(t)
			run := &WriteSet{}
			run.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: tc.txIdx, Incarnation: 1}}, Val: *uint256.NewInt(tc.balance)})
			vm.FlushWrites(run, false)

			vm.DropWrite(x, BalancePath, accounts.NilKey, Version{TxIndex: tc.txIdx, Incarnation: 2})
			c := requireDoneCell(t, vm.load(x).Balance, tc.txIdx, 2)
			require.True(t, c.Value.IsZero())
			require.Equal(t, ValueDeleted, c.valStatus)
		})
	}
}

// A dropped balance write puts back the access list's zero with its status: a reader that saw the
// earlier run's deleted balance took the account as removed.
func TestDropWritePutsBackTheStatusOfASeededBalance(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	baseAcc := accounts.NewAccount()
	baseAcc.Balance, baseAcc.Nonce = *uint256.NewInt(5), 3
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &baseAcc}}
	vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}}}})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
	run := &WriteSet{}
	run.SetEmptyRemoval(x, Version{TxIndex: 0, Incarnation: 1})
	vm.FlushWrites(run, false)

	vm.DropWrite(x, BalancePath, accounts.NilKey, Version{TxIndex: 0, Incarnation: 2})
	c := requireDoneCell(t, vm.load(x).Balance, 0, 2)
	require.True(t, c.Value.IsZero())
	require.Equal(t, ValueChanged, c.valStatus)
}

// Seeding derives a zero balance where a later tx revives a removed account without a balance change,
// and a drop there deletes the cell. A later tx still sees the same revived account, in its reads and
// in the account the interpreter composes, now from the deleted balance of the removal. The drop costs
// at most a re-run: the reads of the zero and of the dropped balance are invalid.
func TestDropWriteAtARevivalKeepsTheRevivedAccount(t *testing.T) {
	t.Parallel()
	balanceOnly := func(_ *testing.T, _ StateReader, _ *VersionMap, x accounts.Address, v Version) *WriteSet {
		run := &WriteSet{}
		run.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: v}, Val: *uint256.NewInt(5)})
		return run
	}
	revivalWithValue := func(t *testing.T, reader StateReader, vm *VersionMap, x accounts.Address, v Version) *WriteSet {
		ibs := NewWithVersionMap(reader, vm)
		t.Cleanup(ibs.Close)
		ibs.SetTxContext(1, v.TxIndex)
		ibs.SetVersion(v.Incarnation)
		require.NoError(t, ibs.CreateAccount(x, true))
		require.NoError(t, ibs.SetNonce(x, 1, tracing.NonceChangeUnspecified))
		require.NoError(t, ibs.SetCode(x, []byte{0x00}, tracing.CodeChangeUnspecified))
		require.NoError(t, ibs.AddBalance(x, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
		writes, err := ibs.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
		require.NoError(t, err)
		return writes
	}
	for _, tc := range []struct {
		name string
		run  func(*testing.T, StateReader, *VersionMap, accounts.Address, Version) *WriteSet
	}{
		{"a run writes only a balance", balanceOnly},
		{"the re-run no longer revives the account", revivalWithValue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			x, reader, vm := seededRemovalOfPrefundedAccount(t)
			readInTx2 := func(inc Incarnation) (*TransactionState, accounts.Account) {
				ibs := NewWithVersionMap(reader, vm)
				t.Cleanup(ibs.Close)
				ibs.SetTxContext(1, 2)
				ibs.SetVersion(inc)
				exists, err := ibs.Exist(x)
				require.NoError(t, err)
				require.True(t, exists)
				acc := accounts.NewAccount()
				acc.Balance, err = ibs.GetBalance(x)
				require.NoError(t, err)
				acc.Nonce, err = ibs.GetNonce(x)
				require.NoError(t, err)
				acc.CodeHash, err = ibs.GetCodeHash(x)
				require.NoError(t, err)
				require.False(t, ibs.HadInvalidRead())
				return ibs, acc
			}
			composedInTx2 := func() accounts.Account {
				acc, ok, _ := vm.ViewAtTxIndex(2, reader).GetAccount(x)
				require.True(t, ok)
				return acc
			}
			seeded, want := readInTx2(0)
			require.True(t, want.Balance.IsZero())
			require.Equal(t, uint64(1), want.Nonce)
			require.Equal(t, want, composedInTx2())

			run := tc.run(t, reader, vm, x, Version{TxIndex: 1, Incarnation: 1})
			vm.FlushWrites(run, false)
			vm.MarkWritesValidated(run, nil)
			stale, acc := readInTx2(1)
			require.Equal(t, *uint256.NewInt(5), acc.Balance)
			require.Equal(t, VersionValid, validateReads(vm, stale, 2))

			reflush(vm, run, &WriteSet{}, Version{TxIndex: 1, Incarnation: 2})
			_, res, ok := vm.ReadBalance(x, 2)
			require.True(t, ok)
			require.Equal(t, 0, res.DepIdx())
			require.Equal(t, ValueDeleted, res.ValStatus())
			require.Equal(t, VersionInvalid, validateReads(vm, seeded, 2))
			require.Equal(t, VersionInvalid, validateReads(vm, stale, 2))
			rerun, got := readInTx2(2)
			require.Equal(t, want, got)
			require.Equal(t, VersionValid, validateReads(vm, rerun, 2))
			require.Equal(t, want, composedInTx2())
		})
	}
}

// The derived removals are per account and tx: a drop of a write of another account at the tx, or of
// the account at another tx, puts back the value from the access list.
func TestDropWritePutsBackTheListedBalanceNextToADerivedRemoval(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	y := accounts.InternAddress(common.HexToAddress("0x5a1f"))
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
	for _, tc := range []struct {
		name  string
		addr  accounts.Address
		txIdx int
		want  uint64
	}{
		{"another account at the tx", y, 0, 7},
		{"the account at another tx", x, 2, 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			vm := NewVersionMap(types.BlockAccessList{
				{
					Address:        x.Value(),
					BalanceChanges: []*types.BalanceChange{{Index: 1, Value: uint256.Int{}}, {Index: 3, Value: *uint256.NewInt(9)}},
					NonceChanges:   []*types.NonceChange{{Index: 2, Value: 1}},
					CodeChanges:    []*types.CodeChange{{Index: 2, Bytecode: []byte{0x00}}},
				},
				{Address: y.Value(), BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(7)}}},
			})
			vm.SeedAddresses()
			require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
			run := &WriteSet{}
			run.SetBalance(tc.addr, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: tc.addr, Path: BalancePath, Version: Version{TxIndex: tc.txIdx, Incarnation: 1}}, Val: *uint256.NewInt(11)})
			vm.FlushWrites(run, false)

			vm.DropWrite(tc.addr, BalancePath, accounts.NilKey, Version{TxIndex: tc.txIdx, Incarnation: 2})
			c := requireDoneCell(t, vm.load(tc.addr).Balance, tc.txIdx, 2)
			require.Equal(t, *uint256.NewInt(tc.want), c.Value)
			require.Equal(t, ValueChanged, c.valStatus)
		})
	}
}

// reflush replaces a tx's run prev with its next run cur: it drops the cells that only prev
// wrote and flushes cur.
func reflush(vm *VersionMap, prev, cur *WriteSet, v Version) {
	for h := range prev.AllHeaders() {
		if !cur.Has(h) {
			vm.DropWrite(h.Address, h.Path, h.Key, v)
		}
	}
	vm.FlushWrites(cur, false)
}

// The access list seeds a removal of x at tx 3. A run of tx 3 writes a balance, the next creates
// x with a zero balance, and tx 4 reads that x exists. The third run writes nothing, and the
// final run removes x.
func TestExistenceReadIsStaleOnceADropPutsTheRemovalBack(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0x5a1e"))
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
	vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), BalanceChanges: []*types.BalanceChange{{Index: 4, Value: uint256.Int{}}}}})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
	exists := func() (bool, ReadSet) {
		ibs := NewWithVersionMap(base, vm)
		t.Cleanup(ibs.Close)
		ibs.SetTxContext(1, 4)
		ok, err := ibs.Exist(x)
		require.NoError(t, err)
		require.False(t, ibs.HadInvalidRead())
		return ok, ibs.Reads()
	}

	run0 := &WriteSet{}
	run0.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 3}}, Val: *uint256.NewInt(7)})
	vm.FlushWrites(run0, false)
	vm.MarkWritesValidated(run0, nil)

	creator := NewWithVersionMap(base, vm)
	defer creator.Close()
	creator.SetTxContext(1, 3)
	creator.SetVersion(1)
	require.NoError(t, creator.CreateAccount(x, true))
	require.NoError(t, creator.SetNonce(x, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, creator.SetBalance(x, uint256.Int{}, tracing.BalanceChangeUnspecified))
	run1, err := creator.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
	require.NoError(t, err)
	reflush(vm, run0, run1, Version{TxIndex: 3, Incarnation: 1})
	vm.MarkWritesValidated(run1, nil)
	existed, reads := exists()
	require.True(t, existed)

	run2 := &WriteSet{}
	reflush(vm, run1, run2, Version{TxIndex: 3, Incarnation: 2})
	removal := &WriteSet{}
	removal.SetEmptyRemoval(x, Version{TxIndex: 3, Incarnation: 3})
	reflush(vm, run2, removal, Version{TxIndex: 3, Incarnation: 3})
	vm.MarkWritesValidated(removal, nil)
	vm.MarkWritesComplete(removal)
	vm.SealUpTo(3)

	existsAtSeal, _ := exists()
	require.False(t, existsAtSeal)
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(4, reads, validateEqualVersion, false, ""), "tx 4 read x as existing")
}

// The access list seeds a removal of x at tx 3, and the first run of tx 3 creates x instead. Its
// account cell has the version of the seeded destruct. Tx 4 reads that x exists: the read stays
// valid while the create stays, and is invalid once a re-run removes x, as the access list says.
func TestExistenceReadAtACreateByTheRemovingTx(t *testing.T) {
	t.Parallel()
	for _, removed := range []bool{true, false} {
		t.Run(map[bool]string{true: "the re-run removes x", false: "the create is final"}[removed], func(t *testing.T) {
			t.Parallel()
			x, base, vm, create := createAtTheSeededRemoval(t)
			existed, reads := existsInTx4(t, base, vm, x)
			require.True(t, existed)
			_, inTrie, _ := vm.ViewAtTxIndex(4, base).GetAccount(x)
			require.True(t, inTrie)
			require.Equal(t, VersionValid, vm.ValidateReadSet(4, reads, validateEqualVersion, false, ""))

			final := create
			if removed {
				final = &WriteSet{}
				final.SetEmptyRemoval(x, Version{TxIndex: 3, Incarnation: 1})
				reflush(vm, create, final, Version{TxIndex: 3, Incarnation: 1})
				vm.MarkWritesValidated(final, nil)
			}
			vm.MarkWritesComplete(final)
			vm.SealUpTo(3)

			existsAtSeal, rerunReads := existsInTx4(t, base, vm, x)
			require.Equal(t, !removed, existsAtSeal)
			_, inTrie, _ = vm.ViewAtTxIndex(4, base).GetAccount(x)
			require.Equal(t, existsAtSeal, inTrie)
			require.Equal(t, VersionValid, vm.ValidateReadSet(4, rerunReads, validateEqualVersion, false, ""))
			valid := vm.ValidateReadSet(4, reads, validateEqualVersion, false, "") == VersionValid
			require.Equal(t, existsAtSeal, valid, "the read stays valid only while a re-run still finds x")
		})
	}
}

// A run of tx 3 creates x and withdraws the seeded destruct, and the next run only credits x. Tx 4
// reads x from its committed record, not from an account cell, and that read validates.
func TestCommittedAccountReadAfterADroppedCreateValidates(t *testing.T) {
	t.Parallel()
	x, base, vm := prefundedRemovalAtTx3(t)

	v0 := Version{TxIndex: 3}
	created := accounts.NewAccount()
	create := &WriteSet{}
	create.SetAddress(x, &VersionedWrite[*accounts.Account]{WriteHeader: WriteHeader{Address: x, Path: AddressPath, Version: v0}, Val: &created})
	create.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: v0}})
	create.SetSelfDestruct(x, &VersionedWrite[bool]{WriteHeader: WriteHeader{Address: x, Path: SelfDestructPath, Version: v0}})
	create.SetNonce(x, &VersionedWrite[uint64]{WriteHeader: WriteHeader{Address: x, Path: NoncePath, Version: v0}, Val: 1})
	vm.FlushWrites(create, false)
	vm.MarkWritesValidated(create, nil)

	v1 := Version{TxIndex: 3, Incarnation: 1}
	credit := &WriteSet{}
	credit.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: v1}, Val: *uint256.NewInt(7)})
	reflush(vm, create, credit, v1)
	vm.MarkWritesValidated(credit, nil)

	exists, reads := existsInTx4(t, base, vm, x)
	require.True(t, exists)
	require.Equal(t, VersionValid, vm.ValidateReadSet(4, reads, validateEqualVersion, false, ""))
}

// With an earlier change in the access list, the existence marker of x lies below tx 3, so the
// first run of tx 3 writes a new account cell. While that run is in flight, tx 4 waits for it.
func TestExistenceReadAtAnInFlightCreateByTheRemovingTxWaits(t *testing.T) {
	t.Parallel()
	x, base, vm := prefundedRemovalAtTx3(t, &types.BalanceChange{Index: 2, Value: *uint256.NewInt(7)})
	vm.FlushWrites(createWrites(t, base, vm, x, Version{TxIndex: 3}), false)
	ibs := NewWithVersionMap(base, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 4)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	require.True(t, exists)
	require.True(t, ibs.HadInvalidRead())
	require.Equal(t, 3, ibs.DepTxIndex())
}

// Later loads of x in tx 4 return what a first load returns, and their reads validate.
func TestRepeatLoadsOfAnAccountCreatedByTheRemovingTx(t *testing.T) {
	t.Parallel()
	x, base, vm, _ := createAtTheSeededRemoval(t)
	loads := []struct {
		name string
		load func(*TransactionState) (any, error)
	}{
		{"Exist", func(ibs *TransactionState) (any, error) { return ibs.Exist(x) }},
		{"Empty", func(ibs *TransactionState) (any, error) { return ibs.Empty(x) }},
		{"GetBalance", func(ibs *TransactionState) (any, error) { return ibs.GetBalance(x) }},
		{"GetNonce", func(ibs *TransactionState) (any, error) { return ibs.GetNonce(x) }},
	}
	tx4 := func() *TransactionState {
		ibs := NewWithVersionMap(base, vm)
		t.Cleanup(ibs.Close)
		ibs.SetTxContext(1, 4)
		return ibs
	}
	repeated := tx4()
	_, err := repeated.Exist(x)
	require.NoError(t, err)
	for _, l := range loads {
		first, err := l.load(tx4())
		require.NoError(t, err)
		again, err := l.load(repeated)
		require.NoError(t, err)
		require.Equal(t, first, again, l.name)
	}
	require.False(t, repeated.HadInvalidRead())
	require.Equal(t, VersionValid, vm.ValidateReadSet(4, repeated.Reads(), validateEqualVersion, false, ""))
}

// existsInTx4 runs Exist(x) in tx 4 and returns its result with every read the tx recorded.
func existsInTx4(t *testing.T, reader StateReader, vm *VersionMap, x accounts.Address) (bool, ReadSet) {
	t.Helper()
	ibs := NewWithVersionMap(reader, vm)
	defer ibs.Close()
	ibs.SetTxContext(1, 4)
	exists, err := ibs.Exist(x)
	require.NoError(t, err)
	require.False(t, ibs.HadInvalidRead())
	return exists, ibs.Reads()
}

// createAtTheSeededRemoval seeds a removal of the prefunded x at tx 3 and flushes and validates
// a first run of tx 3 that creates x instead.
func createAtTheSeededRemoval(t *testing.T) (accounts.Address, *accountStateReader, *VersionMap, *WriteSet) {
	t.Helper()
	x, base, vm := prefundedRemovalAtTx3(t)
	create := createWrites(t, base, vm, x, Version{TxIndex: 3})
	vm.FlushWrites(create, false)
	vm.MarkWritesValidated(create, nil)
	return x, base, vm, create
}

// prefundedRemovalAtTx3 returns a version map whose access list, after the given changes, sets
// the balance of the prefunded x to zero at tx 3. Seeding derives a removal of x there.
func prefundedRemovalAtTx3(t *testing.T, changes ...*types.BalanceChange) (accounts.Address, *accountStateReader, *VersionMap) {
	t.Helper()
	x := accounts.InternAddress(common.HexToAddress("0xd6"))
	acc := accounts.NewAccount()
	acc.Balance = *uint256.NewInt(5)
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
	changes = append(changes, &types.BalanceChange{Index: 4, Value: uint256.Int{}})
	vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), BalanceChanges: changes}})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
	return x, base, vm
}

// createWrites returns the writes of run v of a tx that creates x with a zero balance.
func createWrites(t *testing.T, base StateReader, vm *VersionMap, x accounts.Address, v Version) *WriteSet {
	t.Helper()
	creator := NewWithVersionMap(base, vm)
	t.Cleanup(creator.Close)
	creator.SetTxContext(1, v.TxIndex)
	creator.SetVersion(v.Incarnation)
	require.NoError(t, creator.CreateAccount(x, true))
	require.NoError(t, creator.SetNonce(x, 1, tracing.NonceChangeUnspecified))
	require.NoError(t, creator.SetBalance(x, uint256.Int{}, tracing.BalanceChangeUnspecified))
	create, err := creator.FinalizedWrites(&chain.Rules{IsAmsterdam: true})
	require.NoError(t, err)
	return create
}

func requireDoneCell[T any](t *testing.T, cells *btree.Map[int, *WriteCell[T]], txIdx int, inc Incarnation) *WriteCell[T] {
	t.Helper()
	require.NotNil(t, cells)
	c, ok := cells.Get(txIdx)
	require.True(t, ok, "no cell at tx %d", txIdx)
	require.Equal(t, FlagDone, c.loadFlag())
	require.Equal(t, inc, c.loadInc())
	return c
}

func requireZeroBalanceSeed(t *testing.T, cells *btree.Map[int, *WriteCell[uint256.Int]], txIdx int) {
	t.Helper()
	cell := requireDoneCell(t, cells, txIdx, 0)
	require.Equal(t, ValueChanged, cell.valStatus)
	require.True(t, cell.Value.IsZero())
}

// The access list seeds a removal of x at tx 3. The first run of tx 3 writes a balance of 8, or a
// live zero, at the seed's version, and tx 4 reads it. The re-run removes x, which keeps the seeded
// destruct and moves the balance to a deleted zero at the re-run's incarnation, so the read of the
// first run's balance is stale. A read of the deleted zero, or of the removed account's emptiness,
// is recorded at the destruct's version, so it stays valid.
func TestABalanceReadAtTheSeededDestructsVersionIsStaleOnceTheBalanceMoves(t *testing.T) {
	t.Parallel()
	for _, firstBalance := range []uint64{8, 0} {
		t.Run(fmt.Sprintf("the first run writes %d", firstBalance), func(t *testing.T) {
			t.Parallel()
			x := accounts.InternAddress(common.HexToAddress("0xd6"))
			acc := accounts.NewAccount()
			acc.Balance = *uint256.NewInt(5)
			base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{x: &acc}}
			vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), BalanceChanges: []*types.BalanceChange{{Index: 4, Value: uint256.Int{}}}}})
			vm.SeedAddresses()
			require.NoError(t, vm.SeedEmptyRemovals(true, false, base))
			readBalance := func(want uint64) ReadSet {
				ibs := NewWithVersionMap(base, vm)
				defer ibs.Close()
				ibs.SetTxContext(1, 4)
				balance, err := ibs.GetBalance(x)
				require.NoError(t, err)
				require.False(t, ibs.HadInvalidRead())
				require.Equal(t, *uint256.NewInt(want), balance)
				return ibs.Reads()
			}

			first := &WriteSet{}
			first.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 3}}, Val: *uint256.NewInt(firstBalance)})
			vm.FlushWrites(first, false)
			vm.MarkWritesValidated(first, nil)
			reads := readBalance(firstBalance)

			final := &WriteSet{}
			final.SetEmptyRemoval(x, Version{TxIndex: 3, Incarnation: 1})
			vm.FlushWrites(final, false)
			accept := func(Version, Version) VersionValidity { return VersionValid }
			require.Equal(t, VersionInvalid, vm.ValidateReadSet(4, reads, accept, false, ""), "the removal is in flight")
			vm.MarkWritesValidated(final, nil)
			c, ok := vm.load(x).Balance.Get(3)
			require.True(t, ok)
			require.Equal(t, Incarnation(1), c.loadInc())
			require.Equal(t, VersionInvalid, vm.ValidateReadSet(4, reads, validateEqualVersion, false, ""))
			var writer Version
			collect := func(rv, wv Version) VersionValidity {
				if rv == wv {
					return VersionValid
				}
				writer = wv
				return VersionStale
			}
			require.Equal(t, VersionStale, vm.ValidateReadSet(4, reads, collect, false, ""))
			require.Equal(t, Version{TxIndex: 3, Incarnation: 1}, writer, "the stale read names its writer")
			require.Equal(t, VersionValid, vm.ValidateReadSet(4, readBalance(0), validateEqualVersion, false, ""))

			ibs := NewWithVersionMap(base, vm)
			defer ibs.Close()
			ibs.SetTxContext(1, 4)
			empty, err := ibs.Empty(x)
			require.NoError(t, err)
			require.True(t, empty)
			require.Equal(t, VersionValid, vm.ValidateReadSet(4, ibs.Reads(), validateEqualVersion, false, ""))
		})
	}
}

// Seeding derives a removal of x at tx 1 from code changes: a deleted zero balance. A run of tx 1
// that writes the zero balance with the other status is a change: a live zero over the removal, or
// the removal over a live zero an earlier run left. The seeded destruct stays Done, but the balance
// takes the run's flag, and a reader of the balance, or of whether x is empty, waits for the run: a
// deleted balance reads as a removed account.
func TestEqualBalanceFlushWithAnotherStatusIsAChange(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xc4"))
	for _, removes := range []bool{false, true} {
		for _, read := range []string{"GetBalance", "Empty"} {
			t.Run(fmt.Sprintf("the run removes x=%v/%s", removes, read), func(t *testing.T) {
				t.Parallel()
				reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
				vm := NewVersionMap(types.BlockAccessList{{Address: x.Value(), CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: []byte{0x60}}, {Index: 2}}}})
				vm.SeedAddresses()
				require.NoError(t, vm.SeedEmptyRemovals(true, false, reader))
				require.Equal(t, ValueDeleted, requireDoneCell(t, vm.load(x).Balance, 1, 0).valStatus)

				run := &WriteSet{}
				run.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 1, Incarnation: 1}}})
				vm.FlushWrites(run, false)
				if removes {
					vm.MarkWritesValidated(run, nil)
					removal := &WriteSet{}
					removal.SetEmptyRemoval(x, Version{TxIndex: 1, Incarnation: 2})
					reflush(vm, run, removal, Version{TxIndex: 1, Incarnation: 2})
					requireDoneCell(t, vm.load(x).SelfDestruct, 1, 0)
				}
				c, ok := vm.load(x).Balance.Get(1)
				require.True(t, ok)
				require.Equal(t, FlagEstimate, c.loadFlag())

				ibs := NewWithVersionMap(reader, vm)
				defer ibs.Close()
				ibs.SetTxContext(1, 2)
				var err error
				if read == "GetBalance" {
					_, err = ibs.GetBalance(x)
				} else {
					_, err = ibs.Empty(x)
				}
				require.NoError(t, err)
				require.Equal(t, 1, ibs.DepTxIndex(), "the reader waits for the run")
			})
		}
	}
}

// Seeding derives a removal of x at tx 1 from code changes. A run of tx 1 creates x, which puts a
// live zero balance over the removal: the first run, at the removal's incarnation, or a run after a
// drop put the removal back. Tx 2 reads the balance and the code hash of x, and may ask whether x is
// empty before, after, or once the next run is flushed. While the creating run is in flight tx 2
// waits for it; once it is validated tx 2 reads the created x, and its reads are invalid once the
// next run removes x again or writes nothing, which puts the removal back.
func TestBalanceReadOfACreateOverARemoval(t *testing.T) {
	t.Parallel()
	x := accounts.InternAddress(common.HexToAddress("0xc3"))
	code := []*types.CodeChange{{Index: 1, Bytecode: []byte{0x60}}, {Index: 2}}
	for _, bal := range []struct {
		name    string
		changes types.AccountChanges
	}{
		{"the access list has no balance", types.AccountChanges{Address: x.Value(), CodeChanges: code}},
		{"the access list has the zero balance", types.AccountChanges{
			Address: x.Value(), CodeChanges: code,
			BalanceChanges: []*types.BalanceChange{{Index: 1, Value: *uint256.NewInt(5)}, {Index: 2, Value: uint256.Int{}}},
		}},
	} {
		for _, creatingRun := range []Incarnation{0, 2} {
			run := fmt.Sprintf("%s/creating run %d", bal.name, creatingRun)
			for _, emptyCall := range []string{"none", "first", "last"} {
				t.Run(fmt.Sprintf("%s/in flight/Empty %s", run, emptyCall), func(t *testing.T) {
					t.Parallel()
					balanceReadOfACreateOverARemoval(t, x, bal.changes, creatingRun, false, false, emptyCall)
				})
			}
			for _, nextRemoves := range []bool{true, false} {
				for _, emptyCall := range []string{"none", "first", "last", "after the next run"} {
					t.Run(fmt.Sprintf("%s/validated/next run removes x=%v/Empty %s", run, nextRemoves, emptyCall), func(t *testing.T) {
						t.Parallel()
						balanceReadOfACreateOverARemoval(t, x, bal.changes, creatingRun, true, nextRemoves, emptyCall)
					})
				}
			}
		}
	}
}

func balanceReadOfACreateOverARemoval(t *testing.T, x accounts.Address, changes types.AccountChanges, creatingRun Incarnation, validated, nextRemoves bool, emptyCall string) {
	base := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{}}
	vm := NewVersionMap(types.BlockAccessList{changes})
	vm.SeedAddresses()
	require.NoError(t, vm.SeedEmptyRemovals(true, false, base))

	prev := &WriteSet{}
	if creatingRun > 0 {
		run0 := &WriteSet{}
		run0.SetBalance(x, &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: x, Path: BalancePath, Version: Version{TxIndex: 1}}})
		vm.FlushWrites(run0, false)
		vm.MarkWritesValidated(run0, nil)
		reflush(vm, run0, prev, Version{TxIndex: 1, Incarnation: 1})
	}
	created := createWrites(t, base, vm, x, Version{TxIndex: 1, Incarnation: creatingRun})
	reflush(vm, prev, created, Version{TxIndex: 1, Incarnation: creatingRun})
	if validated {
		vm.MarkWritesValidated(created, nil)
	}

	reader := NewWithVersionMap(base, vm)
	defer reader.Close()
	reader.SetTxContext(1, 2)
	askEmpty := func() {
		_, err := reader.Empty(x)
		require.NoError(t, err)
	}
	if emptyCall == "first" {
		askEmpty()
	}
	_, err := reader.GetBalance(x)
	require.NoError(t, err)
	codeHash, err := reader.GetCodeHash(x)
	require.NoError(t, err)
	if emptyCall == "last" {
		askEmpty()
	}
	require.Equal(t, !validated, reader.HadInvalidRead(), "tx 2 waits for the run only while it is in flight")
	if !validated {
		return
	}
	require.Equal(t, accounts.EmptyCodeHash, codeHash, "tx 2 reads the created x")

	next := &WriteSet{}
	nextVersion := Version{TxIndex: 1, Incarnation: creatingRun + 1}
	if nextRemoves {
		next.SetEmptyRemoval(x, nextVersion)
	}
	reflush(vm, created, next, nextVersion)
	if emptyCall == "after the next run" {
		askEmpty()
	}
	reads := reader.Reads()
	vm.MarkWritesValidated(next, nil)
	vm.MarkWritesComplete(next)
	vm.SealUpTo(1)
	require.Equal(t, VersionInvalid, vm.ValidateReadSet(2, reads, validateEqualVersion, false, ""), "tx 2 read the created x")

	for _, read := range []func(*TransactionState) error{
		func(ibs *TransactionState) error {
			if _, err := ibs.GetBalance(x); err != nil {
				return err
			}
			_, err := ibs.GetCodeHash(x)
			return err
		},
		func(ibs *TransactionState) error { _, err := ibs.Empty(x); return err },
	} {
		fresh := NewWithVersionMap(base, vm)
		t.Cleanup(fresh.Close)
		fresh.SetTxContext(1, 2)
		require.NoError(t, read(fresh))
		require.False(t, fresh.HadInvalidRead())
		require.Equal(t, VersionValid, vm.ValidateReadSet(2, fresh.Reads(), validateEqualVersion, false, ""), "a fresh read of the removed x")
	}
}

func TestResolveBALAdoptedCode(t *testing.T) {
	source := accounts.InternAddress(common.Address{19: 2})
	target := common.Address{19: 1}
	laterTarget := common.Address{19: 3}
	code := accounts.NewCode([]byte{0x60, 1})
	account := accounts.NewAccount()
	account.CodeHash = code.Hash
	prestate := &codeReader{addr: source, account: &account, code: code.Bytes}
	emptyAccount := accounts.NewAccount()
	for _, tc := range []struct {
		name    string
		base    StateReader
		deposit uint32
		hash    accounts.CodeHash
		valid   bool
	}{
		{"prestate", prestate, 0, code.Hash, true},
		{"earlier deposit", NewNoopReader(), 1, code.Hash, true},
		{"same index", NewNoopReader(), 2, code.Hash, false},
		{"later deposit", NewNoopReader(), 3, code.Hash, false},
		{"unknown hash", NewNoopReader(), 0, code.Hash, false},
		{"empty code hash", &codeReader{addr: source, account: &emptyAccount}, 0, accounts.EmptyCodeHash, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bal := types.BlockAccessList{
				{Address: target, CodeChanges: []*types.CodeChange{{Index: 2, CodeHash: tc.hash}}},
				{Address: source.Value()},
				{Address: laterTarget, CodeChanges: []*types.CodeChange{{Index: 4, CodeHash: tc.hash}}},
			}
			if tc.deposit != 0 {
				bal[1].CodeChanges = []*types.CodeChange{
					{Index: tc.deposit, Bytecode: code.Bytes},
					{Index: tc.deposit + 1},
				}
			}
			vm := NewVersionMap(bal)
			err := vm.SeedAdoptedCode(tc.base)
			if !tc.valid {
				require.ErrorIs(t, err, types.ErrInvalidBlockAccessList)
				return
			}
			require.NoError(t, err)
			require.NoError(t, vm.SeedAdoptedCode(tc.base))
			addr := accounts.InternAddress(target)
			_, _, ok := vm.ReadCode(addr, 1)
			require.False(t, ok)
			got, _, ok := vm.ReadCode(addr, 2)
			require.True(t, ok)
			require.Equal(t, code, got)
			size, _, ok := vm.ReadCodeSize(addr, 2)
			require.True(t, ok)
			require.Equal(t, code.Len(), size)
			got, _, ok = vm.ReadCode(accounts.InternAddress(laterTarget), 4)
			require.True(t, ok)
			require.Equal(t, code, got)

			speculative := accounts.NewCode([]byte{0})
			version := Version{TxIndex: 1}
			vm.WriteCode(addr, version, speculative, false)
			vm.WriteCodeHash(addr, version, speculative.Hash, false)
			vm.WriteCodeSize(addr, version, speculative.Len(), false)
			for _, path := range []AccountPath{CodePath, CodeHashPath, CodeSizePath} {
				vm.DropWrite(addr, path, accounts.NilKey, Version{TxIndex: 1, Incarnation: 1})
			}
			restored, res, ok := vm.ReadCode(addr, 2)
			require.True(t, ok)
			require.Equal(t, MVReadResultDone, res.Status())
			require.Equal(t, code, restored)
			hash, res, ok := vm.ReadCodeHash(addr, 2)
			require.True(t, ok)
			require.Equal(t, MVReadResultDone, res.Status())
			require.Equal(t, code.Hash, hash)
			size, res, ok = vm.ReadCodeSize(addr, 2)
			require.True(t, ok)
			require.Equal(t, MVReadResultDone, res.Status())
			require.Equal(t, code.Len(), size)
		})
	}
}

func TestSeedAdoptedCodeResolvesEveryHash(t *testing.T) {
	first, second := accounts.NewCode([]byte{0x60, 1}), accounts.NewCode([]byte{0x60, 2})
	firstAdopter, secondAdopter := common.Address{19: 3}, common.Address{19: 4}
	vm := NewVersionMap(types.BlockAccessList{
		{Address: common.Address{19: 1}, CodeChanges: []*types.CodeChange{{Index: 1, Bytecode: first.Bytes}}},
		{Address: common.Address{19: 2}, CodeChanges: []*types.CodeChange{{Index: 3, Bytecode: second.Bytes}}},
		{Address: firstAdopter, CodeChanges: []*types.CodeChange{{Index: 2, CodeHash: first.Hash}}},
		{Address: secondAdopter, CodeChanges: []*types.CodeChange{{Index: 4, CodeHash: second.Hash}}},
	})
	require.NoError(t, vm.SeedAdoptedCode(NewNoopReader()))
	for addr, want := range map[common.Address]accounts.Code{firstAdopter: first, secondAdopter: second} {
		got, _, ok := vm.ReadCode(accounts.InternAddress(addr), 4)
		require.True(t, ok)
		require.Equal(t, want, got)
	}
}

func TestSeedAdoptedCodeOwnsPreBlockBytes(t *testing.T) {
	source, adopter := common.Address{1}, common.Address{2}
	raw := []byte{0x60, 1}
	account := accounts.NewAccount()
	account.CodeHash = accounts.NewCode(raw).Hash
	reader := &codeReader{addr: accounts.InternAddress(source), account: &account, code: raw}
	vm := NewVersionMap(types.BlockAccessList{
		{Address: source},
		{Address: adopter, CodeChanges: []*types.CodeChange{{Index: 1, CodeHash: account.CodeHash}}},
	})
	require.NoError(t, vm.SeedAdoptedCode(reader))

	clear(raw) // The reader can reuse its buffer once the read transaction closes.
	got, _, ok := vm.ReadCode(accounts.InternAddress(adopter), 1)
	require.True(t, ok)
	require.Equal(t, []byte{0x60, 1}, got.Bytes)
}

func TestSeedAdoptedCodeUsesEarliestAdoption(t *testing.T) {
	code := accounts.NewCode([]byte{0x60, 1})
	vm := NewVersionMap(types.BlockAccessList{
		{Address: common.Address{19: 1}, CodeChanges: []*types.CodeChange{{Index: 3, CodeHash: code.Hash}}},
		{Address: common.Address{19: 2}, CodeChanges: []*types.CodeChange{{Index: 2, Bytecode: code.Bytes}}},
		{Address: common.Address{19: 3}, CodeChanges: []*types.CodeChange{{Index: 1, CodeHash: code.Hash}}},
	})
	require.ErrorIs(t, vm.SeedAdoptedCode(NewNoopReader()), types.ErrInvalidBlockAccessList)
}
