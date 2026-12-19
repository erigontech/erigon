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
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var amsterdamRules = &chain.Rules{IsAmsterdam: true, IsSpuriousDragon: true}

func newAmsterdamTS(reader *accountStateReader, vm *VersionMap, txIdx int) *TransactionState {
	ts := NewWithVersionMap(reader, vm)
	ts.WithTxContext(1, txIdx)
	ts.SetVersion(0)
	return ts
}

// destroyThenRecreate runs two txs serially: tx 0 CREATE2-deploys addr with a
// constructor that self-destructs to another address, tx 1 CREATE2-deploys code
// at addr again. It returns both write sets and the block access list they
// produce, which carries tx 1's nonce and code but no account record.
func destroyThenRecreate(t *testing.T, reader *accountStateReader, addr accounts.Address, code []byte) (*WriteSet, *WriteSet, types.BlockAccessList) {
	t.Helper()
	dead := accounts.InternAddress(common.HexToAddress("0xdead"))
	vm := NewVersionMap(nil)

	destroyer := newAmsterdamTS(reader, vm, 0)
	t.Cleanup(destroyer.Close)
	_, err := destroyer.GetCodeHash(addr)
	require.NoError(t, err)
	_, err = destroyer.GetNonce(addr)
	require.NoError(t, err)
	require.NoError(t, destroyer.CreateAccount(addr, true))
	require.NoError(t, destroyer.SetNonce(addr, 1, tracing.NonceChangeNewContract))
	balance, err := destroyer.GetBalance(addr)
	require.NoError(t, err)
	require.NoError(t, destroyer.SubBalance(addr, balance, tracing.BalanceDecreaseSelfdestruct))
	require.NoError(t, destroyer.AddBalance(dead, balance, tracing.BalanceIncreaseSelfdestruct))
	destroyed, err := destroyer.Selfdestruct(addr, true)
	require.NoError(t, err)
	require.True(t, destroyed)
	destroyer.EndTransaction()
	destroyWrites := finalizedWrites(t, destroyer, amsterdamRules)
	t.Cleanup(destroyWrites.ReleaseAndReset)
	vm.FlushWrites(destroyWrites, true)

	recreator := newAmsterdamTS(reader, vm, 1)
	t.Cleanup(recreator.Close)
	_, err = recreator.GetCodeHash(addr)
	require.NoError(t, err)
	_, err = recreator.GetNonce(addr)
	require.NoError(t, err)
	require.NoError(t, recreator.CreateAccount(addr, true))
	require.NoError(t, recreator.SetNonce(addr, 1, tracing.NonceChangeNewContract))
	require.NoError(t, recreator.SetCode(addr, code, tracing.CodeChangeContractCreation))
	recreator.EndTransaction()
	recreateWrites := finalizedWrites(t, recreator, amsterdamRules)
	t.Cleanup(recreateWrites.ReleaseAndReset)

	b := NewBlockAccessListBuilder()
	b.AddAt(destroyer.Version().TxIndex, *destroyer.Reads(), destroyWrites)
	b.AddAt(recreator.Version().TxIndex, *recreator.Reads(), recreateWrites)
	changes := b.Build()
	for i := range changes {
		if changes[i].Address == addr.Value() {
			require.NotEmpty(t, changes[i].NonceChanges)
			require.NotEmpty(t, changes[i].CodeChanges)
		}
	}
	return destroyWrites, recreateWrites, changes
}

func validateReads(vm *VersionMap, ts *TransactionState, txIdx int) VersionValidity {
	return vm.ValidateReadSet(txIdx, *ts.reads, validateEqualVersion, true, "")
}

// A later tx's CREATE2 at a destroyed address is visible to a concurrent
// reader only through the block access list's nonce and code cells. The
// account-level verdict must agree with those field reads: the account exists
// with the re-created code, before and after the record is loaded for a call.
func TestEIP8246_RecreationSeededByFieldCellsReadsAsAlive(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x8246AA"))
	code := []byte{0x60, 0x01}
	codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
	reader := newAccountStateReader(addr)
	reader.accounts[addr].Balance = *uint256.NewInt(1)
	destroyWrites, recreateWrites, changes := destroyThenRecreate(t, reader, addr, code)

	vm := NewVersionMap(changes)
	vm.FlushWrites(destroyWrites, true)
	ts := newAmsterdamTS(reader, vm, 2)
	defer ts.Close()

	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	empty, err := ts.Empty(addr)
	require.NoError(t, err)
	require.False(t, empty)
	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, codeHash, hash)
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)

	// The whole-account interpreter must agree with the per-field live reads above:
	// a recreate visible only through the BAL nonce/code cells reads as a present,
	// fresh account, not absent on the destroy's stale balance ValueDeleted.
	view, err := vm.ApplyView(2, reader).ReadAccountData(addr)
	require.NoError(t, err)
	require.NotNil(t, view, "interpreter must read the field-cell recreate as present")
	require.Equal(t, uint64(1), view.Nonce)
	require.Equal(t, codeHash, view.CodeHash)
	require.True(t, view.Balance.IsZero(), "destroyed balance is gone; the recreate starts fresh")

	resolved, err := ts.ResolveCode(addr, true)
	require.NoError(t, err)
	require.Equal(t, code, resolved.Bytes)
	require.NoError(t, ts.TouchAccount(addr))

	vm.FlushWrites(recreateWrites, true)
	rerun := newAmsterdamTS(reader, vm, 2)
	defer rerun.Close()
	exists, err = rerun.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists)
	nonce, err = rerun.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)
	require.Equal(t, VersionValid, validateReads(vm, rerun, 2))
}

// Once a tx has concluded that a destroyed address is absent, a re-creation
// flushed afterwards by a lower tx must not be adopted mid-execution through
// the committed record: the reads keep the absence and fail validation, so the
// tx re-executes with a consistent view.
func TestConsumedAbsenceOutlivesRecreationFlush(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x8246AB"))
	reader := newAccountStateReader(addr)
	reader.accounts[addr].Balance = *uint256.NewInt(1)
	destroyWrites, recreateWrites, _ := destroyThenRecreate(t, reader, addr, []byte{0x60, 0x01})

	vm := NewVersionMap(nil)
	vm.FlushWrites(destroyWrites, true)
	ts := newAmsterdamTS(reader, vm, 2)
	defer ts.Close()

	empty, err := ts.Empty(addr)
	require.NoError(t, err)
	require.True(t, empty)

	vm.FlushWrites(recreateWrites, true)

	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists, "the record fallback must not revive an address this tx already read as absent")
	require.Equal(t, VersionInvalid, validateReads(vm, ts, 2))
}

// A reverted EIP-8246 balance-preserving self-destruct projects the original contract.
func TestEIP8246PreserveSelfDestructRevert(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x8246c0de"))
	codeHash := accounts.NewCode([]byte{0x60, 0x00, 0x60, 0x00, 0xf3}).Hash
	base := accounts.NewAccount()
	base.Nonce = 5
	base.Balance = *uint256.NewInt(100)
	base.CodeHash = codeHash
	reader := &accountStateReader{accounts: map[accounts.Address]*accounts.Account{addr: &base}}

	vm := NewVersionMap(nil)
	ts := newAmsterdamTS(reader, vm, 0)
	t.Cleanup(ts.Close)

	snap := ts.PushSnapshot()
	destroyed, err := ts.Selfdestruct(addr, true) // preserveBalance = EIP-8246 no-burn
	require.NoError(t, err)
	require.True(t, destroyed)
	ts.RevertToSnapshot(snap, nil)

	ts.EndTransaction()
	vm.FlushWrites(finalizedWrites(t, ts, amsterdamRules), true)

	acc, ok, _ := vm.View(1, reader).GetAccount(addr)
	require.True(t, ok)
	require.Equal(t, uint64(5), acc.Nonce, "revert leaves the original contract nonce")
	require.Equal(t, codeHash, acc.CodeHash, "revert leaves the original contract code")
}

// A destruct that goes back in flight while a later tx reads the account must become a
// dependency of that read: the committed record the read falls back to is pre-destruct.
func TestCommittedFallbackDependsOnInFlightDestruct(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x8246AE"))
	reader := newAccountStateReader(addr)
	reader.accounts[addr].Balance = *uint256.NewInt(100)
	vm := NewVersionMap(types.BlockAccessList{{
		Address:        addr.Value(),
		BalanceChanges: []*types.BalanceChange{{Index: 1}},
		NonceChanges:   []*types.NonceChange{{Index: 2, Value: 1}},
		CodeChanges:    []*types.CodeChange{{Index: 2, Bytecode: []byte{0x60, 0x01}}},
	}})
	vm.SeedAddresses()

	header := func(path AccountPath, status valueStatus) WriteHeader {
		h := WriteHeader{Address: addr, Path: path, Version: Version{TxIndex: 0}}
		h.valStatus = status
		return h
	}
	vm.FlushWrites(newWriteSet(
		&VersionedWrite[accountValues]{WriteHeader: header(ValuesPath, ValueChanged), Val: avRecord(&accounts.Account{CodeHash: accounts.EmptyCodeHash, Root: empty.RootHash}, BalanceAbsolute)},
		&VersionedWrite[bool]{WriteHeader: header(SelfDestructPath, ValueChanged), Val: true},
		&VersionedWrite[uint256.Int]{WriteHeader: header(BalancePath, ValueDeleted)},
	), true)
	// The destruct goes back in flight inside the committed read, so no later field read can
	// supply the dependency instead.
	flushing := &flushOnReadReader{accountStateReader: reader, onRead: func() { redestruct(vm, addr, 0) }}

	ts := NewWithVersionMap(flushing, vm)
	ts.WithTxContext(1, 1)
	ts.SetVersion(0)
	defer ts.Close()
	_, err := ts.Exist(addr)
	require.NoError(t, err)
	require.Nil(t, flushing.onRead, "the flush must land inside the committed read")
	require.Equal(t, 0, ts.DepTxIndex())
}

// flushOnReadReader runs onRead once, inside the committed account read.
type flushOnReadReader struct {
	*accountStateReader
	onRead func()
}

func (r *flushOnReadReader) ReadAccountData(addr accounts.Address) (*accounts.Account, error) {
	if r.onRead != nil {
		r.onRead()
		r.onRead = nil
	}
	return r.accountStateReader.ReadAccountData(addr)
}

// TestCodeWipedAfterCodelessRevive pins the lifecycle wipe rule for code: a contract
// self-destructed in one tx and recreated code-less (a plain value transfer, no CREATE)
// in a later tx reads as code-less for the rest of the block. The read must decide the
// wipe from the lifecycle verdict (a destruct sits below with no code write above it),
// not the latest SelfDestruct cell — the revival flips that cell to false, so a read
// that consults it falls through to the committed pre-destruct code (the leak this pins).
func TestCodeWipedAfterCodelessRevive(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0xc0de10"))
	code := []byte{0x60, 0x01, 0x60, 0x02}
	codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
	account := accounts.NewAccount()
	account.Nonce = 1
	account.Balance = *uint256.NewInt(100)
	account.CodeHash = codeHash
	reader := &codeReader{addr: addr, account: &account, code: code}

	vm := NewVersionMap(nil)
	at := func(txIdx int) *TransactionState {
		ts := NewWithVersionMap(reader, vm)
		ts.WithTxContext(1, txIdx)
		ts.SetVersion(0)
		return ts
	}

	// tx 0: a full (pre-Cancun) self-destruct burns the balance and removes the contract.
	destroyer := at(0)
	t.Cleanup(destroyer.Close)
	destroyed, err := destroyer.Selfdestruct(addr, false)
	require.NoError(t, err)
	require.True(t, destroyed)
	destroyer.EndTransaction()
	vm.FlushWrites(finalizedWrites(t, destroyer, amsterdamRules), true)

	// tx 1: a plain value transfer recreates the address code-less (no SetCode).
	recreator := at(1)
	t.Cleanup(recreator.Close)
	require.NoError(t, recreator.AddBalance(addr, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
	recreator.EndTransaction()
	vm.FlushWrites(finalizedWrites(t, recreator, amsterdamRules), true)

	// tx 2: the recreated account is code-less; none of the code reads may surface the
	// destroyed contract's bytecode.
	ts := at(2)
	t.Cleanup(ts.Close)
	gotCode, err := ts.GetCode(addr)
	require.NoError(t, err)
	require.Empty(t, gotCode, "a code-less recreate must not read the destroyed contract's code")
	size, err := ts.GetCodeSize(addr)
	require.NoError(t, err)
	require.Zero(t, size, "code size must match the wiped code")
	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.True(t, hash.IsEmpty(), "a code-less recreate carries the empty code hash")
	// The per-field wipe holds for every field the balance-only revival did not rewrite:
	// nonce burns to zero while the revived balance is live (the account is present, fresh).
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Zero(t, nonce, "nonce the revival did not rewrite stays wiped")
	balance, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(5), balance, "the revived balance is live")
}

func TestWipedFieldOutcomeDependsOnInFlightDestruct(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress(common.HexToAddress("0x8246AE"))
	destruct := func(txIdx int) *WriteSet {
		return newWriteSet(&VersionedWrite[bool]{WriteHeader: WriteHeader{Address: addr, Path: SelfDestructPath, Version: Version{TxIndex: txIdx}}, Val: true})
	}
	// A validated destruct can still be re-run, and the re-run's flush puts it back in flight.
	backInFlight := func(vm *VersionMap, ws *WriteSet) {
		vm.FlushWrites(ws, false)
		vm.MarkWritesValidated(ws, func(accounts.Address) bool { return false })
		vm.FlushWrites(ws, false)
	}
	t.Run("absent", func(t *testing.T) {
		vm := NewVersionMap(nil)
		backInFlight(vm, destruct(0))

		ts := newAmsterdamTS(newAccountStateReader(addr), vm, 1)
		defer ts.Close()
		require.Equal(t, outcomeReturnZero, wipedFieldOutcome(ts, addr))
		require.Equal(t, 0, ts.DepTxIndex())
	})
	t.Run("revived", func(t *testing.T) {
		vm := NewVersionMap(nil)
		vm.FlushWrites(destruct(0), true)
		revival := &VersionedWrite[uint256.Int]{WriteHeader: WriteHeader{Address: addr, Path: BalancePath, Version: Version{TxIndex: 1}}, Val: *uint256.NewInt(5)}
		revival.valStatus = ValueChanged
		vm.FlushWrites(newWriteSet(revival), true)
		backInFlight(vm, destruct(2))

		ts := newAmsterdamTS(newAccountStateReader(addr), vm, 3)
		defer ts.Close()
		require.Equal(t, outcomeReturnEmpty, wipedFieldOutcome(ts, addr))
		require.Equal(t, 2, ts.DepTxIndex())
	})
}
