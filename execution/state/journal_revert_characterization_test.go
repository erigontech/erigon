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
	"github.com/erigontech/erigon/execution/protocol/mdgas"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// Characterization suite pinning the EVM-observable revert of every journal entry
// kind on the versioned path. See TestJournalDirtySymmetry for the complementary
// per-kind dirty accounting.

func revertIBS(reader StateReader) *TransactionState {
	ts := NewWithVersionMap(reader, NewVersionMap(nil))
	ts.WithTxContext(0, 0)
	ts.SetVersion(0)
	return ts
}

func committedAccountReader(addr accounts.Address, nonce uint64, balance uint64, code []byte) *fieldReader {
	acc := accounts.NewAccount()
	acc.Nonce = nonce
	acc.Balance = *uint256.NewInt(balance)
	if len(code) > 0 {
		acc.CodeHash = accounts.InternCodeHash(crypto.Keccak256Hash(code))
	}
	return &fieldReader{addr: addr, account: &acc, code: code}
}

func TestJournalRevert_Balance(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x01})
	ts := revertIBS(committedAccountReader(addr, 1, 1000, nil))

	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(500), tracing.BalanceChangeUnspecified))
	got, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(1500), got, "AddBalance raised the balance")

	ts.RevertToSnapshot(snap, nil)
	got, err = ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(1000), got, "revert restores the committed balance")
}

func TestJournalRevert_Nonce(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x02})
	ts := revertIBS(committedAccountReader(addr, 5, 10, nil))

	snap := ts.PushSnapshot()
	require.NoError(t, ts.SetNonce(addr, 9, tracing.NonceChangeUnspecified))
	got, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(9), got, "SetNonce changed the nonce")

	ts.RevertToSnapshot(snap, nil)
	got, err = ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(5), got, "revert restores the committed nonce")
}

func TestJournalRevert_Storage(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x03})
	key := accounts.InternKey([32]byte{0x01})
	acc := accounts.NewAccount()
	acc.Nonce, acc.Incarnation = 1, 1
	reader := &storageReader{addr: addr, account: &acc, storage: map[accounts.StorageKey]uint256.Int{key: *uint256.NewInt(7)}}
	ts := revertIBS(reader)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.SetState(addr, key, *uint256.NewInt(42)))
	got, err := ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(42), got, "SetState changed the slot")

	ts.RevertToSnapshot(snap, nil)
	got, err = ts.GetState(addr, key)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(7), got, "revert restores the committed slot value")
}

func TestJournalRevert_Code(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x04})
	oldCode := []byte{0x60, 0x01}
	ts := revertIBS(committedAccountReader(addr, 1, 1, oldCode))
	oldHash := accounts.InternCodeHash(crypto.Keccak256Hash(oldCode))

	snap := ts.PushSnapshot()
	require.NoError(t, ts.SetCode(addr, []byte{0x60, 0x02, 0x60, 0x03}, tracing.CodeChangeUnspecified))
	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.NotEqual(t, oldHash, hash, "SetCode changed the code hash")

	ts.RevertToSnapshot(snap, nil)
	hash, err = ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, oldHash, hash, "revert restores the committed code hash")
	code, err := ts.GetCode(addr)
	require.NoError(t, err)
	require.Equal(t, oldCode, code, "revert restores the committed code")
}

func TestJournalRevert_Refund(t *testing.T) {
	t.Parallel()
	ts := revertIBS(&emptyReader{})

	snap := ts.PushSnapshot()
	ts.AddRefund(7)
	require.Equal(t, uint64(7), ts.GetRefund(), "AddRefund raised the refund")

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, uint64(0), ts.GetRefund(), "revert restores the refund counter")
}

func TestJournalRevert_AccessListAccount(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x05})
	ts := revertIBS(&emptyReader{})

	snap := ts.PushSnapshot()
	ts.AddAddressToAccessList(addr)
	require.True(t, ts.AddressInAccessList(addr), "address added to the access list")

	ts.RevertToSnapshot(snap, nil)
	require.False(t, ts.AddressInAccessList(addr), "revert removes the address from the access list")
}

func TestJournalRevert_AccessListSlot(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x06})
	slot := accounts.InternKey([32]byte{0x02})
	ts := revertIBS(&emptyReader{})
	ts.AddAddressToAccessList(addr)

	snap := ts.PushSnapshot()
	ts.AddSlotToAccessList(addr, slot)
	_, slotPresent := ts.SlotInAccessList(addr, slot)
	require.True(t, slotPresent, "slot added to the access list")

	ts.RevertToSnapshot(snap, nil)
	_, slotPresent = ts.SlotInAccessList(addr, slot)
	require.False(t, slotPresent, "revert removes the slot from the access list")
}

func TestJournalRevert_TransientStorage(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x07})
	key := TransientKey(*uint256.NewInt(1))
	ts := revertIBS(&emptyReader{})

	ts.SetTransientState(addr, &key, uint256.NewInt(1))
	snap := ts.PushSnapshot()
	ts.SetTransientState(addr, &key, uint256.NewInt(99))
	require.Equal(t, *uint256.NewInt(99), ts.GetTransientState(addr, &key), "SetTransientState set the slot")
	require.Equal(t, kindTransientStorage, ts.journal.entries[len(ts.journal.entries)-1].kind)

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, *uint256.NewInt(1), ts.GetTransientState(addr, &key), "revert restores the transient slot")
}

func TestJournalRevert_Selfdestruct(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x08})
	ts := revertIBS(committedAccountReader(addr, 1, 1000, []byte{0x60, 0x01}))

	snap := ts.PushSnapshot()
	_, err := ts.Selfdestruct(addr, false)
	require.NoError(t, err)
	destructed, err := ts.HasSelfdestructed(addr)
	require.NoError(t, err)
	require.True(t, destructed, "Selfdestruct marked the account")

	ts.RevertToSnapshot(snap, nil)
	destructed, err = ts.HasSelfdestructed(addr)
	require.NoError(t, err)
	require.False(t, destructed, "revert clears the self-destruct")
	bal, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(1000), bal, "revert restores the pre-destruct balance")
}

func TestJournalRevert_FrameApproval(t *testing.T) {
	t.Parallel()
	ts := revertIBS(&emptyReader{})
	payer := accounts.InternAddress([20]byte{0xfa, 0x01})
	ctx := ts.NewFrameContext(&types.FrameTransaction{}, uint256.Int{})
	prevPayer, prevApproved := ctx.Payer, ctx.SenderApproved

	snap := ts.PushSnapshot()
	ctx.SetApproval(true, payer)
	require.True(t, ctx.SenderApproved, "SetApproval set approval")
	require.Equal(t, payer, ctx.Payer, "SetApproval set the payer")

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, prevApproved, ctx.SenderApproved, "revert restores frame approval")
	require.Equal(t, prevPayer, ctx.Payer, "revert restores the frame payer")
}

func TestJournalRevert_FrameStateGas(t *testing.T) {
	t.Parallel()
	ts := revertIBS(&emptyReader{})
	ctx := ts.NewFrameContext(&types.FrameTransaction{Frames: []types.Frame{{Limits: mdgas.MdGas{State: 10}}}}, uint256.Int{})

	snap := ts.PushSnapshot()
	require.True(t, ctx.ChargeStateGas(3))
	require.Equal(t, uint64(3), ctx.Receipts[0].GasUsed.State, "ChargeStateGas charged state gas")

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, uint64(0), ctx.Receipts[0].GasUsed.State, "revert restores the charged state gas")
}

func TestJournalRevert_FrameTransient(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xfa, 0x03})
	key := TransientKey(*uint256.NewInt(1))
	ts := revertIBS(&emptyReader{})
	ts.SetTransientState(addr, &key, uint256.NewInt(55))

	snap := ts.PushSnapshot()
	ts.ResetFrameTransientStorage()
	require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, &key), "frame reset cleared transient storage")

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, *uint256.NewInt(55), ts.GetTransientState(addr, &key), "revert restores transient storage after a frame reset")
}

func TestJournalRevert_VouchStorage(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x08})
	key := TransientKey(*uint256.NewInt(1))
	ts := revertIBS(&emptyReader{})

	snap := ts.PushSnapshot()
	ts.SetVouch(addr, &key, uint256.NewInt(99))
	require.Equal(t, *uint256.NewInt(99), ts.GetVouch(addr, &key), "SetVouch set the slot")

	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, uint256.Int{}, ts.GetVouch(addr, &key), "revert clears the vouch slot")
}

// A storage charge records the frame that owns the refund. Reverting the owner
// change has two branches: a freshly installed owner (no prior owner) is removed,
// and an owner that overwrote an earlier frame's is restored to that earlier frame
// so a later RefillStorageGas returns the gas to the frame that first charged it.
func TestJournalRevert_FrameStorageOwner(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xfa, 0x04})
	key := accounts.InternKey(common.Hash{31: 0x07})

	t.Run("install_then_revert_removes_owner", func(t *testing.T) {
		t.Parallel()
		ts := revertIBS(&emptyReader{})
		ctx := ts.NewFrameContext(&types.FrameTransaction{Frames: []types.Frame{{Limits: mdgas.MdGas{State: 100}}}}, uint256.Int{})

		snap := ts.PushSnapshot()
		ctx.RecordStorageCharge(addr, key)
		require.Equal(t, uint8(1), ctx.storageOwners[frameStorageSlot{addr, key}], "charge installs the current frame as owner")

		ts.RevertToSnapshot(snap, nil)
		_, ok := ctx.storageOwners[frameStorageSlot{addr, key}]
		require.False(t, ok, "revert removes a newly installed storage owner")
	})

	t.Run("overwrite_then_revert_refunds_outer_frame", func(t *testing.T) {
		t.Parallel()
		ts := revertIBS(&emptyReader{})
		ctx := ts.NewFrameContext(&types.FrameTransaction{Frames: []types.Frame{
			{Limits: mdgas.MdGas{State: 100}},
			{Limits: mdgas.MdGas{State: 100}},
		}}, uint256.Int{})

		ctx.Index = 0
		require.True(t, ctx.ChargeStateGas(40))
		ctx.RecordStorageCharge(addr, key)
		require.Equal(t, uint8(1), ctx.storageOwners[frameStorageSlot{addr, key}], "outer frame owns the slot")

		ctx.Index = 1
		snap := ts.PushSnapshot()
		ctx.RecordStorageCharge(addr, key)
		require.Equal(t, uint8(2), ctx.storageOwners[frameStorageSlot{addr, key}], "inner frame overwrites ownership")

		ts.RevertToSnapshot(snap, nil)
		require.Equal(t, uint8(1), ctx.storageOwners[frameStorageSlot{addr, key}], "revert restores the outer frame's ownership")

		ctx.RefillStorageGas(addr, key, 40)
		require.Equal(t, uint64(0), ctx.Receipts[0].GasUsed.State, "refill returns the gas to the outer owner frame")
		require.Equal(t, uint64(0), ctx.Receipts[1].GasUsed.State, "the inner frame is not credited the outer frame's charge")
	})
}

func TestJournalRevert_BalanceCreateOnAbsent(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x09})
	ts := revertIBS(&emptyReader{})

	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(500), tracing.BalanceChangeUnspecified))
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists, "AddBalance created the absent account")
	require.True(t, ts.hasWrite(addr, AddressPath, accounts.NilKey), "create records the AddressPath write OCC needs")
	require.True(t, ts.hasWrite(addr, BalancePath, accounts.NilKey), "the balance write is recorded")

	ts.RevertToSnapshot(snap, nil)
	exists, err = ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists, "revert removes the account created on the balance path")
	bal, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.True(t, bal.IsZero(), "revert restores the absent balance")
	require.False(t, ts.hasWrite(addr, AddressPath, accounts.NilKey), "revert drops the created AddressPath write")
	require.False(t, ts.hasWrite(addr, BalancePath, accounts.NilKey), "revert drops the balance write")
}

func TestJournalRevert_NonceCreateOnAbsent(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0a})
	ts := revertIBS(&emptyReader{})

	snap := ts.PushSnapshot()
	require.NoError(t, ts.SetNonce(addr, 3, tracing.NonceChangeUnspecified))
	exists, err := ts.Exist(addr)
	require.NoError(t, err)
	require.True(t, exists, "SetNonce created the absent account")
	require.True(t, ts.hasWrite(addr, AddressPath, accounts.NilKey), "create records the AddressPath write OCC needs")
	require.True(t, ts.hasWrite(addr, NoncePath, accounts.NilKey), "the nonce write is recorded")

	ts.RevertToSnapshot(snap, nil)
	exists, err = ts.Exist(addr)
	require.NoError(t, err)
	require.False(t, exists, "revert removes the account created on the nonce path")
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(0), nonce, "revert restores the absent nonce")
	require.False(t, ts.hasWrite(addr, AddressPath, accounts.NilKey), "revert drops the created AddressPath write")
	require.False(t, ts.hasWrite(addr, NoncePath, accounts.NilKey), "revert drops the nonce write")
}

// A pre-6780 SELFDESTRUCT marks a live contract for end-of-tx deletion but leaves
// its record readable for the rest of the tx. A same-tx balance or nonce write must
// not resurrect it as a fresh account: the create path runs only for an absent base,
// so the code hash and nonce stay the live contract's, not an empty account's.
func TestSelfdestructThenBalanceKeepsRecord(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0b})
	code := []byte{0x60, 0x01}
	codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
	ts := revertIBS(committedAccountReader(addr, 7, 1000, code))

	_, err := ts.Selfdestruct(addr, false)
	require.NoError(t, err)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(5), tracing.BalanceChangeUnspecified))
	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, codeHash, hash, "a same-tx balance write keeps the destructed contract's code hash")
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(7), nonce, "a same-tx balance write keeps the destructed contract's nonce")

	ts.RevertToSnapshot(snap, nil)
	hash, err = ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, codeHash, hash, "revert leaves the code hash unchanged")
	nonce, err = ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(7), nonce, "revert leaves the nonce unchanged")
}

func TestSelfdestructThenNonceKeepsRecord(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0c})
	code := []byte{0x60, 0x01}
	codeHash := accounts.InternCodeHash(crypto.Keccak256Hash(code))
	ts := revertIBS(committedAccountReader(addr, 7, 1000, code))

	_, err := ts.Selfdestruct(addr, false)
	require.NoError(t, err)

	snap := ts.PushSnapshot()
	require.NoError(t, ts.SetNonce(addr, 9, tracing.NonceChangeUnspecified))
	hash, err := ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, codeHash, hash, "a same-tx nonce write keeps the destructed contract's code hash")

	ts.RevertToSnapshot(snap, nil)
	hash, err = ts.GetCodeHash(addr)
	require.NoError(t, err)
	require.Equal(t, codeHash, hash, "revert leaves the code hash unchanged")
	nonce, err := ts.GetNonce(addr)
	require.NoError(t, err)
	require.Equal(t, uint64(7), nonce, "revert restores the pre-write nonce")
}

func TestJournalRevert_DeferredCredit(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xba, 0x55})
	ts := revertIBS(committedAccountReader(addr, 1, 100, []byte{0x00}))
	ts.EnableDeferredCredits(accounts.NilAddress, accounts.NilAddress)
	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr])
	inner := ts.PushSnapshot()
	got, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(107), got)
	require.Nil(t, ts.DeferredCredits())
	ts.RevertToSnapshot(inner, nil)
	require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr])
	ts.RevertToSnapshot(snap, nil)
	require.Nil(t, ts.DeferredCredits())
	got, err = ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(100), got)
}

func TestDeferredCredit_RepeatedCreditsAddUp(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x58})
	ts := revertIBS(committedAccountReader(addr, 1, 100, []byte{0x00}))
	ts.EnableDeferredCredits(accounts.NilAddress, accounts.NilAddress)
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(5), tracing.BalanceChangeTransfer))
	require.Equal(t, *uint256.NewInt(12), ts.DeferredCredits()[addr])
	ts.RevertToSnapshot(snap, nil)
	require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr])
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(3), tracing.BalanceChangeTransfer))
	got, err := ts.GetBalance(addr)
	require.NoError(t, err)
	require.Equal(t, *uint256.NewInt(110), got)
}

func TestDeferredCredit_AccountChangeMaterializes(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x57})
	for _, tc := range []struct {
		name    string
		change  func(ts *TransactionState) error
		balance uint64
	}{
		{"SetBalance", func(ts *TransactionState) error {
			return ts.SetBalance(addr, *uint256.NewInt(50), tracing.BalanceChangeUnspecified)
		}, 50},
		{"SetNonce", func(ts *TransactionState) error {
			return ts.SetNonce(addr, 2, tracing.NonceChangeUnspecified)
		}, 107},
		{"SetCode", func(ts *TransactionState) error {
			return ts.SetCode(addr, []byte{0x01}, tracing.CodeChangeUnspecified)
		}, 107},
		{"CreateAccount", func(ts *TransactionState) error {
			return ts.CreateAccount(addr, true)
		}, 107},
		{"Selfdestruct", func(ts *TransactionState) error {
			_, err := ts.Selfdestruct(addr, false)
			return err
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ts := revertIBS(committedAccountReader(addr, 1, 100, []byte{0x00}))
			ts.EnableDeferredCredits(accounts.NilAddress, accounts.NilAddress)
			require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
			require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr])
			snap := ts.PushSnapshot()

			require.NoError(t, tc.change(ts))
			require.Nil(t, ts.DeferredCredits(), "the change must turn the credit into a balance write")
			if tc.name != "Selfdestruct" {
				got, err := ts.GetBalance(addr)
				require.NoError(t, err)
				require.Equal(t, *uint256.NewInt(tc.balance), got)
			}

			ts.RevertToSnapshot(snap, nil)
			require.Equal(t, *uint256.NewInt(7), ts.DeferredCredits()[addr], "revert restores the pending credit")
			require.False(t, ts.hasWrite(addr, BalancePath, accounts.NilKey), "revert leaves no balance write")
		})
	}
}

// journalKindRevertCoverage maps every journal entry kind to the test that pins its
// revert behaviour (or the reason it needs none). TestJournalRevertCoverageComplete
// asserts the map covers every kind in [0, kindEnd) so a newly added kind cannot land
// without a revert test.
var journalKindRevertCoverage = map[entryKind]string{
	kindBalance:              "TestJournalRevert_Balance",
	kindDeferredCredit:       "TestJournalRevert_DeferredCredit",
	kindNonce:                "TestJournalRevert_Nonce",
	kindStorage:              "TestJournalRevert_Storage",
	kindCode:                 "TestJournalRevert_Code",
	kindPendingDelegation:    "TestPendingDelegationRevertsAndResets",
	kindRefund:               "TestJournalRevert_Refund",
	kindAccessListAddAccount: "TestJournalRevert_AccessListAccount",
	kindAccessListAddSlot:    "TestJournalRevert_AccessListSlot",
	kindTransientStorage:     "TestJournalRevert_TransientStorage",
	kindTransientSlotsAdded:  "TestJournalRevert_TransientSlotsAdded",
	kindSelfdestruct:         "TestJournalRevert_Selfdestruct (+ selfdestruct_revert_versioned_test)",
	kindCreateObject:         "TestNoMaterialize_CreateRevertDropsCells",
	kindResetObject:          "TestNoMaterialize_RecreateRevertRestoresPrior",
	kindTouch:                "TestNoMaterialize_RevertedTouchNotPublished",
	kindFrameApproval:        "TestJournalRevert_FrameApproval",
	kindFrameStateGas:        "TestJournalRevert_FrameStateGas",
	kindFrameTransient:       "TestJournalRevert_FrameTransient",
	kindFrameStorageOwner:    "TestJournalRevert_FrameStorageOwner",
	kindVouchStorage:         "TestJournalRevert_VouchStorage",
}

func TestJournalRevertCoverageComplete(t *testing.T) {
	t.Parallel()
	for k := range kindEnd {
		if _, ok := journalKindRevertCoverage[k]; !ok {
			t.Fatalf("journal kind %d has no revert-coverage entry: add a characterization test or document why it needs none", k)
		}
	}
	require.Len(t, journalKindRevertCoverage, int(kindEnd), "coverage map has an entry for a kind that no longer exists")
}

func TestJournalDeferredCreditKeepsWarmReads(t *testing.T) {
	addr := accounts.InternAddress([20]byte{0xba, 0x56})
	ts := revertIBS(committedAccountReader(addr, 1, 100, []byte{0x00}))
	ts.EnableDeferredCredits(accounts.NilAddress, accounts.NilAddress)
	snap := ts.PushSnapshot()
	require.NoError(t, ts.AddBalance(addr, *uint256.NewInt(7), tracing.BalanceChangeTransfer))
	require.True(t, ts.warmReadable(addr))
	ts.RevertToSnapshot(snap, nil)
	require.True(t, ts.warmReadable(addr))
	require.Empty(t, ts.DeferredCredits())
}

func TestJournalRevert_TransientSlotsAdded(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0a})
	key := func(i uint64) *TransientKey { k := TransientKey(*uint256.NewInt(i)); return &k }
	ts := revertIBS(&emptyReader{})

	ts.SetTransientState(addr, key(0), uint256.NewInt(10))
	outer := ts.PushSnapshot()
	entries := len(ts.journal.entries)
	for i := uint64(1); i <= 100; i++ {
		ts.SetTransientState(addr, key(i), uint256.NewInt(i))
	}
	require.Equal(t, entries+1, len(ts.journal.entries), "new slots of one snapshot share one journal entry")

	inner := ts.PushSnapshot()
	ts.SetTransientState(addr, key(101), uint256.NewInt(101))
	ts.SetTransientState(addr, key(1), uint256.NewInt(7))
	ts.RevertToSnapshot(inner, nil)
	require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(101)), "inner revert clears a slot added after it")
	require.Equal(t, *uint256.NewInt(1), ts.GetTransientState(addr, key(1)), "inner revert restores an older slot")

	entries = len(ts.journal.entries)
	mid := ts.PushSnapshot()
	ts.SetTransientState(addr, key(101), uint256.NewInt(5))
	require.Equal(t, entries+1, len(ts.journal.entries), "a slot set again after the revert that cleared it is journalled")
	ts.RevertToSnapshot(mid, nil)
	require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(101)), "revert clears the slot set again")

	ts.SetTransientState(addr, key(102), uint256.NewInt(102))
	ts.RevertToSnapshot(outer, nil)
	for i := uint64(1); i <= 102; i++ {
		require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(i)), "outer revert clears slot %d", i)
	}
	require.Equal(t, *uint256.NewInt(10), ts.GetTransientState(addr, key(0)), "outer revert keeps a slot set before it")
}

func transientSlotsAddedEntries(ts *TransactionState) (entries, cleared int) {
	for _, e := range ts.journal.entries {
		if e.kind == kindTransientSlotsAdded {
			entries++
			cleared += int(e.value.Uint64()) - int(e.aux)
		}
	}
	return entries, cleared
}

func TestTransientSlotsAddedInSiblingCallsClearEachSlotOnce(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0b})
	key := func(i uint64) *TransientKey { k := TransientKey(*uint256.NewInt(i)); return &k }
	ts := revertIBS(&emptyReader{})

	outer := ts.PushSnapshot()
	const n = 100
	for i := range uint64(n) {
		call := ts.PushSnapshot()
		ts.SetTransientState(addr, key(i), uint256.NewInt(1))
		ts.PopSnapshot(call)
	}
	cleared := uint64(0)
	for _, e := range ts.journal.entries {
		if e.kind != kindTransientSlotsAdded {
			continue
		}
		require.Equal(t, cleared, e.aux, "each entry starts where the previous one ends")
		require.NoError(t, e.revert(ts))
		cleared = e.value.Uint64()
		for i := range uint64(n) {
			want := *uint256.NewInt(1)
			if i < cleared {
				want = uint256.Int{}
			}
			require.Equal(t, want, ts.GetTransientState(addr, key(i)), "slot %d after clearing up to %d", i, cleared)
		}
	}
	require.Equal(t, uint64(n), cleared, "an enclosing revert clears each added slot once")

	ts.RevertToSnapshot(outer, nil)
	for i := range uint64(n) {
		require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(i)), "slot %d", i)
	}
}

func TestTransientSlotsAddedAfterFinishedCallsShareOneEntry(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0c})
	key := func(i uint64) *TransientKey { k := TransientKey(*uint256.NewInt(i)); return &k }
	ts := revertIBS(&emptyReader{})

	outer := ts.PushSnapshot()
	const n = 100
	for i := range uint64(n) {
		ts.PopSnapshot(ts.PushSnapshot())
		ts.SetTransientState(addr, key(i), uint256.NewInt(1))
	}
	entries, cleared := transientSlotsAddedEntries(ts)
	require.Equal(t, 1, entries, "a finished call cannot be reverted alone, so it does not split the entry")
	require.Equal(t, n, cleared)

	ts.RevertToSnapshot(outer, nil)
	for i := range uint64(n) {
		require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(i)), "slot %d", i)
	}
}

func TestTransientSlotsAddedBetweenStorageRewritesShareOneEntry(t *testing.T) {
	t.Parallel()
	addr := accounts.InternAddress([20]byte{0xba, 0x0d})
	slot := accounts.InternKey([32]byte{0x01})
	key := func(i uint64) *TransientKey { k := TransientKey(*uint256.NewInt(i)); return &k }
	acc := accounts.NewAccount()
	acc.Nonce, acc.Incarnation = 1, 1
	ts := revertIBS(&storageReader{addr: addr, account: &acc, storage: map[accounts.StorageKey]uint256.Int{}})

	outer := ts.PushSnapshot()
	const n = 100
	for i := range uint64(n) {
		require.NoError(t, ts.SetState(addr, slot, *uint256.NewInt(i + 1)))
		ts.SetTransientState(addr, key(i), uint256.NewInt(1))
	}
	entries, cleared := transientSlotsAddedEntries(ts)
	require.Equal(t, 1, entries, "a storage rewrite does not split the entry")
	require.Equal(t, n, cleared)

	ts.RevertToSnapshot(outer, nil)
	for i := range uint64(n) {
		require.Equal(t, uint256.Int{}, ts.GetTransientState(addr, key(i)), "slot %d", i)
	}
}
