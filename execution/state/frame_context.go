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
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// FrameContext shares transaction-wide approvals and gas accounting across frames
// and nested calls. Rolling back a frame or atomic batch restores
// journaled approvals and state-gas charges to the chosen snapshot. Execution gas
// remains charged.
type FrameContext struct {
	Transaction    *types.FrameTransaction
	Receipts       []types.FrameReceipt
	Index          int
	Payer          accounts.Address
	SenderApproved bool
	MaxCost        uint256.Int
	journal        *journal
	undo           journalExtra
	claims         map[string]struct{}        // keyed by verifier address followed by resolved claim bytes
	storageOwners  map[frameStorageSlot]uint8 // Charging frame index plus one; zero means no outstanding charge.

	// The signature hash depends only on transaction data and survives frame reverts.
	sigHash40    [types.SigHash40Size]byte
	sigHash40Set bool
}

type frameStorageSlot struct {
	address accounts.Address
	key     accounts.StorageKey
}

func (ts *TransactionState) NewFrameContext(tx *types.FrameTransaction, maxCost uint256.Int) *FrameContext {
	ctx := &FrameContext{Transaction: tx, Receipts: make([]types.FrameReceipt, len(tx.Frames)), MaxCost: maxCost, journal: ts.journal}
	ctx.undo.frame = ctx
	ctx.storageOwners = make(map[frameStorageSlot]uint8)
	return ctx
}

// SigHash40 is the 40-byte signature hash, computed once per transaction.
func (ctx *FrameContext) SigHash40() [types.SigHash40Size]byte {
	if !ctx.sigHash40Set {
		ctx.sigHash40 = ctx.Transaction.SigHash40()
		ctx.sigHash40Set = true
	}
	return ctx.sigHash40
}

// SigningHash is the canonical 32-byte signature hash.
func (ctx *FrameContext) SigningHash() common.Hash {
	h := ctx.SigHash40()
	return common.BytesToHash(h[:length.Hash])
}

func claimKey(verifier common.Address, claim []byte) string {
	key := make([]byte, 0, length.Addr+len(claim))
	key = append(key, verifier[:]...)
	key = append(key, claim...)
	return string(key)
}

// RecordClaim makes a verified claim available to later frames. PROOF frames
// run first and reject the transaction on failure. No later frame or atomic
// batch can roll back a claim, so claims need no journal.
func (ctx *FrameContext) RecordClaim(verifier common.Address, claim []byte) {
	if ctx.claims == nil {
		ctx.claims = make(map[string]struct{})
	}
	ctx.claims[claimKey(verifier, claim)] = struct{}{}
}

func (ctx *FrameContext) HasClaim(verifier common.Address, claim []byte) bool {
	_, ok := ctx.claims[claimKey(verifier, claim)]
	return ok
}

// HasSecp256k1TransactionSignature checks for a verified claim over this
// transaction's 32-byte signature hash under the sender's address key.
func (ctx *FrameContext) HasSecp256k1TransactionSignature(address common.Address) bool {
	claim := types.FrameClaim{Verifier: types.FrameSecp256k1Verifier, Key: address.Hash()}
	return ctx.HasClaim(claim.Verifier, claim.ClaimBytes(ctx.SigningHash()))
}

// ResetFrameTransientStorage isolates transient storage between transaction
// frames. The reset is journaled so an enclosing batch or transaction rollback can undo it.
// The vouch store is tx-scoped and must survive across frames, so it is not reset here.
func (ts *TransactionState) ResetFrameTransientStorage() {
	if len(ts.transientStorage) > 0 {
		ts.journal.push(journalEntry{kind: kindFrameTransient, extra: &journalExtra{prevTransient: ts.transientStorage}})
		ts.transientStorage = newTransientStorage()
	}
}

func (ctx *FrameContext) StateGasLeft() uint64 {
	return ctx.Transaction.Frames[ctx.Index].Limits.State - ctx.Receipts[ctx.Index].GasUsed.State
}

func (ctx *FrameContext) ChargeStateGas(amount uint64) bool {
	if amount > ctx.StateGasLeft() {
		return false
	}
	used := &ctx.Receipts[ctx.Index].GasUsed.State
	ctx.journal.push(journalEntry{kind: kindFrameStateGas, flags: uint8(ctx.Index), aux: *used, extra: &ctx.undo})
	*used += amount
	return true
}

func (ctx *FrameContext) SetApproval(senderApproved bool, payer accounts.Address) {
	var flags uint8
	if ctx.SenderApproved {
		flags = 1
	}
	ctx.journal.push(journalEntry{kind: kindFrameApproval, account: ctx.Payer, flags: flags, extra: &ctx.undo})
	ctx.SenderApproved, ctx.Payer = senderApproved, payer
}

func (ctx *FrameContext) RecordStorageCharge(address accounts.Address, key accounts.StorageKey) {
	ctx.setStorageOwner(address, key, uint8(ctx.Index+1))
}

func (ctx *FrameContext) setStorageOwner(address accounts.Address, key accounts.StorageKey, owner uint8) {
	slot := frameStorageSlot{address, key}
	ctx.journal.push(journalEntry{kind: kindFrameStorageOwner, account: address, key: key, flags: ctx.storageOwners[slot], extra: &ctx.undo})
	if owner == 0 {
		delete(ctx.storageOwners, slot)
	} else {
		ctx.storageOwners[slot] = owner
	}
}

func (ctx *FrameContext) RefillStorageGas(address accounts.Address, key accounts.StorageKey, amount uint64) {
	owner := ctx.storageOwners[frameStorageSlot{address, key}]
	if owner == 0 {
		panic("storage refill without frame owner")
	}
	// Return the charge to the frame that created the slot. A later frame may
	// clear it, but must not gain spendable state gas from an earlier frame.
	ctx.refillStateGas(int(owner)-1, amount)
	ctx.setStorageOwner(address, key, 0)
}

func (ctx *FrameContext) RefillStateGas(amount uint64) { ctx.refillStateGas(ctx.Index, amount) }

func (ctx *FrameContext) refillStateGas(index int, amount uint64) {
	used := &ctx.Receipts[index].GasUsed.State
	if *used < amount {
		panic("frame state gas refill exceeds charge")
	}
	ctx.journal.push(journalEntry{kind: kindFrameStateGas, flags: uint8(index), aux: *used, extra: &ctx.undo})
	*used -= amount
}
