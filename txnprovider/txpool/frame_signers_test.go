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

package txpool

import (
	"testing"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/remoteproto"
	"github.com/erigontech/erigon/txnprovider/txpool/txpoolcfg"
	"github.com/stretchr/testify/require"
)

func TestFramePoolSignerLimits(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		canonical, paymaster bool
		limit                int
	}{
		{name: "other", limit: 16},
		{name: "canonical", canonical: true, limit: 64},
		{name: "paymaster other", paymaster: true, limit: 16},
		{name: "paymaster canonical", paymaster: true, canonical: true, limit: 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := chain.AllProtocolChanges.Copy()
			cfg.BogotaTime = common.NewUint64(0)
			ctx, pool, _, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, cfg)
			signer := &remoteproto.FrameSignerDependency{Address: gointerfaces.ConvertAddressToH160(common.Address{9}), CodeAllowed: true, Canonical: tc.canonical, Paymaster: tc.paymaster}
			backend := &frameValidationBackend{payer: common.Address{8}, balance: 100_000_000, paymaster: tc.paymaster, valid: true, signers: []*remoteproto.FrameSignerDependency{signer}}
			pool.ethBackend = backend
			add := func(senderID, payerID int, tip, fee uint64) (*TxnSlot, txpoolcfg.DiscardReason) {
				sender := common.Address{1, byte(senderID)}
				if tc.paymaster {
					backend.payer = common.Address{2, byte(payerID)}
				}
				slot := framePoolSlot(t, sender, tip, fee)
				var txns TxnSlots
				txns.Append(slot, sender[:], true)
				reasons, err := pool.AddLocalTxns(ctx, txns)
				require.NoError(t, err)
				return slot, reasons[0]
			}
			for i := range tc.limit {
				_, reason := add(i, i, 1, 2)
				require.Equal(t, txpoolcfg.Success, reason)
			}
			_, reason := add(tc.limit, tc.limit, 1, 2)
			require.Equal(t, txpoolcfg.FrameSignerLimit, reason)
			replacement, reason := add(0, 0, 2, 4)
			require.Equal(t, txpoolcfg.Success, reason, "a replacement reuses its signer slot")
			if tc.paymaster {
				replacement, reason = add(0, tc.limit+2, 4, 8)
				require.Equal(t, txpoolcfg.Success, reason, "a replacement can transfer its slot to another paymaster")
			}
			_, reason = add(tc.limit, tc.limit, 3, 6)
			require.Equal(t, txpoolcfg.FrameSignerLimit, reason, "replacement preserves the full share")
			signer.Canonical = !tc.canonical
			_, reason = add(tc.limit, 0, 2, 4)
			require.Equal(t, txpoolcfg.Success, reason, "the other digest share remains available")
			signer.Canonical = tc.canonical
			pool.lock.Lock()
			previous := pool.byHash[string(replacement.IDHash[:])]
			pool.removeFromSubPool(previous, "test removal")
			pool.discardLocked(previous, txpoolcfg.Mined)
			pool.lock.Unlock()
			_, reason = add(tc.limit+1, tc.limit+1, 1, 2)
			require.Equal(t, txpoolcfg.Success, reason, "removal releases the signer slot")
		})
	}
}

func TestFramePoolSignerCodeClass(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		initialCodeAllowed      bool
		helper, unwind, reapply bool
		action                  remoteproto.Action
		code                    []byte
		wantRevalidation        bool
	}{
		{name: "code adoption", initialCodeAllowed: true, action: remoteproto.Action_CODE, code: []byte{0}, wantRevalidation: true},
		{name: "adoption unwind", unwind: true, action: remoteproto.Action_CODE, wantRevalidation: true},
		{name: "adoption unwind and reapply", unwind: true, reapply: true, action: remoteproto.Action_CODE},
		{name: "helper changes during reorg", helper: true, unwind: true, reapply: true, action: remoteproto.Action_CODE, wantRevalidation: true},
		{name: "account removed", action: remoteproto.Action_REMOVE, wantRevalidation: true},
		{name: "delegation", initialCodeAllowed: true, action: remoteproto.Action_CODE, code: types.AddressToDelegation(accounts.ZeroAddress)},
		{name: "empty code", initialCodeAllowed: true, action: remoteproto.Action_CODE},
		{name: "other rejected code", action: remoteproto.Action_CODE, code: []byte{1}},
		{name: "helper retains code dependency", initialCodeAllowed: true, helper: true, action: remoteproto.Action_CODE, code: types.AddressToDelegation(accounts.ZeroAddress), wantRevalidation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := chain.AllProtocolChanges.Copy()
			cfg.BogotaTime = common.NewUint64(0)
			ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, cfg)
			address := common.Address{9}
			signer := &remoteproto.FrameSignerDependency{Address: gointerfaces.ConvertAddressToH160(address), CodeAllowed: tc.initialCodeAllowed}
			backend := &frameValidationBackend{payer: sender, balance: 100_000_000, valid: true, signers: []*remoteproto.FrameSignerDependency{signer}}
			if tc.helper {
				backend.dependencies = append(backend.dependencies, signer.Address)
			}
			pool.ethBackend = backend
			slot := framePoolSlot(t, sender, 1, 2)
			var txns TxnSlots
			txns.Append(slot, sender[:], true)
			reasons, err := pool.AddLocalTxns(ctx, txns)
			require.NoError(t, err)
			require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
			backend.calls = nil
			backend.valid = false
			headCode := tc.code
			change := newBlockChangeForAccounts(common.Hash{1}, 0)
			if tc.unwind {
				change.ChangeBatch[0].Direction = remoteproto.Direction_UNWIND
			}
			change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{Address: signer.Address, Action: tc.action}}
			if tc.reapply {
				headCode = []byte{0}
				change.ChangeBatch = append(change.ChangeBatch, &remoteproto.StateChange{
					BlockHeight: 1,
					BlockHash:   gointerfaces.ConvertHashToH256(common.Hash{2}),
					Direction:   remoteproto.Direction_FORWARD,
					Changes:     []*remoteproto.AccountChange{{Address: signer.Address, Action: remoteproto.Action_CODE}},
				})
			}
			if len(headCode) > 0 {
				writeCoreCode(t, pool, address, headCode)
			}
			require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
			if tc.wantRevalidation {
				require.Equal(t, []common.Hash{slot.IDHash}, backend.calls)
				require.NotContains(t, pool.byHash, string(slot.IDHash[:]))
				require.Empty(t, pool.frameSignerReservations)
			} else {
				require.Empty(t, backend.calls)
				require.Contains(t, pool.byHash, string(slot.IDHash[:]))
			}
		})
	}
}

func TestFramePoolSignerRevalidationLimit(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, _ := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, cfg)
	full, changing := common.Address{9}, common.Address{10}
	dependency := &remoteproto.FrameSignerDependency{Address: gointerfaces.ConvertAddressToH160(full), CodeAllowed: true}
	backend := &frameValidationBackend{payer: common.Address{8}, balance: 100_000_000, valid: true, signers: []*remoteproto.FrameSignerDependency{dependency}}
	pool.ethBackend = backend
	var last *TxnSlot
	for i := 0; i <= frameSignerOtherLimit; i++ {
		if i == frameSignerOtherLimit {
			dependency.Address = gointerfaces.ConvertAddressToH160(changing)
		}
		sender := common.Address{1, byte(i)}
		last = framePoolSlot(t, sender, 1, 2)
		var txns TxnSlots
		txns.Append(last, sender[:], true)
		reasons, err := pool.AddLocalTxns(ctx, txns)
		require.NoError(t, err)
		require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	}
	dependency.Address = gointerfaces.ConvertAddressToH160(full)
	backend.calls = nil
	writeCoreCode(t, pool, changing, []byte{0})
	change := newBlockChangeForAccounts(common.Hash{1}, 0)
	change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{Address: gointerfaces.ConvertAddressToH160(changing), Action: remoteproto.Action_CODE}}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, []common.Hash{last.IDHash}, backend.calls)
	require.NotContains(t, pool.byHash, string(last.IDHash[:]))
	require.NotContains(t, pool.frameSignerReservations, frameSignerShare{address: changing})
	require.Equal(t, frameSignerOtherLimit, pool.frameSignerReservations[frameSignerShare{address: full}])
	known, err := pool.IdHashKnown(nil, last.IDHash[:])
	require.NoError(t, err)
	require.True(t, known, "a signer-limit rejection during revalidation must suppress another fetch")
}

func TestFramePoolParksSignerWhenAnnouncedCodeIsNotCommitted(t *testing.T) {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.BogotaTime = common.NewUint64(0)
	ctx, pool, _, _, sender := newTestPoolWithFundedSender(t, accounts.EmptyCodeHash, cfg)
	address := common.Address{9}
	signer := &remoteproto.FrameSignerDependency{Address: gointerfaces.ConvertAddressToH160(address), CodeAllowed: true}
	backend := &frameValidationBackend{payer: sender, balance: 100_000_000, valid: true, signers: []*remoteproto.FrameSignerDependency{signer}}
	pool.ethBackend = backend
	slot := framePoolSlot(t, sender, 1, 2)
	var txns TxnSlots
	txns.Append(slot, sender[:], true)
	reasons, err := pool.AddLocalTxns(ctx, txns)
	require.NoError(t, err)
	require.Equal(t, []txpoolcfg.DiscardReason{txpoolcfg.Success}, reasons)
	backend.calls = nil

	// The announced account names code that the database does not hold yet.
	account := accounts.Account{CodeHash: accounts.InternCodeHash(crypto.Keccak256Hash([]byte{1}))}
	change := newBlockChangeForAccounts(common.Hash{1}, 0)
	change.ChangeBatch[0].Changes = []*remoteproto.AccountChange{{Address: signer.Address, Action: remoteproto.Action_UPSERT_CODE, Data: accounts.SerialiseV3(&account)}}
	require.NoError(t, pool.OnNewBlock(ctx, change, TxnSlots{}, TxnSlots{}, TxnSlots{}))
	require.Equal(t, []common.Hash{slot.IDHash}, backend.calls)
}
