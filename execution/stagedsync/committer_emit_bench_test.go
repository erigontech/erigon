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

package stagedsync

import (
	"encoding/binary"
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// BenchmarkEmitTouched folds a block of 10k txs, each writing a sender, a receiver and one slot.
func BenchmarkEmitTouched(b *testing.B) {
	const txs = 10_000
	vm := state.NewVersionMap(nil)
	cc := &commitmentCalculator{updates: newTestUpdates()}
	addr := func(i int) accounts.Address {
		var a [20]byte
		binary.BigEndian.PutUint64(a[12:], uint64(i)+1)
		return accounts.InternAddress(a)
	}
	for tx := range txs {
		ver := state.Version{TxIndex: tx}
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(tx))
		ws := newWS().
			bal(addr(2*tx), ver, *uint256.NewInt(uint64(tx))).nonce(addr(2*tx), ver, 1).
			bal(addr(2*tx+1), ver, *uint256.NewInt(1)).
			stor(addr(2*tx+1), accounts.InternKey(slot), ver, *uint256.NewInt(1)).build()
		vm.FlushWrites(ws, true)
		cc.accumulateTouched(state.NewVersionMapWriteView(ws, vm, tx), nil)
	}
	u := commitment.NewUpdates(commitment.ModeParallel, b.TempDir(), commitment.KeyToHexNibbleHash)
	defer u.Close()
	b.ReportAllocs()
	for b.Loop() {
		u.Reset()
		if err := cc.emitTouched(vm.View(txs+1, nil), u); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAccumulateBAL(b *testing.B) {
	list := make(types.BlockAccessList, 2048)
	for i := range list {
		ac := &list[i]
		binary.BigEndian.PutUint64(ac.Address[12:], uint64(i+1))
		ac.BalanceChanges = []*types.BalanceChange{{Index: 1}, {Index: 3}}
		ac.NonceChanges = []*types.NonceChange{{Index: 1}}
		ac.StorageChanges = []types.SlotChanges{{Slot: accounts.ZeroKey, Changes: []*types.StorageChange{{Index: 2}}}}
	}
	cc := &commitmentCalculator{updates: newTestUpdates(), balBlock: true}
	defer cc.updates.Close()
	b.ReportAllocs()
	for b.Loop() {
		cc.clearTouched()
		cc.accumulateBAL(list, 1, 3)
	}
}

func BenchmarkTouchedSlots(b *testing.B) {
	const slots = 4096
	addr := accounts.InternAddress([20]byte{1})
	writes := newWS().nonce(addr, state.Version{}, 1)
	list := types.BlockAccessList{{
		Address:        addr.Value(),
		NonceChanges:   []*types.NonceChange{{Index: 1, Value: 1}},
		StorageChanges: make([]types.SlotChanges, slots),
	}}
	for i := range slots {
		var key [32]byte
		binary.BigEndian.PutUint64(key[24:], uint64(i))
		slot, value := accounts.InternKey(key), uint256.Int{uint64(i + 1)}
		writes.stor(addr, slot, state.Version{}, value)
		list[0].StorageChanges[i] = types.SlotChanges{Slot: slot, Changes: []*types.StorageChange{{Index: 1, Value: value}}}
	}
	vm := state.NewVersionMap(nil)
	ws := writes.build()
	vm.FlushWrites(ws, true)
	b.Run("feed", func(b *testing.B) {
		cc := &commitmentCalculator{branchPrefetch: newPrefetchRecords(), balBlock: true}
		b.ReportAllocs()
		for b.Loop() {
			cc.clearTouched()
			cc.accumulateTouched(ws, nil)
			if err := cc.emitTouchedFeed(vm.View(1, nil)); err != nil || cc.feed.Keys != slots+1 {
				b.Fatal(cc.feed.Keys, err)
			}
		}
	})
	b.Run("prefetch", func(b *testing.B) {
		p := newPrefetchRecords()
		p.work = make(chan prefetchItem, slots+1)
		cc := &commitmentCalculator{branchPrefetch: p}
		b.ReportAllocs()
		for b.Loop() {
			cc.prefetchBAL(list, hashBALKeys(list))
			if len(p.work) != slots+1 {
				b.Fatal(len(p.work))
			}
			for len(p.work) != 0 {
				<-p.work
			}
		}
	})
}
