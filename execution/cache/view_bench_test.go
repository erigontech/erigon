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

package cache

import (
	"bytes"
	"testing"

	"github.com/erigontech/erigon/db/kv"
)

func BenchmarkStateCacheReadView(b *testing.B) {
	sc := closeOnCleanup(b, NewStateCache(1<<20, 1<<20, 1<<20, 1<<20))
	ap := sc.Applier()
	ap.Initialize(1)
	updates := make([]StateUpdate, 256)
	for i := range updates {
		key := append(makeAddr(i), make([]byte, 32)...)
		updates[i] = StateUpdate{Domain: kv.StorageDomain, Key: key, Value: []byte{1, byte(i)}, TxNum: 5}
	}
	ap.Publish(1, 2, updates)
	frontier := frontierAtVersion(6, 2)
	view := sc.View(frontier)

	b.Run("Bind", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if !sc.View(frontier).CanFill() {
				b.Fatal("current frontier rejected")
			}
		}
	})

	type memoEntry struct {
		value []byte
		txNum uint64
	}
	populate := func(b *testing.B) map[string]memoEntry {
		memo := make(map[string]memoEntry, len(updates))
		for _, u := range updates {
			v, txNum, ok := view.GetVisible(u.Domain, u.Key)
			if !ok || txNum != u.TxNum || !bytes.Equal(v, u.Value) {
				b.Fatalf("seed %x: got %x at %d, hit=%t, want %x at %d", u.Key, v, txNum, ok, u.Value, u.TxNum)
			}
			memo[string(u.Key)] = memoEntry{bytes.Clone(v), txNum}
		}
		if len(memo) != len(updates) {
			b.Fatalf("got %d distinct keys, want %d", len(memo), len(updates))
		}
		return memo
	}
	b.Run("PopulateMemo256", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			populate(b)
		}
	})

	benchHits := func(name string, get func([]byte) ([]byte, uint64, bool)) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for i := 0; pb.Next(); i++ {
					u := &updates[i%len(updates)]
					v, txNum, ok := get(u.Key)
					if !ok || txNum != u.TxNum || !bytes.Equal(v, u.Value) {
						b.Errorf("key %x: got %x at %d, hit=%t, want %x at %d", u.Key, v, txNum, ok, u.Value, u.TxNum)
						return
					}
				}
			})
		})
	}
	benchHits("Current/GetWithTxNum", func(key []byte) ([]byte, uint64, bool) {
		return view.GetWithTxNum(kv.StorageDomain, key)
	})
	benchHits("Current/GetVisible", func(key []byte) ([]byte, uint64, bool) {
		return view.GetVisible(kv.StorageDomain, key)
	})

	memo := populate(b)
	next := make([]StateUpdate, len(updates))
	for i, u := range updates {
		next[i] = StateUpdate{Domain: u.Domain, Key: u.Key, Value: []byte{2, byte(i)}, TxNum: 30}
	}
	ap.Publish(2, 3, next)
	current := sc.View(frontierAtVersion(31, 3))
	for _, u := range next {
		v, txNum, ok := current.GetVisible(u.Domain, u.Key)
		if !ok || txNum != u.TxNum || !bytes.Equal(v, u.Value) {
			b.Fatalf("replacement %x: got %x at %d, hit=%t, want %x at %d", u.Key, v, txNum, ok, u.Value, u.TxNum)
		}
		if _, _, hit := view.GetVisible(u.Domain, u.Key); hit {
			b.Fatalf("pinned view hit a replaced key %x", u.Key)
		}
	}

	memoHit := func(key []byte) ([]byte, uint64, bool) {
		entry, ok := memo[string(key)]
		return entry.value, entry.txNum, ok
	}
	benchHits("Pinned/Memo", memoHit)
	benchHits("Pinned/GetVisibleThenMemo", func(key []byte) ([]byte, uint64, bool) {
		if v, txNum, ok := view.GetVisible(kv.StorageDomain, key); ok {
			return v, txNum, true
		}
		return memoHit(key)
	})
}
