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

package solid

import (
	"encoding/binary"
	"math/rand"
	"runtime"
	"slices"
	"testing"
)

const mainnetBalances = 2_413_613

var benchUint64Sink uint64

func newMainnetBalances(b *testing.B) Uint64ListSSZ {
	b.Helper()
	rng := rand.New(rand.NewSource(1))
	buf := make([]byte, mainnetBalances*8)
	for i := range mainnetBalances {
		binary.LittleEndian.PutUint64(buf[i*8:], 32_000_000_000+rng.Uint64()%1_000_000_000)
	}
	list := NewUint64ListSSZ(1 << 40)
	if err := list.DecodeSSZ(buf, 0); err != nil {
		b.Fatal(err)
	}
	if _, err := list.HashSSZ(); err != nil {
		b.Fatal(err)
	}
	return list
}

// slotBalanceWrites models one block: the sync aggregate writes its 512 members,
// clustered into 341 regions of 1024 balances, plus 16 withdrawals and the proposer.
func slotBalanceWrites() []int {
	rng := rand.New(rand.NewSource(2))
	regions := rng.Perm(mainnetBalances / 1024)[:341]
	idx := make([]int, 0, 529)
	for i := range 512 {
		idx = append(idx, regions[i%len(regions)]*1024+rng.Intn(1024))
	}
	start := rng.Intn(mainnetBalances - 16)
	for i := range 16 {
		idx = append(idx, start+i)
	}
	return append(idx, rng.Intn(mainnetBalances))
}

// epochBalanceWrites models rewards and penalties: about one third of the
// indices, in ascending order.
func epochBalanceWrites() []int {
	rng := rand.New(rand.NewSource(3))
	idx := make([]int, 0, mainnetBalances/3+1)
	for i := range mainnetBalances {
		if rng.Intn(3) == 0 {
			idx = append(idx, i)
		}
	}
	return idx
}

func hashOrFatal(b *testing.B, list Uint64ListSSZ) {
	if _, err := list.HashSSZ(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkUint64ListCopy(b *testing.B) {
	src := newMainnetBalances(b)
	dst := NewUint64ListSSZ(1 << 40)
	b.ReportAllocs()
	for b.Loop() {
		src.CopyTo(dst)
	}
}

func benchmarkWritesAfterCopy(b *testing.B, idx []int, hash bool) {
	src := newMainnetBalances(b)
	dst := NewUint64ListSSZ(1 << 40)
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		src.CopyTo(dst)
		b.StartTimer()
		for _, i := range idx {
			dst.Set(i, dst.Get(i)+uint64(n)+1)
		}
		if hash {
			hashOrFatal(b, dst)
		}
	}
}

func BenchmarkUint64ListSlotWritesAfterCopy(b *testing.B) {
	benchmarkWritesAfterCopy(b, slotBalanceWrites(), false)
}

func BenchmarkUint64ListHashAfterSlotWrites(b *testing.B) {
	benchmarkWritesAfterCopy(b, slotBalanceWrites(), true)
}

func BenchmarkUint64ListEpochWritesAfterCopy(b *testing.B) {
	benchmarkWritesAfterCopy(b, epochBalanceWrites(), true)
}

// BenchmarkUint64ListInactivityScoresAfterCopy models process_inactivity_scores
// outside a leak: scattered writes of an unchanged zero score, and real changes
// for a few hundred validators in one region.
func BenchmarkUint64ListInactivityScoresAfterCopy(b *testing.B) {
	src := NewUint64ListSSZ(1 << 40)
	if err := src.DecodeSSZ(make([]byte, mainnetBalances*8), 0); err != nil {
		b.Fatal(err)
	}
	hashOrFatal(b, src)
	rng := rand.New(rand.NewSource(4))
	missed := make([]int, 40_000)
	for i := range missed {
		missed[i] = rng.Intn(mainnetBalances)
	}
	slices.Sort(missed)
	changed := make([]int, 300)
	for i := range changed {
		changed[i] = 1_000_000 + i
	}
	dst := NewUint64ListSSZ(1 << 40)
	var before, after runtime.MemStats
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		b.StopTimer()
		src.CopyTo(dst)
		runtime.ReadMemStats(&before)
		b.StartTimer()
		for _, i := range missed {
			dst.Set(i, 0)
		}
		for _, i := range changed {
			dst.Set(i, uint64(n)+4)
		}
		hashOrFatal(b, dst)
		b.StopTimer()
		runtime.ReadMemStats(&after)
		b.StartTimer()
	}
	b.ReportMetric(float64(after.TotalAlloc-before.TotalAlloc), "bytes-last-epoch")
}

func BenchmarkUint64ListGet(b *testing.B) {
	list := newMainnetBalances(b)
	random := rand.New(rand.NewSource(5)).Perm(mainnetBalances)
	b.Run("sequential", func(b *testing.B) {
		for n := range b.N {
			benchUint64Sink += list.Get(n % mainnetBalances)
		}
	})
	b.Run("random", func(b *testing.B) {
		for n := range b.N {
			benchUint64Sink += list.Get(random[n%mainnetBalances])
		}
	})
	b.Run("range", func(b *testing.B) {
		for range b.N / mainnetBalances {
			list.Range(func(_ int, v uint64, _ int) bool {
				benchUint64Sink += v
				return true
			})
		}
	})
}

func BenchmarkUint64ListSet(b *testing.B) {
	list := newMainnetBalances(b)
	random := rand.New(rand.NewSource(6)).Perm(mainnetBalances)
	b.Run("sequential", func(b *testing.B) {
		for n := range b.N {
			list.Set(n%mainnetBalances, uint64(n))
		}
	})
	b.Run("random", func(b *testing.B) {
		for n := range b.N {
			list.Set(random[n%mainnetBalances], uint64(n))
		}
	})
}

// BenchmarkUint64ListRetainedPerCopy reports the heap a hashed copy keeps,
// fresh and after one block of writes.
func BenchmarkUint64ListRetainedPerCopy(b *testing.B) {
	src := newMainnetBalances(b)
	idx := slotBalanceWrites()
	heap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}
	var copied, written uint64
	for range b.N {
		b.StopTimer()
		before := heap()
		dst := NewUint64ListSSZ(1 << 40)
		src.CopyTo(dst)
		hashOrFatal(b, dst)
		copied = heap() - before
		for _, i := range idx {
			dst.Set(i, dst.Get(i)+1)
		}
		hashOrFatal(b, dst)
		written = heap() - before
		runtime.KeepAlive(dst)
		b.StartTimer()
	}
	runtime.KeepAlive(src)
	b.ReportMetric(float64(copied), "bytes-per-copy")
	b.ReportMetric(float64(written), "bytes-after-slot")
}
