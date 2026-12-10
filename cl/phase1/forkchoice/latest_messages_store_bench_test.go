package forkchoice

import (
	"testing"

	"github.com/erigontech/erigon/common"
)

// One validator updates its vote while many other validators hold distinct votes.
func BenchmarkLatestMessagesStoreSetWithPinnedMessages(b *testing.B) {
	l := newLatestMessagesStore(100_000)
	for i := range 10_000 {
		l.set(i, LatestMessage{Epoch: uint64(i + 1), Root: common.Hash{byte(i), byte(i >> 8), 0x01}, Slot: uint64(i)})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.set(50_000, LatestMessage{Epoch: uint64(i + 20_000), Root: common.Hash{0xaa}, Slot: uint64(i)})
	}
}

const benchMainnetValidators = 2_420_000

func newPopulatedLatestMessagesStore(n int) *latestMessagesStore {
	l := newLatestMessagesStore(n)
	for i := 0; i < n; i += 3 {
		l.set(i, LatestMessage{Epoch: 100, Slot: 3200, Root: common.Hash{byte(i), byte(i >> 8), 0x01}})
	}
	return l
}

func BenchmarkLatestMessagesStoreWarmSet(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	m := LatestMessage{Epoch: 101, Slot: 3232, Root: common.Hash{0xaa}, PayloadPresent: true}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.set(1_000_000+i%1000, m)
	}
}

func BenchmarkLatestMessagesStoreWarmGet(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = l.get((i * 7919) % benchMainnetValidators)
	}
}

func BenchmarkLatestMessagesStoreSlotUpdates31k(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range 31_000 {
			l.set(j*70, LatestMessage{Epoch: 101, Slot: uint64(3232 + i%2), Root: common.Hash{0xbb, byte(i)}})
		}
	}
}

func BenchmarkLatestMessagesStoreOverflow(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	m := LatestMessage{Epoch: 1 << 40, Slot: 1 << 41, Root: common.Hash{0xcc}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.set(1000+i%1000, m)
		_, _ = l.get(1000 + i%1000)
	}
}

func BenchmarkLatestMessagesStoreGrowth(b *testing.B) {
	b.StopTimer()
	for i := 0; i < b.N; i++ {
		l := newPopulatedLatestMessagesStore(benchMainnetValidators)
		b.StartTimer()
		l.set(benchMainnetValidators+benchMainnetValidators/8, LatestMessage{Epoch: 1, Root: common.Hash{1}})
		b.StopTimer()
	}
}

func BenchmarkLatestMessagesStoreScan(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := l.latestMessagesCount()
		for j := range n {
			_, _ = l.get(j)
		}
	}
}

func BenchmarkLatestMessagesStoreViewScan(b *testing.B) {
	l := newPopulatedLatestMessagesStore(benchMainnetValidators)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		view, release := l.readView()
		for j := range view.len() {
			_, _ = view.get(j)
		}
		release()
	}
}
