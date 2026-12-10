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

package branchcache

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/erigontech/erigon/common/cachebudget"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/nibbles"
)

func BenchmarkContractHashFromPrefix(b *testing.B) {
	prefix := make([]byte, 34)
	for i := range prefix {
		prefix[i] = byte(i * 37)
	}
	prefix[0] = 0x1a
	for b.Loop() {
		_, _ = ContractHashFromPrefix(prefix)
	}
}

func BenchmarkBranchCachePrefetch(b *testing.B) {
	raw, err := os.ReadFile("testdata/26598818.keys")
	if err != nil {
		b.Fatal(err)
	}
	var block, transfers [][][]byte
	for line := range bytes.FieldsSeq(raw) {
		key, err := hex.DecodeString(string(line))
		if err != nil {
			b.Fatal(err)
		}
		block = append(block, prefetchBranches(key))
	}
	for i := range 2 * 214 {
		var addr [20]byte
		binary.BigEndian.PutUint64(addr[12:], uint64(i))
		transfers = append(transfers, prefetchBranches(addr[:]))
	}
	for _, workers := range []int{1, 8, 16} {
		b.Run(fmt.Sprintf("syntheticBlock26598818/workers%d", workers), func(b *testing.B) {
			benchmarkPrefetchBlock(b, block, workers, false)
		})
		b.Run(fmt.Sprintf("transfers/workers%d", workers), func(b *testing.B) {
			benchmarkPrefetchBlock(b, transfers, workers, false)
		})
		b.Run(fmt.Sprintf("warmTransfers/workers%d", workers), func(b *testing.B) {
			benchmarkPrefetchBlock(b, transfers, workers, true)
		})
	}
}

func prefetchBranches(key []byte) [][]byte {
	path := commitment.KeyToHexNibbleHash(key)
	var prefixes [][]byte
	for depth := 0; depth <= 7; depth++ {
		prefixes = append(prefixes, nibbles.HexToCompact(path[:depth]))
	}
	if len(path) > 64 {
		for depth := 64; depth <= 68; depth++ {
			prefixes = append(prefixes, nibbles.HexToCompact(path[:depth]))
		}
	}
	return prefixes
}

func benchmarkPrefetchBlock(b *testing.B, paths [][][]byte, workers int, warm bool) {
	const readers = 4
	prevBudget := cachebudget.Global
	cachebudget.Global = cachebudget.New(2 * DefaultBranchCacheTailCapacity * tailEntryBytes)
	b.Cleanup(func() { cachebudget.Global = prevBudget })

	data := make([]byte, 512)
	var fillTime, concReadTime, postReadTime time.Duration
	var concHitsTotal, concMissesTotal, postHitsTotal, postMissesTotal int64
	var reads int
	for _, path := range paths {
		reads += len(path)
	}
	filled := make([][][]byte, workers)
	var cache *BranchCache
	if warm {
		cache = NewBranchCache(DefaultBranchCacheTailCapacity)
		b.Cleanup(cache.Close)
		tail := cache.tailForWrite()
		for i := 0; tail.curCap.Load() < tail.maxCap; i++ {
			if i == 2*DefaultBranchCacheTailCapacity {
				b.Fatal("tail did not reach capacity")
			}
			key := binary.BigEndian.AppendUint64(nil, uint64(i))
			cache.Fill(key, data, 1, 1)
		}
		for _, path := range paths {
			for _, p := range path {
				cache.Fill(p, data, 1, 1)
			}
		}
	}
	for b.Loop() {
		b.StopTimer()
		if warm {
			for i := 0; i < len(paths); i += 16 {
				path := paths[i]
				cache.Invalidate(path[len(path)-1])
			}
		} else {
			cache = NewBranchCache(DefaultBranchCacheTailCapacity)
		}
		var fillers, concFold, postFold sync.WaitGroup
		start := make(chan struct{})
		postStart := make(chan struct{})
		var concElapsed, postElapsed [readers]time.Duration
		var concHits, concMisses, postHits, postMisses [readers]int64
		for w := range workers {
			fillers.Go(func() {
				batch := filled[w][:0]
				<-start
				for i := w; i < len(paths); i += workers {
					for _, p := range paths[i] {
						if _, _, ok := cache.Get(p); !ok {
							cache.Fill(p, data, 1, 1)
							batch = append(batch, p)
						}
					}
				}
				filled[w] = batch
			})
		}
		for r := range readers {
			concFold.Go(func() {
				<-start
				t := time.Now()
				var hits, misses int64
				for i := len(paths) - 1 - r; i >= 0; i -= readers {
					for _, p := range paths[i] {
						if _, _, ok := cache.Get(p); ok {
							hits++
						} else {
							misses++
						}
					}
				}
				concElapsed[r] = time.Since(t)
				concHits[r] = hits
				concMisses[r] = misses
			})
			postFold.Go(func() {
				<-postStart
				t := time.Now()
				var hits, misses int64
				for i := len(paths) - 1 - r; i >= 0; i -= readers {
					for _, p := range paths[i] {
						if _, _, ok := cache.Get(p); ok {
							hits++
						} else {
							misses++
						}
					}
				}
				postElapsed[r] = time.Since(t)
				postHits[r] = hits
				postMisses[r] = misses
			})
		}
		b.StartTimer()
		t := time.Now()
		close(start)
		fillers.Wait()
		fillTime += time.Since(t)
		concFold.Wait()
		close(postStart)
		postFold.Wait()
		b.StopTimer()
		for r := range readers {
			concReadTime += concElapsed[r]
			concHitsTotal += concHits[r]
			concMissesTotal += concMisses[r]
			postReadTime += postElapsed[r]
			postHitsTotal += postHits[r]
			postMissesTotal += postMisses[r]
		}
		if !warm {
			cache.Close()
		}
		b.StartTimer()
	}
	unique := map[string]struct{}{}
	stripes := map[*sync.Mutex]int{}
	var total, busiest int
	for _, batch := range filled {
		for _, p := range batch {
			stripe := cache.putStripe(p)
			stripes[stripe]++
			busiest = max(busiest, stripes[stripe])
			unique[string(p)] = struct{}{}
			total++
		}
	}
	b.ReportMetric(float64(fillTime.Nanoseconds())/float64(b.N), "ns/fill-block")
	b.ReportMetric(float64(concReadTime.Nanoseconds())/float64(b.N*reads), "ns/concurrent-Get")
	b.ReportMetric(float64(concHitsTotal)/float64(b.N), "concurrent-hits/op")
	b.ReportMetric(float64(concMissesTotal)/float64(b.N), "concurrent-misses/op")
	b.ReportMetric(float64(postReadTime.Nanoseconds())/float64(b.N*reads), "ns/postfill-Get")
	b.ReportMetric(float64(postHitsTotal)/float64(b.N), "postfill-hits/op")
	b.ReportMetric(float64(postMissesTotal)/float64(b.N), "postfill-misses/op")
	b.ReportMetric(float64(total), "fills/last-block")
	b.ReportMetric(float64(total-len(unique)), "repeat-fills/last-block")
	b.ReportMetric(float64(len(stripes)), "stripes/last-block")
	b.ReportMetric(float64(busiest), "max-fills/stripe")
}
