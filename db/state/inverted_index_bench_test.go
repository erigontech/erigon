package state

import (
	"encoding/binary"
	"testing"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
)

// BenchmarkInvertedIndexSeekInFiles measures the per-seek cost of the file-scan path.
// Run with II_LRU_ENABLED=false to bypass the seek cache, otherwise the cache short-circuits
// before the sequence decoding this is meant to measure.
func BenchmarkInvertedIndexSeekInFiles(b *testing.B) {
	db, ii, txs := filledInvIndexOfSize(b, 1000, 16, 31)
	ctx := b.Context()

	tx, err := db.BeginRw(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer tx.Rollback()
	for step := kv.Step(0); step < kv.Step(txs/ii.stepSize)-1; step++ {
		if err := ii.collateBuildIntegrate(ctx, step, tx, background.NewProgressSet()); err != nil {
			b.Fatal(err)
		}
	}

	iit := ii.beginForTests()
	defer iit.Close()
	if len(iit.files) == 0 {
		b.Fatal("no visible files: benchmark would not reach the seek path")
	}

	keys := make([][8]byte, 31)
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i][:], uint64(i+1))
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := keys[i%len(keys)]
		if _, _, err := iit.seekInFiles(k[:], uint64(i%900)); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIISeekInFilesCacheHit(b *testing.B) {
	requireIISeekCache(b)
	iit := storageDomainTxWithFileKey(b, equalHashSalt, equalHashKeyA, []byte{1}).ht.iit
	if found, _, err := iit.seekInFiles(equalHashKeyA, 0); err != nil || !found {
		b.Fatal(found, err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := iit.seekInFiles(equalHashKeyA, 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkIISeekInFilesCacheInsert(b *testing.B) {
	requireIISeekCache(b)
	c := NewIISeekInFilesCache()
	b.ReportAllocs()
	for i := uint64(0); b.Loop(); i++ {
		c.add(equalHashKeyA, i*0x9E3779B97F4A7C15, iiSeekInFilesCacheItem{requested: i, found: i + 1, fileIdx: 1})
	}
}

func requireIISeekCache(b *testing.B) {
	if !iiGetFromFileCacheEnabled || iiGetFromFileCacheLimit == 0 {
		b.Fatal("the II seek cache is disabled (II_LRU_ENABLED=false or II_LRU=0): nothing to measure")
	}
}

func BenchmarkIdxRangeLimitOne(b *testing.B) {
	const steps, stepSize = 16, 64
	const last = steps*stepSize - 1
	db, ii, _ := filledInvIndexOfSize(b, last, stepSize, last)
	tx := beginRo(b, db)
	for step := range kv.Step(steps) {
		if err := ii.collateBuildIntegrate(b.Context(), step, tx, background.NewProgressSet()); err != nil {
			b.Fatal(err)
		}
	}
	ic := ii.beginForTests()
	defer ic.Close()
	if len(ic.files) != steps {
		b.Fatalf("got %d files, want %d", len(ic.files), steps)
	}
	for _, tc := range []struct {
		name     string
		key      uint64
		from, to int
		asc      order.By
		want     uint64
	}{
		{"sparse/asc", 513, 0, last + 1, order.Asc, 513},
		{"sparse/desc", 513, last, -1, order.Desc, 513},
		{"dense/asc", 1, 0, last + 1, order.Asc, 1},
		{"dense/desc", 1, last, -1, order.Desc, last},
	} {
		b.Run(tc.name, func(b *testing.B) {
			key := binary.BigEndian.AppendUint64(nil, tc.key)
			b.ReportAllocs()
			var lookups int
			for b.Loop() {
				it, err := ic.IdxRange(key, tc.from, tc.to, tc.asc, 1, tx)
				if err != nil {
					b.Fatal(err)
				}
				if !it.HasNext() {
					b.Fatal("missing result")
				}
				n, err := it.Next()
				if err != nil || n != tc.want || it.HasNext() {
					b.Fatalf("got %d, %v, want only %d", n, err, tc.want)
				}
				lookups += len(ic.files) - len(it.(*InvertedIdxStreamFiles).files)
				it.Close()
			}
			b.ReportMetric(float64(lookups)/float64(b.N), "lookups/op")
		})
	}
}

func BenchmarkInvertedIndexIntersectOnFiles(b *testing.B) {
	const txs, sparseEvery = 1 << 16, 1000
	db, ii := testDbAndInvertedIndex(b, 1024)
	dense, sparse := []byte("dense"), []byte("sparse")
	err := db.Update(b.Context(), func(tx kv.RwTx) error {
		iit := ii.beginForTests()
		defer iit.Close()
		w := iit.NewWriter(db)
		defer w.close()
		for txNum := uint64(1); txNum <= txs; txNum++ {
			if err := w.Add(dense, txNum); err != nil {
				return err
			}
			if txNum%sparseEvery == 0 {
				if err := w.Add(sparse, txNum); err != nil {
					return err
				}
			}
		}
		return w.Flush(b.Context(), tx)
	})
	if err != nil {
		b.Fatal(err)
	}
	mergeInverted(b, db, ii, txs)

	roTx, err := db.BeginRo(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	defer roTx.Rollback()
	iit := ii.beginForTests()
	defer iit.Close()

	b.ReportAllocs()
	for b.Loop() {
		d, err := iit.IdxRange(dense, 0, -1, order.Asc, -1, roTx)
		if err != nil {
			b.Fatal(err)
		}
		s, err := iit.IdxRange(sparse, 0, -1, order.Asc, -1, roTx)
		if err != nil {
			b.Fatal(err)
		}
		it := stream.Intersect[uint64](d, s, order.Asc, -1)
		n := 0
		for it.HasNext() {
			if _, err := it.Next(); err != nil {
				b.Fatal(err)
			}
			n++
		}
		it.Close()
		if n != txs/sparseEvery {
			b.Fatalf("got %d matches, want %d", n, txs/sparseEvery)
		}
	}
}
