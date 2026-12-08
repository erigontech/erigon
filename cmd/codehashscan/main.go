// codehashscan measures and builds a code domain keyed by codeHash.
// Usage: codehashscan <mode: dedup|all|build> <out.kv> <tmpdir> <workers> <code .kv files...>
// build writes out.kv sorted by codeHash plus its .bt index, as read with CODE_BY_HASH_DIR.
// codehashscan kvi <in.kv> <tmpdir> <workers> writes the .kvi hash index of a built file next to it.
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func main() {
	mode, out, tmp := os.Args[1], os.Args[2], os.Args[3]
	workers, _ := strconv.Atoi(os.Args[4])
	files := os.Args[5:]
	logger := log.New()
	if mode == "kvi" {
		buildKvi(out, tmp, workers, logger)
		return
	}
	cfg := statecfg.DomainCompressCfg
	cfg.Workers = workers
	comp, err := seg.NewCompressor(context.Background(), "codehashscan", out, tmp, cfg, log.LvlInfo, logger)
	check(err)
	defer comp.Close()
	w := seg.NewWriter(comp, seg.CompressVals)
	sorted := etl.NewCollector("codehashscan", tmp, etl.NewSortableBuffer(etl.BufferOptimalSize), logger)
	defer sorted.Close()

	seen := map[[32]byte]struct{}{}
	var pairs, empty, keyBytes, valBytes, uniqBytes, inSize uint64
	start := time.Now()
	for _, f := range files {
		d, err := seg.NewDecompressor(f)
		check(err)
		inSize += uint64(d.Size())
		r := seg.NewReader(d.MakeGetter(), seg.CompressVals)
		var k, v []byte
		for r.HasNext() {
			k, _ = r.Next(k[:0])
			v, _ = r.Next(v[:0])
			pairs++
			keyBytes += uint64(len(k))
			valBytes += uint64(len(v))
			if len(v) == 0 {
				empty++
			}
			if mode == "all" {
				_, err = w.Write(k)
				check(err)
				_, err = w.Write(v)
				check(err)
				continue
			}
			if len(v) == 0 {
				continue
			}
			h := [32]byte(crypto.Keccak256(v))
			if _, ok := seen[h]; ok {
				continue
			}
			seen[h] = struct{}{}
			uniqBytes += uint64(len(v))
			if mode == "build" {
				check(sorted.Collect(h[:], v))
				continue
			}
			_, err = w.Write(h[:])
			check(err)
			_, err = w.Write(v)
			check(err)
		}
		d.Close()
		fmt.Printf("read %s pairs=%d unique=%d %s\n", f, pairs, len(seen), time.Since(start))
	}
	if mode == "build" {
		check(sorted.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, _ etl.LoadNextFunc) error {
			if _, err := w.Write(k); err != nil {
				return err
			}
			_, err := w.Write(v)
			return err
		}, etl.TransformArgs{}))
	}
	check(comp.Compress())
	st, err := os.Stat(out)
	check(err)
	if mode == "build" {
		d, err := seg.NewDecompressor(out)
		check(err)
		bt := strings.TrimSuffix(out, ".kv") + ".bt"
		check(btindex.BuildBtreeIndexWithDecompressor(bt, "", seg.NewReader(d.MakeGetter(), seg.CompressVals), background.NewProgressSet(), tmp, 0, logger, false, statecfg.AccessorBTree))
		d.Close()
	}
	fmt.Printf("RESULT mode=%s files=%d in=%d pairs=%d empty=%d keyB=%d valB=%d unique=%d uniqB=%d out=%d took=%s\n",
		mode, len(files), inSize, pairs, empty, keyBytes, valBytes, len(seen), uniqBytes, st.Size(), time.Since(start))
}

func buildKvi(kvPath, tmp string, workers int, logger log.Logger) {
	d, err := seg.NewDecompressor(kvPath)
	check(err)
	defer d.Close()
	rs, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		Version:            recsplit.ExistenceFilterVersion,
		LessFalsePositives: true,
		KeyCount:           d.Count() / 2,
		BucketSize:         recsplit.DefaultBucketSize,
		LeafSize:           recsplit.DefaultLeafSize,
		TmpDir:             tmp,
		IndexFile:          strings.TrimSuffix(kvPath, ".kv") + ".kvi",
		Workers:            workers,
	}, logger)
	check(err)
	defer rs.Close()
	r := seg.NewReader(d.MakeGetter(), seg.CompressVals)
	for {
		r.Reset(0)
		var k []byte
		var pos uint64
		for r.HasNext() {
			k, _ = r.Next(k[:0])
			check(rs.AddKey(k, pos))
			pos, _ = r.Skip()
		}
		if err = rs.Build(context.Background()); err == nil {
			break
		}
		if !rs.Collision() {
			panic(err)
		}
		check(rs.ResetNextSalt())
	}
	fmt.Printf("RESULT mode=kvi keys=%d\n", d.Count()/2)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
