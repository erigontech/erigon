// Copyright 2022 The Erigon Authors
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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/config3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/kv/stream/streamtest"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/recsplit/multiencseq"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/node/ethconfig"
)

func testDbAndHistory(tb testing.TB, largeValues bool, logger log.Logger) (kv.RwDB, *History) {
	return testDbAndHistoryOfStep(tb, largeValues, 16, logger)
}

func testDbAndHistoryOfStep(tb testing.TB, largeValues bool, aggregationStep uint64, logger log.Logger) (kv.RwDB, *History) {
	tb.Helper()
	dirs := datadir.New(tb.TempDir())
	db := mdbxtest.InMem(tb, mdbx.New(dbcfg.ChainDB, logger), dirs.Chaindata).MustOpen()
	tb.Cleanup(db.Close)

	// TODO: tests will fail if set histCfg.Compression = CompressKeys | CompressValues
	salt := uint32(1)
	cfg := statecfg.Schema.AccountsDomain

	cfg.Hist.IiCfg.Accessors = statecfg.AccessorHashMap
	cfg.Hist.HistoryLargeValues = largeValues

	// perf of tests
	cfg.Hist.IiCfg.Compression = seg.CompressNone
	cfg.Hist.Compression = seg.CompressNone
	//cfg.hist.historyValuesOnCompressedPage = 16
	h, err := NewHistory(cfg.Hist, aggregationStep, config3.DefaultStepsInFrozenFile, dirs, logger)
	require.NoError(tb, err)
	tb.Cleanup(h.Close)
	h.salt.Store(&salt)
	h.DisableFsync()
	return db, h
}

func TestHistoryCollationsAndBuilds(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	runTest := func(t *testing.T, largeValues bool) {
		t.Helper()

		totalTx := uint64(1000)
		values := generateTestData(t, length.Addr, length.Addr+length.Hash, totalTx, 100, 10)
		db, h := filledHistoryValues(t, largeValues, values)
		defer db.Close()

		ctx := t.Context()
		rwtx, err := db.BeginRw(ctx)
		require.NoError(t, err)
		defer rwtx.Rollback()

		var lastAggergatedTx uint64
		for i := uint64(0); i+h.stepSize < totalTx; i += h.stepSize {
			collation, err := h.collate(ctx, kv.Step(i/h.stepSize), i, i+h.stepSize, rwtx)
			require.NoError(t, err)

			require.NotEmptyf(t, collation.historyPath, "collation.historyPath is empty")
			require.NotNil(t, collation.historyComp)
			require.NotEmptyf(t, collation.efHistoryPath, "collation.efHistoryPath is empty")
			require.NotNil(t, collation.efHistoryComp)

			if err := func() error {
				sf, err := h.buildFiles(ctx, kv.Step(i/h.stepSize), collation, background.NewProgressSet())
				collation.Close()
				require.NoError(t, err)
				require.NotNil(t, sf)
				defer sf.CleanupOnError()

				compressedPageValuesCount := sf.historyDecomp.CompressedPageValuesCount()

				if sf.historyDecomp.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
					compressedPageValuesCount = h.HistoryValuesOnCompressedPage
				}

				efReader := h.InvertedIndex.dataReader(sf.efHistoryDecomp)
				hReader := seg.NewPagedReader(h.dataReader(sf.historyDecomp), compressedPageValuesCount, true)

				// ef contains all sorted keys
				// for each key it has a list of txNums
				// h contains all values for all keys ordered by key + txNum

				var keyBuf, valBuf, hValBuf []byte
				seenKeys := make([]string, 0)
				for efReader.HasNext() {
					keyBuf, _ = efReader.Next(nil)
					valBuf, _ = efReader.Next(nil)

					ef := multiencseq.ReadMultiEncSeq(i, valBuf)
					efIt := ef.Iterator(0)

					require.Contains(t, values, string(keyBuf), "key not found in values")
					seenKeys = append(seenKeys, string(keyBuf))

					vi := 0
					updates, ok := values[string(keyBuf)]
					require.Truef(t, ok, "key not found in values")
					//require.Len(t, updates, int(ef.Count()), "updates count mismatch")

					for efIt.HasNext() {
						txNum, err := efIt.Next()
						require.NoError(t, err)
						require.Equalf(t, updates[vi].txNum, txNum, "txNum mismatch")

						require.Truef(t, hReader.HasNext(), "hReader has no more values")
						hValBuf, _ = hReader.Next(nil)
						if updates[vi].value == nil {
							require.Emptyf(t, hValBuf, "value at %d is not empty (not nil)", vi)
						} else {
							require.Equalf(t, updates[vi].value, hValBuf, "value at %d mismatch", vi)
						}
						vi++
					}
					values[string(keyBuf)] = updates[vi:]
					require.True(t, slices.IsSorted(seenKeys))
				}
				h.integrateDirtyFiles(sf, i, i+h.stepSize)
				lastAggergatedTx = i + h.stepSize
				return nil
			}(); err != nil {
				require.NoError(t, err)
			}
		}

		for _, updates := range values {
			for _, upd := range updates {
				require.GreaterOrEqual(t, upd.txNum, lastAggergatedTx, "txNum %d is less than lastAggregatedTx %d", upd.txNum, lastAggergatedTx)
			}
		}
	}

	t.Run("largeValues=true", func(t *testing.T) {
		runTest(t, true)
	})
	t.Run("largeValues=false", func(t *testing.T) {
		runTest(t, false)
	})
}

func TestHistoryCollationBuild(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB) {
		t.Helper()
		require := require.New(t)
		tx, err := db.BeginRw(ctx)
		require.NoError(err)
		defer tx.Rollback()
		hc := h.beginForTests()
		defer hc.Close()
		writer := hc.NewWriter(db)
		defer writer.close()

		err = writer.AddPrevValue([]byte("key1"), 2, nil)
		require.NoError(err)

		err = writer.AddPrevValue([]byte("key2"), 3, nil)
		require.NoError(err)

		err = writer.AddPrevValue([]byte("key1"), 6, []byte("value1.1"))
		require.NoError(err)
		err = writer.AddPrevValue([]byte("key2"), 6, []byte("value2.1"))
		require.NoError(err)

		flusher := writer
		writer = hc.NewWriter(db)

		err = writer.AddPrevValue([]byte("key2"), 7, []byte("value2.2"))
		require.NoError(err)
		err = writer.AddPrevValue([]byte("key3"), 7, nil)
		require.NoError(err)

		err = flusher.Flush(ctx, tx)
		require.NoError(err)

		err = writer.Flush(ctx, tx)
		require.NoError(err)

		c, err := h.collate(ctx, 0, 0, 8, tx)
		require.NoError(err)
		defer c.Close()

		require.True(strings.HasSuffix(c.historyPath, h.vFileName(0, 1)))
		require.Equal(3, c.efHistoryComp.Count()/2)
		require.Equal(seg.WordsAmount2PagesAmount(6, h.CompressorCfg.ValuesOnCompressedPage), 1) // because page size is 1
		require.Equal(6, c.historyComp.Count())                                                  // comp disabled on collate

		sf, err := h.buildFiles(ctx, 0, c, background.NewProgressSet())
		require.NoError(err)
		defer sf.CleanupOnError()
		var valWords []string

		compressedPageValuesCount := sf.historyDecomp.CompressedPageValuesCount()

		if sf.historyDecomp.CompressionFormatVersion() == seg.FileCompressionFormatV0 {
			compressedPageValuesCount = h.HistoryValuesOnCompressedPage
		}

		gh := seg.NewPagedReader(h.dataReader(sf.historyDecomp), compressedPageValuesCount, true)
		gh.Reset(0)
		for gh.HasNext() {
			w, _ := gh.Next(nil)
			valWords = append(valWords, string(w))
		}
		require.Equal([]string{"", "value1.1", "", "value2.1", "value2.2", ""}, valWords)
		ge := sf.efHistoryDecomp.MakeGetter()
		ge.Reset(0)
		var keyWords []string
		var intArrs [][]uint64
		for ge.HasNext() {
			w, _ := ge.Next(nil)
			keyWords = append(keyWords, string(w))
			w, _ = ge.Next(w[:0])
			ef := multiencseq.ReadMultiEncSeq(0, w)
			ints, err := stream.ToArrayU64(ef.Iterator(0))
			require.NoError(err)
			intArrs = append(intArrs, ints)
		}
		require.Equal([]string{"key1", "key2", "key3"}, keyWords)
		require.Equal([][]uint64{{2, 6}, {3, 6, 7}, {7}}, intArrs)
		r := recsplit.NewIndexReader(sf.efHistoryIdx)
		defer r.Close()
		for i := 0; i < len(keyWords); i++ {
			var offset uint64
			var ok bool
			if h.InvertedIndex.Accessors.Has(statecfg.AccessorExistence) {
				offset, ok = r.Lookup([]byte(keyWords[i]))
				if !ok {
					continue
				}
			} else {
				offset, ok = r.TwoLayerLookup([]byte(keyWords[i]))
				if !ok {
					continue
				}
			}
			ge.Reset(offset)
			w, _ := ge.Next(nil)
			require.Equal(keyWords[i], string(w))
		}
		gh = seg.NewPagedReader(h.dataReader(sf.historyDecomp), compressedPageValuesCount, true)
		var vi int
		for i := 0; i < len(keyWords); i++ {
			ints := intArrs[i]
			for j := range ints {
				// .ef is walked in key order, so keyWords index is the key ordinal
				// and j the rank of that txNum in the key's list
				off, ok := sf.historyIdx.Get(uint64(i), uint64(j))
				require.True(ok)
				gh.Reset(off)
				w, _ := gh.Next(nil)
				require.Equal(valWords[vi], string(w))
				vi++
			}
		}
	}
	t.Run("large_values", func(t *testing.T) {
		db, h := testDbAndHistory(t, true, log.New())
		test(t, h, db)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h := testDbAndHistory(t, false, log.New())
		test(t, h, db)
	})
}

func TestHistoryAfterPrune(t *testing.T) {
	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()
	test := func(t *testing.T, h *History, db kv.RwDB) {
		t.Helper()
		require := require.New(t)
		tx, err := db.BeginRw(ctx)
		require.NoError(err)
		defer tx.Rollback()
		hc := h.beginForTests()
		defer hc.Close()
		writer := hc.NewWriter(db)
		defer writer.close()

		err = writer.AddPrevValue([]byte("key1"), 2, nil)
		require.NoError(err)

		err = writer.AddPrevValue([]byte("key2"), 3, nil)
		require.NoError(err)

		err = writer.AddPrevValue([]byte("key1"), 6, []byte("value1.1"))
		require.NoError(err)
		err = writer.AddPrevValue([]byte("key2"), 6, []byte("value2.1"))
		require.NoError(err)

		err = writer.AddPrevValue([]byte("key2"), 7, []byte("value2.2"))
		require.NoError(err)
		err = writer.AddPrevValue([]byte("key3"), 7, nil)
		require.NoError(err)

		err = writer.Flush(ctx, tx)
		require.NoError(err)

		require.NoError(h.collateBuildIntegrate(ctx, 0, tx, background.NewProgressSet()))
		hc.Close()

		hc = h.beginForTests()
		_, err = hc.Prune(ctx, tx, 0, 16, math.MaxUint64, false, logEvery)
		hc.Close()

		require.NoError(err)

		for _, table := range []string{h.KeysTable, h.ValuesTable, h.ValuesTable} {
			func() {
				cur, err := tx.Cursor(table)
				require.NoError(err)
				defer cur.Close()
				k, _, err := cur.First()
				require.NoError(err)
				require.Nilf(k, "table=%s", table)
			}()
		}
	}
	t.Run("large_values", func(t *testing.T) {
		db, h := testDbAndHistory(t, true, log.New())
		test(t, h, db)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h := testDbAndHistory(t, false, log.New())
		test(t, h, db)
	})
}

func TestHistoryDump(t *testing.T) {
	for _, pageSize := range []int{1, 16, 64} {
		t.Run(fmt.Sprint(pageSize), func(t *testing.T) {
			db, h, txs := filledHistory(t, true)
			h.CompressorCfg = h.CompressorCfg.WithValuesOnCompressedPage(pageSize)
			h.HistoryValuesOnCompressedPage = pageSize
			collateAndMergeHistory(t, db, h, txs, true)
			ht := h.beginForTests()
			defer ht.Close()
			require.NotEmpty(t, ht.files)
			var largest uint64
			for _, file := range ht.files {
				largest = max(largest, h.valuesPerPage(file.src.decompressor))
			}
			require.Equal(t, uint64(pageSize), largest)
			key := []byte{1, 0, 0, 0, 0, 0, 0, 1}
			last := []byte{1, 0, 0, 0, 0, 0, 0, 31}
			absent := []byte{1, 0, 0, 0, 0, 0, 0, 32}
			for _, filter := range []*[]byte{nil, &key, &last, &absent} {
				var seen [32]uint64
				err := ht.HistoryDump(-1, -1, filter, func(k []byte, txNum uint64, v []byte) error {
					if filter != nil {
						require.Equal(t, *filter, k)
					}
					n := binary.BigEndian.Uint64(k) & 0xff
					require.Equal(t, (seen[n]+1)*n, txNum)
					if seen[n] == 0 {
						require.Empty(t, v)
					} else {
						require.Equal(t, uint64(255)<<56|seen[n], binary.BigEndian.Uint64(v))
					}
					seen[n]++
					if pageSize > 1 {
						require.Equal(t, byte(0x42), append(v, 0x42)[len(v)])
					}
					return nil
				})
				require.NoError(t, err)
				for n := uint64(1); n <= 31; n++ {
					if filter == nil || n == uint64((*filter)[7]) {
						require.Equal(t, (ht.files.EndTxNum()-1)/n, seen[n])
					} else {
						require.Zero(t, seen[n])
					}
				}
			}
			err := ht.HistoryDump(-1, -1, nil, func([]byte, uint64, []byte) error { return context.Canceled })
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}

func TestHistoryRangeWithPrune(t *testing.T) {
	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()

	db, h, _ := filledHistory(t, true)
	collateAndMergeHistory(t, db, h, 32, true)

	roTx := beginRo(t, db)

	hc := h.beginForTests()
	defer hc.Close()

	var keys, vals []string
	it, err := hc.HistoryRange(14, 31, order.Asc, -1, roTx)
	require.NoError(t, err)

	for it.HasNext() {
		k, v, err := it.Next()
		require.NoError(t, err)
		keys = append(keys, fmt.Sprintf("%x", k))
		vals = append(vals, fmt.Sprintf("%x", v))
	}

	db2, h2, _ := filledHistory(t, true)
	collateAndMergeHistory(t, db2, h2, 32, false)

	roTx2 := beginRo(t, db2)
	hc2 := h2.beginForTests()
	defer hc2.Close()

	var keys2, vals2 []string
	it2, err := hc2.HistoryRange(14, 31, order.Asc, -1, roTx2)
	require.NoError(t, err)

	for it2.HasNext() {
		k, v, err := it2.Next()
		require.NoError(t, err)
		keys2 = append(keys2, fmt.Sprintf("%x", k))
		vals2 = append(vals2, fmt.Sprintf("%x", v))
	}

	require.Equal(t, keys, keys2)
	require.Equal(t, vals, vals2)
}

func TestHistoryAsOfWithPrune(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	db, h, _ := filledHistory(t, true)
	collateAndMergeHistory(t, db, h, 200, false)

	roTx := beginRo(t, db)

	hc := h.beginForTests()
	defer hc.Close()

	var keys, vals []string

	from, to := hexutil.MustDecode("0x0100000000000009"), hexutil.MustDecode("0x0100000000000014") // 9, 20
	it, err := hc.RangeAsOf(ctx, 14, from, to, order.Asc, -1, roTx)
	require.NoError(t, err)

	for it.HasNext() {
		k, v, err := it.Next()
		require.NoError(t, err)
		keys = append(keys, fmt.Sprintf("%x", k))
		vals = append(vals, fmt.Sprintf("%x", v))
	}

	db2, h2, _ := filledHistory(t, true)
	collateAndMergeHistory(t, db2, h2, 200, true)

	roTx2 := beginRo(t, db2)
	hc2 := h2.beginForTests()
	defer hc2.Close()

	var keys2, vals2 []string
	it2, err := hc2.RangeAsOf(ctx, 14, from, to, order.Asc, -1, roTx2)
	require.NoError(t, err)

	for it2.HasNext() {
		k, v, err := it2.Next()
		require.NoError(t, err)
		keys2 = append(keys2, fmt.Sprintf("%x", k))
		vals2 = append(vals2, fmt.Sprintf("%x", v))
	}

	require.Equal(t, keys, keys2)
	require.Equal(t, vals, vals2)
}

func TestHistoryCanPrune(t *testing.T) {
	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	stepsTotal := uint64(4)
	stepKeepInDB := uint64(1)

	writeKey := func(t *testing.T, h *History, db kv.RwDB) (addr []byte) {
		t.Helper()

		require := require.New(t)
		tx, err := db.BeginRw(ctx)
		require.NoError(err)
		defer tx.Rollback()

		hc := h.beginForTests()
		defer hc.Close()
		writer := hc.NewWriter(db)
		defer writer.close()

		addr = common.FromHex("ed7229d50cde8de174cc64a882a0833ca5f11669")
		prev := make([]byte, 0)
		val := make([]byte, 8)

		for i := uint64(0); i < stepsTotal*h.stepSize; i++ {
			if cap(val) == 0 {
				val = make([]byte, 8)
			}
			if i%5 == 0 && i > 0 {
				val = nil
			} else {
				binary.BigEndian.PutUint64(val, i)
			}

			err = writer.AddPrevValue(append(addr, val...), i, prev)
			require.NoError(err)

			prev = bytes.Clone(val)
		}

		require.NoError(writer.Flush(ctx, tx))
		require.NoError(tx.Commit())

		collateAndMergeHistory(t, db, h, stepsTotal*h.stepSize, false)
		return addr
	}

	if !testing.Short() {
		t.Run("withFiles", func(t *testing.T) {
			db, h := testDbAndHistory(t, true, log.New())
			h.SnapshotsDisabled = false

			defer db.Close()
			writeKey(t, h, db)

			rwTx, err := db.BeginRw(t.Context())
			require.NoError(t, err)
			defer rwTx.Rollback()

			hc := h.beginForTests()
			defer hc.Close()

			maxTxInSnaps := hc.files.EndTxNum()
			require.Equal(t, (stepsTotal-stepKeepInDB)*16, maxTxInSnaps)

			for i := range stepsTotal {
				cp, untilTx := hc.canPruneUntil(rwTx, h.stepSize*(i+1))
				require.GreaterOrEqual(t, h.stepSize*(stepsTotal-stepKeepInDB), untilTx)
				if i >= stepsTotal-stepKeepInDB {
					require.Falsef(t, cp, "step %d should be NOT prunable", i)
				} else {
					require.Truef(t, cp, "step %d should be prunable", i)
				}
				stat, err := hc.Prune(t.Context(), rwTx, i*h.stepSize, (i+1)*h.stepSize, math.MaxUint64, false, logEvery)
				require.NoError(t, err)
				if i >= stepsTotal-stepKeepInDB {
					require.Falsef(t, cp, "step %d should be NOT prunable", i)
				} else {
					require.NotNilf(t, stat, "step %d should be pruned and prune stat available", i)
					require.Truef(t, cp, "step %d should be pruned", i)
				}
			}
		})
	}

	t.Run("withoutFiles", func(t *testing.T) {
		db, h := testDbAndHistory(t, false, log.New())
		h.SnapshotsDisabled = true
		h.KeepRecentTxnInDB = stepKeepInDB * h.stepSize

		defer db.Close()

		writeKey(t, h, db)

		rwTx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		defer rwTx.Rollback()

		hc := h.beginForTests()
		defer hc.Close()

		for i := range stepsTotal {
			t.Logf("step %d, until %d", i, (i+1)*h.stepSize)

			cp, untilTx := hc.canPruneUntil(rwTx, (i+1)*h.stepSize)
			require.GreaterOrEqual(t, h.stepSize*(stepsTotal-stepKeepInDB), untilTx) // we can prune until the last step
			if i >= stepsTotal-stepKeepInDB {
				require.Falsef(t, cp, "step %d should be NOT prunable", i)
			} else {
				require.Truef(t, cp, "step %d should be prunable", i)
			}
			stat, err := hc.Prune(t.Context(), rwTx, i*h.stepSize, (i+1)*h.stepSize, math.MaxUint64, false, logEvery)
			require.NoError(t, err)
			if i >= stepsTotal-stepKeepInDB {
				require.Falsef(t, cp, "step %d should be NOT prunable", i)
			} else {
				require.NotNilf(t, stat, "step %d should be pruned and prune stat available", i)
				require.Truef(t, cp, "step %d should be pruned", i)
			}
		}
	})
}

func TestHistoryPruneCorrectnessWithFiles(t *testing.T) {
	const nonPruned = 600

	// setup builds snapshot files then returns the open History, a write tx, and a log ticker.
	// DB/History cleanup is registered by filledHistoryValues.
	setup := func(t *testing.T) (*History, kv.RwTx, *time.Ticker) {
		t.Helper()
		values := generateTestData(t, length.Addr, length.Addr, 1000, 1000, 1)
		db, h := filledHistoryValues(t, true, values) // registers Cleanup for db and h
		h.KeepRecentTxnInDB = 900                     // should be ignored since files are built
		t.Logf("step=%d\n", h.stepSize)

		collateAndMergeHistory(t, db, h, 500, false)

		logEvery := time.NewTicker(30 * time.Second)
		t.Cleanup(logEvery.Stop)

		rwTx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		t.Cleanup(rwTx.Rollback)

		return h, rwTx, logEvery
	}

	assertResults := func(t *testing.T, h *History, rwTx kv.RwTx, hc *HistoryRoTx) {
		t.Helper()
		icc, err := rwTx.CursorDupSort(h.ValuesTable)
		require.NoError(t, err)
		defer icc.Close()
		k, _, err := icc.First()
		require.NoError(t, err)
		require.EqualValues(t, nonPruned, binary.BigEndian.Uint64(k[len(k)-8:]))

		itable, err := rwTx.CursorDupSort(hc.iit.ii.ValuesTable)
		require.NoError(t, err)
		defer itable.Close()
		_, v, err := itable.First()
		if v != nil {
			require.NoError(t, err)
			require.EqualValues(t, nonPruned, binary.BigEndian.Uint64(v))
		}

		itable2, err := rwTx.CursorDupSort(hc.iit.ii.KeysTable)
		require.NoError(t, err)
		defer itable2.Close()
		k, _, err = itable2.First()
		require.NoError(t, err)
		require.EqualValues(t, nonPruned, binary.BigEndian.Uint64(k))
	}

	t.Run("scan_prune", func(t *testing.T) {
		h, rwTx, logEvery := setup(t)
		hc := h.beginForTests()
		defer hc.Close()

		canHist, txTo := hc.canPruneUntil(rwTx, math.MaxUint64)
		t.Logf("canPrune=%t [%s] to=%d", canHist, hc.h.KeysTable, txTo)

		require.True(t, canHist)

		// unforced prune only reaches the file boundary (txTo)
		stat, err := hc.Prune(t.Context(), rwTx, 0, txTo, 50, false, logEvery)
		require.NoError(t, err)
		require.NotNil(t, stat)
		t.Logf("stat=%v", stat)

		// nothing left to prune without force: DB minTxNum now equals the file boundary
		stat, err = hc.Prune(t.Context(), rwTx, 0, 600, 500, false, logEvery)
		require.NoError(t, err)
		require.Nil(t, stat)

		// forced prune removes the whole requested range, past the file boundary
		stat, err = hc.Prune(t.Context(), rwTx, 0, 600, 10, true, logEvery)
		require.NoError(t, err)
		require.NotNil(t, stat)
		t.Logf("stat=%v", stat)

		// and again there is nothing left to prune without force
		stat, err = hc.Prune(t.Context(), rwTx, 0, 600, 10, false, logEvery)
		require.NoError(t, err)
		require.Nil(t, stat)

		assertResults(t, h, rwTx, hc)
		checkHistoryDBCleanliness(t, h, hc, rwTx, nonPruned)
	})
}

func TestHistoryPruneCorrectness(t *testing.T) {
	t.Parallel()

	pruneLimit := uint64(10)
	pruneIters := 8

	// setup creates an independent DB+History filled with test data, verifies
	// the initial count in [0, pruneIters*pruneLimit), and returns the open
	// History, an open write transaction, and a log ticker. All resources are
	// cleaned up via t.Cleanup when the (sub-)test ends.
	setup := func(t *testing.T) (*History, kv.RwTx, *time.Ticker) {
		t.Helper()
		values := generateTestData(t, length.Addr, length.Addr, 1000, 1000, 1)
		db, h := filledHistoryValues(t, true, values) // registers Cleanup for db and h

		logEvery := time.NewTicker(30 * time.Second)
		t.Cleanup(logEvery.Stop)

		rwTx, err := db.BeginRw(t.Context())
		require.NoError(t, err)
		t.Cleanup(rwTx.Rollback)

		var from, to [8]byte
		binary.BigEndian.PutUint64(from[:], 0)
		binary.BigEndian.PutUint64(to[:], uint64(pruneIters)*pruneLimit)

		icc, err := rwTx.CursorDupSort(h.ValuesTable)
		require.NoError(t, err)
		defer icc.Close()

		count := 0
		for key, _, err := icc.Seek(from[:]); key != nil; key, _, err = icc.Next() {
			require.NoError(t, err)
			if bytes.Compare(key[len(key)-8:], to[:]) >= 0 {
				break
			}
			count++
		}
		require.Equal(t, pruneIters*int(pruneLimit), count)

		return h, rwTx, logEvery
	}

	t.Run("scan_prune", func(t *testing.T) {
		t.Parallel()
		h, rwTx, logEvery := setup(t)

		hc := h.beginForTests()
		defer hc.Close()

		// should not prune anything: forced=false but no files built
		stat, err := hc.Prune(t.Context(), rwTx, 0, 10, pruneLimit, false, logEvery)
		require.NoError(t, err)
		require.Nil(t, stat)

		// should prune tx=0: range [0,1) forced=true
		stat, err = hc.Prune(t.Context(), rwTx, 0, 1, MaxUint64, true, logEvery)
		require.NoError(t, err)
		require.EqualValues(t, 1, stat.PruneCountValues)
		require.EqualValues(t, 1, stat.PruneCountTx)

		//TODO: figure out pretty way to deal with it.
		//// prune exactly pruneLimit*pruneIters transactions
		//for i := 0; i < pruneIters; i++ {
		//	stat, err = hc.Prune(t.Context(), rwTx, 0, 1000, pruneLimit, true, logEvery)
		//	require.NoError(t, err)
		//	t.Logf("[%d] stats: %v", i, stat)
		//}
		//icc, err := rwTx.CursorDupSort(h.ValuesTable)
		//require.NoError(t, err)
		//defer icc.Close()
		//key, _, err := icc.First()
		//require.NoError(t, err)
		//require.NotNil(t, key)
		//require.EqualValues(t, pruneIters*int(pruneLimit), binary.BigEndian.Uint64(key[len(key)-8:])-1)
	})
}

func filledHistoryValues(tb testing.TB, largeValues bool, values map[string][]upd) (kv.RwDB, *History) {
	tb.Helper()

	for key, upds := range values {
		upds[0].value = nil // history starts from nil
		values[key] = upds
	}

	// history closed inside tb.Cleanup
	db, h := testDbAndHistory(tb, largeValues, log.New())
	tb.Cleanup(db.Close)
	tb.Cleanup(h.Close)

	ctx := tb.Context()
	//tx, err := db.BeginRw(ctx)
	//require.NoError(tb, err)
	//defer tx.Rollback()

	err := db.Update(ctx, func(tx kv.RwTx) error {
		hc := h.beginForTests()
		defer hc.Close()
		writer := hc.NewWriter(db)
		defer writer.close()
		// keys are encodings of numbers 1..31
		// each key changes value on every txNum which is multiple of the key
		var flusher flusher
		keyFlushCount := 0
		for key, upds := range values {
			for i := range upds {
				err := writer.AddPrevValue([]byte(key), upds[i].txNum, upds[i].value)
				require.NoError(tb, err)
			}
			keyFlushCount++
			if keyFlushCount%10 == 0 {
				if flusher != nil {
					err := flusher.Flush(ctx, tx)
					require.NoError(tb, err)
					flusher = nil //nolint
				}
				flusher = writer
				writer = hc.NewWriter(db)
			}
		}
		if flusher != nil {
			err := flusher.Flush(ctx, tx)
			require.NoError(tb, err)
		}
		return writer.Flush(ctx, tx)
	})
	require.NoError(tb, err)

	return db, h
}

func filledHistory(tb testing.TB, largeValues bool) (kv.RwDB, *History, uint64) {
	tb.Helper()
	db, h := testDbAndHistory(tb, largeValues, log.New())
	ctx := tb.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(tb, err)
	defer tx.Rollback()
	hc := h.beginForTests()
	defer hc.Close()
	writer := hc.NewWriter(db)
	defer writer.close()

	txs := uint64(1000)
	// keys are encodings of numbers 1..31
	// each key changes value on every txNum which is multiple of the key
	var prevVal [32][]byte
	var flusher flusher
	for txNum := uint64(1); txNum <= txs; txNum++ {
		for keyNum := uint64(1); keyNum <= uint64(31); keyNum++ {
			if txNum%keyNum == 0 {
				valNum := txNum / keyNum
				var k [8]byte
				var v [8]byte
				binary.BigEndian.PutUint64(k[:], keyNum)
				binary.BigEndian.PutUint64(v[:], valNum)
				k[0] = 1   // mark key to simplify debug
				v[0] = 255 // mark value to simplify debug
				err = writer.AddPrevValue(k[:], txNum, prevVal[keyNum])
				require.NoError(tb, err)
				prevVal[keyNum] = v[:]
			}
		}
		if flusher != nil {
			err = flusher.Flush(ctx, tx)
			require.NoError(tb, err)
			flusher = nil
		}
		if txNum%10 == 0 {
			flusher = writer
			writer = hc.NewWriter(db)
		}
	}
	if flusher != nil {
		err = flusher.Flush(ctx, tx)
		require.NoError(tb, err)
	}
	err = writer.Flush(ctx, tx)
	require.NoError(tb, err)
	err = tx.Commit()
	require.NoError(tb, err)

	return db, h, txs
}

func checkHistoryHistory(t *testing.T, h *History, txs uint64) {
	t.Helper()
	// Check the history
	hc := h.beginForTests()
	defer hc.Close()

	for txNum := uint64(0); txNum <= txs; txNum++ {
		for keyNum := uint64(1); keyNum <= uint64(31); keyNum++ {
			valNum := txNum / keyNum
			var k [8]byte
			var v [8]byte
			label := fmt.Sprintf("txNum=%d, keyNum=%d", txNum, keyNum)
			//fmt.Printf("label=%s\n", label)
			binary.BigEndian.PutUint64(k[:], keyNum)
			binary.BigEndian.PutUint64(v[:], valNum)
			k[0], v[0] = 0x01, 0xff
			val, ok, err := hc.historySeekInFiles(k[:], txNum+1)
			//require.Equal(t, ok, txNum < 976)
			if ok {
				require.NoError(t, err, label)
				if txNum >= keyNum {
					require.Equal(t, v[:], val, label)
				} else {
					require.Equal(t, []byte{}, val, label)
				}
			}
		}
	}

	checkHistoryProperties(t, hc)
}

// checkHistoryProperties verifies structural invariants of frozen history files:
// checkHistoryProperties runs all structural invariant checks on frozen history files.
func checkHistoryProperties(t *testing.T, hc *HistoryRoTx) {
	t.Helper()
	checkHistoryFileMetadata(t, hc)
	checkHistoryNoDuplicates(t, hc)
	checkHistoryIndexConsistency(t, hc)
}

// checkHistoryFileMetadata verifies structural invariants on file metadata:
//   - No empty files: startTxNum < endTxNum for every file.
//   - Step alignment: startTxNum and endTxNum are multiples of stepSize.
//   - No gaps or overlaps: adjacent files satisfy file[i-1].endTxNum == file[i].startTxNum.
//   - Symmetric coverage: history and index files cover the exact same set of ranges.
func checkHistoryFileMetadata(t *testing.T, hc *HistoryRoTx) {
	t.Helper()

	for _, label := range []struct {
		name  string
		files visibleFiles
	}{
		{"history", hc.files},
		{"index", hc.iit.files},
	} {
		files := label.files
		for i, f := range files {
			require.Less(t, f.startTxNum, f.endTxNum,
				"%s file %d: empty range [%d, %d)", label.name, i, f.startTxNum, f.endTxNum)

			require.Zero(t, f.startTxNum%hc.stepSize,
				"%s file %d: startTxNum=%d not aligned to stepSize=%d",
				label.name, i, f.startTxNum, hc.stepSize)

			require.Zero(t, f.endTxNum%hc.stepSize,
				"%s file %d: endTxNum=%d not aligned to stepSize=%d",
				label.name, i, f.endTxNum, hc.stepSize)

			if i > 0 {
				require.Equal(t, files[i-1].endTxNum, f.startTxNum,
					"%s files: gap or overlap between file %d [%d-%d) and file %d [%d-%d)",
					label.name, i-1, files[i-1].startTxNum, files[i-1].endTxNum,
					i, f.startTxNum, f.endTxNum)
			}
		}
	}

	// History and index must cover the identical set of ranges.
	require.Equal(t, len(hc.files), len(hc.iit.files),
		"history has %d files but index has %d files", len(hc.files), len(hc.iit.files))
	for i := range hc.files {
		hf, idx := hc.files[i], hc.iit.files[i]
		require.Equal(t, hf.startTxNum, idx.startTxNum,
			"file %d: history range [%d-%d) != index range [%d-%d)",
			i, hf.startTxNum, hf.endTxNum, idx.startTxNum, idx.endTxNum)
		require.Equal(t, hf.endTxNum, idx.endTxNum,
			"file %d: history range [%d-%d) != index range [%d-%d)",
			i, hf.startTxNum, hf.endTxNum, idx.startTxNum, idx.endTxNum)
	}
}

// checkHistoryDBCleanliness verifies that after pruning [0, prunedUpTo), the history
// ValuesTable, II KeysTable, and II ValuesTable contain no entries for txNum < prunedUpTo.
// This complements prune-correctness tests that only check the first remaining entry.
func checkHistoryDBCleanliness(t *testing.T, h *History, hc *HistoryRoTx, tx kv.Tx, prunedUpTo uint64) {
	t.Helper()

	// History ValuesTable: keys encode txNum in the last 8 bytes.
	{
		c, err := tx.CursorDupSort(h.ValuesTable)
		require.NoError(t, err)
		defer c.Close()
		for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
			require.NoError(t, err)
			txNum := binary.BigEndian.Uint64(k[len(k)-8:])
			require.GreaterOrEqual(t, txNum, prunedUpTo,
				"history ValuesTable has entry with txNum=%d below prunedUpTo=%d (key=%x)",
				txNum, prunedUpTo, k)
		}
	}

	// II KeysTable: keys start with txNum (8 bytes).
	{
		c, err := tx.CursorDupSort(hc.iit.ii.KeysTable)
		require.NoError(t, err)
		defer c.Close()
		for k, _, err := c.First(); k != nil; k, _, err = c.Next() {
			require.NoError(t, err)
			if len(k) < 8 {
				continue
			}
			txNum := binary.BigEndian.Uint64(k[:8])
			require.GreaterOrEqual(t, txNum, prunedUpTo,
				"II KeysTable has entry with txNum=%d below prunedUpTo=%d (key=%x)",
				txNum, prunedUpTo, k)
		}
	}

	// II ValuesTable: values encode txNum as 8 bytes.
	{
		c, err := tx.CursorDupSort(hc.iit.ii.ValuesTable)
		require.NoError(t, err)
		defer c.Close()
		for _, v, err := c.First(); v != nil; _, v, err = c.Next() {
			require.NoError(t, err)
			if len(v) < 8 {
				continue
			}
			txNum := binary.BigEndian.Uint64(v[:8])
			require.GreaterOrEqual(t, txNum, prunedUpTo,
				"II ValuesTable has entry with txNum=%d below prunedUpTo=%d (val=%x)",
				txNum, prunedUpTo, v)
		}
	}
}

// checkHistoryNoDuplicates iterates all (key, txNum) entries from frozen inverted index files
// and verifies two properties per key:
//   - Monotonic ordering: txNums must be strictly increasing.
//   - No consecutive duplicates: adjacent entries must have different values.
func checkHistoryNoDuplicates(t *testing.T, hc *HistoryRoTx) {
	t.Helper()

	it, err := hc.iterateKeyTxNumFrozen(0, -1, order.Asc, -1)
	require.NoError(t, err)
	defer it.Close()

	type prevEntry struct {
		val   []byte
		txNum uint64
	}
	prevByKey := map[string]prevEntry{}

	for it.HasNext() {
		key, txNum, err := it.Next()
		require.NoError(t, err)

		val, ok, err := hc.historySeekInFiles(key, txNum+1)
		require.NoError(t, err)
		if !ok {
			continue
		}

		ks := string(key)
		if prev, exists := prevByKey[ks]; exists {
			require.Greater(t, txNum, prev.txNum,
				"non-monotonic txNum for key %x: txNum=%d after txNum=%d",
				key, txNum, prev.txNum)

			require.False(t, bytes.Equal(prev.val, val),
				"duplicate history entry for key %x: same value %x at txNum=%d and txNum=%d",
				key, val, prev.txNum, txNum)
		}
		prevByKey[ks] = prevEntry{val: bytes.Clone(val), txNum: txNum}
	}
}

// checkHistoryIndexConsistency verifies that every (key, txNum) from the inverted index
// that falls within the history files' range is covered by a history file.
func checkHistoryIndexConsistency(t *testing.T, hc *HistoryRoTx) {
	t.Helper()

	it, err := hc.iterateKeyTxNumFrozen(0, -1, order.Asc, -1)
	require.NoError(t, err)
	defer it.Close()

	histEndTxNum := hc.files.EndTxNum()
	for it.HasNext() {
		key, txNum, err := it.Next()
		require.NoError(t, err)
		if txNum >= histEndTxNum {
			continue // index may cover more txNums than history files
		}
		_, ok := hc.getFile(txNum)
		require.True(t, ok,
			"index has entry for key %x txNum=%d but no history file covers it (histEndTxNum=%d)",
			key, txNum, histEndTxNum)
	}
}

func TestHistoryHistory(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		collateAndMergeHistory(t, db, h, txs, true)
		checkHistoryHistory(t, h, txs)
	}
	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

// collateBuildIntegrate collates, builds files and integrates them for the given step.
// It is a test helper that combines the common collate→buildFiles→integrateDirtyFiles pattern.
func (h *History) collateBuildIntegrate(ctx context.Context, step kv.Step, tx kv.Tx, ps *background.ProgressSet) error {
	txFrom, txTo := step.ToTxNum(h.stepSize), (step + 1).ToTxNum(h.stepSize)
	c, err := h.collate(ctx, step, txFrom, txTo, tx)
	if err != nil {
		return err
	}
	defer c.Close()
	sf, err := h.buildFiles(ctx, step, c, ps)
	if err != nil {
		return err
	}
	reclaimFiles(h.integrateDirtyFiles(sf, txFrom, txTo))
	return nil
}

func collateAndMergeHistory(tb testing.TB, db kv.RwDB, h *History, txs uint64, doPrune bool) {
	tb.Helper()
	require := require.New(tb)

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := tb.Context()
	tx, err := db.BeginRwNosync(ctx)
	require.NoError(err)
	defer tx.Rollback()

	// Leave the last 2 aggregation steps un-collated
	for step := kv.Step(0); step < kv.Step(txs/h.stepSize)-1; step++ {
		require.NoError(h.collateBuildIntegrate(ctx, step, tx, background.NewProgressSet()))

		if doPrune {
			hc := h.beginForTests()
			_, err = hc.Prune(ctx, tx, step.ToTxNum(h.stepSize), (step + 1).ToTxNum(h.stepSize), math.MaxUint64, false, logEvery)
			hc.Close()
			require.NoError(err)
		}
	}

	var r HistoryRanges
	maxSpan := h.stepSize * config3.DefaultStepsInFrozenFile

	for {
		if stop := func() bool {
			hc := h.beginForTests()
			defer hc.Close()
			r = hc.findMergeRange(hc.files.EndTxNum(), maxSpan)
			if !r.any() {
				return true
			}
			indexOuts, historyOuts, err := hc.staticFilesInRange(r)
			require.NoError(err)
			indexIn, historyIn, err := hc.mergeFiles(ctx, indexOuts, historyOuts, r, background.NewProgressSet())
			require.NoError(err)
			h.integrateMergedDirtyFiles(indexIn, historyIn)
			return false
		}(); stop {
			break
		}
	}

	err = tx.Commit()
	require.NoError(err)
}

func TestHistoryMergeFiles(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		collateAndMergeHistory(t, db, h, txs, true)
		checkHistoryHistory(t, h, txs)
	}

	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

func TestHistoryScanFiles(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		require := require.New(t)

		collateAndMergeHistory(t, db, h, txs, true)
		hc := h.beginForTests()
		defer hc.Close()
		// Recreate domain and re-scan the files
		scanDirsRes, err := scanDirs(h.dirs)
		require.NoError(err)
		_, err = h.openFolder(t.Context(), scanDirsRes)
		require.NoError(err)
		// Check the history
		checkHistoryHistory(t, h, txs)
	}

	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
		db.Close()
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
		db.Close()
	})
}

func TestHistoryRange1(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		require := require.New(t)

		collateAndMergeHistory(t, db, h, txs, true)

		tx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer tx.Rollback()
		var keys, vals []string
		ic := h.beginForTests()
		defer ic.Close()

		it, err := ic.HistoryRange(2, 20, order.Asc, -1, tx)
		require.NoError(err)
		defer it.Close()
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)
			keys = append(keys, fmt.Sprintf("%x", k))
			vals = append(vals, fmt.Sprintf("%x", v))
		}
		require.Equal([]string{
			"0100000000000001",
			"0100000000000002",
			"0100000000000003",
			"0100000000000004",
			"0100000000000005",
			"0100000000000006",
			"0100000000000007",
			"0100000000000008",
			"0100000000000009",
			"010000000000000a",
			"010000000000000b",
			"010000000000000c",
			"010000000000000d",
			"010000000000000e",
			"010000000000000f",
			"0100000000000010",
			"0100000000000011",
			"0100000000000012",
			"0100000000000013",
		}, keys)
		require.Equal([]string{
			"ff00000000000001",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
			"",
		}, vals)

		it, err = ic.HistoryRange(995, 1000, order.Asc, -1, tx)
		require.NoError(err)
		keys, vals = keys[:0], vals[:0]
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)
			keys = append(keys, fmt.Sprintf("%x", k))
			vals = append(vals, fmt.Sprintf("%x", v))
		}
		it.Close()
		require.Equal([]string{
			"0100000000000001",
			"0100000000000002",
			"0100000000000003",
			"0100000000000004",
			"0100000000000005",
			"0100000000000006",
			"0100000000000009",
			"010000000000000c",
			"010000000000001b",
		}, keys)

		require.Equal([]string{
			"ff000000000003e2",
			"ff000000000001f1",
			"ff0000000000014b",
			"ff000000000000f8",
			"ff000000000000c6",
			"ff000000000000a5",
			"ff0000000000006e",
			"ff00000000000052",
			"ff00000000000024",
		}, vals)

		// no upper bound
		it, err = ic.HistoryRange(995, -1, order.Asc, -1, tx)
		require.NoError(err)
		keys, vals = keys[:0], vals[:0]
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)
			keys = append(keys, fmt.Sprintf("%x", k))
			vals = append(vals, fmt.Sprintf("%x", v))
		}
		it.Close()
		require.Equal([]string{"0100000000000001", "0100000000000002", "0100000000000003", "0100000000000004", "0100000000000005", "0100000000000006", "0100000000000008", "0100000000000009", "010000000000000a", "010000000000000c", "0100000000000014", "0100000000000019", "010000000000001b"}, keys)
		require.Equal([]string{"ff000000000003e2", "ff000000000001f1", "ff0000000000014b", "ff000000000000f8", "ff000000000000c6", "ff000000000000a5", "ff0000000000007c", "ff0000000000006e", "ff00000000000063", "ff00000000000052", "ff00000000000031", "ff00000000000027", "ff00000000000024"}, vals)

		// no upper bound, limit=2
		it, err = ic.HistoryRange(995, -1, order.Asc, 2, tx)
		require.NoError(err)
		keys, vals = keys[:0], vals[:0]
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)
			keys = append(keys, fmt.Sprintf("%x", k))
			vals = append(vals, fmt.Sprintf("%x", v))
		}
		it.Close()
		require.Equal([]string{"0100000000000001", "0100000000000002"}, keys)
		require.Equal([]string{"ff000000000003e2", "ff000000000001f1"}, vals)

		// no lower bound, limit=2
		it, err = ic.HistoryRange(-1, 1000, order.Asc, 2, tx)
		require.NoError(err)
		keys, vals = keys[:0], vals[:0]
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)
			keys = append(keys, fmt.Sprintf("%x", k))
			vals = append(vals, fmt.Sprintf("%x", v))
		}
		it.Close()
		require.Equal([]string{"0100000000000001", "0100000000000002"}, keys)
		require.Equal([]string{"", ""}, vals)

		collect := func(from, to int) (keys, vals []string) {
			it, err := ic.HistoryRange(from, to, order.Asc, -1, tx)
			require.NoError(err)
			defer it.Close()
			for it.HasNext() {
				k, v, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
				vals = append(vals, fmt.Sprintf("%x", v))
			}
			return keys, vals
		}
		unboundedKeys, unboundedVals := collect(-1, 1000)
		boundedKeys, boundedVals := collect(0, 1000)
		require.Equal(boundedKeys, unboundedKeys)
		require.Equal(boundedVals, unboundedVals)

		unboundedKeys, unboundedVals = collect(500, -1)
		boundedKeys, boundedVals = collect(500, int(txs)+1)
		require.Equal(boundedKeys, unboundedKeys)
		require.Equal(boundedVals, unboundedVals)
	}
	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

func TestHistoryRange2(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		roTx, err := db.BeginRo(ctx)
		require.NoError(t, err)
		defer roTx.Rollback()

		type testCase struct {
			k, v  string
			txNum uint64
		}
		testCases := []testCase{
			{txNum: 0, k: "0100000000000001", v: ""},
			{txNum: 99, k: "00000000000063", v: ""},
			{txNum: 199, k: "00000000000063", v: "d1ce000000000383"},
			{txNum: 900, k: "0100000000000001", v: "ff00000000000383"},
			{txNum: 1000, k: "0100000000000001", v: "ff000000000003e7"},
		}
		var firstKey [8]byte
		binary.BigEndian.PutUint64(firstKey[:], 1)
		firstKey[0] = 1 // mark key to simplify debug

		var keys, vals []string
		t.Run("before merge", func(t *testing.T) {
			hc, require := h.beginForTests(), require.New(t)
			defer hc.Close()

			{ // check IdxRange
				idxIt, err := hc.IdxRange(firstKey[:], -1, -1, order.Asc, -1, roTx)
				require.NoError(err)
				defer idxIt.Close()
				cnt, err := stream.CountU64(idxIt)
				require.NoError(err)
				require.Equal(1000, cnt)

				idxIt, err = hc.IdxRange(firstKey[:], 2, 20, order.Asc, -1, roTx)
				require.NoError(err)
				defer idxIt.Close()
				idxItDesc, err := hc.IdxRange(firstKey[:], 19, 1, order.Desc, -1, roTx)
				require.NoError(err)
				defer idxItDesc.Close()
				descArr, err := stream.ToArrayU64(idxItDesc)
				require.NoError(err)
				streamtest.ExpectEqualU64(t, idxIt, stream.ReverseArray(descArr))
			}

			it, err := hc.HistoryRange(2, 20, order.Asc, -1, roTx)
			require.NoError(err)
			defer it.Close()
			for it.HasNext() {
				k, v, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
				vals = append(vals, fmt.Sprintf("%x", v))
			}
			require.NoError(err)
			require.Equal([]string{
				"0100000000000001",
				"0100000000000002",
				"0100000000000003",
				"0100000000000004",
				"0100000000000005",
				"0100000000000006",
				"0100000000000007",
				"0100000000000008",
				"0100000000000009",
				"010000000000000a",
				"010000000000000b",
				"010000000000000c",
				"010000000000000d",
				"010000000000000e",
				"010000000000000f",
				"0100000000000010",
				"0100000000000011",
				"0100000000000012",
				"0100000000000013",
			}, keys)
			require.Equal([]string{
				"ff00000000000001",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
				"",
			}, vals)
			keys, vals = keys[:0], vals[:0]

			it, err = hc.HistoryRange(995, 1000, order.Asc, -1, roTx)
			require.NoError(err)
			for it.HasNext() {
				k, v, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
				vals = append(vals, fmt.Sprintf("%x", v))
			}
			it.Close()
			require.NoError(err)
			require.Equal([]string{
				"0100000000000001",
				"0100000000000002",
				"0100000000000003",
				"0100000000000004",
				"0100000000000005",
				"0100000000000006",
				"0100000000000009",
				"010000000000000c",
				"010000000000001b",
			}, keys)

			require.Equal([]string{
				"ff000000000003e2",
				"ff000000000001f1",
				"ff0000000000014b",
				"ff000000000000f8",
				"ff000000000000c6",
				"ff000000000000a5",
				"ff0000000000006e",
				"ff00000000000052",
				"ff00000000000024",
			}, vals)

			// single Get test-cases
			v, ok, err := hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 900, roTx)
			require.NoError(err)
			require.True(ok)
			require.Equal(hexutil.MustDecodeHex("ff00000000000383"), v)
			v, ok, err = hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 0, roTx)
			require.NoError(err)
			require.True(ok)
			require.Equal([]byte{}, v)
			v, ok, err = hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 1000, roTx)
			require.NoError(err)
			require.True(ok)
			require.Equal(hexutil.MustDecodeHex("ff000000000003e7"), v)
			_ = testCases
		})
		t.Run("after merge", func(t *testing.T) {
			collateAndMergeHistory(t, db, h, txs, true)
			hc, require := h.beginForTests(), require.New(t)
			defer hc.Close()

			keys = keys[:0]
			it, err := hc.HistoryRange(2, 20, order.Asc, -1, roTx)
			require.NoError(err)
			for it.HasNext() {
				k, _, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
			}
			require.NoError(err)
			require.Equal([]string{
				"0100000000000001",
				"0100000000000002",
				"0100000000000003",
				"0100000000000004",
				"0100000000000005",
				"0100000000000006",
				"0100000000000007",
				"0100000000000008",
				"0100000000000009",
				"010000000000000a",
				"010000000000000b",
				"010000000000000c",
				"010000000000000d",
				"010000000000000e",
				"010000000000000f",
				"0100000000000010",
				"0100000000000011",
				"0100000000000012",
				"0100000000000013",
			}, keys)

			// single Get test-cases
			tx := beginRo(t, db)

			v, ok, err := hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 900, tx)
			require.NoError(err)
			require.True(ok)
			require.Equal(hexutil.MustDecodeHex("ff00000000000383"), v)
			v, ok, err = hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 0, tx)
			require.NoError(err)
			require.True(ok)
			require.Equal([]byte{}, v)
			v, ok, err = hc.HistorySeek(hexutil.MustDecodeHex("0100000000000001"), 1000, tx)
			require.NoError(err)
			require.True(ok)
			require.Equal(hexutil.MustDecodeHex("ff000000000003e7"), v)
		})
	}
	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

func TestScanStaticFilesH(t *testing.T) {
	t.Parallel()

	newTestDomain := func() (*InvertedIndex, *History) {
		d := emptyTestDomain(t, 1)
		d.History.InvertedIndex.Accessors = 0
		d.History.Accessors = 0
		return d.History.InvertedIndex, d.History
	}

	_, h := newTestDomain()

	files := []string{
		"v1.0-accounts.0-1.v",
		"v1.0-accounts.1-2.v",
		"v1.0-accounts.0-4.v",
		"v1.0-accounts.2-3.v",
		"v1.0-accounts.3-4.v",
		"v1.0-accounts.4-5.v",
	}
	h.scanDirtyFiles(files)
	require.Equal(t, 6, h.dirtyFiles.Len())
	hc := h.beginForTests()
	require.Equal(t, 0, len(hc.files))
	hc.Close()
}

func writeSomeHistory(tb testing.TB) (kv.RwDB, *History, [][]byte, uint64) {
	tb.Helper()
	db, h := testDbAndHistory(tb, false, log.New())
	ctx := tb.Context()
	tx, err := db.BeginRw(ctx)
	require.NoError(tb, err)
	defer tx.Rollback()
	hc := h.beginForTests()
	defer hc.Close()
	writer := hc.NewWriter(db)
	defer writer.close()

	keys := [][]byte{
		common.FromHex(""),
		common.FromHex("a4dba136b5541817a78b160dd140190d9676d0f0"),
		common.FromHex("01"),
		common.FromHex("00"),
		commitmentdb.KeyCommitmentState,
		common.FromHex("8240a92799b51e7d99d3ef53c67bca7d068bd8d64e895dd56442c4ac01c9a27d"),
		common.FromHex("cedce3c4eb5e0eedd505c33fd0f8c06d1ead96e63d6b3a27b5186e4901dce59e"),
	}

	txs := uint64(1000)
	var prevVal [7][]byte
	var flusher flusher
	for txNum := uint64(1); txNum <= txs; txNum++ {
		for ik, k := range keys {
			var v [8]byte
			binary.BigEndian.PutUint64(v[:], txNum)
			if ik == 0 && txNum%33 == 0 {
				continue
			}
			err = writer.AddPrevValue(k, txNum, prevVal[ik])
			require.NoError(tb, err)

			prevVal[ik] = v[:]
		}

		if txNum%33 == 0 {
			err = writer.AddPrevValue(keys[0], txNum, nil)
			require.NoError(tb, err)
		}

		if flusher != nil {
			err = flusher.Flush(ctx, tx)
			require.NoError(tb, err)
			flusher = nil
		}
		if txNum%10 == 0 {
			flusher = writer
			writer = hc.NewWriter(db)
		}
	}
	if flusher != nil {
		err = flusher.Flush(ctx, tx)
		require.NoError(tb, err)
	}
	err = writer.Flush(ctx, tx)
	require.NoError(tb, err)
	err = tx.Commit()
	require.NoError(tb, err)

	return db, h, keys, txs
}

func Test_HistoryIterate_VariousKeysLen(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()
	ctx := t.Context()

	db, h, writtenKeys, txs := writeSomeHistory(t)
	require := require.New(t)

	collateAndMergeHistory(t, db, h, txs, true)

	tx, err := db.BeginRo(ctx)
	require.NoError(err)
	defer tx.Rollback()
	ic := h.beginForTests()
	defer ic.Close()

	iter, err := ic.HistoryRange(1, -1, order.Asc, -1, tx)
	require.NoError(err)
	defer iter.Close()

	keys := make([][]byte, 0)
	for iter.HasNext() {
		k, _, err := iter.Next()
		require.NoError(err)
		keys = append(keys, k)
		//vals = append(vals, fmt.Sprintf("%x", v))
	}

	slices.SortFunc(writtenKeys, bytes.Compare)

	require.Equal(fmt.Sprintf("%#x", writtenKeys[0]), fmt.Sprintf("%#x", keys[0]))
	require.Len(keys, len(writtenKeys))
	require.Equal(fmt.Sprintf("%#x", writtenKeys), fmt.Sprintf("%#x", keys))
}

func TestHistory_OpenFolder(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}

	t.Parallel()

	db, h, txs := filledHistory(t, true)
	collateAndMergeHistory(t, db, h, txs, true)

	hc := h.beginForTests()
	list := hc.files
	require.NotEmpty(t, list)
	ff := list[len(list)-1]
	fn := ff.src.decompressor.FilePath()
	hc.Close()
	h.Close()

	err := dir.RemoveFile(fn)
	require.NoError(t, err)
	err = os.WriteFile(fn, make([]byte, 33), 0o644)
	require.NoError(t, err)

	scanDirsRes, err := scanDirs(h.dirs)
	require.NoError(t, err)
	_, err = h.openFolder(t.Context(), scanDirsRes)
	require.NoError(t, err)
	h.Close()
}

// TestHistoryRange_DBOnly verifies HistoryRange when data resides only in DB
// (no segments collated). This exclusively exercises HistoryChangesIterDB.
// Results must match those of TestHistoryRange1 which uses segment files.
func TestHistoryRange_DBOnly(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB) {
		t.Helper()
		require := require.New(t)

		// Deliberately skip collateAndMergeHistory — all data stays in the DB.
		tx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer tx.Rollback()

		ic := h.beginForTests()
		defer ic.Close()

		collect := func(it stream.KV) (keys, vals []string) {
			t.Helper()
			for it.HasNext() {
				k, v, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
				vals = append(vals, fmt.Sprintf("%x", v))
			}
			it.Close()
			return keys, vals
		}

		// [2, 20): same 19 keys / values as in the file-backed TestHistoryRange1.
		it, err := ic.HistoryRange(2, 20, order.Asc, -1, tx)
		require.NoError(err)
		keys, vals := collect(it)
		require.Equal([]string{
			"0100000000000001", "0100000000000002", "0100000000000003",
			"0100000000000004", "0100000000000005", "0100000000000006",
			"0100000000000007", "0100000000000008", "0100000000000009",
			"010000000000000a", "010000000000000b", "010000000000000c",
			"010000000000000d", "010000000000000e", "010000000000000f",
			"0100000000000010", "0100000000000011", "0100000000000012",
			"0100000000000013",
		}, keys)
		require.Equal([]string{
			"ff00000000000001", "", "", "", "", "", "", "", "",
			"", "", "", "", "", "", "", "", "", "",
		}, vals)

		// [995, 1000): same 9 keys / values as in TestHistoryRange1.
		it, err = ic.HistoryRange(995, 1000, order.Asc, -1, tx)
		require.NoError(err)
		keys, vals = collect(it)
		require.Equal([]string{
			"0100000000000001", "0100000000000002", "0100000000000003",
			"0100000000000004", "0100000000000005", "0100000000000006",
			"0100000000000009", "010000000000000c", "010000000000001b",
		}, keys)
		require.Equal([]string{
			"ff000000000003e2", "ff000000000001f1", "ff0000000000014b",
			"ff000000000000f8", "ff000000000000c6", "ff000000000000a5",
			"ff0000000000006e", "ff00000000000052", "ff00000000000024",
		}, vals)

		// [5, 6): exactly one txNum — only keys 1 and 5 change at txNum=5.
		// key=1: prevVal = 0xff...0004 (the value set at txNum=4).
		// key=5: prevVal = nil (txNum=5 is key=5's first-ever change).
		it, err = ic.HistoryRange(5, 6, order.Asc, -1, tx)
		require.NoError(err)
		keys, vals = collect(it)
		require.Equal([]string{"0100000000000001", "0100000000000005"}, keys)
		require.Equal([]string{"ff00000000000004", ""}, vals)
	}

	t.Run("large_values", func(t *testing.T) {
		db, h, _ := filledHistory(t, true)
		test(t, h, db)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, _ := filledHistory(t, false)
		test(t, h, db)
	})
}

// TestRangeAsOf_ValuesMatchHistorySeek cross-validates RangeAsOf against
// HistorySeek: for each key returned by RangeAsOf(txNum), the value must equal
// what HistorySeek(key, txNum) returns for the same key and txNum.
func TestRangeAsOf_ValuesMatchHistorySeek(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		require := require.New(t)
		collateAndMergeHistory(t, db, h, txs, true)

		roTx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer roTx.Rollback()

		hc := h.beginForTests()
		defer hc.Close()

		// Encode keys 1..5 with the same layout used by filledHistory.
		makeKey := func(keyNum uint64) []byte {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], keyNum)
			k[0] = 1
			return k[:]
		}
		fromKey := makeKey(1)
		toKey := makeKey(6) // exclusive upper bound

		checkTxNum := uint64(10)

		// RangeAsOf returns one entry per key; collect them.
		it, err := hc.RangeAsOf(ctx, checkTxNum, fromKey, toKey, order.Asc, -1, roTx)
		require.NoError(err)
		defer it.Close()

		count := 0
		for it.HasNext() {
			k, v, err := it.Next()
			require.NoError(err)

			// Oracle: HistorySeek for the same key and txNum.
			want, ok, err := hc.HistorySeek(k, checkTxNum, roTx)
			require.NoError(err)
			require.True(ok, "HistorySeek returned not-found for key %x at txNum %d", k, checkTxNum)
			require.Equal(
				fmt.Sprintf("%x", want),
				fmt.Sprintf("%x", v),
				"mismatch for key %x at txNum %d", k, checkTxNum,
			)
			count++
		}
		require.Equal(5, count, "expected 5 keys (1..5) from RangeAsOf")

		// Spot-check exact values derived from the filledHistory data pattern
		// (key=N changes at txNums that are multiples of N; prevVal encodes
		// the change-count with marker byte 0xff).
		//
		// key=1 changes every tx; prevVal at tx=10 = 0xff...0009 (count before tx10 = 9).
		v1, ok, err := hc.HistorySeek(makeKey(1), checkTxNum, roTx)
		require.NoError(err)
		require.True(ok)
		require.Equal("ff00000000000009", fmt.Sprintf("%x", v1))

		// key=2 changes at even txs; prevVal at tx=10 = 0xff...0004 (count before tx10 = 4).
		v2, ok, err := hc.HistorySeek(makeKey(2), checkTxNum, roTx)
		require.NoError(err)
		require.True(ok)
		require.Equal("ff00000000000004", fmt.Sprintf("%x", v2))

		// key=5 changes at multiples of 5; prevVal at tx=10 = 0xff...0001 (only tx5 before tx10).
		v5, ok, err := hc.HistorySeek(makeKey(5), checkTxNum, roTx)
		require.NoError(err)
		require.True(ok)
		require.Equal("ff00000000000001", fmt.Sprintf("%x", v5))
	}

	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

func TestHistoryRange_DBPrefixKeys(t *testing.T) {
	db, h := filledHistoryValues(t, false, map[string][]upd{
		"\x01":         {{txNum: 1}},
		"\x01\x00":     {{txNum: 2}},
		"\x01\x00\x03": {{txNum: 3}},
		"\xff":         {{txNum: 1}},
		"\xff\x00":     {{txNum: 4}},
	})
	hc := h.beginForTests()
	defer hc.Close()
	tx := beginRo(t, db)
	want := [][]byte{{1, 0}, {1, 0, 3}, {0xff, 0}}
	t.Run("HistoryRange", func(t *testing.T) {
		it, err := hc.HistoryRange(2, 5, order.Asc, kv.Unlim, tx)
		require.NoError(t, err)
		defer it.Close()
		keys, _, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Equal(t, want, keys)
	})
	t.Run("RangeAsOf", func(t *testing.T) {
		it, err := hc.RangeAsOf(t.Context(), 2, nil, nil, order.Asc, kv.Unlim, tx)
		require.NoError(t, err)
		defer it.Close()
		keys, _, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Equal(t, want, keys)
	})
}

func TestHistoryRange_DBCarryAtZero(t *testing.T) {
	db, h := filledHistoryValues(t, true, map[string][]upd{
		"\x01\xff": {{txNum: 1}},
		"\x02\x00": {{txNum: 0}},
		"\x03\xff": {{txNum: 0}},
		"\x04\x00": {{txNum: 0}},
	})
	hc := h.beginForTests()
	defer hc.Close()
	tx := beginRo(t, db)
	it, err := hc.HistoryRange(0, 1, order.Asc, kv.Unlim, tx)
	require.NoError(t, err)
	defer it.Close()
	keys, _, err := stream.ToArrayKV(it)
	require.NoError(t, err)
	require.Equal(t, [][]byte{{2, 0}, {3, 0xff}, {4, 0}}, keys)

	nums, err := hc.HistoryKeyTxNumRange(0, 1, order.Asc, kv.Unlim, tx)
	require.NoError(t, err)
	require.Equal(t, []string{"0200:0", "03ff:0", "0400:0"}, collectKeyTxNumRange(t, nums))

	asOf, err := hc.RangeAsOf(t.Context(), 0, nil, nil, order.Asc, kv.Unlim, tx)
	require.NoError(t, err)
	defer asOf.Close()
	keys, _, err = stream.ToArrayKV(asOf)
	require.NoError(t, err)
	require.Equal(t, [][]byte{{1, 0xff}, {2, 0}, {3, 0xff}, {4, 0}}, keys)
}

func TestHistoryRange_DBKeyWidths(t *testing.T) {
	for _, width := range []int{length.Addr, length.Addr + length.Hash} {
		t.Run(fmt.Sprint(width), func(t *testing.T) {
			a, b, c := strings.Repeat("a", width), strings.Repeat("b", width), strings.Repeat("c", width)
			db, h := filledHistoryValues(t, true, map[string][]upd{
				a: {{txNum: 1}},
				b: {{txNum: 1}, {txNum: 3, value: []byte("x")}},
				c: {{txNum: 1}, {txNum: 4, value: []byte("y")}},
			})
			hc := h.beginForTests()
			defer hc.Close()
			tx := beginRo(t, db)
			check := func(it stream.KV, err error) {
				t.Helper()
				require.NoError(t, err)
				defer it.Close()
				keys, values, err := stream.ToArrayKV(it)
				require.NoError(t, err)
				require.Equal(t, [][]byte{[]byte(b), []byte(c)}, keys)
				require.Equal(t, [][]byte{[]byte("x"), []byte("y")}, values)
			}
			check(hc.HistoryRange(2, 5, order.Asc, kv.Unlim, tx))
			check(hc.RangeAsOf(t.Context(), 2, nil, nil, order.Asc, kv.Unlim, tx))
		})
	}
}

func TestHistoryRange_DBCarry(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprintf("large=%t", large), func(t *testing.T) {
			db, h := filledHistoryValues(t, large, map[string][]upd{
				"\x01\xff": {{txNum: 1}, {txNum: 3, value: []byte("a")}},
				"\x02\x00": {{txNum: 1}, {txNum: 2, value: []byte("b")}},
				"\xff\xff": {{txNum: 4}},
			})
			hc := h.beginForTests()
			defer hc.Close()
			tx := beginRo(t, db)

			for _, tc := range []struct {
				to           int
				keys, values [][]byte
			}{
				{4, [][]byte{{1, 0xff}, {2, 0}}, [][]byte{[]byte("a"), []byte("b")}},
				{3, [][]byte{{2, 0}}, [][]byte{[]byte("b")}},
			} {
				t.Run(fmt.Sprintf("to=%d", tc.to), func(t *testing.T) {
					it, err := hc.HistoryRange(2, tc.to, order.Asc, kv.Unlim, tx)
					require.NoError(t, err)
					defer it.Close()
					keys, values, err := stream.ToArrayKV(it)
					require.NoError(t, err)
					require.Equal(t, tc.keys, keys)
					require.Equal(t, tc.values, values)
				})
			}

			it, err := hc.HistoryKeyTxNumRange(2, 3, order.Asc, kv.Unlim, tx)
			require.NoError(t, err)
			require.Equal(t, []string{"0200:2"}, collectKeyTxNumRange(t, it))
		})
	}
}

func TestRangeAsOf_DBLowerBoundInTxSuffix(t *testing.T) {
	key := func(n uint64) string { return string(binary.BigEndian.AppendUint64([]byte{1}, n)) }
	db, h := filledHistoryValues(t, false, map[string][]upd{
		key(255): {{txNum: 1}},
		"\x01":   {{txNum: 256}},
		key(257): {{txNum: 3}},
	})
	hc := h.beginForTests()
	defer hc.Close()
	tx := beginRo(t, db)
	for _, tc := range []struct {
		start, from uint64
		want        [][]byte
	}{
		{0, 255, [][]byte{[]byte(key(255)), []byte(key(257))}},
		{0, 256, [][]byte{[]byte(key(257))}},
		{2, 255, [][]byte{[]byte(key(257))}},
	} {
		t.Run(fmt.Sprintf("start=%d/from=%d", tc.start, tc.from), func(t *testing.T) {
			it, err := hc.RangeAsOf(t.Context(), tc.start, []byte(key(tc.from)), nil, order.Asc, kv.Unlim, tx)
			require.NoError(t, err)
			defer it.Close()
			keys, _, err := stream.ToArrayKV(it)
			require.NoError(t, err)
			require.Equal(t, tc.want, keys)
		})
	}
}

func TestRangeAsOf_DBLowerBound(t *testing.T) {
	for _, large := range []bool{false, true} {
		t.Run(fmt.Sprintf("large=%t", large), func(t *testing.T) {
			db, h := filledHistoryValues(t, large, map[string][]upd{
				"\x01\xff": {{txNum: 1}, {txNum: 3, value: []byte("before")}},
				"\x02\x00": {{txNum: 1}, {txNum: 3, value: []byte("after")}},
			})
			hc := h.beginForTests()
			defer hc.Close()

			tx := beginRo(t, db)
			for _, tc := range []struct {
				from         string
				keys, values [][]byte
			}{
				{"\x01\xff", [][]byte{{1, 0xff}, {2, 0}}, [][]byte{[]byte("before"), []byte("after")}},
				{"\x01\xff\x00", [][]byte{{2, 0}}, [][]byte{[]byte("after")}},
				{"\x02\x00\x00", nil, nil},
			} {
				t.Run(fmt.Sprintf("from=%x", tc.from), func(t *testing.T) {
					it, err := hc.RangeAsOf(t.Context(), 2, []byte(tc.from), nil, order.Asc, kv.Unlim, tx)
					require.NoError(t, err)
					defer it.Close()
					keys, values, err := stream.ToArrayKV(it)
					require.NoError(t, err)
					require.Equal(t, tc.keys, keys)
					require.Equal(t, tc.values, values)
				})
			}
		})
	}
}

// TestRangeAsOf_DBIteratorSkipsFileRange verifies that the DB iterator in
// RangeAsOf does not read entries within the file range. After collating files,
// we insert a fake DB-only key with a txNum inside the file range. Without the
// fix (DB iterator starting from startTxNum), this phantom key would appear in
// results. With the fix (DB iterator clamped to files.EndTxNum()), it is skipped.
func TestRangeAsOf_DBIteratorSkipsFileRange(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()

	test := func(t *testing.T, largeValues bool) {
		t.Helper()
		require := require.New(t)

		db, h, txs := filledHistory(t, largeValues)
		collateAndMergeHistory(t, db, h, txs, false)

		hc := h.beginForTests()
		defer hc.Close()

		endTxNum := hc.iit.files.EndTxNum()
		require.Greater(endTxNum, uint64(0), "files should cover a non-empty range")

		startTxNum := endTxNum / 2

		// Insert a phantom key that exists ONLY in DB, at a txNum inside the
		// file range. This key (0x02...) is outside the normal test data range
		// (keys use 0x01 prefix) so it has no file entry.
		phantomKey := []byte{0x02, 0, 0, 0, 0, 0, 0, 0x01}
		phantomVal := []byte("PHANTOM")
		rwTx, err := db.BeginRw(ctx)
		require.NoError(err)
		defer rwTx.Rollback()
		if largeValues {
			dbKey := make([]byte, len(phantomKey)+8)
			copy(dbKey, phantomKey)
			binary.BigEndian.PutUint64(dbKey[len(phantomKey):], startTxNum)
			require.NoError(rwTx.Put(h.ValuesTable, dbKey, phantomVal))
		} else {
			var txBuf [8]byte
			binary.BigEndian.PutUint64(txBuf[:], startTxNum)
			require.NoError(rwTx.Put(h.ValuesTable, phantomKey, append(txBuf[:], phantomVal...)))
		}
		require.NoError(rwTx.Commit())

		// Query the range that includes phantomKey.
		roTx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer roTx.Rollback()

		it, err := hc.RangeAsOf(ctx, startTxNum, phantomKey, nil, order.Asc, -1, roTx)
		require.NoError(err)
		defer it.Close()

		// The phantom key must NOT appear — the DB iterator should start from
		// files.EndTxNum(), skipping the phantom entry whose txNum < endTxNum.
		for it.HasNext() {
			k, _, err := it.Next()
			require.NoError(err)
			require.False(
				bytes.Equal(phantomKey, k),
				"DB iterator leaked phantom key from within the file range",
			)
		}
	}

	t.Run("large_values", func(t *testing.T) { test(t, true) })
	t.Run("small_values", func(t *testing.T) { test(t, false) })
}

// TestHistoryRange_EmptyRange verifies that degenerate ranges (empty, inverted,
// or beyond the data horizon) produce no results without error.
func TestHistoryRange_EmptyRange(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()

	test := func(t *testing.T, h *History, db kv.RwDB, txs uint64) {
		t.Helper()
		require := require.New(t)
		collateAndMergeHistory(t, db, h, txs, true)

		tx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer tx.Rollback()

		ic := h.beginForTests()
		defer ic.Close()

		drain := func(label string, it stream.KV, err error) {
			t.Helper()
			require.NoError(err, label)
			defer it.Close()
			n, err := stream.CountKV(it)
			require.NoError(err, label)
			require.Zero(n, "expected empty result for %s", label)
		}

		// Equal bounds: [n, n) is empty.
		it, err := ic.HistoryRange(500, 500, order.Asc, -1, tx)
		drain("[500,500)", it, err)

		// Inverted bounds: from > to is empty.
		it, err = ic.HistoryRange(500, 499, order.Asc, -1, tx)
		drain("[500,499)", it, err)

		// Beyond the data horizon.
		it, err = ic.HistoryRange(int(txs)+1, int(txs)+1000, order.Asc, -1, tx)
		drain("beyond horizon", it, err)
	}

	t.Run("large_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, true)
		test(t, h, db, txs)
	})
	t.Run("small_values", func(t *testing.T) {
		db, h, txs := filledHistory(t, false)
		test(t, h, db, txs)
	})
}

// TestHistory_IterateChangedRecent_SkipsFileRange verifies that HistoryRange
// returns correct results when the queried range spans both files and DB,
// even after DB entries within the file range have been pruned.
// This tests the fix where iterateChangedRecent adjusts fromTxNum to
// max(fromTxNum, files.EndTxNum()) so the DB iterator never reads data
// that belongs to the file range.
func TestHistory_IterateChangedRecent_SkipsFileRange(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()
	logEvery := time.NewTicker(30 * time.Second)
	defer logEvery.Stop()

	test := func(t *testing.T, largeValues bool) {
		t.Helper()
		require := require.New(t)

		// Instance 1: build files, no prune (reference).
		db1, h1, txs := filledHistory(t, largeValues)
		collateAndMergeHistory(t, db1, h1, txs, false)

		// Instance 2: build files, then prune DB entries in the file range.
		db2, h2, _ := filledHistory(t, largeValues)
		collateAndMergeHistory(t, db2, h2, txs, false)

		var filesEnd int
		func() {
			hc2 := h2.beginForTests()
			defer hc2.Close()
			filesEnd = int(hc2.iit.files.EndTxNum())
			require.Greater(filesEnd, 0, "expected files to cover some range")
		}()

		// Prune DB entries [0, filesEnd) — these are covered by files.
		rwTx, err := db2.BeginRw(ctx)
		require.NoError(err)
		defer rwTx.Rollback()
		func() {
			hc2 := h2.beginForTests()
			defer hc2.Close()
			_, err = hc2.Prune(ctx, rwTx, 0, uint64(filesEnd), math.MaxUint64, true, logEvery)
			require.NoError(err)
		}()
		require.NoError(rwTx.Commit())

		// Query a range that spans both files and DB.
		// fromTxNum is well within file range, toTxNum extends past it.
		fromTxNum := filesEnd / 2
		toTxNum := -1 // unlimited

		collect := func(db kv.RwDB, h *History) (keys, vals []string) {
			tx, err := db.BeginRo(ctx)
			require.NoError(err)
			defer tx.Rollback()

			hc := h.beginForTests()
			defer hc.Close()

			it, err := hc.HistoryRange(fromTxNum, toTxNum, order.Asc, -1, tx)
			require.NoError(err)
			defer it.Close()
			for it.HasNext() {
				k, v, err := it.Next()
				require.NoError(err)
				keys = append(keys, fmt.Sprintf("%x", k))
				vals = append(vals, fmt.Sprintf("%x", v))
			}
			return
		}

		keys1, vals1 := collect(db1, h1)
		keys2, vals2 := collect(db2, h2)

		require.NotEmpty(keys1, "expected non-empty results")
		require.Equal(keys1, keys2, "keys mismatch after pruning DB entries in file range")
		require.Equal(vals1, vals2, "values mismatch after pruning DB entries in file range")

		// Also verify with a bounded toTxNum that still spans the boundary.
		toTxNum = filesEnd + (int(txs)-filesEnd)/2
		keys1b, vals1b := collect(db1, h1)
		keys2b, vals2b := collect(db2, h2)
		require.Equal(keys1b, keys2b, "bounded range: keys mismatch after prune")
		require.Equal(vals1b, vals2b, "bounded range: values mismatch after prune")
	}

	t.Run("large_values", func(t *testing.T) { test(t, true) })
	t.Run("small_values", func(t *testing.T) { test(t, false) })
}

// TestHistory_IterateChangedRecent_PhantomDBKey inserts a "phantom" key into
// the DB at a txNum within the file range — a key that does not exist in
// segment files. Because iterateChangedRecent now starts the DB iterator at
// files.EndTxNum(), the phantom is never reached and must not appear in the
// HistoryRange output. This directly proves the DB iterator skips the file
// range rather than relying on the union to mask duplicates.
func TestHistory_IterateChangedRecent_PhantomDBKey(t *testing.T) {
	if testing.Short() {
		t.Skip()
	}
	t.Parallel()

	ctx := t.Context()

	test := func(t *testing.T, largeValues bool) {
		t.Helper()
		require := require.New(t)

		db, h, txs := filledHistory(t, largeValues)
		collateAndMergeHistory(t, db, h, txs, false)

		var filesEnd int
		var valsTable string
		func() {
			hc := h.beginForTests()
			defer hc.Close()
			filesEnd = int(hc.iit.files.EndTxNum())
			valsTable = hc.h.ValuesTable
			require.Greater(filesEnd, 0)
		}()

		// Pick a txNum well inside the file range.
		phantomTxNum := uint64(filesEnd / 2)
		// A key that filledHistory never generates (marker byte 0x02 vs 0x01).
		var phantomKey [8]byte
		binary.BigEndian.PutUint64(phantomKey[:], 0x0200000000000099)
		phantomVal := []byte("phantom")

		// Insert the phantom entry into the DB values table.
		rwTx, err := db.BeginRw(ctx)
		require.NoError(err)
		defer rwTx.Rollback()
		if largeValues {
			// Large: key layout is actualKey+txNum -> value.
			dbKey := make([]byte, len(phantomKey)+8)
			copy(dbKey, phantomKey[:])
			binary.BigEndian.PutUint64(dbKey[len(phantomKey):], phantomTxNum)
			require.NoError(rwTx.Put(valsTable, dbKey, phantomVal))
		} else {
			// Small (DupSort): key layout is actualKey, dup is txNum+value.
			dup := make([]byte, 8+len(phantomVal))
			binary.BigEndian.PutUint64(dup[:8], phantomTxNum)
			copy(dup[8:], phantomVal)
			require.NoError(rwTx.Put(valsTable, phantomKey[:], dup))
		}
		require.NoError(rwTx.Commit())

		// Query HistoryRange starting from within the file range.
		fromTxNum := filesEnd / 4 // well before the phantom
		roTx, err := db.BeginRo(ctx)
		require.NoError(err)
		defer roTx.Rollback()

		hc := h.beginForTests()
		defer hc.Close()

		it, err := hc.HistoryRange(fromTxNum, -1, order.Asc, -1, roTx)
		require.NoError(err)
		defer it.Close()

		phantomKeyHex := fmt.Sprintf("%x", phantomKey[:])
		for it.HasNext() {
			k, _, err := it.Next()
			require.NoError(err)
			require.NotEqual(phantomKeyHex, fmt.Sprintf("%x", k),
				"phantom DB key within file range must not appear in HistoryRange output")
		}
	}

	t.Run("large_values", func(t *testing.T) { test(t, true) })
	t.Run("small_values", func(t *testing.T) { test(t, false) })
}

func TestMaxHistoryValLen(t *testing.T) {
	db := mdbx.New(dbcfg.ChainDB, log.New()).InMem(t.TempDir()).
		PageSize(ethconfig.DefaultChainDBPageSize).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{kv.TblAccountHistoryVals: kv.TableCfgItem{Flags: kv.DupSort}}
		}).MustOpen()
	defer db.Close()

	// historyLargeValues=false stores txNum+value as one dupsort value
	put := func(valLen int) error {
		return db.Update(t.Context(), func(tx kv.RwTx) error {
			return tx.Put(kv.TblAccountHistoryVals, []byte("key"), make([]byte, 8+valLen))
		})
	}
	require.NoError(t, put(maxHistoryValLen))
	require.Error(t, put(maxHistoryValLen+1))
}

// requirePagedHistoryFiles fails unless the fixture produced page-compressed .v files. Collate
// writes WithValuesOnCompressedPage(0), so only merged files reach seg.PagedReader; without this
// a change to the merge config would silently drop that coverage.
func requirePagedHistoryFiles(tb testing.TB, ic *HistoryRoTx) {
	tb.Helper()
	for _, f := range ic.files {
		if f.src.decompressor.CompressedPageValuesCount() > 1 {
			return
		}
	}
	tb.Fatal("no page-compressed .v file: this fixture never reaches seg.PagedReader")
}

// The history streams return views into re-used buffers that bottom out in seg.PagedReader, so
// Invariant 2 is what makes them safe to compose. Run over merged files, where the values come
// from a page-decode buffer rather than straight from the file.
func TestHistoryStreamsKeepInvariant2(t *testing.T) {
	ctx := t.Context()
	db, h, txs := filledHistory(t, true)
	collateAndMergeHistory(t, db, h, txs, true)

	tx := beginRo(t, db)

	ic := h.beginForTests()
	defer ic.Close()
	requirePagedHistoryFiles(t, ic)

	t.Run("HistoryRange", func(t *testing.T) {
		it, err := ic.HistoryRange(0, int(txs), order.Asc, -1, tx)
		require.NoError(t, err)
		defer it.Close()
		streamtest.RequireInvariant2KV(t, it)
	})
	t.Run("RangeAsOf", func(t *testing.T) {
		it, err := ic.RangeAsOf(ctx, txs/2, nil, nil, order.Asc, -1, tx)
		require.NoError(t, err)
		defer it.Close()
		streamtest.RequireInvariant2KV(t, it)
	})
}

// TestHistoryRetireDestPaths_StandardAlignedWhenNoV4One pins the no-v4
// baseline: without a v4 #1 for the step, retire's dest paths must be
// the standard step-aligned form.
func TestHistoryRetireDestPaths_StandardAlignedWhenNoV4One(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	vPath, efPath, _, isV4Tail := h.historyRetireDestPaths(kv.Step(3))
	require.False(t, isV4Tail, "no v4 #1 present — must use step-aligned paths")
	require.Contains(t, vPath, ".3-4.v", "step-aligned .v path shape")
	require.Contains(t, efPath, ".3-4.ef", "step-aligned .ef path shape")
}

// TestHistoryRetireDestPaths_ChoosesV4TailWhenV4OneExists pins the
// core wiring: when a v4 #1 for step S exists in dirtyFiles, retire's
// dest paths must be the v4 #2 tail form (raw-txN, non-aligned start
// at v4 #1's endTxN).
func TestHistoryRetireDestPaths_ChoosesV4TailWhenV4OneExists(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	// Inject a v4 #1 covering [step*ss, cut). Step 3 with ss=16 →
	// [48, 51), cut = 51.
	stepStart := uint64(3) * h.stepSize
	stepEnd := uint64(4) * h.stepSize
	cut := stepStart + 3
	h.dirtyFiles.Set(&FilesItem{startTxNum: stepStart, endTxNum: cut})

	vPath, efPath, _, isV4Tail := h.historyRetireDestPaths(kv.Step(3))
	require.True(t, isV4Tail, "v4 #1 present at step 3 — must switch to v4 #2 form")
	require.Contains(t, vPath, fmt.Sprintf(".%d-%d.v", cut, stepEnd),
		"v4 #2 .v path must span [v4 #1.endTxN, stepEnd)")
	require.Contains(t, efPath, fmt.Sprintf(".%d-%d.ef", cut, stepEnd),
		"v4 #2 .ef path must span [v4 #1.endTxN, stepEnd)")
}

// TestHistoryRetireDestPaths_ReturnsRawFromTxNForV4Tail pins that
// historyRetireDestPaths surfaces the raw fromTxN chosen for the
// destination file's naming — retire's collate needs it to encode
// multiencseq offsets with the same base the reader (post-Commit A)
// derives from the file name via parseV4VBaseName / parseV4EFBaseName.
// Without it collate encodes offsets relative to step_start while
// seq.Reset decodes relative to tail_start — Seek returns
// step_start + offset instead of tail_start + offset and the
// InvertedIndexRoTx out-of-bounds check trips.
func TestHistoryRetireDestPaths_ReturnsRawFromTxNForV4Tail(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	stepStart := uint64(3) * h.stepSize
	cut := stepStart + 3
	h.dirtyFiles.Set(&FilesItem{startTxNum: stepStart, endTxNum: cut})

	_, _, fromTxN, isV4Tail := h.historyRetireDestPaths(kv.Step(3))
	require.True(t, isV4Tail, "v4 #1 present — must return isV4Tail=true")
	require.Equal(t, cut, fromTxN,
		"v4 tail's fromTxN must equal v4 #1's endTxN — encoding base must match the raw start baked into the file name")
}

// TestHistoryRetireDestPaths_StandardAlignedFromTxN pins that under
// the no-v4 path fromTxN is step*stepSize — the baseline behaviour
// where the file name's fromTxN and the encoding base both come from
// the step boundary.
func TestHistoryRetireDestPaths_StandardAlignedFromTxN(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	_, _, fromTxN, isV4Tail := h.historyRetireDestPaths(kv.Step(3))
	require.False(t, isV4Tail)
	require.Equal(t, uint64(3)*h.stepSize, fromTxN,
		"standard aligned path must return fromTxN = step*stepSize")
}

// TestHistory_vAccessorPathForItem_V4TailReturnsV4Path pins that the
// path helper for a v4-tail FilesItem returns the raw-txN v4 .vi
// filename — so buildFiles / buildVi write the accessor at a location
// openDirtyFiles' vAccessorFileNameMaskForItem can find on restart.
// Without this, retire writes .vi at step-form path but openDirtyFiles
// looks at v4-form path; on restart the accessor is invisible and the
// v4 tail item stays permanently invalid.
func TestHistory_vAccessorPathForItem_V4TailReturnsV4Path(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	// v4-tail item: raw start (mid-step), aligned end.
	stepStart := uint64(3) * h.stepSize
	stepEnd := uint64(4) * h.stepSize
	cut := stepStart + 3
	item := &FilesItem{startTxNum: cut, endTxNum: stepEnd}

	got := h.vAccessorPathForItem(item)
	require.Contains(t, got, fmt.Sprintf(".%d-%d.vi", cut, stepEnd),
		"v4-tail item's .vi must be at raw-txN path so openDirtyFiles' *ForItem mask finds it")
}

// TestHistory_vAccessorPathForItem_StepAlignedReturnsStepPath pins that
// standard step-aligned items still get step-form .vi paths.
func TestHistory_vAccessorPathForItem_StepAlignedReturnsStepPath(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	item := &FilesItem{startTxNum: 3 * h.stepSize, endTxNum: 4 * h.stepSize}
	got := h.vAccessorPathForItem(item)
	require.Contains(t, got, ".3-4.vi",
		"step-aligned item's .vi must stay at step-form path")
}

// TestHistoryCollate_V4TailSkipsTxNumsBelowBase pins that a v4-tail
// collate only encodes txNums at or above its encoding base. The
// caller passes the step boundary as txFrom, but a v4 tail's base is
// v4 #1's endTxN — mid-step. Entries in [txFrom, base) belong to the
// v4 #1 file already on disk; encoding them here underflows
// txNum-baseTxNum into a ~4.29e9 offset that overruns the EliasFano
// bit vector, which is sized from the last (small) offset.
//
// A key must be touched more than SIMPLE_SEQUENCE_MAX_THRESHOLD times
// within the step: shorter sequences take multiencseq's simple
// encoding, which stores the underflowed offset without a bounds
// check and hides the defect.
func TestHistoryCollate_V4TailSkipsTxNumsBelowBase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, h := testDbAndHistoryOfStep(t, false, 64, log.New())

	step := kv.Step(1)
	txFrom, txTo := uint64(step)*h.stepSize, uint64(step+1)*h.stepSize
	cut := txFrom + 8
	key := []byte("hot-key-touched-every-txnum")

	rwTx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer rwTx.Rollback()
	hc := h.beginForTests()
	defer hc.Close()
	writer := hc.NewWriter(db)
	defer writer.close()
	for txNum := txFrom; txNum < txTo; txNum++ {
		require.NoError(t, writer.AddPrevValue(key, txNum, []byte{byte(txNum)}))
	}
	require.NoError(t, writer.Flush(ctx, rwTx))
	require.NoError(t, rwTx.Commit())

	h.dirtyFiles.Set(&FilesItem{startTxNum: txFrom, endTxNum: cut})
	_, _, base, isV4Tail := h.historyRetireDestPaths(step)
	require.True(t, isV4Tail)
	require.Equal(t, cut, base)

	roTx, err := db.BeginRo(ctx)
	require.NoError(t, err)
	defer roTx.Rollback()

	c, err := h.collate(ctx, step, txFrom, txTo, roTx)
	require.NoError(t, err)
	defer c.Close()

	require.Equal(t, cut, c.efBaseTxNum,
		"collation must record the v4-tail base it encoded against")
	require.Equal(t, int(txTo-cut), c.historyComp.Count(),
		"v4 tail must collate exactly [base, txTo) — txNums below the base are v4 #1's")
}

// TestHistoryRetireDestPaths_TailStartsAtV4CoverageFrontier pins how
// far a retire tail may claim to reach back. A mode-B unwind leaves its
// own v4 file above v4 #1, and prune then drops that range from MDBX
// because a file covers it. A tail anchored at v4 #1's end would
// re-declare the unwind file's range and fill it from an MDBX that no
// longer holds it, yielding a file staler than its own name and
// superseding the file that did hold the data.
func TestHistoryRetireDestPaths_TailStartsAtV4CoverageFrontier(t *testing.T) {
	t.Parallel()
	_, h := testDbAndHistory(t, false, log.New())

	stepStart := uint64(3) * h.stepSize
	stepEnd := uint64(4) * h.stepSize
	cut := stepStart + 3
	unwindEnd := stepStart + 5
	h.dirtyFiles.Set(&FilesItem{startTxNum: stepStart, endTxNum: cut})
	h.dirtyFiles.Set(&FilesItem{startTxNum: cut, endTxNum: unwindEnd})

	vPath, efPath, fromTxN, isV4Tail := h.historyRetireDestPaths(kv.Step(3))
	require.True(t, isV4Tail, "v4 files cover part of step 3 — must stay in v4 tail form")
	require.Equal(t, unwindEnd, fromTxN,
		"tail must start where the step's v4 files stop covering, not at v4 #1's end")
	require.Contains(t, vPath, fmt.Sprintf(".%d-%d.v", unwindEnd, stepEnd))
	require.Contains(t, efPath, fmt.Sprintf(".%d-%d.ef", unwindEnd, stepEnd))
}

// A v1 .vi is a perfect hash over txNum+key. Read-only consumers cannot rebuild
// accessors, so a datadir holding them has to keep working.
func TestHistoryVOffsetV1(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "v1.vi")
	keys := [][]byte{[]byte("aaa"), []byte("bbb"), []byte("ccc")}
	txNums := []uint64{5, 9, 11}

	salt := uint32(1)
	rs, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount: len(keys), BucketSize: 10, Salt: &salt, TmpDir: tmpDir,
		IndexFile: path, LeafSize: 8, NoFsync: true,
	}, log.New())
	require.NoError(t, err)
	defer rs.Close()
	for i, k := range keys {
		require.NoError(t, rs.AddKey(historyKey(txNums[i], k, nil), uint64(i)*100))
	}
	require.NoError(t, rs.Build(t.Context()))

	idx, err := recsplit.OpenIndex(path)
	require.NoError(t, err)
	defer idx.Close()
	item := &FilesItem{index: idx}
	for i, k := range keys {
		off, ok := item.vOffset(0, 0, txNums[i], k) // position is ignored by v1
		require.True(t, ok)
		require.Equal(t, uint64(i)*100, off)
	}
}

// recsplit Lookup panics on a keyless index, so an empty v1 .vi must miss instead.
func TestHistoryVOffsetV1Empty(t *testing.T) {
	tmpDir := t.TempDir()
	path := filepath.Join(tmpDir, "empty.vi")
	salt := uint32(1)
	rs, err := recsplit.NewRecSplit(recsplit.RecSplitArgs{
		KeyCount: 0, BucketSize: 10, Salt: &salt, TmpDir: tmpDir,
		IndexFile: path, LeafSize: 8, NoFsync: true,
	}, log.New())
	require.NoError(t, err)
	defer rs.Close()
	require.NoError(t, rs.Build(t.Context()))

	idx, err := recsplit.OpenIndex(path)
	require.NoError(t, err)
	defer idx.Close()
	_, ok := (&FilesItem{index: idx}).vOffset(0, 0, 5, []byte("aaa"))
	require.False(t, ok)
}

func TestHistoryRangeAsOfFilesOwnsResults(t *testing.T) {
	ctx := t.Context()
	db, h := filledHistoryValues(t, true, map[string][]upd{
		"a": {{txNum: 1}, {txNum: 5, value: []byte("first")}, {txNum: 17, value: []byte("later")}},
		"b": {{txNum: 6}},
		"c": {{txNum: 7}},
		"d": {{txNum: 2}, {txNum: 8, value: []byte("last")}},
	})
	h.CompressorCfg = h.CompressorCfg.WithValuesOnCompressedPage(2)
	h.HistoryValuesOnCompressedPage = 2
	tx := beginRo(t, db)
	for step := range kv.Step(2) {
		require.NoError(t, h.collateBuildIntegrate(ctx, step, tx, background.NewProgressSet()))
	}
	hc := h.beginForTests()
	defer hc.Close()
	it := &HistoryRangeAsOfFiles{hc: hc, startTxNum: 5, orderAscend: order.Asc, limit: kv.Unlim, ctx: ctx}
	require.NoError(t, it.init(hc.iit.files))
	defer it.Close()

	var keys, values [][]byte
	for it.HasNext() {
		key, value := it.nextKey, it.nextVal
		k, v, err := it.Next()
		require.NoError(t, err)
		require.NotSame(t, &key[0], &k[0])
		if len(value) > 0 {
			require.NotSame(t, &value[0], &v[0])
		}
		keys = append(keys, k)
		values = append(values, v)
	}
	require.Equal(t, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}, keys)
	require.Equal(t, [][]byte{[]byte("first"), {}, {}, []byte("last")}, values)
}

func TestRangeAsOf_FileUpperBound(t *testing.T) {
	ctx := t.Context()
	db, h := filledHistoryValues(t, true, map[string][]upd{
		"a": {{txNum: 1}},
		"b": {{txNum: 2}},
		"c": {{txNum: 3}},
		"d": {{txNum: 17}},
	})
	tx := beginRo(t, db)
	for step := range kv.Step(2) {
		require.NoError(t, h.collateBuildIntegrate(ctx, step, tx, background.NewProgressSet()))
	}
	hc := h.beginForTests()
	defer hc.Close()
	require.Len(t, hc.files, 2)
	require.Len(t, hc.iit.files, 2)

	t.Run("advance", func(t *testing.T) {
		it := &HistoryRangeAsOfFiles{hc: hc, toPrefix: []byte("c"), orderAscend: order.Asc, limit: kv.Unlim, ctx: ctx}
		require.NoError(t, it.init(hc.iit.files[:1]))
		defer it.Close()
		require.Len(t, it.h, 1)
		g := it.h[0].g
		keys, _, err := stream.ToArrayKV(it)
		require.NoError(t, err)
		require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, keys)
		require.True(t, g.HasNext(), "the excluded key's sequence must remain unread")
	})

	hc.files = hc.files[:1]
	for _, to := range []string{"d", "cz"} {
		t.Run("seek/"+to, func(t *testing.T) {
			it, err := hc.RangeAsOf(ctx, 0, []byte("b"), []byte(to), order.Asc, kv.Unlim, tx)
			require.NoError(t, err)
			defer it.Close()
			keys, _, err := stream.ToArrayKV(it)
			require.NoError(t, err)
			require.Equal(t, [][]byte{[]byte("b"), []byte("c")}, keys)
		})
	}
	_, err := hc.RangeAsOf(ctx, 0, []byte("d"), nil, order.Asc, kv.Unlim, tx)
	require.ErrorContains(t, err, "file found for [64]")
}

// The II and history file lists are chosen independently, so a positional .vi
// can be reached from an .ef built over another range. Answering that would
// return a different key's value, so the .v file has to be found by pairing the
// range rather than by covering the txNum.
func TestPairedFileRejectsUnpairedRange(t *testing.T) {
	ht := &HistoryRoTx{files: visibleFiles{
		{startTxNum: 0, endTxNum: 128, i: 0},
		{startTxNum: 128, endTxNum: 192, i: 1},
	}}

	f, ok := ht.pairedFile(visibleFile{startTxNum: 128, endTxNum: 192})
	require.True(t, ok)
	require.Equal(t, 1, f.i)

	_, ok = ht.pairedFile(visibleFile{startTxNum: 128, endTxNum: 256})
	require.False(t, ok, "an .ef covering a different range must not be answered positionally")
}

// Values pruned from the DB live only in files, so an unpaired .ef range must
// fail the trace rather than be skipped.
func TestHistoryTraceKeyFilesUnpairedRange(t *testing.T) {
	ht := &HistoryTraceKeyFiles{
		hc: &HistoryRoTx{
			files: visibleFiles{{startTxNum: 0, endTxNum: 128}},
			iit:   &InvertedIndexRoTx{files: visibleFiles{{startTxNum: 0, endTxNum: 64}}},
		},
		toTxNum: 100,
		hasNext: true,
	}
	require.Error(t, ht.advance())
}

// The check has to agree with buildVI on every offset of a real file set, and
// has to reject a .vi whose page offsets do not describe its .v.
func TestIntegrityHistoryValueAccessor(t *testing.T) {
	if testing.Short() {
		t.Skip("long-running test")
	}
	t.Parallel()

	db, h, txs := filledHistory(t, false)
	collateAndMergeHistory(t, db, h, txs, true)

	ht := h.beginForTests()
	defer ht.Close()
	require.NotEmpty(t, ht.files)

	require.NoError(t, ht.IntegrityHistoryValueAccessor(t.Context(), true, 0))

	// hand each file the neighbour's .vi: both open fine, and both then describe
	// a .v they were not built from
	require.GreaterOrEqual(t, len(ht.files), 2)
	a, b := ht.files[0].src, ht.files[1].src
	a.vAccessor, b.vAccessor = b.vAccessor, a.vAccessor
	require.Error(t, ht.IntegrityHistoryValueAccessor(t.Context(), true, 0))
	a.vAccessor, b.vAccessor = b.vAccessor, a.vAccessor

	// a .vi that failed to open hides its .v and .ef from the visible lists
	acc := a.vAccessor
	a.vAccessor = nil
	require.Error(t, ht.IntegrityHistoryValueAccessor(t.Context(), true, 0))
	a.vAccessor = acc
}

func TestHistoryCanPruneUntilMalformedProgress(t *testing.T) {
	t.Parallel()
	db, h := testDbAndHistory(t, false, log.New())
	rwTx := mdbxtest.BeginRw(t, db)
	require.NoError(t, rwTx.Put(kv.TblPruningValsProg, append([]byte(h.ValuesTable), "range"...), []byte{1}))

	hc := h.beginForTests()
	defer hc.Close()
	require.NotPanics(t, func() { hc.canPruneUntil(rwTx, 100) })
}

type unexpectedRangeTx struct{ kv.Tx }

func (unexpectedRangeTx) Range(string, []byte, []byte, order.By, int) (stream.KV, error) {
	return nil, context.Canceled
}

func (unexpectedRangeTx) RangeDupSort(string, []byte, []byte, []byte, order.By, int) (stream.KV, error) {
	return nil, context.Canceled
}

func TestHistoryIdxRangeZeroLimit(t *testing.T) {
	for _, largeValues := range []bool{false, true} {
		t.Run(fmt.Sprintf("largeValues=%t", largeValues), func(t *testing.T) {
			db, h, _ := filledHistory(t, largeValues)
			tx := unexpectedRangeTx{beginRo(t, db)}
			hc := h.beginForTests()
			defer hc.Close()
			for _, asc := range []order.By{order.Asc, order.Desc} {
				it, err := hc.IdxRange([]byte("key"), -1, -1, asc, 0, tx)
				require.NoError(t, err)
				require.False(t, it.HasNext())
				it.Close()
			}
		})
	}
}

func TestHistoryIdxRange_DescDBBounds(t *testing.T) {
	t.Parallel()
	for _, largeValues := range []bool{false, true} {
		t.Run(fmt.Sprintf("largeValues=%t", largeValues), func(t *testing.T) {
			db, h, _ := filledHistory(t, largeValues)
			roTx := beginRo(t, db)
			hc := h.beginForTests()
			defer hc.Close()

			var key [8]byte
			binary.BigEndian.PutUint64(key[:], 1)
			key[0] = 1

			rangeOf := func(from, to uint64) []uint64 {
				var res []uint64
				for n := from; n > to; n-- {
					res = append(res, n)
				}
				return res
			}

			it, err := hc.IdxRange(key[:], 19, 2, order.Desc, -1, roTx)
			require.NoError(t, err)
			got, err := stream.ToArrayU64(it)
			require.NoError(t, err)
			require.Equal(t, rangeOf(19, 2), got)

			it, err = hc.IdxRange(key[:], 5, -1, order.Desc, -1, roTx)
			require.NoError(t, err)
			got, err = stream.ToArrayU64(it)
			require.NoError(t, err)
			require.Equal(t, rangeOf(5, 0), got)

			// adjacent bounds, and an empty previous value right after endTxNum
			it, err = hc.IdxRange(key[:], 3, 2, order.Desc, -1, roTx)
			require.NoError(t, err)
			got, err = stream.ToArrayU64(it)
			require.NoError(t, err)
			require.Equal(t, rangeOf(3, 2), got)

			it, err = hc.IdxRange(key[:], 5, 0, order.Desc, -1, roTx)
			require.NoError(t, err)
			got, err = stream.ToArrayU64(it)
			require.NoError(t, err)
			require.Equal(t, rangeOf(5, 0), got)

			it, err = hc.IdxRange(key[:], -1, 995, order.Desc, -1, roTx)
			require.NoError(t, err)
			got, err = stream.ToArrayU64(it)
			require.NoError(t, err)
			require.Equal(t, rangeOf(1000, 995), got)
		})
	}
}

func TestHistoryPagersValueRejectsAKeyMissingFromItsPage(t *testing.T) {
	values := generateTestData(t, length.Addr, length.Addr+length.Hash, 64, 8, 10)
	db, h := filledHistoryValues(t, false, values)
	h.CompressorCfg = h.CompressorCfg.WithValuesOnCompressedPage(16)
	h.HistoryValuesOnCompressedPage = 16
	collateAndMergeHistory(t, db, h, 64, false)

	hc := h.beginForTests()
	defer hc.Close()
	require.NotEmpty(t, hc.files)
	var pagers historyPagers
	_, err := pagers.value(hc, 0, 0, 0, []byte("not in the file"))
	require.ErrorContains(t, err, "holds no value")
}

func TestHistoryValueAtRejectsAKeyMissingFromItsPage(t *testing.T) {
	values := generateTestData(t, length.Addr, length.Addr+length.Hash, 64, 8, 10)
	db, h := filledHistoryValues(t, false, values)
	h.CompressorCfg = h.CompressorCfg.WithValuesOnCompressedPage(16)
	h.HistoryValuesOnCompressedPage = 16
	collateAndMergeHistory(t, db, h, 64, false)

	hc := h.beginForTests()
	defer hc.Close()
	require.NotEmpty(t, hc.iit.files)
	txNum := hc.iit.files[0].startTxNum
	_, _, err := hc.historyValueAt([]byte("not in the file"), iiSeekResult{txNum: txNum}, txNum)
	require.ErrorContains(t, err, "page of")
}

func TestHistoryRangeAsOfFileSlice(t *testing.T) {
	db, h := filledHistoryValues(t, true, map[string][]upd{
		"a": {{txNum: 1}},
		"b": {{txNum: 17}},
		"c": {{txNum: 18}},
	})
	tx := beginRo(t, db)
	for step := range kv.Step(2) {
		require.NoError(t, h.collateBuildIntegrate(t.Context(), step, tx, background.NewProgressSet()))
	}
	hc := h.beginForTests()
	defer hc.Close()
	require.Len(t, hc.iit.files, 2)
	it := &HistoryRangeAsOfFiles{hc: hc, from: []byte("c"), orderAscend: order.Asc, limit: kv.Unlim, ctx: t.Context()}
	require.NoError(t, it.init(hc.iit.files[1:]))
	defer it.Close()
	keys, _, err := stream.ToArrayKV(it)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("c")}, keys)
}
