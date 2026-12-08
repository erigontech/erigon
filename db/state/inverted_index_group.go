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
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"slices"
	"sync/atomic"
	"unsafe"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/db/kv"
)

// shortcut: a batch over this budget spills its whole group to etl, upgrade to a per-key spill if mainnet batches reach it.
const iiGroupRAM = 32 * datasize.MB

const iiArenaChunk = 64 * datasize.KB

// Measured heap per distinct key beyond its bytes (map slot, slice headers, append growth) and per txNum.
const (
	iiKeyCost   = 100
	iiTxNumCost = 32
)

type iiKeyRef struct {
	txNum uint64
	id    int32
}

// iiGroup holds one batch of an inverted index with one entry per distinct key.
type iiGroup struct {
	ids    map[string]int32 // map keys point into arena
	keys   [][]byte
	arena  []byte
	txNums [][]uint64

	refs      []iiKeyRef // keys table rows in Add order
	unordered bool
	bytes     uint64
}

func (g *iiGroup) alloc(key []byte) []byte {
	if g.arena == nil || len(g.arena)+len(key) > cap(g.arena) { // an empty key needs a non-nil slice: etl loads a nil value as a delete
		g.arena = make([]byte, 0, max(int(iiArenaChunk), len(key)))
	}
	start := len(g.arena)
	g.arena = append(g.arena, key...)
	return g.arena[start:len(g.arena):len(g.arena)]
}

// add returns the bytes the batch holds.
func (g *iiGroup) add(key []byte, txNum uint64) uint64 {
	id, ok := g.ids[string(key)]
	if !ok {
		k := g.alloc(key)
		id = int32(len(g.keys))
		g.keys = append(g.keys, k)
		g.ids[unsafe.String(unsafe.SliceData(k), len(k))] = id
		g.txNums = append(g.txNums, nil)
		g.bytes += uint64(len(key)) + iiKeyCost
	}
	t := g.txNums[id]
	if len(t) > 0 && t[len(t)-1] == txNum { // producers add in txNum order
		return g.bytes
	}
	g.txNums[id] = append(t, txNum)
	if len(g.refs) > 0 && txNum < g.refs[len(g.refs)-1].txNum {
		g.unordered = true
	}
	g.refs = append(g.refs, iiKeyRef{txNum: txNum, id: id})
	g.bytes += iiTxNumCost
	return g.bytes
}

// sortTxNums makes the txNums of every key ascending and distinct.
func (g *iiGroup) sortTxNums() {
	if !g.unordered {
		return
	}
	for id := range g.txNums {
		slices.Sort(g.txNums[id])
		g.txNums[id] = slices.Compact(g.txNums[id])
	}
}

// spillGroup moves the group to the etl collectors; the rest of the batch goes to etl too.
// On error the group stays and the collectors are dropped, so a retry writes the whole batch.
var iiSpills atomic.Int64

func (w *InvertedIndexBufferedWriter) spillGroup() error {
	iiSpills.Add(1)
	if err := w.collectGroup(); err != nil {
		w.index.Close()
		w.index = nil
		if w.indexKeys != nil {
			w.indexKeys.Close()
			w.indexKeys = nil
		}
		return err
	}
	w.group = nil
	return nil
}

func (w *InvertedIndexBufferedWriter) collectGroup() error {
	g := w.group
	w.index = newWriterCollector(w.filenameBase+".ii.vals", w.tmpdir, w.logger)
	g.sortTxNums()
	for id, key := range g.keys {
		for _, txNum := range g.txNums[id] {
			binary.BigEndian.PutUint64(w.txNumBytes[:], txNum)
			if err := w.index.Collect(key, w.txNumBytes[:]); err != nil {
				return err
			}
		}
	}
	for _, r := range g.refs {
		binary.BigEndian.PutUint64(w.txNumBytes[:], r.txNum)
		if err := w.keysCollector().Collect(w.txNumBytes[:], g.keys[r.id]); err != nil {
			return err
		}
	}
	return nil
}

// flushGroup keeps the group on error, so the writer can flush again in a new tx.
func (w *InvertedIndexBufferedWriter) flushGroup(ctx context.Context, tx kv.RwTx) error {
	g := w.group
	g.sortTxNums()
	order := make([]int32, len(g.keys))
	for id := range order {
		order[id] = int32(id)
	}
	slices.SortFunc(order, func(a, b int32) int { return bytes.Compare(g.keys[a], g.keys[b]) })

	c, err := tx.RwCursorDupSort(w.indexTable)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := w.putGroupIndex(ctx, &iiChunkWriter{c: c}, order); err != nil {
		return err
	}
	if err := w.putGroupKeys(ctx, tx); err != nil {
		return err
	}
	w.group = nil
	return nil
}

const iiCtxCheckEvery = 1024

func (w *InvertedIndexBufferedWriter) putGroupIndex(ctx context.Context, chunks *iiChunkWriter, order []int32) error {
	g := w.group
	putAll := func(ids []int32) error {
		for i, id := range ids {
			if i%iiCtxCheckEvery == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := chunks.put(g.keys[id], g.txNums[id]); err != nil {
				return err
			}
		}
		return nil
	}
	if w.prefetcher == nil {
		return putAll(order)
	}
	if err := w.prefetcher.open(ctx); err != nil {
		w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		return putAll(order)
	}
	defer w.prefetcher.close()
	batchSize := int(max(w.prefetchBatchSize, 1))
	pairs := make([][2][]byte, 0, min(batchSize, len(order)))
	seeks := make([]byte, 0, 8*cap(pairs))
	for batch := range slices.Chunk(order, batchSize) {
		pairs, seeks = pairs[:0], seeks[:0]
		for _, id := range batch {
			start := len(seeks)
			seeks = binary.BigEndian.AppendUint64(seeks, g.txNums[id][0])
			pairs = append(pairs, [2][]byte{g.keys[id], seeks[start:]})
		}
		if err := w.prefetcher.prefetch(ctx, pairs); err != nil {
			w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		}
		if err := putAll(batch); err != nil {
			return err
		}
	}
	return nil
}

// putGroupKeys writes the keys table in the order the etl path loads it: by txNum, then by key.
func (w *InvertedIndexBufferedWriter) putGroupKeys(ctx context.Context, tx kv.RwTx) error {
	g := w.group
	byKey := func(a, b iiKeyRef) int { return bytes.Compare(g.keys[a.id], g.keys[b.id]) }
	if g.unordered {
		slices.SortFunc(g.refs, func(a, b iiKeyRef) int {
			return cmp.Or(cmp.Compare(a.txNum, b.txNum), byKey(a, b))
		})
		g.refs = slices.Compact(g.refs)
	}
	c, err := tx.RwCursorDupSort(w.indexKeysTable)
	if err != nil {
		return err
	}
	defer c.Close()
	for i := 0; i < len(g.refs); {
		j := i + 1
		for j < len(g.refs) && g.refs[j].txNum == g.refs[i].txNum {
			j++
		}
		run := g.refs[i:j]
		if !g.unordered {
			slices.SortFunc(run, byKey)
		}
		binary.BigEndian.PutUint64(w.txNumBytes[:], run[0].txNum)
		for k, r := range run {
			if (i+k)%iiCtxCheckEvery == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if err := c.Put(w.txNumBytes[:], g.keys[r.id]); err != nil {
				return err
			}
		}
		i = j
	}
	return nil
}
