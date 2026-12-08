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
	"unsafe"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/db/kv"
)

// shortcut: a batch over this budget spills its whole group to etl, upgrade to a per-key spill if mainnet batches reach it.
const iiGroupRAM = uint64(64 * datasize.MB)

const iiArenaChunk = int(64 * datasize.KB)

type iiKeyRef struct {
	txNum uint64
	id    int32
}

// iiGroup holds one batch of an inverted index with one entry per distinct key.
// All memory is reused by the next batch.
type iiGroup struct {
	ids   map[string]int32 // map keys point into arena
	keys  [][]byte
	arena [][]byte
	inUse int // arena chunks used by this batch
	posts [][]uint64

	refs      []iiKeyRef // keys table rows in Add order
	unordered bool
	bytes     uint64

	order []int32
	pairs [][2][]byte
	seeks []byte
}

func (g *iiGroup) empty() bool { return len(g.refs) == 0 }

func (g *iiGroup) alloc(key []byte) []byte {
	if g.inUse == 0 || len(g.arena[g.inUse-1])+len(key) > cap(g.arena[g.inUse-1]) {
		if g.inUse == len(g.arena) {
			g.arena = append(g.arena, make([]byte, 0, max(iiArenaChunk, len(key))))
		}
		if cap(g.arena[g.inUse]) < len(key) {
			g.arena[g.inUse] = make([]byte, 0, len(key))
		}
		g.arena[g.inUse] = g.arena[g.inUse][:0]
		g.inUse++
	}
	chunk := g.arena[g.inUse-1]
	start := len(chunk)
	chunk = append(chunk, key...)
	g.arena[g.inUse-1] = chunk
	return chunk[start:len(chunk):len(chunk)]
}

// add returns the bytes the batch holds.
func (g *iiGroup) add(key []byte, txNum uint64) uint64 {
	id, ok := g.ids[string(key)]
	if !ok {
		k := g.alloc(key)
		id = int32(len(g.keys))
		g.keys = append(g.keys, k)
		g.ids[unsafe.String(unsafe.SliceData(k), len(k))] = id
		if int(id) < len(g.posts) {
			g.posts[id] = g.posts[id][:0]
		} else {
			g.posts = append(g.posts, nil)
		}
		g.bytes += uint64(len(key)) + 64
	}
	p := g.posts[id]
	if len(p) > 0 && p[len(p)-1] == txNum { // producers add in txNum order
		return g.bytes
	}
	g.posts[id] = append(p, txNum)
	if len(g.refs) > 0 && txNum < g.refs[len(g.refs)-1].txNum {
		g.unordered = true
	}
	g.refs = append(g.refs, iiKeyRef{txNum: txNum, id: id})
	g.bytes += 8 + uint64(unsafe.Sizeof(iiKeyRef{}))
	return g.bytes
}

// postings returns the ascending distinct txNums of id.
func (g *iiGroup) postings(id int32) []uint64 {
	if g.unordered {
		slices.Sort(g.posts[id])
		g.posts[id] = slices.Compact(g.posts[id])
	}
	return g.posts[id]
}

func (g *iiGroup) reset() {
	clear(g.ids)
	g.keys = g.keys[:0]
	g.inUse = 0
	g.refs = g.refs[:0]
	g.unordered = false
	g.bytes = 0
}

// spillGroup moves the group to the etl collectors; Flush then takes the etl path.
func (w *InvertedIndexBufferedWriter) spillGroup() error {
	g := w.group
	if w.index == nil {
		w.index = newWriterCollector(w.filenameBase+".ii.vals", w.tmpdir, w.logger)
	}
	for id, key := range g.keys {
		for _, txNum := range g.postings(int32(id)) {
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
	g.reset()
	return nil
}

func (w *InvertedIndexBufferedWriter) flushGroup(ctx context.Context, tx kv.RwTx) error {
	g := w.group
	defer g.reset()
	g.order = g.order[:0]
	for id := range int32(len(g.keys)) {
		g.order = append(g.order, id)
	}
	slices.SortFunc(g.order, func(a, b int32) int { return bytes.Compare(g.keys[a], g.keys[b]) })

	c, err := tx.RwCursorDupSort(w.indexTable)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := w.putGroupIndex(ctx, &iiChunkWriter{c: c}); err != nil {
		return err
	}
	return w.putGroupKeys(tx)
}

func (w *InvertedIndexBufferedWriter) putGroupIndex(ctx context.Context, chunks *iiChunkWriter) error {
	g := w.group
	putAll := func(ids []int32) error {
		for _, id := range ids {
			if err := chunks.put(g.keys[id], g.postings(id)); err != nil {
				return err
			}
		}
		return nil
	}
	if w.prefetcher == nil {
		return putAll(g.order)
	}
	if err := w.prefetcher.open(ctx); err != nil {
		w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		return putAll(g.order)
	}
	defer w.prefetcher.close()
	for batch := range slices.Chunk(g.order, int(max(w.prefetchBatchSize, 1))) {
		g.pairs = g.pairs[:0]
		g.seeks = slices.Grow(g.seeks[:0], 8*len(batch))
		for _, id := range batch {
			start := len(g.seeks)
			g.seeks = binary.BigEndian.AppendUint64(g.seeks, g.postings(id)[0])
			g.pairs = append(g.pairs, [2][]byte{g.keys[id], g.seeks[start:len(g.seeks)]})
		}
		if err := w.prefetcher.prefetch(ctx, g.pairs); err != nil {
			w.logger.Warn("inverted index flush prefetch failed", "table", w.indexTable, "err", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := putAll(batch); err != nil {
			return err
		}
	}
	return nil
}

// putGroupKeys writes the keys table in the order the etl path loads it: by txNum, then by key.
func (w *InvertedIndexBufferedWriter) putGroupKeys(tx kv.RwTx) error {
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
		for _, r := range run {
			if err := c.Put(w.txNumBytes[:], g.keys[r.id]); err != nil {
				return err
			}
		}
		i = j
	}
	return nil
}
