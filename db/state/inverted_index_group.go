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
	"math"
	"slices"
	"unsafe"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
)

// iiArm selects how InvertedIndexBufferedWriter.Add buffers a batch.
type iiArm uint8

const (
	iiArmMain      iiArm = iota // two etl collectors
	iiArmGroup                  // key -> []txNum in memory
	iiArmRoaring                // key -> roaring64 bitmap
	iiArmRoaring32              // key -> 32-bit roaring bitmap of txNum - first txNum of the batch
)

func parseIIArm(s string) iiArm {
	switch s {
	case "group":
		return iiArmGroup
	case "roaring":
		return iiArmRoaring
	case "roaring32":
		return iiArmRoaring32
	default:
		return iiArmMain
	}
}

var (
	iiWriterArm = parseIIArm(dbg.EnvString("II_WRITER", "main"))
	iiGroupRAM  = uint64(dbg.EnvDataSize("II_GROUP_RAM", 64*datasize.MB))
)

const iiArenaChunk = 64 << 10

type iiKeyRef struct {
	txNum uint64
	id    int32
}

// iiGroup holds one batch of an inverted index with one entry per distinct key.
// All memory is reused by the next batch.
type iiGroup struct {
	arm   iiArm
	ids   map[string]int32 // map keys point into arena
	keys  [][]byte
	arena [][]byte
	inUse int // arena chunks used by this batch

	posts [][]uint64
	bm64  []*roaring64.Bitmap
	bm32  []*roaring.Bitmap
	base  uint64
	nKeys int

	refs      []iiKeyRef // keys table rows in Add order
	unordered bool
	bytes     uint64

	order  []int32
	txNums []uint64
	u32    []uint32
	pairs  [][2][]byte
	seeks  []byte
}

func newIIGroup(arm iiArm) *iiGroup {
	return &iiGroup{arm: arm, ids: map[string]int32{}}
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

// add returns false when the group cannot hold txNum; an empty group takes any txNum.
func (g *iiGroup) add(key []byte, txNum uint64) bool {
	if g.arm == iiArmRoaring32 {
		if g.empty() {
			g.base = txNum
		} else if txNum < g.base || txNum-g.base > math.MaxUint32 {
			return false
		}
	}
	id, ok := g.ids[string(key)]
	if !ok {
		k := g.alloc(key)
		id = int32(g.nKeys)
		g.nKeys++
		g.keys = append(g.keys[:id], k)
		g.ids[unsafe.String(unsafe.SliceData(k), len(k))] = id
		g.newPostings(id)
		g.bytes += uint64(len(key)) + 64
	}
	if !g.addPosting(id, txNum) {
		return true
	}
	if len(g.refs) > 0 && txNum < g.refs[len(g.refs)-1].txNum {
		g.unordered = true
	}
	g.refs = append(g.refs, iiKeyRef{txNum: txNum, id: id})
	g.bytes += 8 + uint64(unsafe.Sizeof(iiKeyRef{}))
	return true
}

func (g *iiGroup) newPostings(id int32) {
	switch g.arm {
	case iiArmGroup:
		if int(id) < len(g.posts) {
			g.posts[id] = g.posts[id][:0]
		} else {
			g.posts = append(g.posts, nil)
		}
	case iiArmRoaring:
		if int(id) < len(g.bm64) {
			g.bm64[id].Clear()
		} else {
			g.bm64 = append(g.bm64, roaring64.New())
		}
	case iiArmRoaring32:
		if int(id) < len(g.bm32) {
			g.bm32[id].Clear()
		} else {
			g.bm32 = append(g.bm32, roaring.New())
		}
	}
}

// addPosting returns false for a txNum the key already has.
func (g *iiGroup) addPosting(id int32, txNum uint64) bool {
	switch g.arm {
	case iiArmRoaring:
		return g.bm64[id].CheckedAdd(txNum)
	case iiArmRoaring32:
		return g.bm32[id].CheckedAdd(uint32(txNum - g.base))
	}
	p := g.posts[id]
	if len(p) > 0 && p[len(p)-1] == txNum { // producers add in txNum order
		return false
	}
	g.posts[id] = append(p, txNum)
	return true
}

// postings returns the ascending distinct txNums of id; valid until the next call.
func (g *iiGroup) postings(id int32) []uint64 {
	switch g.arm {
	case iiArmRoaring:
		bm := g.bm64[id]
		g.txNums = slices.Grow(g.txNums[:0], int(bm.GetCardinality()))[:bm.GetCardinality()]
		it := bm.ManyIterator()
		for n := 0; n < len(g.txNums); {
			n += it.NextMany(g.txNums[n:])
		}
		return g.txNums
	case iiArmRoaring32:
		bm := g.bm32[id]
		g.u32 = slices.Grow(g.u32[:0], int(bm.GetCardinality()))[:bm.GetCardinality()]
		it := bm.ManyIterator()
		for n := 0; n < len(g.u32); {
			n += it.NextMany(g.u32[n:])
		}
		g.txNums = g.txNums[:0]
		for _, d := range g.u32 {
			g.txNums = append(g.txNums, g.base+uint64(d))
		}
		return g.txNums
	}
	p := g.posts[id]
	if g.unordered {
		slices.Sort(p)
		p = slices.Compact(p)
		g.posts[id] = p
	}
	return p
}

func (g *iiGroup) reset() {
	clear(g.ids)
	g.keys = g.keys[:0]
	g.nKeys = 0
	g.inUse = 0
	g.refs = g.refs[:0]
	g.unordered = false
	g.bytes = 0
}

// spillGroup moves the group to the etl collectors; Flush then takes the etl path.
// shortcut: spills the whole map at once, upgrade to a per-key spill if mainnet batches hit the budget.
func (w *InvertedIndexBufferedWriter) spillGroup() error {
	g := w.group
	for id := range int32(g.nKeys) {
		for _, txNum := range g.postings(id) {
			binary.BigEndian.PutUint64(w.txNumBytes[:], txNum)
			if w.index == nil {
				w.index = newWriterCollector(w.filenameBase+".ii.vals", w.tmpdir, w.logger)
			}
			w.collects++
			if err := w.index.Collect(g.keys[id], w.txNumBytes[:]); err != nil {
				return err
			}
		}
	}
	for _, r := range g.refs {
		binary.BigEndian.PutUint64(w.txNumBytes[:], r.txNum)
		w.collects++
		if err := w.keysCollector().Collect(w.txNumBytes[:], g.keys[r.id]); err != nil {
			return err
		}
	}
	g.reset()
	return nil
}

func (w *InvertedIndexBufferedWriter) addGrouped(key []byte, txNum uint64) error {
	if w.group == nil {
		w.group = newIIGroup(w.arm)
	}
	if w.group.add(key, txNum) {
		if w.group.bytes <= w.groupRAM {
			return nil
		}
		return w.spillGroup()
	}
	if err := w.spillGroup(); err != nil {
		return err
	}
	w.group.add(key, txNum)
	return nil
}

func (w *InvertedIndexBufferedWriter) flushGroup(ctx context.Context, tx kv.RwTx) error {
	g := w.group
	defer g.reset()
	g.order = g.order[:0]
	for id := range int32(g.nKeys) {
		g.order = append(g.order, id)
	}
	slices.SortFunc(g.order, func(a, b int32) int { return bytes.Compare(g.keys[a], g.keys[b]) })

	c, err := tx.RwCursorDupSort(w.indexTable)
	if err != nil {
		return err
	}
	defer c.Close()
	chunks := &iiChunkWriter{c: c}
	if err := w.putGroupIndex(ctx, chunks); err != nil {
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
		slices.SortStableFunc(g.refs, func(a, b iiKeyRef) int {
			if a.txNum != b.txNum {
				return cmp.Compare(a.txNum, b.txNum)
			}
			return byKey(a, b)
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
