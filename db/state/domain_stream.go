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
	"container/heap"
	"fmt"
	"math"
	"strings"

	btree2 "github.com/tidwall/btree"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datastruct/btindex"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/order"
	"github.com/erigontech/erigon/db/kv/stream"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
)

type CursorType uint8

const (
	FILE_CURSOR CursorType = iota
	DB_CURSOR
	RAM_CURSOR
)

// CursorItem is the item in the priority queue used to do merge interation
// over storage of a given account
type CursorItem struct {
	dbCursor kv.Cursor // over dbStep of the domain values table
	dbStep   kv.Step

	kvReader   *seg.Reader
	hist       *seg.PagedReader
	btCursor   *btindex.Cursor
	key        []byte
	val        []byte
	startTxNum uint64
	endTxNum   uint64
	t          CursorType // Whether this item represents state file or DB record, or tree
	reverse    bool       // controls tiebreaker direction of endTxNum between entries with equal keys (not key order itself)
}

type CursorHeap []*CursorItem

func (ch CursorHeap) Len() int {
	return len(ch)
}

func (ch CursorHeap) Less(i, j int) bool {
	cmp := bytes.Compare(ch[i].key, ch[j].key)
	if cmp == 0 {
		// when keys match, the items with later blocks are preferred
		if ch[i].reverse {
			if ch[i].endTxNum == ch[j].endTxNum {
				return ch[i].t > ch[j].t // RAM > DB > FILE
			}
			return ch[i].endTxNum > ch[j].endTxNum
		}
		if ch[i].endTxNum == ch[j].endTxNum {
			return ch[i].t > ch[j].t // RAM > DB > FILE
		}
		return ch[i].endTxNum < ch[j].endTxNum
	}
	return cmp < 0
}

func (ch *CursorHeap) Swap(i, j int) {
	(*ch)[i], (*ch)[j] = (*ch)[j], (*ch)[i]
}

func (ch *CursorHeap) Push(x any) {
	*ch = append(*ch, x.(*CursorItem))
}

func (ch *CursorHeap) Pop() any {
	old := *ch
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*ch = old[0 : n-1]
	return x
}

type DomainLatestIterFile struct {
	roTx kv.Tx

	limit           int
	filesOnly       bool // when true, iterate only over .kv files, ignoring MDBX
	includeEmpty    bool
	minFileEndTxNum uint64
	from, to        []byte
	orderAscend     order.By
	fileOffsets     []uint64

	h   *CursorHeap
	err error

	nextKey, nextVal       []byte
	nextStamp              uint64
	k, v, kBackup, vBackup []byte
	stamp                  uint64

	logger log.Logger
}

func (hi *DomainLatestIterFile) Stamp() uint64 { return hi.stamp }

func (hi *DomainLatestIterFile) Close() {
	if hi.h == nil {
		return
	}
	for hi.h.Len() > 0 {
		heap.Pop(hi.h).(*CursorItem).close()
	}
}

func (ci *CursorItem) close() {
	if ci == nil {
		return
	}
	if ci.btCursor != nil {
		ci.btCursor.Close()
		ci.btCursor = nil
	}
	if ci.dbCursor != nil {
		ci.dbCursor.Close()
		ci.dbCursor = nil
	}
}

// pushDBCursors adds one cursor per step of the values table that files don't cover.
func (dt *DomainRoTx) pushDBCursors(h *CursorHeap, roTx kv.Tx, from []byte, inRange func(k []byte) bool) error {
	minStep := dt.FirstStepNotInFiles()
	var c kv.Cursor
	defer func() {
		if c != nil {
			c.Close()
		}
	}()
	buf := make([]byte, 0, 8+len(from))
	for step := kv.NoStepBound; ; {
		if c == nil {
			var err error
			if c, err = roTx.Cursor(dt.d.ValuesTable); err != nil { //nolint:gocritic
				return err
			}
		}
		k, v, err := c.Seek(valsKey(buf, from, step))
		if err != nil || k == nil || valsKeyStep(k) < minStep {
			return err
		}
		if rowStep := valsKeyStep(k); rowStep < step {
			step = rowStep // nothing in the requested step: look up the range in this older one
			continue
		}
		if inRange(k[8:]) {
			heap.Push(h, &CursorItem{t: DB_CURSOR, dbCursor: c, dbStep: step, key: bytes.Clone(k[8:]), val: bytes.Clone(v), endTxNum: step.ToTxNum(dt.stepSize), reverse: true})
			c = nil
		}
		if step <= minStep {
			return nil
		}
		step--
	}
}

var _ execctx.LatestInDBWalker = (*AggregatorRoTx)(nil)

// WalkLatestInDB visits the keys in [from, to) that have a DB row newer than files, with their latest value.
func (at *AggregatorRoTx) WalkLatestInDB(domain kv.Domain, from, to []byte, roTx kv.Tx, visit func(k, v []byte) bool) error {
	return at.d[domain].walkLatestInDB(from, to, roTx, visit)
}

func (dt *DomainRoTx) walkLatestInDB(from, to []byte, roTx kv.Tx, visit func(k, v []byte) bool) error {
	inRange := func(k []byte) bool { return to == nil || bytes.Compare(k, to) < 0 }
	var h CursorHeap
	defer func() {
		for _, ci := range h {
			ci.dbCursor.Close()
		}
	}()
	if err := dt.pushDBCursors(&h, roTx, from, inRange); err != nil {
		return err
	}
	for h.Len() > 0 {
		k, v := h[0].key, h[0].val
		for h.Len() > 0 && bytes.Equal(h[0].key, k) {
			if err := heap.Pop(&h).(*CursorItem).advanceDB(&h, inRange); err != nil {
				return err
			}
		}
		if !visit(k, v) {
			return nil
		}
	}
	return nil
}

// advanceDB returns the cursor to the heap, or closes it after the last row.
func (ci *CursorItem) advanceDB(h *CursorHeap, inRange func(k []byte) bool) error {
	k, v, err := ci.dbCursor.Next()
	if err == nil && k != nil && valsKeyStep(k) == ci.dbStep && inRange(k[8:]) {
		ci.key, ci.val = bytes.Clone(k[8:]), bytes.Clone(v)
		heap.Push(h, ci)
		return nil
	}
	ci.dbCursor.Close()
	return err
}

func (ci *CursorItem) advanceBTree(h *CursorHeap, inRange func(k []byte) bool) error {
	if ci.btCursor.Next() {
		ci.key = ci.btCursor.Key()
		if ci.key != nil && inRange(ci.key) {
			ci.val = ci.btCursor.Value()
			heap.Push(h, ci)
			return nil
		}
	}
	err := ci.btCursor.Err()
	ci.btCursor.Close()
	return err
}

func (hi *DomainLatestIterFile) Trace(prefix string) *stream.TracedDuo[[]byte, []byte] {
	return stream.TraceDuo(hi, hi.logger, "[dbg] DomainLatestIterFile.Next "+prefix)
}

func (hi *DomainLatestIterFile) init(domainRoTx *DomainRoTx) error {
	// Implementation:
	//     File endTxNum  = last txNum of file step
	//     DB endTxNum    = first txNum of step in db
	//     RAM endTxNum   = current txnum
	//  Example: stepSize=8, file=0-2.kv, db has key of step 2, current txn num is 17
	//     File endTxNum  = 15, because `0-2.kv` has steps 0 and 1, last txNum of step 1 is 15
	//     DB endTxNum    = 16, because db has step 2, and first txNum of step 2 is 16.
	//     RAM endTxNum   = 17, because current tcurrent txNum is 17
	heap.Init(hi.h)
	var key, value []byte

	// Initialize DB cursors (skip if filesOnly mode)
	if !hi.filesOnly {
		if err := domainRoTx.pushDBCursors(hi.h, hi.roTx, hi.from, hi.beforeTo); err != nil {
			return err
		}
	}

	for i, item := range domainRoTx.files {
		key, value = nil, nil
		if item.endTxNum <= hi.minFileEndTxNum {
			continue
		}
		txNum := item.endTxNum - 1 // !important: .kv files have semantic [from, t)
		if domainRoTx.d.Accessors.Has(statecfg.AccessorBTree) {
			// Use BTree cursor for domains with BTree accessor
			btCursor, err := item.src.bindex.Seek(domainRoTx.reusableReader(i), hi.from)
			if err != nil {
				return err
			}

			if btCursor == nil {
				continue
			}

			key = btCursor.Key()
			if key != nil && (hi.to == nil || bytes.Compare(key, hi.to) < 0) {
				val := btCursor.Value()
				heap.Push(hi.h, &CursorItem{t: FILE_CURSOR, key: key, val: val, btCursor: btCursor, endTxNum: txNum, reverse: true})
			} else {
				btCursor.Close()
			}
		} else if domainRoTx.d.Accessors.Has(statecfg.AccessorHashMap) {
			reader := domainRoTx.dataReader(item.src.decompressor)
			if len(hi.fileOffsets) == len(domainRoTx.files) {
				reader.Reset(hi.fileOffsets[i])
				if reader.HasNext() {
					key, _ = reader.Next(nil)
					value, _ = reader.Next(nil)
				}
			} else {
				reader.Reset(0)
				if hi.from == nil {
					if reader.HasNext() {
						key, _ = reader.Next(nil)
						value, _ = reader.Next(nil)
					}
				} else {
					for reader.HasNext() {
						cmp := reader.MatchCmp(hi.from)
						if cmp <= 0 {
							if cmp < 0 {
								key, _ = reader.Next(nil)
							} else {
								key = hi.from
							}
							value, _ = reader.Next(nil)
							break
						}
						reader.Skip()
						reader.Skip()
					}
				}
			}

			if key != nil && (hi.to == nil || bytes.Compare(key, hi.to) < 0) {
				heap.Push(hi.h, &CursorItem{t: FILE_CURSOR, key: bytes.Clone(key), val: bytes.Clone(value), kvReader: reader, endTxNum: txNum, reverse: true})
			}
		}
	}
	return hi.advanceInFiles()
}

func (hi *DomainLatestIterFile) beforeTo(k []byte) bool {
	return hi.to == nil || bytes.Compare(k, hi.to) < 0
}

func (hi *DomainLatestIterFile) advanceInFiles() error {
	for hi.h.Len() > 0 {
		lastKey := (*hi.h)[0].key
		lastVal := (*hi.h)[0].val
		nextStamp := (*hi.h)[0].endTxNum
		if (*hi.h)[0].btCursor != nil {
			lastKey = append(hi.k[:0], lastKey...)
			lastVal = append(hi.v[:0], lastVal...)
			if lastKey == nil {
				lastKey = []byte{}
			}
		}

		// Advance all the items that have this key (including the top)
		for hi.h.Len() > 0 && bytes.Equal((*hi.h)[0].key, lastKey) {
			ci1 := heap.Pop(hi.h).(*CursorItem)
			switch ci1.t {
			case FILE_CURSOR:
				if ci1.btCursor != nil {
					if err := ci1.advanceBTree(hi.h, hi.beforeTo); err != nil {
						return err
					}
				} else { // Direct .kv file iteration
					if ci1.kvReader.HasNext() {
						k, _ := ci1.kvReader.Next(nil)
						v, _ := ci1.kvReader.Next(nil)
						ci1.key = bytes.Clone(k)
						ci1.val = bytes.Clone(v)
						if ci1.key != nil && (hi.to == nil || bytes.Compare(ci1.key, hi.to) < 0) {
							heap.Push(hi.h, ci1)
						}
					}
				}
			case DB_CURSOR:
				if err := ci1.advanceDB(hi.h, hi.beforeTo); err != nil {
					return err
				}
			}
		}
		if len(lastVal) > 0 || hi.includeEmpty {
			hi.nextKey, hi.nextVal, hi.nextStamp = lastKey, lastVal, nextStamp
			return nil // founc
		}
	}
	hi.nextKey, hi.nextStamp = nil, 0
	return nil
}

func (hi *DomainLatestIterFile) HasNext() bool {
	if hi.err != nil {
		return true
	}
	if hi.limit == 0 { // limit reached
		return false
	}
	if hi.nextKey == nil { // EndOfTable
		return false
	}
	if hi.to == nil { // s.nextK == nil check is above
		return true
	}

	// Asc:  [from, to) AND from < to
	// Desc: [from, to) AND from > to
	cmp := bytes.Compare(hi.nextKey, hi.to)
	return (bool(hi.orderAscend) && cmp < 0) || (!bool(hi.orderAscend) && cmp > 0)
}

func (hi *DomainLatestIterFile) Next() ([]byte, []byte, error) {
	if hi.err != nil {
		return nil, nil, hi.err
	}
	hi.limit--
	hi.k, hi.v = append(hi.k[:0], hi.nextKey...), append(hi.v[:0], hi.nextVal...)
	hi.stamp = hi.nextStamp

	// Satisfy iter.Dual Invariant 2
	hi.k, hi.kBackup, hi.v, hi.vBackup = hi.kBackup, hi.k, hi.vBackup, hi.v
	if hi.err = hi.advanceInFiles(); hi.err != nil {
		return nil, nil, hi.err
	}
	order.Asc.Assert(hi.kBackup, hi.nextKey)
	// TODO: remove `common.Copy`. it protecting from some existing bug. https://github.com/erigontech/erigon/issues/12672
	return bytes.Clone(hi.kBackup), bytes.Clone(hi.vBackup), nil
}

// debugIteratePrefixLatest iterates over key-value pairs of the storage domain that start with given prefix,
// including tombstones (empty v).
//
// k and v are read-only and stay valid until dt is closed: they may point into its files.
func (dt *DomainRoTx) debugIteratePrefixLatest(prefix []byte, ramIter btree2.MapIter[string, []dataWithTxNum], it func(k []byte, v []byte) (cont bool, err error), roTx kv.Tx) error {
	// Implementation:
	//     File endTxNum  = last txNum of file step
	//     DB endTxNum    = first txNum of step in db
	//     RAM endTxNum   = MaxUint64: RAM is newer than any file or DB row
	//  Example: stepSize=8, file=0-2.kv, db has key of step 2
	//     File endTxNum  = 15, because `0-2.kv` has steps 0 and 1, last txNum of step 1 is 15
	//     DB endTxNum    = 16, because db has step 2, and first txNum of step 2 is 16.

	var cp CursorHeap
	defer func() {
		for _, ci := range cp {
			ci.close()
		}
	}()
	hasPrefix := func(k []byte) bool { return bytes.HasPrefix(k, prefix) }

	setRAMRow := func(ci *CursorItem) {
		vals := ramIter.Value()
		ci.key, ci.val = common.ToBytesZeroCopy(ramIter.Key()), vals[len(vals)-1].data
	}
	if ramIter.Seek(string(prefix)) && strings.HasPrefix(ramIter.Key(), string(prefix)) {
		ci := &CursorItem{t: RAM_CURSOR, endTxNum: math.MaxUint64, reverse: true}
		setRAMRow(ci)
		heap.Push(&cp, ci)
	}

	if err := dt.pushDBCursors(&cp, roTx, prefix, hasPrefix); err != nil {
		return err
	}

	for i, item := range dt.files {
		cursor, err := item.src.bindex.Seek(dt.reusableReader(i), prefix)
		if err != nil {
			return err
		}
		if cursor == nil || !hasPrefix(cursor.Key()) {
			cursor.Close()
			continue
		}
		txNum := item.endTxNum - 1 // !important: .kv files have semantic [from, t)
		heap.Push(&cp, &CursorItem{t: FILE_CURSOR, key: cursor.Key(), val: cursor.Value(), btCursor: cursor, endTxNum: txNum, reverse: true})
	}

	for cp.Len() > 0 {
		// Advancing a cursor replaces its key and val, never overwrites them: no copy is needed.
		k, v := cp[0].key, cp[0].val
		// Advance all the items that have this key (including the top)
		for cp.Len() > 0 && bytes.Equal(cp[0].key, k) {
			ci := heap.Pop(&cp).(*CursorItem)
			switch ci.t {
			case RAM_CURSOR:
				if ramIter.Next() && strings.HasPrefix(ramIter.Key(), string(prefix)) {
					setRAMRow(ci)
					heap.Push(&cp, ci)
				}
			case FILE_CURSOR:
				if err := ci.advanceBTree(&cp, hasPrefix); err != nil {
					return err
				}
			case DB_CURSOR:
				if err := ci.advanceDB(&cp, hasPrefix); err != nil {
					return err
				}
			}
		}
		if cont, err := it(k, v); err != nil || !cont {
			return err
		}
	}
	return nil
}

type SegStreamReader struct {
	s *seg.Reader

	limit int
}

// SegStreamReader implements stream.KV for segment reader.
// limit -1 means no limit.
func NewSegStreamReader(s *seg.Reader, limit int) *SegStreamReader {
	s.Reset(0)
	return &SegStreamReader{
		s: s, limit: limit,
	}
}

func (sr *SegStreamReader) HasNext() bool { return sr.s.HasNext() && (sr.limit == -1 || sr.limit > 0) }
func (sr *SegStreamReader) Close()        { sr.s = nil }

func (sr *SegStreamReader) Next() (k, v []byte, err error) {
	k, _ = sr.s.Next(k)
	if !sr.s.HasNext() {
		return nil, nil, fmt.Errorf("key %x has no associated value: %s", k, sr.s.FileName())
	}
	v, _ = sr.s.Next(v)
	if sr.limit > 0 {
		sr.limit--
	}
	return k, v, nil
}
