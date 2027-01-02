// Copyright 2024 The Erigon Authors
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

package btindex

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"time"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/common/mmap"
	"github.com/erigontech/erigon/db/recsplit/eliasfano32"
	"github.com/erigontech/erigon/db/seg"
)

// nolint
type indexSeeker interface {
	WarmUp(g *seg.Reader) error
	Get(g *seg.Reader, key []byte) (k []byte, found bool, di uint64, err error)
	// seekInFiles(g *seg.Reader, key []byte) (indexSeekerIterator, error)
	Seek(g *seg.Reader, seek []byte) (k []byte, di uint64, found bool, err error)
}

// nolint
type indexSeekerIterator interface {
	Next() bool
	Di() uint64
	KVFromGetter(g *seg.Reader) ([]byte, []byte, error)
}

type dataLookupFunc func(di uint64, g *seg.Reader) ([]byte, []byte, uint64, error)

// M limits amount of child for tree node.
func NewBpsTree(kv *seg.Reader, offt *eliasfano32.EliasFano, m uint64, dataLookup dataLookupFunc) *BpsTree {
	bt := &BpsTree{M: m, offt: offt, dataLookupFunc: dataLookup}
	if err := bt.WarmUp(kv); err != nil {
		panic(err)
	}
	return bt
}

// "assert key behind offset == to stored key in bt"
var envAssertBTKeys = dbg.EnvBool("BT_ASSERT_OFFSETS", false)

func NewBpsTreeWithNodes(kv *seg.Reader, offt *eliasfano32.EliasFano, m uint64, dataLookup dataLookupFunc, keysBlob []byte, nd pivots) *BpsTree {
	bt := &BpsTree{M: m, offt: offt, dataLookupFunc: dataLookup, keysBlob: keysBlob}
	bt.setPivots(nd)
	if envAssertBTKeys {
		reader := offt.Reader(kv.Probe())
		for i := range bt.numNodes() {
			if cmp, _, err := bt.compareKey(kv, bt.nodeKey(i), bt.nodeDi(i), &reader); err != nil || cmp != 0 {
				panic(fmt.Errorf("key mismatch at di=%d i=%d cmp=%d: %w", bt.nodeDi(i), i, cmp, err))
			}
			kv.Skip() // skip value
		}
	}
	return bt
}

type BpsTree struct {
	offt *eliasfano32.EliasFano // ef with offsets to key/vals

	keysBlob []byte
	pivots

	M          uint64 // limit on amount of 'children' for node
	trace      bool
	smallPairs bool

	dataLookupFunc dataLookupFunc
	cursorGetter   cursorGetter
}

func (b *BpsTree) numNodes() int { return b.count }

// nodeKey returns pivot i's key without copying (points into keysBlob).
func (b *BpsTree) nodeKey(i int) []byte {
	if b.nodeOfft == nil {
		start := uint64(b.nodeBase) + uint64(i)*uint64(b.nodeWidth) + 2
		return b.keysBlob[start : start+uint64(b.nodeKeyLen)]
	}
	off := uint64(b.nodeOfft[i])
	l := uint64(binary.BigEndian.Uint16(b.keysBlob[off:]))
	return b.keysBlob[off+2 : off+2+l]
}

func nodePrefix(k []byte) uint32 {
	switch len(k) {
	case 0:
		return 0
	case 1:
		return uint32(k[0]) << 8
	default:
		return uint32(k[0])<<8 | uint32(k[1])
	}
}

func (b *BpsTree) setPivots(nd pivots) {
	b.pivots = nd
	b.smallPairs = b.offt.Count() > 1 && b.offt.Max()/(b.offt.Count()-1) <= 128
	for p := 1; p < len(nd.prefixLo); p++ {
		size := nd.prefixLo[p]
		nd.prefixLo[p] += nd.prefixLo[p-1]
		if size >= largeBucket && nd.stride >= 32 {
			b.seedBucket(int(nd.prefixLo[p-1]), int(nd.prefixLo[p]))
		}
	}
}

const (
	largeBucket = 1024
	seedStep    = 4
)

type bucketSeeds struct {
	prefixes []bucketPrefix
	cuts     []uint32
}

type bucketPrefix struct {
	n   uint8
	key [63]byte
}

func (s *bucketSeeds) bucket(l, r int) (*bucketPrefix, []uint32) {
	start := l / seedStep
	return &s.prefixes[l/largeBucket], s.cuts[start:min(r/seedStep, start+(1<<16)+1)]
}

func (p *bucketPrefix) bin(k []byte, bins int) int {
	switch bytes.Compare(k[:min(len(k), int(p.n))], p.key[:p.n]) {
	case -1:
		return 0
	case 1:
		return bins - 1
	}
	return int(nodePrefix(k[p.n:]) * uint32(bins) >> 16)
}

func (b *BpsTree) seedBucket(l, r int) {
	if b.seeds == nil {
		b.seeds = &bucketSeeds{
			prefixes: make([]bucketPrefix, b.count/largeBucket),
			cuts:     make([]uint32, b.count/seedStep),
		}
	}
	p, cuts := b.seeds.bucket(l, r)
	q := (r - l) / 4
	a, z := b.nodeKey(l+q), b.nodeKey(r-1-q)
	p.n = uint8(copy(p.key[:], a[:commonPrefixLen(a, z)]))
	next := 0
	for i := l + seedStep - 1; i < r; i += seedStep {
		bin := p.bin(b.nodeKey(i), len(cuts)-1)
		for next <= bin {
			cuts[next] = uint32(i)
			next++
		}
	}
	for ; next < len(cuts); next++ {
		cuts[next] = uint32(r)
	}
}

func (b *BpsTree) nodeDi(i int) uint64 { return uint64(i) * b.stride }

// compareKey resets g to the offset of item di and compares key against the file key.
// Returns Compare(key, fileKey): 0 on match, <0 if key < fileKey, >0 if key > fileKey.
// On match, g is advanced past the key (ready to read value). On mismatch, g position is reset.
// Panics if di >= offt.Count().
func (b *BpsTree) compareKey(g *seg.Reader, key []byte, di uint64, reader *eliasfano32.Reader) (int, uint64, error) {
	if di >= b.offt.Count() {
		panic(fmt.Errorf("compareKey: di=%d >= count=%d, file: %s", di, b.offt.Count(), g.FileName()))
	}
	offset := reader.Get(di)
	g.Reset(offset)
	if !g.HasNext() {
		return 0, offset, fmt.Errorf("pair %d/%d key not found in %s", di, b.offt.Count(), g.FileName())
	}
	return g.MatchCmp(key), offset, nil
}

type cursorGetter func(k, v []byte, di uint64, g *seg.Reader) *Cursor

//// If data[i] == key, returns 0 (equal) and value, nil err
//// if data[i] <> key, returns comparation result and nil value and error -- to be able to compare later
//func (b *BpsTree) matchKeyValue(g ArchiveGetter, i uint64, key []byte) (int, []byte, error) {
//	if i >= b.offt.Count() {
//		return 0, nil, ErrBtIndexLookupBounds
//	}
//	if b.trace {
//		fmt.Printf("match %d-%x count %d\n", i, key, b.offt.Count())
//	}
//	g.Reset(b.offt.Get(i))
//	buf, _ := g.Next(nil)
//	if !bytes.Equal(buf, key) {
//		return bytes.Compare(buf, key), nil, nil
//	}
//	val, _ := g.Next(nil)
//	return 0, val, nil
//}
//
//func (b *BpsTree) lookupKeyWGetter(g ArchiveGetter, i uint64) ([]byte, uint64) {
//	if i >= b.offt.Count() {
//		return nil, 0
//	}
//	o := b.offt.Get(i)
//	g.Reset(o)
//	buf, _ := g.Next(nil)
//	return buf, o
//}

type Node struct {
	key []byte
}

// Encode writes the node key length-prefixed (reusing headerBuf, len >= 2, to
// avoid a per-node alloc). di is not stored: node i is the i-th kept key, di=i*M.
func (n Node) Encode(w io.Writer, headerBuf []byte) error {
	if len(n.key) > math.MaxUint16 {
		return fmt.Errorf("node key too long: %d bytes", len(n.key))
	}
	if len(headerBuf) < 2 {
		return fmt.Errorf("node header buffer too small: %d bytes", len(headerBuf))
	}
	binary.BigEndian.PutUint16(headerBuf[:2], uint16(len(n.key)))
	if _, err := w.Write(headerBuf[:2]); err != nil {
		return err
	}
	_, err := w.Write(n.key)
	return err
}

type pivots struct {
	nodeOfft   []uint32
	nodeBase   uint32
	nodeWidth  uint32
	prefixLo   []uint32
	prefixBits uint
	nodeKeyLen uint16
	seeds      *bucketSeeds
	stride     uint64
	count      int
}

const nodePreallocCap = 1 << 20

func newPivots(count uint64) pivots {
	nd := pivots{
		prefixBits: min(uint(bits.Len64(count)), 16),
		count:      int(count),
	}
	if BtPrefixSeed {
		nd.prefixLo = make([]uint32, 1<<nd.prefixBits+1)
	}
	return nd
}

func (nd *pivots) add(i int, off, width uint32, key []byte) {
	if i == 0 {
		nd.nodeBase, nd.nodeWidth = off, width
		nd.nodeKeyLen = uint16(len(key))
	}
	if nd.nodeOfft == nil && width != nd.nodeWidth {
		nd.nodeOfft = make([]uint32, i, min(nd.count, max(nodePreallocCap, 2*i)))
		for j := range i {
			nd.nodeOfft[j] = nd.nodeBase + uint32(j)*nd.nodeWidth
		}
	}
	if nd.nodeOfft != nil {
		if len(nd.nodeOfft) == cap(nd.nodeOfft) {
			nd.nodeOfft = append(make([]uint32, 0, min(2*cap(nd.nodeOfft), nd.count)), nd.nodeOfft...)
		}
		nd.nodeOfft = append(nd.nodeOfft, off)
	}
	if nd.prefixLo != nil {
		nd.prefixLo[(nodePrefix(key)>>(16-nd.prefixBits))+1]++
	}
}

func decodeNodes(data []byte, count uint64) (_ pivots, end int, err error) {
	if count > uint64(len(data))/2 { // each node is at least 2 bytes (keyLen)
		return pivots{}, 0, fmt.Errorf("corrupt index: node count %d exceeds data size", count)
	}
	if count == 0 {
		return pivots{}, 0, nil
	}
	nd, pos := newPivots(count), 0
	for ni := range int(count) {
		if len(data)-pos < 2 {
			return pivots{}, 0, fmt.Errorf("decode node %d: short buffer", ni)
		}
		if uint64(pos) > math.MaxUint32 {
			return pivots{}, 0, fmt.Errorf("decode node %d: offset %d over the %d-byte node section limit", ni, pos, uint64(math.MaxUint32))
		}
		l := int(binary.BigEndian.Uint16(data[pos : pos+2]))
		if pos+2+l > len(data) {
			return pivots{}, 0, fmt.Errorf("decode node %d: short buffer", ni)
		}
		nd.add(ni, uint32(pos), uint32(2+l), data[pos+2:pos+2+l])
		pos += 2 + l
	}
	return nd, pos, nil
}

func decodeListNodesV0(data []byte) (_ pivots, end int, err error) {
	if len(data) < 8 {
		return pivots{}, 0, fmt.Errorf("truncated index: need 8 bytes for node count, got %d", len(data))
	}
	count := binary.BigEndian.Uint64(data[:8])
	if count > uint64(len(data)-8)/10 { // each node is at least 10 bytes (di+keyLen)
		return pivots{}, 0, fmt.Errorf("corrupt index: node count %d exceeds data size", count)
	}
	if count == 0 {
		return pivots{}, 8, nil
	}
	nd, pos := newPivots(count), 8
	for ni := range int(count) {
		if len(data)-pos < 10 {
			return pivots{}, 0, fmt.Errorf("decode node %d: short buffer", ni)
		}
		di := binary.BigEndian.Uint64(data[pos : pos+8])
		switch ni {
		case 0:
			if di != 0 {
				return pivots{}, 0, fmt.Errorf("corrupt v0 index: first node di=%d, want 0", di)
			}
		case 1:
			if di == 0 {
				return pivots{}, 0, fmt.Errorf("corrupt v0 index: second node has zero di (stride must be > 0)")
			}
			nd.stride = di
		default:
			if di != uint64(ni)*nd.stride { // di must follow the 0,stride,2*stride,... progression
				return pivots{}, 0, fmt.Errorf("corrupt v0 index: node %d di=%d, want %d", ni, di, uint64(ni)*nd.stride)
			}
		}
		if uint64(pos+8) > math.MaxUint32 {
			return pivots{}, 0, fmt.Errorf("decode node %d: offset %d over the %d-byte node section limit", ni, pos+8, uint64(math.MaxUint32))
		}
		l := int(binary.BigEndian.Uint16(data[pos+8 : pos+10]))
		if pos+10+l > len(data) {
			return pivots{}, 0, fmt.Errorf("decode node %d: short buffer", ni)
		}
		nd.add(ni, uint32(pos+8), uint32(10+l), data[pos+10:pos+10+l]) // skip on-disk di; offset points at the keyLen prefix
		pos += 10 + l
	}
	return nd, pos, nil
}

func (b *BpsTree) WarmUp(kv *seg.Reader) error {
	t := time.Now()
	N := b.offt.Count()
	if N == 0 {
		return nil
	}

	step := b.M
	if N < b.M { // cache all keys if less than M
		step = 1
	}

	nodeCount := (N-1)/step + 1               // ceil(N/step), N>=1 here
	blob := make([]byte, 0, nodeCount*(2+32)) // 32: rough avg key length
	if b.trace {
		fmt.Printf("WarmUp nodes %d N=%d M=%d\n", nodeCount, N, b.M)
	}

	var key []byte
	var hdr [2]byte
	for i := uint64(0); i < N; i += step {
		off := b.offt.Get(i)
		kv.Reset(off)
		key, _ = kv.Next(key[:0]) // read key only; reuse buffer to avoid allocs
		kv.Skip()                 // skip value — WarmUp only needs the key
		if len(key) > math.MaxUint16 {
			return fmt.Errorf("WarmUp: key at di=%d too long: %d bytes", i, len(key))
		}
		binary.BigEndian.PutUint16(hdr[:], uint16(len(key)))
		blob = append(blob, hdr[:]...)
		blob = append(blob, key...)
	}
	b.keysBlob = blob
	nd, _, err := decodeNodes(blob, nodeCount)
	if err != nil {
		return err
	}
	nd.stride = step
	b.setPivots(nd)

	log.Root().Debug("WarmUp finished", "file", kv.FileName(), "M", b.M, "N", common.PrettyCounter(N),
		"cached", fmt.Sprintf("%d %.2f%%", b.numNodes(), 100*(float64(b.numNodes())/float64(N))),
		"cacheSize", datasize.ByteSize(len(b.keysBlob)).HR(), "fileSize", datasize.ByteSize(kv.Size()).HR(),
		"took", time.Since(t))
	return nil
}

func (b *BpsTree) bs(x []byte, probe *mmap.Probe) (dl, dr uint64, klo, khi []byte) {
	l, r := 0, b.numNodes() //nolint

	if b.prefixLo != nil && r > 0 {
		p := nodePrefix(x) >> (16 - b.prefixBits)
		l, r = int(b.prefixLo[p]), int(b.prefixLo[p+1])
		if b.seeds != nil && r-l >= largeBucket {
			prefix, cuts := b.seeds.bucket(l, r)
			bin := prefix.bin(x, len(cuts)-1)
			l, r = int(cuts[bin])-(seedStep-1), int(cuts[bin+1])
		}
	}

	if probe == nil && l < r {
		b.offt.LoadJump(b.nodeDi(max(l-1, 0)), min(b.nodeDi(r), b.offt.Count()-1))
	}
	for l < r {
		m := (l + r) >> 1
		k := b.nodeKey(m)

		if b.trace {
			fmt.Printf("bs di:%d k:%x\n", b.nodeDi(m), k)
		}
		switch bytes.Compare(k, x) {
		case 0:
			di := b.nodeDi(m)
			return di, di, k, k
		case 1:
			r = m
			khi = k
		case -1:
			l = m + 1
			klo = k
		}
	}
	dr = b.offt.Count()
	if r < b.numNodes() {
		dr = b.nodeDi(r)
	}
	if l > 0 {
		dl = b.nodeDi(l - 1)
		if dl < dr {
			dl++
		}
	}
	if !BtInterp || BtInterpBudget == 0 || l == 0 || r == b.numNodes() || dr-dl <= DefaultBtreeStartSkip {
		return dl, dr, nil, nil
	}
	if klo == nil {
		klo = b.nodeKey(l - 1)
	}
	if len(klo) == 0 {
		return dl, dr, nil, nil
	}
	if khi == nil {
		khi = b.nodeKey(r)
	}
	return dl, dr, klo, khi
}

// Seek returns cursor pointing at first key which is >= seekKey.
// If key is nil, returns cursor with first key
// If found item.key has a prefix of key, returns item.key
// if key is greater than all keys, returns a nil cursor or ErrBtIndexLookupBounds
func (b *BpsTree) Seek(g *seg.Reader, seekKey []byte) (cur *Cursor, _ error) {
	//b.trace = true
	if b.trace {
		fmt.Printf("seek %x\n", seekKey)
	}
	cur = b.cursorGetter(nil, nil, 0, g)
	if len(seekKey) == 0 && b.offt.Count() > 0 {
		if err := cur.Reset(0, g); err != nil {
			return nil, err
		}
		return cur, nil
	}

	// check cached nodes and narrow roi
	l, r, klo, khi := b.bs(seekKey, g.Probe()) // l===r when key is found
	if l == r {
		// l can be Count() when seeking past the last key (insertion point);
		// Reset then returns ErrBtIndexLookupBounds, which BtIndex.Seek turns into (nil, nil).
		if err := cur.Reset(l, g); err != nil {
			return nil, err
		}
		return cur, nil
	}

	// if b.trace {
	// 	fmt.Printf("pivot di:%d di(LR): [%d %d] k: %x found: %t\n", n.di, l, r, n.key, l == r)
	// 	defer func() { fmt.Printf("found=%t %x [%d %d]\n", bytes.Equal(key, seekKey), seekKey, l, r) }()
	// }
	var m uint64
	var cmp int

	reader := b.offt.Reader(g.Probe())
	l, r, at, _, found, err := b.interpNarrow(g, seekKey, klo, khi, l, r, &reader)
	if err != nil {
		return nil, err
	}
	if found {
		err = cur.resetNoRead(at, g)
		if err != nil {
			return nil, err
		}
		if !g.HasNext() {
			return nil, fmt.Errorf("pair %d/%d key not found in %s", at, b.offt.Count(), g.FileName())
		}
		cur.key, _ = g.Next(cur.key[:0])
		if !g.HasNext() {
			return nil, fmt.Errorf("pair %d/%d val not found in %s", at, b.offt.Count(), g.FileName())
		}
		cur.value, _ = g.Next(cur.value[:0])
		return cur, nil
	}

	for l < r {
		m = (l + r) >> 1
		if r-l <= DefaultBtreeStartSkip { // found small range, faster to scan now
			// m = l
			if cur.d == 0 {
				err = cur.resetNoRead(l, g)
				if err != nil {
					return nil, err
				}
			} else {
				cur.nextNoRead()
			}

			if !g.HasNext() {
				return nil, fmt.Errorf("pair %d/%d key not found in %s", cur.d, b.offt.Count(), g.FileName())
			}
			cur.key, _ = g.Next(cur.key[:0])

			if cmp = bytes.Compare(cur.key, seekKey); cmp < 0 {
				l++
				continue
			}

			if !g.HasNext() {
				return nil, fmt.Errorf("pair %d/%d val not found in %s", cur.d, b.offt.Count(), g.FileName())
			}
			cur.value, _ = g.Next(cur.value[:0])
			return cur, nil
		}

		if cmp, _, err = b.compareKey(g, seekKey, m, &reader); err != nil {
			return nil, err
		}
		if b.trace {
			fmt.Printf("[%d %d] cmp: %d\n", l, r, cmp)
		}

		if cmp == 0 { //nolint:gocritic
			break
		} else if cmp < 0 {
			r = m
		} else {
			l = m + 1
		}
	}

	if l == r {
		m = l
	}

	err = cur.Reset(m, g)
	if err != nil || bytes.Compare(cur.Key(), seekKey) < 0 {
		return nil, err
	}
	return cur, nil
}

// Get: returns for exact given key, value and offset in file where key starts
// If no exact match found, returns nil values
func (b *BpsTree) Get(g *seg.Reader, key, buf []byte) ([]byte, bool, uint64, error) {
	if len(key) == 0 && b.offt.Count() > 0 {
		k0, v0, _, err := b.dataLookupFunc(0, g)
		if err != nil || k0 != nil {
			return nil, false, 0, err
		}
		return v0, true, 0, nil
	}
	ok, offset, err := b.seekExact(g, key)
	if err != nil || !ok {
		return nil, false, 0, err
	}
	if !g.HasNext() {
		return nil, false, 0, fmt.Errorf("val not found for key %x in %s", key, g.FileName())
	}
	v, _ := g.Next(buf[:0])
	return v, true, offset, nil
}

func (b *BpsTree) GetValSize(g *seg.Reader, key []byte) (int, bool, error) {
	if len(key) == 0 && b.offt.Count() > 0 {
		k0, v0, _, err := b.dataLookupFunc(0, g)
		if err != nil || k0 != nil {
			return 0, false, err
		}
		return len(v0), true, nil
	}
	ok, _, err := b.seekExact(g, key)
	if err != nil || !ok {
		return 0, false, err
	}
	if !g.HasNext() {
		return 0, false, fmt.Errorf("val not found for key %x in %s", key, g.FileName())
	}
	return g.PeekSize(), true, nil
}

func (b *BpsTree) seekExact(g *seg.Reader, key []byte) (ok bool, offset uint64, err error) {
	if b.trace {
		fmt.Printf("get   %x\n", key)
	}

	l, r, klo, khi := b.bs(key, g.Probe()) // l===r when key is found
	if b.trace {
		fmt.Printf("pivot di(LR): [%d %d] k: %x found: %t\n", l, r, key, l == r)
		defer func() { fmt.Printf("found %x [%d %d]\n", key, l, r) }()
	}

	reader := b.offt.Reader(g.Probe())
	l, r, _, offset, found, err := b.interpNarrow(g, key, klo, khi, l, r, &reader)
	if err != nil || found {
		return found, offset, err
	}
	for l < r && r-l > DefaultBtreeStartSkip {
		m := (l + r) >> 1
		var cmp int
		var off uint64
		if cmp, off, err = b.compareKey(g, key, m, &reader); err != nil {
			return false, 0, err
		}
		switch {
		case cmp == 0:
			return true, off, nil
		case cmp < 0:
			r = m
		default:
			l = m + 1
		}
		if b.trace {
			fmt.Printf("narrow [%d %d]\n", l, r)
		}
	}

	if l < r {
		offset = reader.Get(l)
		g.Reset(offset)
		for ; l < r; l++ {
			if !g.HasNext() {
				return false, 0, fmt.Errorf("pair %d/%d key not found in %s", l, b.offt.Count(), g.FileName())
			}
			if cmp := g.MatchCmp(key); cmp < 0 {
				return false, 0, nil
			} else if cmp > 0 {
				// on non-match MatchCmp resets position; skip key+value to advance
				g.Skip()
				if !g.HasNext() {
					return false, 0, fmt.Errorf("pair %d/%d val not found in %s", l, b.offt.Count(), g.FileName())
				}
				offset, _ = g.Skip()
				continue
			}
			return true, offset, nil
		}
	}
	if l >= b.offt.Count() {
		return false, 0, nil
	}
	cmp, offset, err := b.compareKey(g, key, l, &reader)
	if err != nil || cmp != 0 {
		return false, 0, err
	}
	return true, offset, nil
}

// Interpolation search narrows the window with position estimates from the
// bound keys; after BtInterpBudget probes fall back to binary. at is meaningful
// only when found; on the not-found return g is left at the last probe.
func (b *BpsTree) interpNarrow(g *seg.Reader, key, klo, khi []byte, l, r uint64, reader *eliasfano32.Reader) (nl, nr, at, offset uint64, found bool, err error) {
	if klo == nil {
		return l, r, 0, 0, false, nil
	}
	var kmArr, kloArr, khiArr [64]byte // stack; spills to heap only for keys > 64B
	km := kmArr[:0]
	for probes := uint64(0); l < r && r-l > DefaultBtreeStartSkip && probes < BtInterpBudget; probes++ {
		m := interpMid(key, klo, khi, l, r)
		offset = reader.Get(m)
		g.Reset(offset)
		if !g.HasNext() {
			return l, r, 0, 0, false, fmt.Errorf("pair %d/%d key not found in %s", m, b.offt.Count(), g.FileName())
		}
		if probes == 0 && b.smallPairs {
			g.LoadNeighbours()
		}
		km, _ = g.Next(km[:0])
		switch cmp := bytes.Compare(key, km); {
		case cmp == 0:
			return l, r, m, offset, true, nil
		case cmp < 0:
			r = m
			khi = append(khiArr[:0], km...)
		default:
			l = m + 1
			klo = append(kloArr[:0], km...)
		}
	}
	return l, r, 0, 0, false, nil
}

// interpMid estimates the index of searchKey within [l,r) by linear interpolation on
// the first 8 key bytes after the common prefix of the bound keys. Falls back to
// the binary midpoint when the span is degenerate; result is clamped to [l, r-1].
func interpMid(searchKey, klo, khi []byte, l, r uint64) uint64 {
	p := commonPrefixLen(klo, khi)
	a, hi, x := u64At(klo, p), u64At(khi, p), u64At(searchKey, p)
	if hi <= a {
		return (l + r) >> 1
	}
	f := float64(x-a) / float64(hi-a)
	m := l + uint64(f*float64(r-1-l)+0.5)
	if m < l {
		m = l
	} else if m >= r {
		m = r - 1
	}
	return m
}

func commonPrefixLen(a, b []byte) int {
	n := len(a)
	n = min(n, len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// Left-aligned + zero-padded so the u64 keeps lexicographic key order across
// differing key lengths, which interpolation relies on (klo <= key <= khi).
func u64At(k []byte, p int) uint64 {
	if p+8 <= len(k) {
		return binary.BigEndian.Uint64(k[p:])
	}
	var x uint64
	for i := p; i < len(k); i++ {
		x |= uint64(k[i]) << (56 - 8*uint(i-p))
	}
	return x
}

func (b *BpsTree) Offsets() *eliasfano32.EliasFano { return b.offt }
func (b *BpsTree) Distances() (map[int]int, error) {
	distances := map[int]int{}
	prev := -1
	it := b.Offsets().Iterator()
	for it.HasNext() {
		j, err := it.Next()
		if err != nil {
			return nil, err
		}
		if prev > 0 {
			dist := int(j) - prev
			if _, ok := distances[dist]; !ok {
				distances[dist] = 0
			}
			distances[dist]++
		}
		prev = int(j)
	}
	return distances, nil
}

func (b *BpsTree) Close() {
	b.keysBlob = nil
	b.pivots = pivots{}
	b.offt = nil
}
