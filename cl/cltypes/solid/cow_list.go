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

package solid

import (
	"bytes"
	"io"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/crypto"
)

// maxHeadSegs and maxHeadLeaves bound the progressive head of chunk 0 for chunk heights up to 8.
const (
	maxHeadSegs   = 4
	maxHeadLeaves = 85
)

// cowElem is the fixed-size element stored in one merkle leaf of a cowList.
// chunkHeight must be even, so that progressive segments align with chunks.
type cowElem interface {
	validatorRecord | packedUint64s
	leaf(elem, out []byte)
	chunkHeight() int
}

type validatorRecord [ValidatorSize]byte

func (validatorRecord) leaf(elem, out []byte) { validatorLeaf(elem, out) }

func (validatorRecord) chunkHeight() int { return 8 }

// packedUint64s holds four little-endian uint64 values and is its own leaf.
type packedUint64s [32]byte

func (packedUint64s) leaf(elem, out []byte) { copy(out, elem) }

// Smaller chunks than validators, because a block writes balances in hundreds
// of chunks and each write after a copy clones its whole chunk.
func (packedUint64s) chunkHeight() int { return 6 }

// cowOwner is a pointer token: a chunk is writable only by the list whose
// current token it carries. A copy gives both lists fresh tokens, so every
// chunk becomes shared and is cloned on its first write.
type cowOwner struct{ _ uint64 }

type cowChunk struct {
	owner     *cowOwner
	data      []byte
	hashMu    sync.Mutex
	tree      *merkle_tree.MerkleTree
	head      *[maxHeadSegs][32]byte
	root      [32]byte
	rootValid atomic.Bool
}

// cowSlot caches its chunk's data pointer so a random element read is one
// dependent load instead of slot, chunk, data. Store publishes base before
// chunk, so a writer that sees the new chunk also reads through its base.
// Write a slot only with Store or by copying whole slots.
type cowSlot struct {
	chunk atomic.Pointer[cowChunk]
	base  atomic.Pointer[byte]
}

func (s *cowSlot) Load() *cowChunk { return s.chunk.Load() }

func (s *cowSlot) Store(ch *cowChunk) {
	var base *byte
	if ch != nil {
		base = unsafe.SliceData(ch.data)
	}
	s.base.Store(base)
	s.chunk.Store(ch)
}

func (s *cowSlot) dataBase() *byte { return s.base.Load() }

type cowLayout struct {
	limitLeaves uint64
	h           int
	shift       int
}

func (l cowLayout) progressive() bool { return l.shift != 0 }

func (l cowLayout) chunkLeaves() int { return 1 << l.h }

// Progressive segment k starts at leaf (4^k-1)/3. For k >= h/2 that is
// headLeaves mod 2^h, so shifting every leaf by 2^h-headLeaves puts each such
// segment on a chunk boundary and leaves segments 0..h/2-1 at the end of chunk 0.
func (l cowLayout) headLeaves() int { return (1<<l.h - 1) / 3 }

func (l cowLayout) headSegs() int { return l.h / 2 }

func binaryCowLayout(limit, h int) cowLayout {
	return cowLayout{
		limitLeaves: uint64(limit),
		h:           min(h, int(merkle_tree.GetDepth(uint64(limit)))),
	}
}

func progressiveCowLayout(limit, h int) cowLayout {
	l := cowLayout{limitLeaves: uint64(limit), h: h}
	l.shift = 1<<h - l.headLeaves()
	return l
}

// cowList stores one fixed-size element per merkle leaf in chunks that copies
// share.
type cowList[E cowElem] struct {
	layout cowLayout
	l      int

	chunks  []cowSlot
	owner   atomic.Pointer[cowOwner]
	cloneMu sync.Mutex

	hashMu     sync.Mutex
	chunkRoots []byte
	top        []*merkle_tree.MerkleTree
	topRoot    [32]byte
	topValid   atomic.Bool
}

func (*cowList[E]) chunkHeight() int {
	var e E
	return e.chunkHeight()
}

func (l *cowList[E]) init(c int) {
	l.layout = binaryCowLayout(c, l.chunkHeight())
	l.owner.Store(new(cowOwner))
}

func (l *cowList[E]) limit() int { return int(l.layout.limitLeaves) }

func (l *cowList[E]) locate(e int) (chunk, offset int) {
	p := e + l.layout.shift
	return p >> l.layout.h, p & (1<<l.layout.h - 1)
}

func (*cowList[E]) elemSize() int {
	var e E
	return len(e)
}

func (l *cowList[E]) elem(e int) []byte {
	ci, off := l.locate(e)
	size := l.elemSize()
	return unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(l.chunks[ci].dataBase()), off*size)), size)
}

func (l *cowList[E]) chunkLeafFn(ch *cowChunk) func(int, []byte) {
	var e E
	size := l.elemSize()
	return func(idx int, out []byte) {
		e.leaf(ch.data[idx*size:(idx+1)*size], out)
	}
}

func (l *cowList[E]) clone(c *cowChunk, owner *cowOwner) *cowChunk {
	n := &cowChunk{owner: owner, data: slices.Clone(c.data)}
	c.hashMu.Lock()
	defer c.hashMu.Unlock()
	if c.tree != nil {
		n.tree = new(merkle_tree.MerkleTree)
		c.tree.CopyInto(n.tree)
		n.tree.SetComputeLeafFn(l.chunkLeafFn(n))
	}
	return n
}

func (l *cowList[E]) privateChunk(ci int) *cowChunk {
	ch := l.chunks[ci].Load()
	if ch.owner == l.owner.Load() {
		return ch
	}
	l.cloneMu.Lock()
	defer l.cloneMu.Unlock()
	ch = l.chunks[ci].Load()
	if owner := l.owner.Load(); ch.owner != owner {
		ch = l.clone(ch, owner)
		l.chunks[ci].Store(ch)
	}
	return ch
}

func (l *cowList[E]) markDirty(ch *cowChunk, off int) {
	ch.rootValid.Store(false)
	if ch.tree != nil {
		ch.tree.MarkLeafAsDirty(off)
	}
	l.topValid.Store(false)
}

func (l *cowList[E]) write(e int) []byte {
	ci, off := l.locate(e)
	ch := l.privateChunk(ci)
	l.markDirty(ch, off)
	size := l.elemSize()
	return ch.data[off*size : (off+1)*size]
}

func (l *cowList[E]) append(elem []byte) {
	ci, off := l.locate(l.l)
	size := l.elemSize()
	var ch *cowChunk
	if ci == len(l.chunks) {
		l.chunks = append(l.chunks, cowSlot{})
		ch = &cowChunk{owner: l.owner.Load(), data: make([]byte, l.layout.chunkLeaves()*size)}
		l.chunks[ci].Store(ch)
	} else {
		ch = l.privateChunk(ci)
		if ch.tree != nil {
			ch.tree.AppendLeaf()
		}
	}
	copy(ch.data[off*size:(off+1)*size], elem)
	l.markDirty(ch, off)
	l.l++
}

// pop drops the last element, which must already be zero.
func (l *cowList[E]) pop() {
	l.l--
	ci, off := l.locate(l.l)
	if off == 0 || l.l == 0 {
		l.chunks[ci].Store(nil)
		l.chunks = l.chunks[:ci]
	} else {
		ch := l.privateChunk(ci)
		ch.tree = nil
		ch.rootValid.Store(false)
	}
	l.dropTop()
}

func (l *cowList[E]) readInto(dst []byte, from int) {
	size := l.elemSize()
	for len(dst) > 0 && from < l.l {
		ci, off := l.locate(from)
		n := min(l.layout.chunkLeaves()-off, len(dst)/size, l.l-from)
		copy(dst, l.chunks[ci].Load().data[off*size:(off+n)*size])
		dst = dst[n*size:]
		from += n
	}
}

func (l *cowList[E]) encode(dst []byte) []byte {
	size := l.l * l.elemSize()
	dst = slices.Grow(dst, size)
	l.readInto(dst[len(dst):len(dst)+size], 0)
	return dst[:len(dst)+size]
}

func (l *cowList[E]) writeTo(w io.Writer) error {
	size := l.elemSize()
	for from := 0; from < l.l; {
		ci, off := l.locate(from)
		n := min(l.layout.chunkLeaves()-off, l.l-from)
		if _, err := w.Write(l.chunks[ci].Load().data[off*size : (off+n)*size]); err != nil {
			return err
		}
		from += n
	}
	return nil
}

func (l *cowList[E]) build(layout cowLayout, n int, read func(dst []byte, from int)) []cowSlot {
	per, size := layout.chunkLeaves(), l.elemSize()
	count := 0
	if n > 0 {
		count = (n + layout.shift + per - 1) / per
	}
	chunks := make([]cowSlot, count)
	owner := l.owner.Load()
	for ci := range chunks {
		ch := &cowChunk{owner: owner, data: make([]byte, per*size)}
		first := ci*per - layout.shift
		skip := max(0, -first)
		if filled := min(per-skip, n-first-skip); read != nil && filled > 0 {
			read(ch.data[skip*size:(skip+filled)*size], first+skip)
		}
		chunks[ci].Store(ch)
	}
	return chunks
}

func (l *cowList[E]) reset(n int, read func(dst []byte, from int)) {
	l.chunks = l.build(l.layout, n, read)
	l.l = n
	l.dropTop()
}

// decode zero-pads a partial last element.
func (l *cowList[E]) decode(buf []byte) {
	size := l.elemSize()
	l.reset((len(buf)+size-1)/size, func(dst []byte, from int) { copy(dst, buf[from*size:]) })
}

func (l *cowList[E]) clear() {
	for i := range l.chunks {
		l.chunks[i].Store(nil)
	}
	l.chunks = l.chunks[:0]
	l.l = 0
	l.dropTop()
}

func (l *cowList[E]) setProgressive(enabled bool) {
	next := binaryCowLayout(l.limit(), l.chunkHeight())
	if enabled {
		next = progressiveCowLayout(l.limit(), l.chunkHeight())
	}
	if next == l.layout {
		return
	}
	if l.l > 0 {
		l.chunks = l.build(next, l.l, l.readInto)
	}
	l.layout = next
	l.dropTop()
}

func (l *cowList[E]) copyTo(dst *cowList[E]) {
	n := len(l.chunks)
	if cap(dst.chunks) < n {
		dst.chunks = make([]cowSlot, n)
	} else {
		for i := n; i < len(dst.chunks); i++ {
			dst.chunks[i].Store(nil)
		}
		dst.chunks = dst.chunks[:n]
	}
	copy(dst.chunks, l.chunks)
	dst.layout, dst.l = l.layout, l.l

	l.hashMu.Lock()
	dst.copyTop(l)
	l.hashMu.Unlock()

	l.owner.Store(new(cowOwner))
	dst.owner.Store(new(cowOwner))
}

// shareChunks replaces l's full chunks that equal ref's chunk at the same index
// with ref's chunk, and returns how many chunks are shared.
func (l *cowList[E]) shareChunks(ref *cowList[E]) int {
	if l.layout != ref.layout {
		return 0
	}
	shared := 0
	for ci := range (min(l.l, ref.l) + l.layout.shift) / l.layout.chunkLeaves() {
		mine, theirs := l.chunks[ci].Load(), ref.chunks[ci].Load()
		if bytes.Equal(mine.data, theirs.data) {
			l.chunks[ci].Store(theirs)
			shared++
		}
	}
	if shared > 0 {
		ref.owner.Store(new(cowOwner))
	}
	return shared
}

func (l *cowList[E]) fillRoot(ci int, ch *cowChunk) {
	ch.hashMu.Lock()
	defer ch.hashMu.Unlock()
	if ch.rootValid.Load() {
		return
	}
	switch {
	case l.layout.progressive() && ci == 0:
		l.fillHead(ch)
	case l.layout.h == 0:
		var e E
		e.leaf(ch.data[:l.elemSize()], ch.root[:])
	default:
		if ch.tree == nil {
			per := l.layout.chunkLeaves()
			limit := uint64(per)
			ch.tree = new(merkle_tree.MerkleTree)
			ch.tree.Initialize(min(per, l.l+l.layout.shift-ci*per), l.layout.h, l.chunkLeafFn(ch), &limit)
		}
		ch.root = ch.tree.ComputeRoot()
	}
	ch.rootValid.Store(true)
}

func (l *cowList[E]) fillHead(ch *cowChunk) {
	var e E
	size := l.elemSize()
	n := min(l.l, l.layout.headLeaves())
	var leaves [maxHeadLeaves * 32]byte
	for i := range n {
		off := (l.layout.shift + i) * size
		e.leaf(ch.data[off:off+size], leaves[i*32:(i+1)*32])
	}
	ch.head = new([maxHeadSegs][32]byte)
	start, capacity := 0, 1
	for k := range l.layout.headSegs() {
		if start < n {
			end := min(start+capacity, n)
			if err := merkle_tree.MerkleRootFromFlatLeavesWithLimit(leaves[start*32:end*32], ch.head[k][:], uint64(capacity)); err != nil {
				panic(err)
			}
		}
		start += capacity
		capacity *= 4
	}
}

func (l *cowList[E]) fillCold(cold []int) {
	helpers := validatorRootWorkers.acquireHelpers(len(cold))
	if helpers == 0 {
		for _, ci := range cold {
			l.fillRoot(ci, l.chunks[ci].Load())
		}
		return
	}
	defer validatorRootWorkers.releaseHelpers(helpers)
	var next atomic.Int64
	work := func() {
		for {
			j := int(next.Add(1)) - 1
			if j >= len(cold) {
				return
			}
			l.fillRoot(cold[j], l.chunks[cold[j]].Load())
		}
	}
	var wg sync.WaitGroup
	for range helpers {
		wg.Go(work)
	}
	work()
	wg.Wait()
}

func (l *cowList[E]) dropTop() {
	l.top = nil
	l.chunkRoots = l.chunkRoots[:0]
	l.topValid.Store(false)
}

func (l *cowList[E]) copyTop(src *cowList[E]) {
	l.chunkRoots = append(l.chunkRoots[:0], src.chunkRoots...)
	if n := len(src.top); n < cap(l.top) {
		clear(l.top[n:cap(l.top)])
	}
	l.top = slices.Grow(l.top[:0], len(src.top))[:len(src.top)]
	for i, tree := range src.top {
		if l.top[i] == nil {
			l.top[i] = new(merkle_tree.MerkleTree)
		}
		tree.CopyInto(l.top[i])
		first, _ := l.topSpan(i)
		l.top[i].SetComputeLeafFn(l.topLeafFn(first))
	}
	l.topRoot = src.topRoot
	l.topValid.Store(src.topValid.Load())
}

func progressiveSegmentStart(k int) int { return (1<<(2*k) - 1) / 3 }

// topSpan returns the first chunk covered by top tree i and its capacity in chunks.
// A binary list has one tree over all chunks. A progressive list has one tree
// per segment k >= headSegs; the earlier segments live in chunk 0's head.
func (l *cowList[E]) topSpan(i int) (first, capacity int) {
	h := l.layout.h
	if !l.layout.progressive() {
		return 0, 1 << (int(merkle_tree.GetDepth(l.layout.limitLeaves)) - h)
	}
	k := i + l.layout.headSegs()
	return (progressiveSegmentStart(k) + l.layout.shift) >> h, (1 << (2 * k)) >> h
}

func (l *cowList[E]) topCount() int {
	switch {
	case l.l == 0:
		return 0
	case !l.layout.progressive():
		return 1
	}
	count := 0
	for k := l.layout.headSegs(); progressiveSegmentStart(k) < l.l; k++ {
		count++
	}
	return count
}

func (l *cowList[E]) topLeafFn(first int) func(int, []byte) {
	return func(idx int, out []byte) {
		copy(out, l.chunkRoots[(first+idx)*32:(first+idx+1)*32])
	}
}

func (l *cowList[E]) growTop(n, oldN int) {
	count := l.topCount()
	for len(l.top) < count {
		l.top = append(l.top, nil)
	}
	for i := range count {
		first, capacity := l.topSpan(i)
		have := min(max(oldN-first, 0), capacity)
		want := min(n-first, capacity)
		tree := l.top[i]
		if tree == nil {
			limit := uint64(capacity)
			tree = new(merkle_tree.MerkleTree)
			tree.Initialize(want, merkle_tree.OptimalMaxTreeCacheDepth, l.topLeafFn(first), &limit)
			tree.SetBaseLevel(l.layout.h)
			l.top[i] = tree
			continue
		}
		for j := have; j < want; j++ {
			tree.AppendLeaf()
		}
	}
}

func (l *cowList[E]) markTopLeaf(ci int) {
	i := 0
	if l.layout.progressive() {
		if ci == 0 {
			return
		}
		first := ci<<l.layout.h - l.layout.shift
		i = (bits.Len(uint(3*first+1))-1)/2 - l.layout.headSegs()
	}
	first, _ := l.topSpan(i)
	l.top[i].MarkLeafAsDirty(ci - first)
}

// syncRoot records the chunk's current root and marks its top leaf dirty when
// the root differs from the cached one. Comparing roots, not validity flags,
// is what keeps a list correct when a sibling filled a shared chunk's root.
func (l *cowList[E]) syncRoot(ci, oldN int, root *[32]byte) {
	cached := l.chunkRoots[ci*32 : (ci+1)*32]
	if ci < oldN && bytes.Equal(cached, root[:]) {
		return
	}
	copy(cached, root[:])
	if ci < oldN {
		l.markTopLeaf(ci)
	}
}

func (l *cowList[E]) refreshTop() {
	n, oldN := len(l.chunks), len(l.chunkRoots)/32
	l.chunkRoots = slices.Grow(l.chunkRoots, n*32-len(l.chunkRoots))[:n*32]
	l.growTop(n, oldN)
	var cold []int
	for ci := range n {
		if ch := l.chunks[ci].Load(); ch.rootValid.Load() {
			l.syncRoot(ci, oldN, &ch.root)
		} else {
			cold = append(cold, ci)
		}
	}
	l.fillCold(cold)
	for _, ci := range cold {
		l.syncRoot(ci, oldN, &l.chunks[ci].Load().root)
	}
}

func (l *cowList[E]) coreRoot() [32]byte {
	l.hashMu.Lock()
	defer l.hashMu.Unlock()
	if l.topValid.Load() {
		return l.topRoot
	}
	l.refreshTop()
	var core [32]byte
	switch {
	case l.layout.progressive():
		core = l.progressiveCore()
	case l.l == 0:
		core = merkle_tree.ZeroHashes[merkle_tree.GetDepth(l.layout.limitLeaves)]
	default:
		core = l.top[0].ComputeRoot()
	}
	l.topRoot = core
	l.topValid.Store(true)
	return core
}

func (l *cowList[E]) progressiveCore() [32]byte {
	segments := make([][32]byte, 0, 24)
	start, capacity := 0, 1
	for k := 0; start < l.l; k++ {
		if k < l.layout.headSegs() {
			segments = append(segments, l.chunks[0].Load().head[k])
		} else {
			segments = append(segments, l.top[k-l.layout.headSegs()].ComputeRoot())
		}
		start += capacity
		capacity *= 4
	}
	var root [32]byte
	for _, segment := range slices.Backward(segments) {
		root = crypto.Sha256(segment[:], root[:])
	}
	return root
}
