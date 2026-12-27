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

package v3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync/atomic"

	keccak "github.com/erigontech/fastkeccak"
	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
)

var (
	errNodeKey    = errors.New("commitment v3: invalid node key")
	errNodeRecord = errors.New("commitment v3: invalid node record")
	errNoWorker   = errors.New("commitment v3: no worker context available")
)

type graph struct {
	plane    byte
	addrHash []byte
}

func (g graph) loadRoot(ctx commitment.PatriciaContext) (*node, error) {
	root, err := unfold(ctx, nil, g.plane, g.addrHash)
	if err != nil {
		return nil, err
	}
	if root == nil {
		root = fork(nil)
		root.loaded = true
	}
	root.plane = g.plane
	if !root.isExtension() {
		return root, nil
	}
	nib := bits.TrailingZeros16(root.childMask)
	child, err := g.unfoldChild(ctx, root.path)
	if err != nil {
		return root, err
	}
	root.setChild(nib, child)
	return root, nil
}

func (g graph) unfoldChild(ctx commitment.PatriciaContext, path []byte) (*node, error) {
	child, err := unfold(ctx, path, g.plane, g.addrHash)
	if err != nil {
		return nil, err
	}
	if child == nil {
		return nil, fmt.Errorf("%w: missing child at depth %d", errNodeRecord, len(path))
	}
	if len(child.raw) == 0 {
		return nil, errNodeRecord
	}
	return child, nil
}

func rootExtensionChild(n *node) *node {
	if n == nil || !n.isExtension() {
		return nil
	}
	child := n.child(bits.TrailingZeros16(n.childMask))
	if child == nil || !bytes.Equal(child.path, n.path) {
		return nil
	}
	return child
}

func (g graph) ensurePath(ctx commitment.PatriciaContext, n *node, path []byte) error {
	if len(path) != 64 || !bytes.HasPrefix(path, n.path) {
		return fmt.Errorf("%w: node path %x", errNodeKey, n.path)
	}
	if len(n.path) >= 64 {
		return nil
	}
	nib := int(path[len(n.path)])
	bit := uint16(1) << nib
	if n.isExtension() {
		nib = bits.TrailingZeros16(n.childMask)
		if child := n.child(nib); child != nil && bytes.Equal(child.path, n.path) {
			return g.ensurePath(ctx, child, path)
		}
		if !n.hasChildHash(nib) {
			return errNodeRecord
		}
		child, err := g.unfoldChild(ctx, n.path)
		if err != nil {
			return err
		}
		n.setChild(nib, child)
		return g.ensurePath(ctx, child, path)
	}
	if n.childMask&bit == 0 || n.leafMask&bit != 0 {
		return nil
	}
	if child := n.child(nib); child != nil {
		if !bytes.HasPrefix(path, child.path) {
			return nil
		}
		return g.ensurePath(ctx, child, path)
	}
	if !n.hasChildHash(nib) {
		return errNodeRecord
	}
	childPath := n.childPath(nib, nil)
	if !bytes.HasPrefix(path, childPath) {
		return nil
	}
	child, err := g.unfoldChild(ctx, childPath)
	if err != nil {
		return err
	}
	n.setChild(nib, child)
	return g.ensurePath(ctx, child, path)
}

const (
	deltaChunk  = 1024
	encodeSlack = 96
)

type recordDelta = commitment.BranchDelta

type deltaParts [][]recordDelta

func (p *deltaParts) add(d recordDelta) {
	if bytes.Equal(d.Prev, d.Data) {
		return
	}
	n := len(*p)
	switch {
	case n == 0:
		// Most parts hold a single delta: allocate it together with the outer slice.
		first := new(struct {
			parts [1][]recordDelta
			delta [1]recordDelta
		})
		first.parts[0] = first.delta[:0]
		*p = first.parts[:]
	case len((*p)[n-1]) == deltaChunk:
		*p = append(*p, make([]recordDelta, 0, deltaChunk))
	}
	last := &(*p)[len(*p)-1]
	*last = append(*last, d)
}

func applyDeltas(parts deltaParts, putBranch func(key, data, prev []byte) error, applied func(recordDelta)) error {
	for _, part := range parts {
		for _, delta := range part {
			if err := putBranch(delta.Key, delta.Data, delta.Prev); err != nil {
				return err
			}
			if applied != nil {
				applied(delta)
			}
		}
	}
	return nil
}

type foldItem struct {
	n, parent *node
	nib       int // of n in parent
	depth     int // edges between n and the top of the walk
}

// foldBatch is the most nodes of one level that materialize hashes together.
const foldBatch = 16

// materialize folds the subtree of n, deepest level first: nodes of one level do not depend on each other, so
// their branches are hashed in one keccak.SumMany256 call. A node is linked to its parent only together with its
// delta, so a walk that stopped on an error can be started again.
func (g graph) materialize(runCtx context.Context, ctx brancher, n, root *node, acc *deltaParts) ([32]byte, error) {
	var itemsBuf [32]foldItem
	items := append(itemsBuf[:0], foldItem{n: n})
	for i := 0; i < len(items); i++ {
		it := items[i]
		g.dropDead(it.n, it.n.dead, acc)
		it.n.dead = nil
		for m := it.n.childMask &^ it.n.leafMask; m != 0; m &= m - 1 {
			nib := bits.TrailingZeros16(m)
			if child := it.n.child(nib); child != nil {
				items = append(items, foldItem{n: child, parent: it.n, nib: nib, depth: it.depth + 1})
			} else if !it.n.hasChildHash(nib) {
				return [32]byte{}, errNodeRecord
			}
		}
	}
	for end := len(items); end > 1; {
		start := end - 1
		for start > 1 && end-start < foldBatch && items[start-1].depth == items[end-1].depth {
			start--
		}
		if err := g.foldLevel(runCtx, ctx, items[start:end], root, acc); err != nil {
			return [32]byte{}, err
		}
		end = start
	}
	depth := len(n.path)
	if n == root {
		depth = 0
	}
	hash, err := fold(n, depth)
	if err != nil {
		return [32]byte{}, err
	}
	return hash, g.addRecord(runCtx, ctx, n, root, acc)
}

// foldLevel folds up to foldBatch nodes of one level and links their hashes to their parents.
func (g graph) foldLevel(runCtx context.Context, ctx brancher, items []foldItem, root *node, acc *deltaParts) error {
	var hashes [foldBatch][32]byte
	if len(items) < 3 { // too few to fill the lanes
		for i, it := range items {
			hash, err := fold(it.n, len(it.n.path))
			if err != nil {
				return err
			}
			hashes[i] = hash
		}
	} else {
		var encBuf [foldBatch * refScratch]byte
		var msgs [foldBatch][]byte
		enc := encBuf[:0]
		for i, it := range items {
			start := len(enc)
			var err error
			if enc, err = appendBranchNode(enc, it.n); err != nil {
				return err
			}
			msgs[i] = enc[start:]
		}
		keccak.SumMany256(msgs[:len(items)], hashes[:])
	}
	for i, it := range items {
		if err := g.addRecord(runCtx, ctx, it.n, root, acc); err != nil {
			return err
		}
		it.parent.setStoredChild(it.nib, hashes[i][:], g.childExt(it.parent, it.n, root))
	}
	return nil
}

func (g graph) addRecord(runCtx context.Context, ctx brancher, n, root *node, acc *deltaParts) error {
	path := n.path
	if n == root {
		path = nil
	}
	key := NodeKey(g.plane, g.addrHash, path, nil)
	prev := n.raw
	if !n.loaded {
		if err := runCtx.Err(); err != nil {
			return err
		}
		var err error
		if prev, _, err = branchOwned(ctx, key); err != nil {
			return err
		}
	}
	data := encodeRecord(n, len(path), make([]byte, 0, len(prev)+encodeSlack))
	if prev == nil {
		prev = []byte{}
	}
	acc.add(recordDelta{Key: key, Data: data, Prev: prev})
	return nil
}

func (g graph) dropDead(holder *node, dead []*node, acc *deltaParts) {
	for _, d := range dead {
		if len(d.raw) != 0 && !hasNodeAt(holder, d.path) {
			acc.add(recordDelta{Key: NodeKey(g.plane, g.addrHash, d.path, nil), Data: []byte{}, Prev: d.raw})
		}
		g.dropDead(holder, d.dead, acc)
	}
}

func hasNodeAt(n *node, path []byte) bool {
	if child := rootExtensionChild(n); child != nil {
		n = child
	}
	for len(n.path) < len(path) && bytes.HasPrefix(path, n.path) {
		if n = n.child(int(path[len(n.path)])); n == nil {
			return false
		}
	}
	return bytes.Equal(n.path, path)
}

func (g graph) childExt(n, child, root *node) []byte {
	if n == root && len(n.path) != 0 && bytes.Equal(child.path, n.path) {
		return nil
	}
	return child.path[len(n.path)+1:]
}

type foldPlan struct {
	ctx       context.Context
	factory   commitment.TrieContextFactory
	workers   int
	fanOutMin int
}

func (p foldPlan) parallel() bool {
	return p.factory != nil && p.workers > 1
}

type foldWorker struct {
	ctx     context.Context
	factory commitment.TrieContextFactory
	reader  commitment.PatriciaContext
	cleanup func()
}

func (w *foldWorker) acquire() commitment.PatriciaContext {
	if w.reader == nil {
		w.reader, w.cleanup = w.factory(kv.WithNonBlockingAcquire(w.ctx))
		if w.reader == nil {
			w.close()
		}
	}
	return w.reader
}

func (w *foldWorker) close() {
	if w.cleanup != nil {
		w.cleanup()
	}
	w.reader, w.cleanup = nil, nil
}

func (w *foldWorker) Branch(key []byte) ([]byte, kv.Step, error) {
	return w.BranchOwned(key)
}

func (w *foldWorker) BranchOwned(key []byte) ([]byte, kv.Step, error) {
	reader := w.acquire()
	if reader == nil {
		return nil, 0, errNoWorker
	}
	return branchOwned(reader, key)
}

func (p foldPlan) run(caller commitment.PatriciaContext, nibs []int, fn func(commitment.PatriciaContext, int, int) error) error {
	eg, egCtx := errgroup.WithContext(p.ctx)
	var next atomic.Int32
	var left [16]bool
	for range min(p.workers, len(nibs)) {
		eg.Go(func() error {
			worker := foldWorker{ctx: egCtx, factory: p.factory}
			defer worker.close()
			for {
				k := int(next.Add(1)) - 1
				if k >= len(nibs) {
					return nil
				}
				if err := egCtx.Err(); err != nil {
					return err
				}
				workerCtx := worker.acquire()
				if workerCtx == nil {
					left[k] = true
					continue
				}
				if err := fn(workerCtx, k, nibs[k]); err != nil {
					return err
				}
			}
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	for k, nib := range nibs {
		if !left[k] {
			continue
		}
		if err := p.ctx.Err(); err != nil {
			return err
		}
		if err := fn(caller, k, nib); err != nil {
			return err
		}
	}
	return nil
}

func (g graph) materializeRootChildren(runCtx context.Context, ctx commitment.PatriciaContext, root *node, plan foldPlan) ([]deltaParts, error) {
	nibs := make([]int, 0, 16)
	for nib := range 16 {
		if root.child(nib) != nil {
			nibs = append(nibs, nib)
		}
	}
	if len(nibs) < 2 {
		return nil, nil
	}

	accs := make([]deltaParts, len(nibs))
	hashes := make([][32]byte, len(nibs))
	err := plan.run(ctx, nibs, func(workerCtx commitment.PatriciaContext, k, nib int) error {
		hash, err := g.materialize(runCtx, workerCtx, root.child(nib), root, &accs[k])
		hashes[k] = hash
		return err
	})
	if err != nil {
		return nil, err
	}
	for k, nib := range nibs {
		root.setStoredChild(nib, hashes[k][:], g.childExt(root, root.child(nib), root))
	}
	return accs, nil
}

func (g graph) persistGraph(runCtx context.Context, ctx commitment.PatriciaContext, root *node, plan foldPlan) (deltaParts, [32]byte, error) {
	if err := promoteRootExtension(root); err != nil {
		return nil, [32]byte{}, err
	}
	var acc deltaParts
	g.dropDead(root, root.dead, &acc)
	root.dead = nil
	var accs []deltaParts
	if plan.parallel() && len(root.path) == 0 {
		var err error
		if accs, err = g.materializeRootChildren(runCtx, ctx, root, plan); err != nil {
			return nil, [32]byte{}, err
		}
	}
	hash, err := g.materialize(runCtx, ctx, root, root, &acc)
	if err != nil {
		return nil, [32]byte{}, err
	}
	return append(slices.Concat(accs...), acc...), hash, nil
}
