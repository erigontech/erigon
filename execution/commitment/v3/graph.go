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
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
)

var (
	errNodeKey    = errors.New("commitment v3: invalid node key")
	errNodeRecord = errors.New("commitment v3: invalid node record")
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

const deltaChunk = 1024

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

// recordBuf holds the keys and data of one worker's deltas at exact length; scratch is reused to encode them.
type recordBuf struct {
	arena   common.Arena
	scratch []byte
}

// deltaAcc collects deltas. Its buf is created on first use unless a worker shares one across its tasks.
type deltaAcc struct {
	parts deltaParts
	buf   *recordBuf
}

func (a *deltaAcc) records() *recordBuf {
	if a.buf == nil {
		a.buf = new(recordBuf)
	}
	return a.buf
}

// nodeKey returns the node's key in the arena.
func (a *deltaAcc) nodeKey(g graph, path []byte) []byte {
	b := a.records()
	b.scratch = NodeKey(g.plane, g.addrHash, path, b.scratch[:0])
	return b.arena.Intern(b.scratch)
}

func (a *deltaAcc) add(key, data, prev []byte) {
	if bytes.Equal(prev, data) {
		return
	}
	if len(data) != 0 {
		data = a.records().arena.Intern(data)
	}
	a.parts.add(recordDelta{Key: key, Data: data, Prev: prev})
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

func (g graph) materialize(runCtx context.Context, ctx commitment.PatriciaContext, n, root *node, acc *deltaAcc) ([32]byte, error) {
	g.dropDead(n, n.dead, acc)
	n.dead = nil
	for m := n.childMask &^ n.leafMask; m != 0; m &= m - 1 {
		nib := bits.TrailingZeros16(m)
		child := n.child(nib)
		if child == nil {
			if !n.hasChildHash(nib) {
				return [32]byte{}, errNodeRecord
			}
			continue
		}
		childHash, err := g.materialize(runCtx, ctx, child, root, acc)
		if err != nil {
			return [32]byte{}, err
		}
		n.setStoredChild(nib, childHash[:], g.childExt(n, child, root))
	}
	path := n.path
	depth := len(path)
	if n == root {
		path = nil
		depth = 0
	}
	hash, err := fold(n, depth)
	if err != nil {
		return [32]byte{}, err
	}
	key := acc.nodeKey(g, path)
	prev := n.raw
	if !n.loaded {
		if err := runCtx.Err(); err != nil {
			return [32]byte{}, err
		}
		if prev, _, err = branchOwned(ctx, key); err != nil {
			return [32]byte{}, err
		}
	}
	b := acc.records()
	b.scratch = encodeRecord(n, depth, b.scratch[:0])
	if prev == nil {
		prev = []byte{}
	}
	acc.add(key, b.scratch, prev)
	return hash, nil
}

func (g graph) dropDead(holder *node, dead []*node, acc *deltaAcc) {
	for _, d := range dead {
		if len(d.raw) != 0 && !hasNodeAt(holder, d.path) {
			acc.add(acc.nodeKey(g, d.path), []byte{}, d.raw)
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
	ctx        context.Context
	factory    commitment.TrieContextFactory
	workers    int
	fanOutMin  int
	tryAcquire bool
	records    *recordBuf // shared by the tasks of one worker; nil gives each persistGraph its own
}

func (p foldPlan) parallel() bool {
	return p.factory != nil && p.workers > 1
}

func (p foldPlan) run(caller commitment.PatriciaContext, nibs []int, fn func(commitment.PatriciaContext, int, int) error) error {
	return p.runEach(caller, len(nibs), func(k int) int { return nibs[k] }, fn)
}

func (p foldPlan) runEach(caller commitment.PatriciaContext, n int, nibAt func(k int) int, fn func(commitment.PatriciaContext, int, int) error) error {
	eg, egCtx := errgroup.WithContext(p.ctx)
	eg.SetLimit(min(p.workers, n))
	acquireCtx := egCtx
	if p.tryAcquire {
		acquireCtx = kv.WithNonBlockingAcquire(egCtx)
	}
	var mu sync.Mutex
	var left [][2]int
	for k := range n {
		nib := nibAt(k)
		if nib < 0 {
			break
		}
		eg.Go(func() error {
			workerCtx, cleanup := p.factory(acquireCtx)
			if cleanup != nil {
				defer cleanup()
			}
			if workerCtx == nil {
				if !p.tryAcquire {
					return errNodeRecord
				}
				mu.Lock()
				left = append(left, [2]int{k, nib})
				mu.Unlock()
				return nil
			}
			return fn(workerCtx, k, nib)
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	slices.SortFunc(left, func(a, b [2]int) int { return a[0] - b[0] })
	for _, kn := range left {
		if err := fn(caller, kn[0], kn[1]); err != nil {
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

	accs := make([]deltaAcc, len(nibs))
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
	parts := make([]deltaParts, len(accs))
	for k := range accs {
		parts[k] = accs[k].parts
	}
	return parts, nil
}

func (g graph) persistGraph(runCtx context.Context, ctx commitment.PatriciaContext, root *node, plan foldPlan) (deltaParts, [32]byte, error) {
	if err := promoteRootExtension(root); err != nil {
		return nil, [32]byte{}, err
	}
	acc := deltaAcc{buf: plan.records}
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
	return append(slices.Concat(accs...), acc.parts...), hash, nil
}
