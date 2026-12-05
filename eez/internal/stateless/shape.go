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
package stateless

import (
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// ErrWitnessShape reports a witness whose trie lies deeper than keys reach,
// or decodes into more nodes than the witness repeats identical subtrees.
var ErrWitnessShape = errors.New("witness trie shape")

const (
	// maxDepth is the nibbles of an account key and a storage key.
	maxDepth = 4 * length.Hash
	// maxReferences bounds the nodes the trie decodes into per witness node.
	// The decoder copies a node at each reference to it, and a witness
	// repeats one only for identical subtrees, such as equal storage tries.
	maxReferences = 16
)

// checkShape refuses the witness byHash, by node hash, whose trie at root
// lies deeper than maxDepth or decodes into more than maxReferences nodes per
// witness node, before decoding builds it.
func checkShape(byHash map[common.Hash][]byte, root common.Hash) error {
	c := shapeCheck{byHash: byHash, limit: maxReferences * len(byHash), known: map[shapeKey]shape{}}
	s, err := c.ref(root, false, 0)
	if err == nil && s.nodes > c.limit {
		err = fmt.Errorf("%w: decodes into over %d nodes", ErrWitnessShape, c.limit)
	}
	return err
}

type shapeKey struct {
	hash    common.Hash
	storage bool
}

// shape is what a node decodes into: its nodes, at most limit+1, and the
// nibbles of its longest path.
type shape struct{ nodes, depth int }

type shapeCheck struct {
	byHash map[common.Hash][]byte
	limit  int
	known  map[shapeKey]shape
}

// ref is the shape of the node hash refers to, at depth nibbles from the
// root; storage marks a storage trie, whose leaves hold no account.
func (c *shapeCheck) ref(hash common.Hash, storage bool, depth int) (shape, error) {
	enc, ok := c.byHash[hash]
	if !ok {
		return shape{nodes: 1}, nil
	}
	k := shapeKey{hash, storage}
	s, ok := c.known[k]
	if !ok {
		var err error
		if s, err = c.node(enc, storage, depth); err != nil {
			return shape{}, err
		}
		c.known[k] = s
	}
	if depth+s.depth > maxDepth {
		return shape{}, fmt.Errorf("%w: a path deeper than %d nibbles", ErrWitnessShape, maxDepth)
	}
	return s, nil
}

// node is the shape of the encoded node enc. One the decoder cannot read
// counts as itself: the decoder reports it.
func (c *shapeCheck) node(enc []byte, storage bool, depth int) (shape, error) {
	if depth > maxDepth {
		return shape{}, fmt.Errorf("%w: a path deeper than %d nibbles", ErrWitnessShape, maxDepth)
	}
	elems, _, err := rlp.SplitList(enc)
	if err != nil {
		return shape{nodes: 1}, nil
	}
	switch n, _ := rlp.CountValues(elems); n {
	case 2:
		key, rest, err := rlp.SplitString(elems)
		if err != nil {
			return shape{nodes: 1}, nil
		}
		if len(key) == 0 {
			return shape{}, fmt.Errorf("%w: a short node without a key", ErrWitnessShape)
		}
		// Compact encoding: the flag nibble marks a leaf and an odd length.
		nibbles := 2 * (len(key) - 1)
		if key[0]&0x10 != 0 {
			nibbles++
		}
		var below shape
		if key[0]&0x20 == 0 {
			if below, _, err = c.child(rest, storage, depth+nibbles); err != nil {
				return shape{}, err
			}
		} else if !storage {
			val, _, err := rlp.SplitString(rest)
			var acc accounts.Account
			if err == nil && acc.DecodeForHashing(val) == nil && acc.Root != empty.RootHash && acc.Root != (common.Hash{}) {
				if below, err = c.ref(acc.Root, true, depth+nibbles); err != nil {
					return shape{}, err
				}
			}
		}
		return shape{nodes: min(1+below.nodes, c.limit+1), depth: nibbles + below.depth}, nil
	case 17:
		s := shape{nodes: 1}
		for range 16 {
			var below shape
			if below, elems, err = c.child(elems, storage, depth+1); err != nil {
				return shape{}, err
			}
			s.nodes = min(s.nodes+below.nodes, c.limit+1)
			s.depth = max(s.depth, 1+below.depth)
		}
		return s, nil
	}
	return shape{nodes: 1}, nil
}

// child is the shape of the child reference at the start of buf, embedded or
// by hash, and the rest of buf.
func (c *shapeCheck) child(buf []byte, storage bool, depth int) (shape, []byte, error) {
	kind, val, rest, err := rlp.Split(buf)
	switch {
	case err != nil:
		return shape{}, nil, nil
	case kind == rlp.List:
		s, err := c.node(buf[:len(buf)-len(rest)], storage, depth)
		return s, rest, err
	case len(val) == length.Hash:
		s, err := c.ref(common.BytesToHash(val), storage, depth)
		return s, rest, err
	}
	return shape{}, rest, nil
}
