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

package execmodule

import (
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/types"
)

// recentBodies keeps the bodies of recently inserted blocks: ids that follow the parent are shared by siblings, so only
// one sibling's transactions are in kv.EthTx and another's must be put back before it is executed or made canonical.
// The module semaphore guards it.
type recentBodies struct {
	byHash   map[common.Hash]recentBody
	byNumber map[uint64][]common.Hash
	// contested is the lowest height whose rows an insertion may have taken from the canonical block, or 0.
	contested uint64
}

type recentBody struct {
	header *types.Header
	body   *types.RawBody
}

const recentBodiesKept = 32

func (r *recentBodies) add(header *types.Header, body *types.RawBody) {
	hash, number := header.Hash(), header.Number.Uint64()
	if _, known := r.byHash[hash]; known {
		return
	}
	if r.byHash == nil {
		r.byHash = make(map[common.Hash]recentBody)
		r.byNumber = make(map[uint64][]common.Hash)
	}
	if len(r.byNumber[number]) > 0 && (r.contested == 0 || number < r.contested) {
		r.contested = number
	}
	r.byHash[hash] = recentBody{header: header, body: body}
	r.byNumber[number] = append(r.byNumber[number], hash)
	for n, hashes := range r.byNumber {
		if n+recentBodiesKept >= number {
			continue
		}
		for _, h := range hashes {
			delete(r.byHash, h)
		}
		delete(r.byNumber, n)
	}
}

// restore puts a known block's transactions back at its ids.
func (r *recentBodies) restore(tx kv.RwTx, hash common.Hash) error {
	b, ok := r.byHash[hash]
	if !ok {
		return nil
	}
	number := b.header.Number.Uint64()
	base, ok, err := txnBaseAfter(tx, b.header.ParentHash, number)
	if err != nil || !ok {
		return err
	}
	if err := writePreExecBody(tx, hash, number, b.body, base); err != nil {
		return fmt.Errorf("restore transactions of block %d %x: %w", number, hash, err)
	}
	return nil
}

// restoreFork restores hash and its known ancestors down to the canonical one, oldest first.
func (r *recentBodies) restoreFork(tx kv.RwTx, hash common.Hash) error {
	var fork []common.Hash
	for b, ok := r.byHash[hash]; ok; b, ok = r.byHash[hash] {
		canonical, err := rawdb.ReadCanonicalHash(tx, b.header.Number.Uint64())
		if err != nil {
			return err
		}
		if canonical == hash && len(fork) > 0 {
			break
		}
		fork = append(fork, hash)
		hash = b.header.ParentHash
	}
	for i := len(fork) - 1; i >= 0; i-- {
		if err := r.restore(tx, fork[i]); err != nil {
			return err
		}
	}
	return nil
}

// restoreCanonical restores the canonical blocks from from up to head.
func (r *recentBodies) restoreCanonical(tx kv.RwTx, from, head uint64) error {
	for number := from; number <= head; number++ {
		canonical, err := rawdb.ReadCanonicalHash(tx, number)
		if err != nil {
			return err
		}
		if err := r.restore(tx, canonical); err != nil {
			return err
		}
	}
	return nil
}
