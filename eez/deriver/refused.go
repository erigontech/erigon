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

package deriver

import (
	"sync"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/systemtx"
	"github.com/erigontech/erigon/execution/types"
)

// RefusedBlocks is how many blocks above the last height a fork choice
// dropped the cross-chain transactions of the dropped blocks stay refused:
// back in the pool, they would run without their L1 calls loaded.
const RefusedBlocks = 64

// Refusals holds the cross-chain user transactions of dropped blocks, each
// until the head passes its window.
type Refusals struct {
	mu    sync.Mutex
	until map[common.Hash]uint64
	// head is the chain's, set by each fork choice.
	head uint64
}

// NewRefusals returns an empty set.
func NewRefusals() *Refusals { return &Refusals{until: map[common.Hash]uint64{}} }

// Refuse refuses hashes until the head passes last, the highest height
// dropped, by RefusedBlocks; a later refusal never shortens a window.
func (r *Refusals) Refuse(hashes []common.Hash, last uint64) { r.refuse(hashes, last) }

// refuse is Refuse; withdraw takes the refusal back, leaving the windows
// other refusals set.
func (r *Refusals) refuse(hashes []common.Hash, last uint64) (withdraw func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	until, replaced := last+RefusedBlocks, map[common.Hash]uint64{}
	for _, h := range hashes {
		if was := r.until[h]; was < until {
			r.until[h], replaced[h] = until, was
		}
	}
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		for h, was := range replaced {
			switch {
			case r.until[h] != until:
			case was == 0:
				delete(r.until, h)
			default:
				r.until[h] = was
			}
		}
	}
}

// Advance moves the head Refused answers on, dropping the windows it closed.
func (r *Refusals) Advance(head uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.head = head
	for h, until := range r.until {
		if until <= head {
			delete(r.until, h)
		}
	}
}

// Refuses reports whether hash is refused in a block on head.
func (r *Refusals) Refuses(hash common.Hash, head uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	until, ok := r.until[hash]
	return ok && until > head
}

// Refused reports whether hash is refused in a block on the chain's head.
func (r *Refusals) Refused(hash common.Hash) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	until, ok := r.until[hash]
	return ok && until > r.head
}

// CrossChainUserTxs returns the hashes of the user transactions of txs, a
// block's, that run right after a table load: their L1 calls are loaded
// for them alone.
func CrossChainUserTxs(txs []types.Transaction) []common.Hash {
	var out []common.Hash
	for i := 1; i < len(txs); i++ {
		if !systemtx.IsSystem(txs[i]) && systemtx.Loads(txs[i-1]) {
			out = append(out, txs[i].Hash())
		}
	}
	return out
}
