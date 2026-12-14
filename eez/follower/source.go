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

package follower

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// BlockSource serves blocks by hash from one peer, such as the sequencer a
// composer process follows.
type BlockSource interface {
	// Blocks returns up to count blocks from from down through parent
	// hashes, newest first, fewer where the source's chain ends.
	Blocks(ctx context.Context, from common.Hash, count uint64) ([]*types.Block, error)
	// Peers returns 1 while the source is reachable, else 0.
	Peers() uint64
}

// sourceBatch is the most blocks one request to a source asks for.
const sourceBatch = 64

// SourceChain is the local chain a SourceFetcher inserts into.
type SourceChain interface {
	Head(ctx context.Context) (*types.Header, error)
	HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error)
	Insert(ctx context.Context, blocks []*types.Block) error
}

// SourceFetcher is the BlockFetcher of one block source.
type SourceFetcher struct {
	src   BlockSource
	chain SourceChain
}

var _ BlockFetcher = (*SourceFetcher)(nil)

// NewSourceFetcher returns the fetcher of blocks from src into chain.
func NewSourceFetcher(src BlockSource, chain SourceChain) *SourceFetcher {
	return &SourceFetcher{src: src, chain: chain}
}

// Peers returns the source's.
func (f *SourceFetcher) Peers() uint64 { return f.src.Peers() }

// Fetch inserts into the local chain the blocks up to hash that it does not
// store, oldest first, and returns the header of hash. It moves no fork
// choice. opts.Limit refuses a target more than Limit blocks above the local
// head and a chain of more than Limit missing blocks, inserting none.
func (f *SourceFetcher) Fetch(ctx context.Context, hash common.Hash, opts FetchOptions) (*types.Header, error) {
	if h, err := f.chain.HeaderByHash(ctx, hash); err != nil || h != nil {
		return h, err
	}
	var head uint64
	if opts.Limit > 0 {
		h, err := f.chain.Head(ctx)
		if err != nil {
			return nil, err
		}
		head = h.Number.Uint64()
	}
	batch := cmp.Or(opts.Batch, sourceBatch)
	// Newest first, down to the first block whose parent is local.
	var missing []*types.Block
	for from := hash; ; {
		blocks, err := f.blocks(ctx, from, min(batch, sourceBatch), opts)
		if err != nil {
			return nil, fmt.Errorf("fetch %x: %w", hash, err)
		}
		if len(blocks) == 0 {
			return nil, fmt.Errorf("fetch %x: %w: the source serves no block %x", hash, ErrNoPeers, from)
		}
		if opts.Limit > 0 && len(missing) == 0 && blocks[0].NumberU64() > head+opts.Limit {
			return nil, fmt.Errorf("fetch %x: %w: block %d is more than %d above the head %d", hash, execp2p.ErrChainLengthExceedsLimit, blocks[0].NumberU64(), opts.Limit, head)
		}
		for _, b := range blocks {
			if missing = append(missing, b); opts.Limit > 0 && uint64(len(missing)) > opts.Limit {
				return nil, fmt.Errorf("fetch %x: %w: more than %d missing blocks", hash, execp2p.ErrChainLengthExceedsLimit, opts.Limit)
			}
			parent, err := f.chain.HeaderByHash(ctx, b.ParentHash())
			if err != nil {
				return nil, err
			}
			if parent != nil {
				return f.insert(ctx, missing, batch, opts)
			}
		}
		from = blocks[len(blocks)-1].ParentHash()
	}
}

// blocks reads count blocks from from down, within opts' request timeout.
func (f *SourceFetcher) blocks(ctx context.Context, from common.Hash, count uint64, opts FetchOptions) ([]*types.Block, error) {
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	return f.src.Blocks(ctx, from, count)
}

// insert inserts missing, newest first, oldest first in batches, and returns
// the newest's header.
func (f *SourceFetcher) insert(ctx context.Context, missing []*types.Block, batch uint64, opts FetchOptions) (*types.Header, error) {
	slices.Reverse(missing)
	for chunk := range slices.Chunk(missing, int(batch)) {
		if err := f.chain.Insert(ctx, chunk); err != nil {
			return nil, fmt.Errorf("insert fetched blocks %d..%d: %w", chunk[0].NumberU64(), chunk[len(chunk)-1].NumberU64(), err)
		}
		if opts.Inserted != nil {
			if err := opts.Inserted(ctx, chunk); err != nil {
				return nil, err
			}
		}
	}
	return missing[len(missing)-1].Header(), nil
}
