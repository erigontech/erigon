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

package compose

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/follower"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// FetchChain is the local chain fetched blocks go into.
type FetchChain interface {
	// HeaderByHash returns the stored header with hash, nil for none.
	HeaderByHash(ctx context.Context, hash common.Hash) (*types.Header, error)
	// Insert stores blocks for a later fork choice to execute.
	Insert(ctx context.Context, blocks []*types.Block) error
}

// Fetcher is a composer process's follower.BlockFetcher: it fetches the
// blocks under the sequencer's signed heads from the sequencer, over
// Blocks.
type Fetcher struct {
	client *Client
	chain  FetchChain
}

var _ follower.BlockFetcher = (*Fetcher)(nil)

// NewFetcher returns the fetcher of blocks into chain through client.
func NewFetcher(client *Client, chain FetchChain) *Fetcher {
	return &Fetcher{client: client, chain: chain}
}

// Fetch inserts into the local chain the blocks up to hash it does not
// store, oldest first, and returns the header of hash. It moves no fork
// choice.
func (f *Fetcher) Fetch(ctx context.Context, hash common.Hash, opts follower.FetchOptions) (*types.Header, error) {
	if h, err := f.chain.HeaderByHash(ctx, hash); err != nil || h != nil {
		return h, err
	}
	// Newest first, down to the first block whose parent is local.
	var missing []*types.Block
	for from := hash; ; {
		blocks, err := f.blocks(ctx, from, opts)
		if err != nil {
			return nil, fmt.Errorf("fetch %x: %w", hash, err)
		}
		if len(blocks) == 0 {
			return nil, fmt.Errorf("fetch %x: the sequencer serves no canonical block %x", hash, from)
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
				return f.insert(ctx, missing, opts)
			}
		}
		from = blocks[len(blocks)-1].ParentHash()
	}
}

// blocks reads the blocks from from down, within opts' request timeout.
func (f *Fetcher) blocks(ctx context.Context, from common.Hash, opts follower.FetchOptions) ([]*types.Block, error) {
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	return f.client.Blocks(ctx, from, maxBlocksPerReply)
}

// insert inserts missing, newest first, oldest first in batches of opts,
// and returns the newest's header.
func (f *Fetcher) insert(ctx context.Context, missing []*types.Block, opts follower.FetchOptions) (*types.Header, error) {
	slices.Reverse(missing)
	for batch := range slices.Chunk(missing, int(cmp.Or(opts.Batch, maxBlocksPerReply))) {
		if err := f.chain.Insert(ctx, batch); err != nil {
			return nil, fmt.Errorf("insert fetched blocks %d..%d: %w", batch[0].NumberU64(), batch[len(batch)-1].NumberU64(), err)
		}
		if opts.Inserted != nil {
			if err := opts.Inserted(ctx, batch); err != nil {
				return nil, err
			}
		}
	}
	return missing[len(missing)-1].Header(), nil
}

// Peers counts the sequencer as the one peer while subscribed to it.
func (f *Fetcher) Peers() uint64 {
	if f.client.welcomed.Load() {
		return 1
	}
	return 0
}
