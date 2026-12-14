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

package follower_test

import (
	"context"
	"sync"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/follower"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// sourceChain stores headers by hash and records the batches inserted.
type sourceChain struct {
	mu       sync.Mutex
	head     *types.Header
	headers  map[common.Hash]*types.Header
	inserted [][]uint64
}

func (c *sourceChain) Head(context.Context) (*types.Header, error) { return c.head, nil }

func (c *sourceChain) HeaderByHash(_ context.Context, hash common.Hash) (*types.Header, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.headers[hash], nil
}

func (c *sourceChain) Insert(_ context.Context, blocks []*types.Block) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var numbers []uint64
	for _, b := range blocks {
		c.headers[b.Hash()] = b.Header()
		numbers = append(numbers, b.NumberU64())
	}
	c.inserted = append(c.inserted, numbers)
	return nil
}

// chainSource serves a chain by hash and records the counts asked for.
type chainSource struct {
	blocks map[common.Hash]*types.Block
	counts []uint64
}

func (s *chainSource) Blocks(_ context.Context, from common.Hash, count uint64) ([]*types.Block, error) {
	s.counts = append(s.counts, count)
	var out []*types.Block
	for b := s.blocks[from]; b != nil && uint64(len(out)) < count; b = s.blocks[b.ParentHash()] {
		out = append(out, b)
	}
	return out, nil
}

func (s *chainSource) Peers() uint64 { return 1 }

// TestSourceFetcher: the blocks under a head the chain does not store come
// from the source, oldest first, in batches of opts.Batch, each request
// asking for no more; a chain longer than the limit, or a target further
// above the head, is refused whole; a stored block needs no request.
func TestSourceFetcher(t *testing.T) {
	genesis := &types.Header{}
	src := &chainSource{blocks: map[common.Hash]*types.Block{}}
	var chain []*types.Block
	parent := genesis.Hash()
	for i := range 3 {
		b := types.NewBlock(&types.Header{Number: *uint256.NewInt(uint64(i + 1)), ParentHash: parent}, nil, nil, nil, nil, nil)
		src.blocks[b.Hash()] = b
		chain, parent = append(chain, b), b.Hash()
	}
	local := &sourceChain{head: genesis, headers: map[common.Hash]*types.Header{genesis.Hash(): genesis}}
	f := follower.NewSourceFetcher(src, local)
	require.Equal(t, uint64(1), f.Peers())

	_, err := f.Fetch(t.Context(), chain[2].Hash(), follower.FetchOptions{Limit: 2})
	require.ErrorIs(t, err, execp2p.ErrChainLengthExceedsLimit, "3 above the head")
	require.Empty(t, local.inserted)

	var reported int
	tip, err := f.Fetch(t.Context(), chain[2].Hash(), follower.FetchOptions{Batch: 2, Inserted: func(_ context.Context, blocks []*types.Block) error {
		reported += len(blocks)
		return nil
	}})
	require.NoError(t, err)
	require.Equal(t, chain[2].Hash(), tip.Hash())
	require.Equal(t, [][]uint64{{1, 2}, {3}}, local.inserted)
	require.Equal(t, 3, reported)
	require.Equal(t, []uint64{2, 2}, src.counts[1:], "no more than the batch")

	clear(src.blocks)
	tip, err = f.Fetch(t.Context(), chain[1].Hash(), follower.FetchOptions{})
	require.NoError(t, err)
	require.Equal(t, chain[1].Hash(), tip.Hash(), "stored")
	_, err = f.Fetch(t.Context(), common.Hash{0xba}, follower.FetchOptions{})
	require.ErrorIs(t, err, follower.ErrNoPeers, "a block the source does not serve")
}
