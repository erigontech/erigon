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
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/eez/follower"
	execp2p "github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// localChain stores headers by hash, the zero hash's included, and records
// the batches inserted.
type localChain struct {
	mu       sync.Mutex
	headers  map[common.Hash]*types.Header
	inserted [][]uint64
}

func (c *localChain) HeaderByHash(_ context.Context, hash common.Hash) (*types.Header, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.headers[hash], nil
}

func (c *localChain) Insert(_ context.Context, blocks []*types.Block) error {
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

// TestFetcher: the blocks under a head the chain does not store come from
// the sequencer, oldest first, in batches; a chain longer than the limit is
// refused whole; a stored block needs no request. The sequencer is the one
// peer while subscribed.
func TestFetcher(t *testing.T) {
	h := signedHarness(t)
	chain := sealedChain(common.Hash{}, 3)
	for _, b := range chain {
		h.blocks[b.Hash()] = b
	}
	h.heads.sign(chain[0])
	f := follow(t, h, testConfig, testSequencer)
	receive(t, f.heads)
	local := &localChain{headers: map[common.Hash]*types.Header{{}: {}}}
	fetcher := NewFetcher(f.client, local)
	require.Equal(t, uint64(1), fetcher.Peers())

	_, err := fetcher.Fetch(t.Context(), chain[2].Hash(), follower.FetchOptions{Limit: 2})
	require.ErrorIs(t, err, execp2p.ErrChainLengthExceedsLimit)
	require.Empty(t, local.inserted)

	var reported int
	tip, err := fetcher.Fetch(t.Context(), chain[2].Hash(), follower.FetchOptions{Batch: 2, Inserted: func(_ context.Context, blocks []*types.Block) error {
		reported += len(blocks)
		return nil
	}})
	require.NoError(t, err)
	require.Equal(t, chain[2].Hash(), tip.Hash())
	require.Equal(t, [][]uint64{{1, 2}, {3}}, local.inserted)
	require.Equal(t, 3, reported)

	clear(h.blocks)
	tip, err = fetcher.Fetch(t.Context(), chain[1].Hash(), follower.FetchOptions{})
	require.NoError(t, err)
	require.Equal(t, chain[1].Hash(), tip.Hash(), "stored")
}
