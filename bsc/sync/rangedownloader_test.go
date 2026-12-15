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

package bscsync

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
)

// makeChain returns blocks [0, n], forking from base at block len(base) with extra
// as header Extra, so a fork has different hashes from the same height on.
func makeChain(base []*types.Block, n int, extra string) []*types.Block {
	chain := slices.Clone(base)
	for i := len(chain); i <= n; i++ {
		h := &types.Header{Number: *uint256.NewInt(uint64(i)), Difficulty: *uint256.NewInt(1), Extra: []byte(extra)}
		if i > 0 {
			h.ParentHash = chain[i-1].Hash()
		}
		chain = append(chain, types.NewBlock(h, nil, nil, nil, nil, nil))
	}
	return chain
}

type fakeRangeService struct {
	peers     []*p2p.PeerId
	chains    map[p2p.PeerId][]*types.Block
	penalized []*p2p.PeerId
}

func (s *fakeRangeService) ListPeersMayHaveBlockNum(uint64) []*p2p.PeerId {
	var out []*p2p.PeerId
	for _, p := range s.peers {
		if !slices.Contains(s.penalized, p) {
			out = append(out, p)
		}
	}
	return out
}

func (s *fakeRangeService) FetchHeaders(_ context.Context, start, end uint64, peerId *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	chain := s.chains[*peerId]
	end = min(end, uint64(len(chain)))
	headers := make([]*types.Header, 0, end-start)
	for _, b := range chain[start:end] {
		headers = append(headers, b.Header())
	}
	return p2p.FetcherResponse[[]*types.Header]{Data: headers}, nil
}

func (s *fakeRangeService) FetchBodies(_ context.Context, headers []*types.Header, peerId *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error) {
	chain := s.chains[*peerId]
	bodies := make([]*types.Body, len(headers))
	for i, h := range headers {
		bodies[i] = chain[h.Number.Uint64()].Body()
	}
	return p2p.FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

func (s *fakeRangeService) Penalize(_ context.Context, peerId *p2p.PeerId) error {
	s.penalized = append(s.penalized, peerId)
	return nil
}

// fakeExecutor rejects blocks that are not on the valid chain. Like the exec
// module, it reports the head it started from as the last valid header.
type fakeExecutor struct {
	valid    []*types.Block
	inserted map[common.Hash]*types.Block
	head     *types.Header
}

func newFakeExecutor(valid []*types.Block) *fakeExecutor {
	return &fakeExecutor{valid: valid, inserted: map[common.Hash]*types.Block{valid[0].Hash(): valid[0]}, head: valid[0].Header()}
}

func (e *fakeExecutor) insert(_ context.Context, blocks []*types.Block) error {
	for _, b := range blocks {
		e.inserted[b.Hash()] = b
	}
	return nil
}

func (e *fakeExecutor) commit(_ context.Context, head *types.Header) error {
	for h := head; h.Hash() != e.head.Hash(); h = e.inserted[h.ParentHash].Header() {
		if h.Hash() != e.valid[h.Number.Uint64()].Hash() {
			return &badBlockError{lastValid: e.head}
		}
	}
	e.head = head
	return nil
}

func TestDownloadRanges_PenalizesOnlyPeerAtFault(t *testing.T) {
	t.Parallel()
	n := 2 * rangeSize
	good := makeChain(nil, n, "")
	tests := []struct {
		name          string
		badChain      []*types.Block
		fcuInterval   uint64
		goodPeerFirst bool
	}{
		{"bad block", makeChain(good[:5], n, "fork"), 1, false},
		{"unlinked range", makeChain(nil, n, "other genesis"), 1, false},
		{"fork range before honest range", makeChain(good[:1], n, "fork"), uint64(n), false},
		{"bad block in later range of a commit", makeChain(good[:rangeSize+5], n, "fork"), uint64(n), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			badPeer, goodPeer := p2p.PeerIdFromUint64(1), p2p.PeerIdFromUint64(2)
			peers := []*p2p.PeerId{badPeer, goodPeer}
			if tt.goodPeerFirst {
				peers = []*p2p.PeerId{goodPeer, badPeer}
			}
			svc := &fakeRangeService{
				peers:  peers,
				chains: map[p2p.PeerId][]*types.Block{*badPeer: tt.badChain, *goodPeer: good},
			}
			exec := newFakeExecutor(good)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			err := downloadRanges(ctx, log.New(), svc, 1, uint64(n), good[0].Header(), tt.fcuInterval, exec.insert, exec.commit)

			require.NoError(t, err)
			require.Equal(t, []*p2p.PeerId{badPeer}, svc.penalized)
			require.Equal(t, good[n].Hash(), exec.head.Hash())
		})
	}
}

func TestDownloadRanges_StopsWhenPeersAgreeOnRejectedBlock(t *testing.T) {
	t.Parallel()
	n := 2 * rangeSize
	served := makeChain(nil, n, "")
	peers := []*p2p.PeerId{p2p.PeerIdFromUint64(1), p2p.PeerIdFromUint64(2), p2p.PeerIdFromUint64(3)}
	svc := &fakeRangeService{peers: peers, chains: map[p2p.PeerId][]*types.Block{}}
	for _, p := range peers {
		svc.chains[*p] = served
	}
	exec := newFakeExecutor(makeChain(served[:5], n, "local"))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err := downloadRanges(ctx, log.New(), svc, 1, uint64(n), served[0].Header(), 1, exec.insert, exec.commit)

	require.ErrorIs(t, err, errRejectedByPeers)
	require.Len(t, svc.penalized, maxRejectingPeers-1)
}

func TestDownloadRanges_DifferentRejectedForksDoNotStop(t *testing.T) {
	t.Parallel()
	n := 2 * rangeSize
	good := makeChain(nil, n, "")
	svc := &fakeRangeService{chains: map[p2p.PeerId][]*types.Block{}}
	var forkPeers []*p2p.PeerId
	for i := range maxRejectingPeers {
		p := p2p.PeerIdFromUint64(uint64(i + 1))
		svc.chains[*p] = makeChain(good[:5], n, fmt.Sprintf("fork %d", i))
		forkPeers = append(forkPeers, p)
	}
	goodPeer := p2p.PeerIdFromUint64(100)
	svc.chains[*goodPeer] = good
	svc.peers = append(slices.Clone(forkPeers), goodPeer)
	exec := newFakeExecutor(good)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	err := downloadRanges(ctx, log.New(), svc, 1, uint64(n), good[0].Header(), 1, exec.insert, exec.commit)

	require.NoError(t, err)
	require.Equal(t, forkPeers, svc.penalized)
	require.Equal(t, good[n].Hash(), exec.head.Hash())
}

// fakeForkChoice rejects every head and reports lastValid as the head it kept.
type fakeForkChoice struct {
	lastValid *types.Header
}

func (f *fakeForkChoice) UpdateForkChoice(context.Context, common.Hash, common.Hash, common.Hash) (execmodule.ExecutionStatus, *string, common.Hash, error) {
	return execmodule.ExecutionStatusBadBlock, nil, f.lastValid.Hash(), nil
}

func (f *fakeForkChoice) GetHeaderByHash(_ context.Context, hash common.Hash) *types.Header {
	if hash == f.lastValid.Hash() {
		return f.lastValid
	}
	return nil
}

func TestCommitHead_BadBlockReportsLastValidHeader(t *testing.T) {
	t.Parallel()
	chain := makeChain(nil, 3, "")
	lastValid := chain[1].Header()
	fc := &fakeForkChoice{lastValid: lastValid}

	err := commitHead(t.Context(), log.New(), fc, chain[3].Header())

	var bad *badBlockError
	require.ErrorAs(t, err, &bad)
	require.Equal(t, lastValid.Hash(), bad.lastValid.Hash())
}
