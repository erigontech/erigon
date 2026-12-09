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

package engineapi

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/tests/blockgen"
	"github.com/erigontech/erigon/execution/types"
)

type chainFetcher struct {
	p2p.Fetcher
	blocks map[common.Hash]*types.Block
}

func (f *chainFetcher) FetchHeadersBackwards(_ context.Context, hash common.Hash, amount uint64, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	var headers []*types.Header
	for b := f.blocks[hash]; b != nil && uint64(len(headers)) < amount; b = f.blocks[b.ParentHash()] {
		headers = append(headers, b.Header())
	}
	if len(headers) == 0 {
		return p2p.FetcherResponse[[]*types.Header]{}, errors.New("unknown header")
	}
	slices.Reverse(headers)
	return p2p.FetcherResponse[[]*types.Header]{Data: headers}, nil
}

func (f *chainFetcher) FetchHeaders(context.Context, uint64, uint64, *p2p.PeerId, ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	return p2p.FetcherResponse[[]*types.Header]{}, errors.New("unknown header")
}

// FetchBodies round-trips the bodies through RLP, as a body from a peer is decoded.
func (f *chainFetcher) FetchBodies(_ context.Context, headers []*types.Header, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Body], error) {
	bodies := make([]*types.Body, len(headers))
	for i, h := range headers {
		enc, err := rlp.EncodeToBytes(f.blocks[h.Hash()].Body())
		if err != nil {
			return p2p.FetcherResponse[[]*types.Body]{}, err
		}
		bodies[i] = new(types.Body)
		if err := rlp.DecodeBytes(enc, bodies[i]); err != nil {
			return p2p.FetcherResponse[[]*types.Body]{}, err
		}
	}
	return p2p.FetcherResponse[[]*types.Body]{Data: bodies}, nil
}

// newDownloadingEngineServer gives the downloader a test peer that serves the supplied blocks.
func newDownloadingEngineServer(t *testing.T, m *execmoduletester.ExecModuleTester, module execmodule.ExecutionModule, blocks []*types.Block) *EngineServer {
	t.Helper()
	fetcher := &chainFetcher{blocks: make(map[common.Hash]*types.Block, len(blocks))}
	for _, block := range blocks {
		fetcher.blocks[block.Hash()] = block
	}
	peerTracker := p2p.NewPeerTracker(m.Log, nil)
	peerTracker.PeerConnected(p2p.PeerIdFromUint64(1))
	bbd := p2p.NewBackwardBlockDownloader(m.Log, fetcher, peerTracker, t.TempDir())
	syncCfg := m.Cfg().Sync
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), m.Log, module, m.BlockReader, m.DB, m.ChainConfig, syncCfg, bbd)
	return NewEngineServer(m.Log, m.ChainConfig, module, downloader, false, false, false, true, nil, nil, 0, syncCfg.MaxReorgDepth)
}

func newExecLagEngineServer(t *testing.T, loopBlockLimit uint, lag int) (*EngineServer, *blockgen.ChainPack) {
	t.Helper()
	m, chainPack := execmoduletester.NewWithExecLag(t, lag, 2, execmoduletester.WithLoopBlockLimit(loopBlockLimit))

	return newDownloadingEngineServer(t, m, m.ExecModule, chainPack.Blocks), chainPack
}

func TestNewPayloadBeyondLoopBlockLimitIsAccepted(t *testing.T) {
	const lag = 12
	srv, chainPack := newExecLagEngineServer(t, 5, lag)

	status, err := srv.HandleNewPayload(t.Context(), "test", chainPack.Blocks[1+lag], nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.AcceptedStatus, status.Status)
	require.Nil(t, status.LatestValidHash)
}

func TestNewPayloadWithDownloadedParentBeyondLoopBlockLimitIsAccepted(t *testing.T) {
	const lag = 12
	srv, chainPack := newExecLagEngineServer(t, 5, lag)

	status, err := srv.HandleNewPayload(t.Context(), "test", chainPack.Blocks[2+lag], nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.AcceptedStatus, status.Status)
	require.Nil(t, status.LatestValidHash)
}

func TestNewPayloadOfCanonicalUnexecutedBlockIsNotValid(t *testing.T) {
	const lag = 12
	srv, chainPack := newExecLagEngineServer(t, 5, lag)

	block := chainPack.Blocks[lag]
	status, err := srv.getQuickPayloadStatusIfPossible(t.Context(), block.Hash(), block.NumberU64(), block.ParentHash(), nil, true, execmodule.DefaultReadinessWait)
	require.NoError(t, err)
	require.Nil(t, status)
}

func TestNewPayloadWithBadHeaderWhileLaggingIsInvalidWithNullLatestValidHash(t *testing.T) {
	srv, chainPack := newExecLagEngineServer(t, 5, 2)
	tip := chainPack.Blocks[3]
	badHeader := types.CopyHeader(tip.Header())
	badHeader.Time = chainPack.Blocks[2].Time()
	bad := tip.WithSeal(badHeader)

	status, err := srv.HandleNewPayload(t.Context(), "test", bad, nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Nil(t, status.LatestValidHash)

	cached, err := srv.getQuickPayloadStatusIfPossible(t.Context(), bad.Hash(), bad.NumberU64(), bad.ParentHash(), nil, true, execmodule.DefaultReadinessWait)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, engine_types.InvalidStatus, cached.Status)
	require.Nil(t, cached.LatestValidHash)
}
