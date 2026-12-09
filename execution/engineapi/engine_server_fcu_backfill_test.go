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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/engineapi/engine_block_downloader"
	"github.com/erigontech/erigon/execution/engineapi/engine_types"
	"github.com/erigontech/erigon/execution/execmodule"
	"github.com/erigontech/erigon/execution/p2p"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

type initialHeaderRecorder struct {
	p2p.Fetcher
	requested chan common.Hash
}

func (f *initialHeaderRecorder) FetchHeadersBackwards(_ context.Context, hash common.Hash, _ uint64, _ *p2p.PeerId, _ ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	select {
	case f.requested <- hash:
	default:
	}
	return p2p.FetcherResponse[[]*types.Header]{}, errors.New("unknown header")
}

func (f *initialHeaderRecorder) FetchHeaders(context.Context, uint64, uint64, *p2p.PeerId, ...p2p.FetcherOption) (p2p.FetcherResponse[[]*types.Header], error) {
	return p2p.FetcherResponse[[]*types.Header]{}, errors.New("unknown header")
}

func newMissingSegmentServer(t *testing.T, missingHash common.Hash) (*EngineServer, *engine_block_downloader.EngineBlockDownloader, *initialHeaderRecorder, *types.Header) {
	return newForkchoiceResultServer(t, makeParentHeader(999), execmodule.ForkChoiceResult{Status: execmodule.ExecutionStatusMissingSegment, MissingHash: missingHash})
}

func newForkchoiceResultServer(t *testing.T, parent *types.Header, result execmodule.ForkChoiceResult) (*EngineServer, *engine_block_downloader.EngineBlockDownloader, *initialHeaderRecorder, *types.Header) {
	head := makeParentHeader(parent.Time + 1)
	head.Number.AddUint64(&parent.Number, 1)
	head.ParentHash = parent.Hash()
	headNumber := head.Number.Uint64()
	headers := map[common.Hash]*types.Header{head.Hash(): head, head.ParentHash: parent}
	stub := &stubExecutionModule{
		getHeaderFunc: func(_ context.Context, hash *common.Hash, _ *uint64) (*types.Header, error) {
			return headers[common.Deref(hash)], nil
		},
		headerNumberFunc: func(context.Context, common.Hash) (*uint64, error) {
			return &headNumber, nil
		},
		updateForkChoiceFunc: func(context.Context, common.Hash, common.Hash, common.Hash) (execmodule.ForkChoiceResult, error) {
			return result, nil
		},
	}

	logger := log.New()
	fetcher := &initialHeaderRecorder{requested: make(chan common.Hash, 1)}
	peerTracker := p2p.NewPeerTracker(logger, nil)
	peerTracker.PeerConnected(p2p.PeerIdFromUint64(1))
	bbd := p2p.NewBackwardBlockDownloader(logger, fetcher, peerTracker, t.TempDir())

	cfg := preCancunChainConfig()
	downloader := engine_block_downloader.NewEngineBlockDownloader(t.Context(), logger, stub, nil, nil, cfg, ethconfig.Sync{}, bbd)
	srv := NewEngineServer(logger, cfg, stub, downloader, false, false, false, true, nil, nil, 0, 0)
	return srv, downloader, fetcher, head
}

func TestForkchoiceMissingSegmentDownloadsMissingHash(t *testing.T) {
	t.Parallel()

	missingHash := common.Hash{0x42}
	srv, _, fetcher, head := newMissingSegmentServer(t, missingHash)

	status, err := srv.HandleForkChoice(t.Context(), "test", &engine_types.ForkChoiceState{HeadHash: head.Hash()})
	require.NoError(t, err)
	require.Equal(t, engine_types.SyncingStatus, status.Status)

	select {
	case got := <-fetcher.requested:
		require.Equal(t, missingHash, got)
	case <-time.After(5 * time.Second):
		t.Fatal("no backward download started for the missing hash")
	}
}

func TestForkchoiceMissingSegmentOfBadBlockIsInvalid(t *testing.T) {
	t.Parallel()

	missingHash := common.Hash{0x42}
	lastValidHash := common.Hash{0x41}
	srv, downloader, fetcher, head := newMissingSegmentServer(t, missingHash)
	downloader.ReportBadHeader(missingHash, &lastValidHash, "invalid state root")

	status, err := srv.HandleForkChoice(t.Context(), "test", &engine_types.ForkChoiceState{HeadHash: head.Hash()})
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, lastValidHash, *status.LatestValidHash)
	require.Equal(t, engine_block_downloader.Idle, downloader.Status())
	require.Empty(t, fetcher.requested)
}

func TestForkchoiceMissingSegmentOfBadBlockWithUnknownAncestor(t *testing.T) {
	t.Parallel()

	missingHash := common.Hash{0x42}
	srv, downloader, _, head := newMissingSegmentServer(t, missingHash)
	parentHash := common.Hash{0x43}
	downloader.ReportBadHeaderWithParent(missingHash, parentHash, engine_block_downloader.ValidAncestor{}, "invalid block")
	state := &engine_types.ForkChoiceState{HeadHash: head.Hash()}

	lookupErr := errors.New("parent lookup failed")
	stub := srv.executionService.(*stubExecutionModule)
	stub.isCanonicalHashFunc = func(_ context.Context, hash common.Hash) (bool, error) {
		require.Equal(t, parentHash, hash)
		return false, lookupErr
	}
	status, err := srv.HandleForkChoice(t.Context(), "test", state)
	require.ErrorIs(t, err, lookupErr)
	require.Nil(t, status)
	require.True(t, srv.isKnownBadBlock(state.HeadHash))

	stub.isCanonicalHashFunc = nil
	status, err = srv.HandleForkChoice(t.Context(), "test", state)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Nil(t, status.LatestValidHash)

	// Execution confirmed the missing block's ancestor, but its header is unavailable.
	// The immediate parent's cache entry already has the Engine API value.
	confirmed, err := downloader.ResolveValidAncestor(t.Context(), parentHash)
	require.NoError(t, err)
	downloader.ReportBadHeaderWithParent(missingHash, parentHash, confirmed, "invalid block")
	downloader.ReportBadHeader(head.ParentHash, &parentHash, "invalid block")
	status = forkchoiceV2AndWait(t, srv, state.HeadHash)
	require.Equal(t, engine_types.InvalidStatus, status.Status)
	require.Equal(t, &parentHash, status.LatestValidHash)
}

func TestForkchoiceBadBlockRetriesAncestorLookup(t *testing.T) {
	t.Parallel()

	parent := makeParentHeader(999)
	parentHash := parent.Hash()
	srv, _, _, head := newForkchoiceResultServer(t, parent, execmodule.ForkChoiceResult{
		Status:          execmodule.ExecutionStatusBadBlock,
		LatestValidHash: parentHash,
		ValidationError: "invalid state root",
	})
	stub := srv.executionService.(*stubExecutionModule)
	getHeader := stub.getHeaderFunc
	readErr := errors.New("parent header read failed")
	stub.getHeaderFunc = func(ctx context.Context, hash *common.Hash, number *uint64) (*types.Header, error) {
		if common.Deref(hash) == parentHash {
			return nil, readErr
		}
		return getHeader(ctx, hash, number)
	}
	state := &engine_types.ForkChoiceState{HeadHash: head.Hash()}

	_, err := srv.ForkchoiceUpdatedV2(t.Context(), state, nil)
	require.ErrorIs(t, err, readErr)
	require.True(t, srv.isKnownBadBlock(state.HeadHash))

	stub.getHeaderFunc = getHeader
	resp, err := srv.ForkchoiceUpdatedV2(t.Context(), state, nil)
	require.NoError(t, err)
	require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
	require.Equal(t, &parentHash, resp.PayloadStatus.LatestValidHash)
}

func TestForkchoiceKnownBadHeadRefreshesLatestValidHash(t *testing.T) {
	t.Parallel()

	posParent := makeParentHeader(999)
	powParent := makeParentHeader(999)
	powParent.Difficulty.SetUint64(1)
	for name, tc := range map[string]struct {
		parent *types.Header
		want   common.Hash
	}{
		"proof_of_stake": {posParent, posParent.Hash()},
		"proof_of_work":  {powParent, common.Hash{}},
	} {
		t.Run(name, func(t *testing.T) {
			srv, downloader, _, head := newForkchoiceResultServer(t, tc.parent, execmodule.ForkChoiceResult{})
			state := &engine_types.ForkChoiceState{HeadHash: head.Hash()}
			downloader.ReportBadHeader(state.HeadHash, nil, "invalid block")
			checkLatestValidHash := func(want *common.Hash) {
				t.Helper()
				resp, err := srv.forkchoiceUpdated(t.Context(), state, nil, clparams.CapellaVersion)
				require.NoError(t, err)
				require.Equal(t, engine_types.InvalidStatus, resp.PayloadStatus.Status)
				require.Equal(t, want, resp.PayloadStatus.LatestValidHash)
			}
			checkLatestValidHash(nil)

			stub := srv.executionService.(*stubExecutionModule)
			stub.isCanonicalHashFunc = func(_ context.Context, hash common.Hash) (bool, error) {
				return hash == head.ParentHash, nil
			}
			checkLatestValidHash(&tc.want)

			stub.isCanonicalHashFunc = func(context.Context, common.Hash) (bool, error) {
				return false, errors.New("unexpected parent lookup after caching the latest valid hash")
			}
			checkLatestValidHash(&tc.want)
		})
	}
}

func TestForkchoiceBadBlockReturnsLatestValidHash(t *testing.T) {
	t.Parallel()

	posParent := makeParentHeader(999)
	posHash := posParent.Hash()
	powParent := makeParentHeader(999)
	powParent.Difficulty.SetUint64(1)
	for name, tc := range map[string]struct {
		parent              *types.Header
		checkpointHash      common.Hash
		parentValidated     bool
		wantLatestValidHash *common.Hash
	}{
		"checkpoint_matches_proof_of_stake_parent":   {parent: posParent, checkpointHash: posHash, wantLatestValidHash: &posHash},
		"checkpoint_matches_proof_of_work_parent":    {parent: powParent, checkpointHash: powParent.Hash(), wantLatestValidHash: new(common.Hash)},
		"different_checkpoint":                       {parent: posParent, checkpointHash: common.Hash{0x42}},
		"different_checkpoint_with_validated_parent": {parent: posParent, checkpointHash: common.Hash{0x42}, parentValidated: true, wantLatestValidHash: &posHash},
		"unknown_checkpoint":                         {parent: posParent},
	} {
		t.Run(name, func(t *testing.T) {
			srv, downloader, _, head := newForkchoiceResultServer(t, tc.parent, execmodule.ForkChoiceResult{
				Status:          execmodule.ExecutionStatusBadBlock,
				LatestValidHash: tc.checkpointHash,
				ValidationError: "invalid state root",
			})

			stub := srv.executionService.(*stubExecutionModule)
			if tc.parentValidated {
				stub.isValidatedFunc = func(hash common.Hash) bool { return hash == head.ParentHash }
			}
			for range 2 {
				resp, err := srv.ForkchoiceUpdatedV2(t.Context(), &engine_types.ForkChoiceState{HeadHash: head.Hash()}, nil)
				require.NoError(t, err)
				status := resp.PayloadStatus
				require.Equal(t, engine_types.InvalidStatus, status.Status)
				require.Equal(t, tc.wantLatestValidHash, status.LatestValidHash)
				require.EqualError(t, status.ValidationError.Error(), "invalid state root")
				// With the headers gone, the retry must use the cached ancestor.
				stub.getHeaderFunc = nil
			}

			entry, bad := downloader.BadHeader(head.Hash())
			require.True(t, bad)
			require.Equal(t, "invalid state root", entry.ValidationErr)
		})
	}
}
