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

package handlers

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/common/ssz"
)

const (
	slowLinkStartSlot = 100
	slowLinkChunks    = 6
)

type slowLinkStream struct {
	envelopeHandlerStream
	start         time.Time
	requestTime   time.Duration
	chunkTime     time.Duration
	deadline      time.Time
	renewals      []time.Duration
	renewedAt     []int
	failRenewalAt int
	reset         bool
	closed        bool
}

func (s *slowLinkStream) Read(p []byte) (int, error) {
	time.Sleep(s.requestTime)
	s.requestTime = 0
	return s.request.Read(p)
}

func (s *slowLinkStream) Write(p []byte) (int, error) {
	if len(p) == 1 && p[0] == SuccessfulResponsePrefix {
		time.Sleep(s.chunkTime)
	}
	if !time.Now().Before(s.deadline) {
		return 0, os.ErrDeadlineExceeded
	}
	return s.response.Write(p)
}

func (s *slowLinkStream) SetDeadline(t time.Time) error {
	s.deadline = t
	return nil
}

func (s *slowLinkStream) SetWriteDeadline(t time.Time) error {
	s.renewals = append(s.renewals, t.Sub(s.start))
	s.renewedAt = append(s.renewedAt, s.response.Len())
	if len(s.renewals) == s.failRenewalAt {
		return errTestWriteDeadline
	}
	s.deadline = t
	return nil
}

func (s *slowLinkStream) Reset() error { s.reset = true; return nil }
func (s *slowLinkStream) Close() error { s.closed = true; return nil }

type slowLinkFixture struct {
	handlers  *ConsensusHandlers
	cfg       *clparams.BeaconChainConfig
	fc        *mock_services.ForkChoiceStorageMock
	roots     []common.Hash
	envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
}

func newSlowLinkFixture(t *testing.T) *slowLinkFixture {
	t.Helper()
	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()
	_, cfg := getGloasEthClockAndConfig(t)
	tx, err := indiciesDB.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	roots, envelopes := populateGloasEnvelopeHistory(t, store, tx, cfg, slowLinkStartSlot, slowLinkChunks+1, -1)
	require.NoError(t, tx.Commit())

	fc := mock_services.NewForkChoiceStorageMock(t)
	for i, root := range roots {
		fc.Blocks[root] = store.U[slowLinkStartSlot+uint64(i)]
		fc.SetEnvelope(root, envelopes[root])
	}
	fc.HeadVal = roots[slowLinkChunks]
	fc.HeadSlotVal = slowLinkStartSlot + slowLinkChunks
	fc.HeadPayloadStatusVal = cltypes.PayloadStatusFull

	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	return &slowLinkFixture{
		handlers:  NewConsensusHandlers(t.Context(), store, indiciesDB, h, &clparams.NetworkConfig{}, nil, cfg, nil, nil, fc, nil, nil, nil, true, nil),
		cfg:       cfg,
		fc:        fc,
		roots:     roots,
		envelopes: envelopes,
	}
}

type slowLinkCase struct {
	name     string
	protocol string
	handler  func(*ConsensusHandlers, network.Stream) error
	request  func(*slowLinkFixture) ssz.EncodableSSZ
}

func requestedRoots(f *slowLinkFixture, limit uint64) ssz.EncodableSSZ {
	roots := solid.NewHashList(int(limit))
	for _, root := range f.roots[:slowLinkChunks] {
		roots.Append(root)
	}
	return roots
}

var slowLinkBlockCases = []slowLinkCase{
	{
		"blocks by range", communication.BeaconBlocksByRangeProtocolV2, (*ConsensusHandlers).beaconBlocksByRangeHandler,
		func(*slowLinkFixture) ssz.EncodableSSZ {
			return &cltypes.BeaconBlocksByRangeRequest{StartSlot: slowLinkStartSlot, Count: slowLinkChunks, Step: 1}
		},
	},
	{
		"blocks by root", communication.BeaconBlocksByRootProtocolV2, (*ConsensusHandlers).beaconBlocksByRootHandler,
		func(f *slowLinkFixture) ssz.EncodableSSZ { return requestedRoots(f, f.cfg.MaxRequestBlocksDeneb) },
	},
	{
		"blocks by head", communication.BeaconBlocksByHeadProtocolV1, (*ConsensusHandlers).beaconBlocksByHeadHandler,
		func(f *slowLinkFixture) ssz.EncodableSSZ {
			return &cltypes.BeaconBlocksByHeadRequest{BeaconRoot: f.roots[slowLinkChunks-1], Count: slowLinkChunks}
		},
	},
}

var slowLinkEnvelopeCases = []slowLinkCase{
	{
		"envelopes by range", communication.ExecutionPayloadEnvelopesByRangeProtocolV1, (*ConsensusHandlers).executionPayloadEnvelopesByRangeHandler,
		func(*slowLinkFixture) ssz.EncodableSSZ {
			return &cltypes.ExecutionPayloadEnvelopesByRangeRequest{StartSlot: slowLinkStartSlot, Count: slowLinkChunks}
		},
	},
	{
		"envelopes by root", communication.ExecutionPayloadEnvelopesByRootProtocolV1, (*ConsensusHandlers).executionPayloadEnvelopesByRootHandler,
		func(f *slowLinkFixture) ssz.EncodableSSZ { return requestedRoots(f, f.cfg.MaxRequestPayloads) },
	},
}

var slowLinkCases = append(append([]slowLinkCase{}, slowLinkBlockCases...), slowLinkEnvelopeCases...)

func (f *slowLinkFixture) serve(t *testing.T, tc slowLinkCase, stream *slowLinkStream) (elapsed time.Duration) {
	t.Helper()
	var request bytes.Buffer
	require.NoError(t, ssz_snappy.EncodeAndWrite(&request, tc.request(f)))
	stream.request = bytes.NewReader(request.Bytes())
	stream.conn = &remotePeerConn{peerID: peer.ID("slow-link-peer")}
	stream.protocol = protocol.ID(tc.protocol)
	synctest.Test(t, func(t *testing.T) {
		f.handlers.ctx = t.Context()
		f.handlers.rateLimiter = newPeerRateLimiter()
		f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-1000*f.cfg.SecondsPerSlot, common.Hash{}, f.cfg)
		stream.start = time.Now()
		f.handlers.wrapStreamHandler(tc.protocol, func(s network.Stream) error { return tc.handler(f.handlers, s) })(stream)
		elapsed = time.Since(stream.start)
	})
	return elapsed
}

func responseChunkEnds(t *testing.T, response []byte) (ends []int) {
	t.Helper()
	r := bytes.NewReader(response)
	for r.Len() > 0 {
		prefix, err := r.ReadByte()
		require.NoError(t, err)
		require.Equal(t, byte(SuccessfulResponsePrefix), prefix)
		_, err = io.ReadFull(r, make([]byte, 4))
		require.NoError(t, err)
		size, err := ssz_snappy.ReadUvarint(r)
		require.NoError(t, err)
		payload := snappypool.Reader(r)
		_, err = io.ReadFull(payload, make([]byte, size))
		snappypool.PutReader(payload)
		require.NoError(t, err)
		ends = append(ends, len(response)-r.Len())
	}
	return ends
}

func TestBlockAndEnvelopeResponsesRenewTheWriteDeadlineBeforeEveryChunk(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, tc := range slowLinkCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := &slowLinkStream{chunkTime: 3 * time.Second}

			f.serve(t, tc, stream)

			ends := responseChunkEnds(t, stream.response.Bytes())
			require.Len(t, ends, slowLinkChunks)
			require.Equal(t, append([]int{0}, ends[:slowLinkChunks-1]...), stream.renewedAt)
			var want []time.Duration
			for i := range slowLinkChunks {
				want = append(want, time.Duration(i)*3*time.Second+10*time.Second)
			}
			require.Equal(t, want, stream.renewals)
			require.True(t, stream.closed)
			require.False(t, stream.reset)
		})
	}
}

func TestBlockAndEnvelopeResponsesStopBetweenChunksOnceTheBudgetIsSpent(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, timing := range []struct {
		name        string
		requestTime time.Duration
		chunkTime   time.Duration
		served      int
	}{
		{"checked between chunks", 0, 9 * time.Second, 4},
		{"elapsed exactly the budget", 21 * time.Second, 9 * time.Second, 1},
		{"elapsed just below the budget", 21*time.Second - time.Nanosecond, 9 * time.Second, 2},
		{"spent before the first chunk still serves one", 30 * time.Second, 0, 1},
		{"just below the budget before the first chunk serves all", 30*time.Second - time.Nanosecond, 0, slowLinkChunks},
	} {
		for _, tc := range slowLinkCases {
			t.Run(tc.name+"/"+timing.name, func(t *testing.T) {
				stream := &slowLinkStream{requestTime: timing.requestTime, chunkTime: timing.chunkTime}

				elapsed := f.serve(t, tc, stream)

				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), timing.served)
				require.Len(t, stream.renewals, timing.served)
				require.LessOrEqual(t, elapsed, 40*time.Second)
				require.True(t, stream.closed)
				require.False(t, stream.reset)
			})
		}
	}
}

func TestBlockAndEnvelopeResponsesAreCutAtTheHardStop(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, timing := range []struct {
		name      string
		chunkTime time.Duration
		served    int
	}{
		{"a chunk that leaves before the hard stop is sent", 4 * time.Second, 1},
		{"a chunk still unsent at the hard stop is cut", 5 * time.Second, 0},
	} {
		for _, tc := range slowLinkCases {
			t.Run(tc.name+"/"+timing.name, func(t *testing.T) {
				stream := &slowLinkStream{requestTime: 35 * time.Second, chunkTime: timing.chunkTime}

				elapsed := f.serve(t, tc, stream)

				require.Equal(t, []time.Duration{40 * time.Second}, stream.renewals)
				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), timing.served)
				require.LessOrEqual(t, elapsed, 40*time.Second)
			})
		}
	}
}

func TestBlockAndEnvelopeResponsesStopBeforeAChunkWhoseDeadlineRenewalFails(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, tc := range slowLinkCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := &slowLinkStream{failRenewalAt: 2}

			f.serve(t, tc, stream)

			require.Len(t, stream.renewals, 2)
			require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 1)
		})
	}
}

type contextRebuilder struct {
	*testEnvelopeRebuilder
	hang bool
}

func (r contextRebuilder) TryRebuild(ctx context.Context, prepared *envelope_history.PreparedRebuild) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	if r.hang {
		<-ctx.Done()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return r.testEnvelopeRebuilder.TryRebuild(ctx, prepared)
}

func (f *slowLinkFixture) rebuildAllEnvelopes(hang bool) {
	for _, root := range f.roots {
		f.fc.DeleteEnvelope(root)
	}
	f.handlers.envelopeRebuilder = contextRebuilder{testEnvelopeRebuilder: &testEnvelopeRebuilder{envelopes: f.envelopes}, hang: hang}
}

func TestRebuiltEnvelopeResponsesOutliveTheStreamDeadline(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.rebuildAllEnvelopes(false)
	for _, tc := range slowLinkEnvelopeCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := &slowLinkStream{chunkTime: 3 * time.Second}

			f.serve(t, tc, stream)

			require.Len(t, responseChunkEnds(t, stream.response.Bytes()), slowLinkChunks)
			require.True(t, stream.closed)
			require.False(t, stream.reset)
		})
	}
}

func TestRebuiltEnvelopeResponsesStopBetweenChunksOnceTheBudgetIsSpent(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.rebuildAllEnvelopes(false)
	for _, tc := range slowLinkEnvelopeCases {
		t.Run(tc.name, func(t *testing.T) {
			stream := &slowLinkStream{chunkTime: 9 * time.Second}

			f.serve(t, tc, stream)

			require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 4)
			require.Len(t, stream.renewals, 4)
			require.True(t, stream.closed)
			require.False(t, stream.reset)
		})
	}
}

func TestHungEnvelopeRebuildIsGivenUpAfterTheStreamDeadline(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.rebuildAllEnvelopes(true)
	for i, want := range [][]byte{{ResourceUnavailablePrefix}, nil} {
		tc := slowLinkEnvelopeCases[i]
		t.Run(tc.name, func(t *testing.T) {
			stream := &slowLinkStream{}

			elapsed := f.serve(t, tc, stream)

			require.Equal(t, StreamDeadline, elapsed)
			got := stream.response.Bytes()
			require.Equal(t, want, got[:min(1, len(got))])
			require.True(t, stream.closed)
			require.False(t, stream.reset)
		})
	}
}
