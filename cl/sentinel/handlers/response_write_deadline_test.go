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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/envelope_history"
	"github.com/erigontech/erigon/cl/phase1/forkchoice"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/snappypool"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/db/kv"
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
	ended         time.Duration
	streamEnd     time.Duration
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
	s.streamEnd = t.Sub(s.start)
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

func (s *slowLinkStream) Stat() network.Stats { return network.Stats{Opened: s.start} }
func (s *slowLinkStream) Reset() error        { s.reset = true; return nil }
func (s *slowLinkStream) Close() error        { s.closed = true; return nil }

type slowLinkFixture struct {
	handlers  *ConsensusHandlers
	blocks    *tests.MockBlockReader
	fc        *mock_services.ForkChoiceStorageMock
	roots     []common.Hash
	envelopes map[common.Hash]*cltypes.SignedExecutionPayloadEnvelope
	columns   solid.Uint64ListSSZ
	tokens    float64
	refill    float64
}

func newSlowLinkFixture(t *testing.T) *slowLinkFixture {
	t.Helper()
	_, indiciesDB := setupStore(t)
	store := tests.NewMockBlockReader()
	_, cfg := getGloasEthClockAndConfig(t)
	if clparams.GetBeaconConfig() == nil {
		_, mainnetCfg := clparams.GetConfigsByNetwork(1)
		clparams.InitGlobalStaticConfig(mainnetCfg)
	}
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
		handlers:  NewConsensusHandlers(t.Context(), store, indiciesDB, h, &clparams.NetworkConfig{}, nil, cfg, nil, nil, fc, nil, nil, nil, nil, true, nil),
		blocks:    store,
		fc:        fc,
		roots:     roots,
		envelopes: envelopes,
		columns:   solid.NewUint64ListSSZFromSlice(int(cfg.NumberOfColumns), []uint64{0}),
	}
}

type slowLinkCase struct {
	name     string
	protocol string
	request  ssz.EncodableSSZ
}

func (f *slowLinkFixture) requestedRoots() ssz.EncodableSSZ {
	roots := solid.NewHashList(slowLinkChunks)
	for _, root := range f.roots[:slowLinkChunks] {
		roots.Append(root)
	}
	return roots
}

func (f *slowLinkFixture) blockCases() []slowLinkCase {
	return []slowLinkCase{
		{"blocks by range", communication.BeaconBlocksByRangeProtocolV2, &cltypes.BeaconBlocksByRangeRequest{StartSlot: slowLinkStartSlot, Count: slowLinkChunks, Step: 1}},
		{"blocks by root", communication.BeaconBlocksByRootProtocolV2, f.requestedRoots()},
		{"blocks by head", communication.BeaconBlocksByHeadProtocolV1, &cltypes.BeaconBlocksByHeadRequest{BeaconRoot: f.roots[slowLinkChunks-1], Count: slowLinkChunks}},
	}
}

func (f *slowLinkFixture) envelopeCases() []slowLinkCase {
	return []slowLinkCase{
		{"envelopes by range", communication.ExecutionPayloadEnvelopesByRangeProtocolV1, &cltypes.ExecutionPayloadEnvelopesByRangeRequest{StartSlot: slowLinkStartSlot, Count: slowLinkChunks}},
		{"envelopes by root", communication.ExecutionPayloadEnvelopesByRootProtocolV1, f.requestedRoots()},
	}
}

func (f *slowLinkFixture) rangeCases(startSlot uint64) []slowLinkCase {
	return []slowLinkCase{
		{"columns", communication.DataColumnSidecarsByRangeProtocolV1, &cltypes.ColumnSidecarsByRangeRequest{StartSlot: startSlot, Count: 1, Columns: f.columns}},
		{"envelopes", communication.ExecutionPayloadEnvelopesByRangeProtocolV1, &cltypes.ExecutionPayloadEnvelopesByRangeRequest{StartSlot: startSlot, Count: 1}},
	}
}

func (f *slowLinkFixture) cases() []slowLinkCase {
	return append(f.blockCases(), f.envelopeCases()...)
}

func (f *slowLinkFixture) reset(t *testing.T) {
	cfg := f.handlers.beaconConfig
	f.handlers.ctx = t.Context()
	f.handlers.rateLimiter = newPeerRateLimiter()
	f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-1000*cfg.SecondsPerSlot, common.Hash{}, cfg)
}

func newPeerTestStream(t *testing.T, tc slowLinkCase, peerID peer.ID) *envelopeHandlerStream {
	t.Helper()
	stream := newHandlerTestStream(t, tc.protocol, tc.request)
	stream.conn = &remotePeerConn{peerID: peerID}
	return stream
}

func (f *slowLinkFixture) start(t *testing.T, wg *sync.WaitGroup, tc slowLinkCase, peerID peer.ID, chunkTime time.Duration) *slowLinkStream {
	t.Helper()
	stream := &slowLinkStream{envelopeHandlerStream: *newPeerTestStream(t, tc, peerID), start: time.Now(), chunkTime: chunkTime}
	wg.Go(func() {
		f.handlers.handlers[stream.Protocol()](stream)
		stream.ended = time.Since(stream.start)
	})
	synctest.Wait()
	return stream
}

func (f *slowLinkFixture) serve(t *testing.T, tc slowLinkCase, stream *slowLinkStream) (elapsed time.Duration) {
	t.Helper()
	stream.envelopeHandlerStream = *newHandlerTestStream(t, tc.protocol, tc.request)
	synctest.Test(t, func(t *testing.T) {
		f.reset(t)
		if f.refill > 0 {
			setTokens(f.handlers.rateLimiter, stream, f.tokens, f.refill)
		}
		stream.start = time.Now()
		f.handlers.handlers[stream.Protocol()](stream)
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
	for _, tc := range f.cases() {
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
		for _, tc := range f.cases() {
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

func TestBlockRangeOfForkChoiceStopsOnceTheBudgetIsSpent(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.handlers.beaconDB = tests.NewMockBlockReader()
	for root, block := range f.fc.Blocks {
		f.fc.Headers[root] = block.SignedBeaconBlockHeader().Header
	}
	f.fc.Ancestors[slowLinkStartSlot+slowLinkChunks-1] = forkchoice.ForkChoiceNode{Root: f.roots[slowLinkChunks-1]}
	stream := &slowLinkStream{chunkTime: 9 * time.Second}

	f.serve(t, f.blockCases()[0], stream)

	require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 4)
	require.Len(t, stream.renewals, 4)
	require.True(t, stream.closed)
	require.False(t, stream.reset)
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
		for _, tc := range f.cases() {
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

func TestBlockAndEnvelopeResponsesResetWhenADeadlineRenewalFails(t *testing.T) {
	f := newSlowLinkFixture(t)
	check := func(t *testing.T, tc slowLinkCase) {
		stream := &slowLinkStream{failRenewalAt: 2}

		f.serve(t, tc, stream)

		require.Len(t, stream.renewals, 2)
		require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 1)
		require.True(t, stream.reset)
	}
	for _, tc := range f.cases() {
		t.Run(tc.name, func(t *testing.T) { check(t, tc) })
	}
	f.deleteEnvelopes()
	f.handlers.envelopeRebuilder = &testEnvelopeRebuilder{envelopes: f.envelopes}
	for _, tc := range f.envelopeCases() {
		t.Run(tc.name+"/rebuilt", func(t *testing.T) { check(t, tc) })
	}
}

type hookedBlockReader struct {
	*tests.MockBlockReader
	onRead func()
}

func (r hookedBlockReader) ReadBlockBySlotWithCoverage(ctx context.Context, tx kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, bool, error) {
	r.onRead()
	return r.MockBlockReader.ReadBlockBySlotWithCoverage(ctx, tx, slot)
}

func (r hookedBlockReader) ReadBlockByRoot(ctx context.Context, tx kv.Tx, root common.Hash) (*cltypes.SignedBeaconBlock, error) {
	r.onRead()
	return r.MockBlockReader.ReadBlockByRoot(ctx, tx, root)
}

func TestBlockAndEnvelopeResponsesCheckTheBudgetAroundEachRead(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, timing := range []struct {
		name     string
		readTime time.Duration
		served   int
	}{
		{"start no read once the budget is spent", 0, 4},
		{"start no chunk after a read spends the budget", 800 * time.Millisecond, 3},
	} {
		for _, tc := range f.cases() {
			t.Run(tc.name+"/"+timing.name, func(t *testing.T) {
				reads := 0
				onRead := func() {
					reads++
					time.Sleep(timing.readTime)
				}
				f.handlers.beaconDB = hookedBlockReader{MockBlockReader: f.blocks, onRead: onRead}
				f.fc.ReadEnvelopeFromDiskFunc = func(root common.Hash) (*cltypes.SignedExecutionPayloadEnvelope, error) {
					onRead()
					return f.envelopes[root], nil
				}
				stream := &slowLinkStream{chunkTime: 9 * time.Second}

				f.serve(t, tc, stream)

				require.Equal(t, 4, reads)
				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), timing.served)
				require.Len(t, stream.renewals, timing.served)
				require.True(t, stream.closed)
				require.False(t, stream.reset)
			})
		}
	}
}

type hungRebuilder struct{ *testEnvelopeRebuilder }

func (hungRebuilder) TryRebuild(ctx context.Context, _ *envelope_history.PreparedRebuild) (*cltypes.SignedExecutionPayloadEnvelope, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (f *slowLinkFixture) deleteEnvelopes() {
	for _, root := range f.roots {
		f.fc.DeleteEnvelope(root)
	}
}

func TestRebuiltEnvelopeResponses(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.deleteEnvelopes()
	for _, timing := range []struct {
		name        string
		prepareTime time.Duration
		rebuildTime time.Duration
		chunkTime   time.Duration
		prepared    int
		rebuilt     int
		served      int
	}{
		{"outlive the stream deadline", 0, 0, 3 * time.Second, slowLinkChunks, slowLinkChunks, slowLinkChunks},
		{"start no preparation once the budget is spent", 0, 0, 9 * time.Second, 4, 4, 4},
		{"start no rebuild after a preparation spends the budget", 800 * time.Millisecond, 0, 9 * time.Second, 4, 3, 3},
		{"start no chunk after a rebuild spends the budget", 0, 800 * time.Millisecond, 9 * time.Second, 4, 4, 3},
	} {
		for _, tc := range f.envelopeCases() {
			t.Run(tc.name+"/"+timing.name, func(t *testing.T) {
				rebuilder := &testEnvelopeRebuilder{
					envelopes: f.envelopes,
					onPrepare: func() { time.Sleep(timing.prepareTime) },
					onRebuild: func() { time.Sleep(timing.rebuildTime) },
				}
				f.handlers.envelopeRebuilder = rebuilder
				stream := &slowLinkStream{chunkTime: timing.chunkTime}

				f.serve(t, tc, stream)

				require.Len(t, rebuilder.prepared, timing.prepared)
				require.Len(t, rebuilder.called, timing.rebuilt)
				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), timing.served)
				require.Len(t, stream.renewals, timing.served)
				require.True(t, stream.closed)
				require.False(t, stream.reset)
			})
		}
	}
}

func TestHungEnvelopeRebuildIsGivenUpAfterTheStreamDeadline(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.deleteEnvelopes()
	f.handlers.envelopeRebuilder = hungRebuilder{&testEnvelopeRebuilder{}}
	for i, want := range [][]byte{{ResourceUnavailablePrefix}, nil} {
		tc := f.envelopeCases()[i]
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
