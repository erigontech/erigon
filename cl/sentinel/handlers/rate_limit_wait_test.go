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
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/forkchoice/mock_services"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/ssz"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

func setTokens(rl *peerRateLimiter, stream network.Stream, tokens, refill float64) {
	key := peerProtocolKey{peerID: stream.Conn().RemotePeer().String(), protocol: string(stream.Protocol())}
	bucket := newTokenBucket(rl.protocolLimits[key.protocol].maxTokens, refill, rl.now())
	bucket.tokens = tokens
	rl.buckets.Store(key, bucket)
}

func newExpiringTestStream(t *testing.T, proto string, request ssz.EncodableSSZ) *slowLinkStream {
	t.Helper()
	return &slowLinkStream{
		envelopeHandlerStream: *newHandlerTestStream(t, proto, request),
		start:                 time.Now(),
		requestTime:           time.Second,
		chunkTime:             time.Second,
		deadline:              time.Now().Add(StreamDeadline),
	}
}

type beginHookDB struct {
	kv.RoDB
	onBegin func()
}

func (d beginHookDB) BeginRo(ctx context.Context) (kv.Tx, error) {
	d.onBegin()
	return d.RoDB.BeginRo(ctx) //nolint:gocritic
}

func TestRateLimitedResponseStartsItsBudgetAfterTheWait(t *testing.T) {
	const wait = 3 * time.Second
	f := newSlowLinkFixture(t)
	f.tokens, f.refill = 1, (slowLinkChunks-1)/wait.Seconds()
	db := f.handlers.indiciesDB
	for _, timing := range []struct {
		name      string
		chunkTime time.Duration
		served    int
	}{
		{"served in full", 0, slowLinkChunks},
		{"cut by the budget", 9 * time.Second, 4},
	} {
		for _, tc := range f.cases() {
			t.Run(tc.name+"/"+timing.name, func(t *testing.T) {
				stream := &slowLinkStream{chunkTime: timing.chunkTime}
				var began []time.Duration
				f.handlers.indiciesDB = beginHookDB{RoDB: db, onBegin: func() { began = append(began, time.Since(stream.start)) }}

				elapsed := f.serve(t, tc, stream)

				require.Equal(t, []time.Duration{wait}, began, "no read transaction may be open during the wait")
				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), timing.served)
				var want []time.Duration
				for i := range timing.served {
					want = append(want, wait+min(time.Duration(i)*timing.chunkTime+chunkWriteDeadline, responseHardStop))
				}
				require.Equal(t, want, stream.renewals)
				require.Equal(t, wait+time.Duration(timing.served)*timing.chunkTime, elapsed)
				require.True(t, stream.closed)
				require.False(t, stream.reset)
			})
		}
	}
}

func TestRateLimitedResponseIsCutToOneItemAfterTheLongestWait(t *testing.T) {
	f := newSlowLinkFixture(t)
	for _, admission := range []struct {
		name   string
		tokens float64
	}{
		{"admitted at once", 1},
		{"admitted after a wait", 0},
	} {
		for _, tc := range f.cases() {
			t.Run(tc.name+"/"+admission.name, func(t *testing.T) {
				f.refill = 0
				full := &slowLinkStream{}
				f.serve(t, tc, full)
				ends := responseChunkEnds(t, full.response.Bytes())
				require.Len(t, ends, slowLinkChunks)
				f.tokens, f.refill = admission.tokens, 1
				stream := &slowLinkStream{}

				elapsed := f.serve(t, tc, stream)

				require.Equal(t, full.response.Bytes()[:ends[0]], stream.response.Bytes())
				require.Equal(t, 4*time.Second, elapsed)
				require.True(t, stream.closed)
				require.False(t, stream.reset)
			})
		}
	}
}

func TestRateLimitedColumnResponseIsCutToTheFirstBlockAfterTheLongestWait(t *testing.T) {
	for _, tc := range []struct {
		name     string
		protocol string
		serve    func(*columnHandlerFixture, *testing.T) error
		want     []uint64
	}{
		{"by range", communication.DataColumnSidecarsByRangeProtocolV1, (*columnHandlerFixture).serveByRange, []uint64{0, 1, 2}},
		{"by root", communication.DataColumnSidecarsByRootProtocolV1, (*columnHandlerFixture).serveByRoot, []uint64{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newColumnHandlerFixture(t, 0, 3)
			synctest.Test(t, func(t *testing.T) {
				cfg := f.handlers.beaconConfig
				f.handlers.ctx = t.Context()
				f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Add(-time.Hour).Unix()), common.Hash{}, cfg)
				f.store.onProbe = func(int) { time.Sleep(100 * time.Millisecond) }
				start := time.Now()
				f.handlers.indiciesDB = beginHookDB{RoDB: f.db, onBegin: func() {
					require.Equal(t, maxRateLimitWait, time.Since(start), "no read transaction may be open during the wait")
				}}
				f.stream.protocol = protocol.ID(tc.protocol)
				setTokens(f.handlers.rateLimiter, f.stream, 0, 0.1)

				require.NoError(t, tc.serve(f, t))
			})

			columns, _ := decodeColumnChunks(t, f.stream.response.Bytes())
			require.Equal(t, tc.want, columns)
		})
	}
}

func TestRateLimitedColumnScanTime(t *testing.T) {
	const probeTime = 300 * time.Millisecond
	for _, tc := range []struct {
		name    string
		refill  float64
		waited  time.Duration
		scanned time.Duration
	}{
		{"paid", 255.0 / 2, 2 * time.Second, 5100 * time.Millisecond},
		{"not paid", 0.1, 4 * time.Second, 1200 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newColumnHandlerFixture(t, 0, 128)
			f.store.stored = func(int64) bool { return false }
			f.store.onProbe = func(int) { time.Sleep(probeTime) }
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				f.handlers.ctx = t.Context()
				f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(start.Add(-time.Hour).Unix()), common.Hash{}, f.handlers.beaconConfig)
				f.stream.protocol = protocol.ID(communication.DataColumnSidecarsByRangeProtocolV1)
				setTokens(f.handlers.rateLimiter, f.stream, 0, tc.refill)

				require.ErrorIs(t, f.serveByRange(t), context.DeadlineExceeded)

				require.Equal(t, tc.waited+tc.scanned, time.Since(start))
			})
			require.Zero(t, f.stream.response.Len())
		})
	}
}

func TestRateLimitedColumnResponseDoesNotLookUpRootsAfterTheLimit(t *testing.T) {
	f := newColumnHandlerFixture(t, 0, 1)
	servedRoot, failingRoot := common.Hash{0x42}, common.Hash{0x43}
	lookups := &slotLookupDB{RwDB: f.db, failRoot: failingRoot, lookups: map[common.Hash]int{}}
	f.handlers.indiciesDB = lookups
	f.prepareByRoots(t, servedRoot, failingRoot)
	synctest.Test(t, func(t *testing.T) {
		f.handlers.ctx = t.Context()
		f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Add(-time.Hour).Unix()), common.Hash{}, f.handlers.beaconConfig)
		setTokens(f.handlers.rateLimiter, f.stream, 0, 0.1)

		require.NoError(t, runHandler(t, f.handlers, f.stream, f.handlers.dataColumnSidecarsByRootHandler))
	})

	columns, _ := decodeColumnChunks(t, f.stream.response.Bytes())
	require.Equal(t, []uint64{0}, columns)
	require.Equal(t, map[common.Hash]int{servedRoot: 1}, lookups.lookups)
}

func TestRateLimitedColumnResponsesStartTheBudgetAfterTheWait(t *testing.T) {
	const wait = 3 * time.Second
	for _, tc := range []struct {
		name          string
		protocol      string
		serve         func(*columnHandlerFixture, *testing.T) error
		columns       int
		cost          float64
		step          time.Duration
		want          []uint64
		wantDeadlines []time.Duration
	}{
		{
			name:          "by range",
			protocol:      communication.DataColumnSidecarsByRangeProtocolV1,
			serve:         (*columnHandlerFixture).serveByRange,
			columns:       2,
			cost:          3,
			step:          10500 * time.Millisecond,
			want:          []uint64{0, 1, 0, 1},
			wantDeadlines: []time.Duration{10 * time.Second, 20500 * time.Millisecond, 31 * time.Second, 40 * time.Second},
		},
		{
			name:          "by root",
			protocol:      communication.DataColumnSidecarsByRootProtocolV1,
			serve:         (*columnHandlerFixture).serveByRoot,
			columns:       5,
			cost:          4,
			step:          9 * time.Second,
			want:          []uint64{0, 1, 2, 3},
			wantDeadlines: []time.Duration{10 * time.Second, 19 * time.Second, 28 * time.Second, 37 * time.Second},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newColumnHandlerFixture(t, tc.step, tc.columns)
			received := f.clock.now()
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				f.handlers.ctx = t.Context()
				f.handlers.now = func() time.Time { return f.clock.now().Add(time.Since(start)) }
				f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(start.Add(-time.Hour).Unix()), common.Hash{}, f.handlers.beaconConfig)
				f.stream.protocol = protocol.ID(tc.protocol)
				setTokens(f.handlers.rateLimiter, f.stream, 0, tc.cost/wait.Seconds())

				require.NoError(t, tc.serve(f, t))

				require.Equal(t, wait, time.Since(start))
			})

			columns, _ := decodeColumnChunks(t, f.stream.response.Bytes())
			require.Equal(t, tc.want, columns)
			var deadlines []time.Duration
			for _, deadline := range f.stream.writeDeadlines {
				deadlines = append(deadlines, deadline.Sub(received.Add(wait)))
			}
			require.Equal(t, tc.wantDeadlines, deadlines)
		})
	}
}

func TestRateLimitedBlobResponseIsCutToTheFirstBlockAfterTheLongestWait(t *testing.T) {
	_, db := setupStore(t)
	store := tests.NewMockBlockReader()
	cfg := clparams.MainnetBeaconConfig
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	blocks := populateDatabaseWithBlocks(t, store, tx, 100, 1)
	require.NoError(t, tx.Commit())
	storage := blob_storage.NewBlobStore(mdbxtest.NewTestDB(t, dbcfg.ChainDB), afero.NewMemMapFs())
	ids := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](2, 40)
	for _, block := range blocks {
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, getTestBlobSidecars(block.SignedBeaconBlockHeader())))
		ids.Append(&cltypes.BlobIdentifier{BlockRoot: root, Index: 0})
	}
	c := &ConsensusHandlers{beaconConfig: &cfg, blobsStorage: storage}
	for _, tc := range []struct {
		name     string
		protocol string
		request  ssz.EncodableSSZ
		handler  func(network.Stream) error
		full     int
		cut      int
	}{
		{"by range", communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: 100, Count: 2}, c.blobsSidecarsByRangeHandlerDeneb, 8, 4},
		{"by root", communication.BlobSidecarByRootProtocolV1, ids, c.blobsSidecarsByIdsHandlerDeneb, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c.ctx = t.Context()
				c.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Add(-time.Hour).Unix()), common.Hash{}, &cfg)
				c.rateLimiter = newPeerRateLimiter()
				c.indiciesDB = db
				full := newHandlerTestStream(t, tc.protocol, tc.request)
				require.NoError(t, runHandler(t, c, full, tc.handler))
				require.Len(t, responseChunkEnds(t, full.response.Bytes()), tc.full)
				stream := newExpiringTestStream(t, tc.protocol, tc.request)
				setTokens(c.rateLimiter, stream, 0, 0.1)
				c.indiciesDB = beginHookDB{RoDB: db, onBegin: func() {
					require.Equal(t, maxRateLimitWait, time.Since(stream.start), "no read transaction may be open during the wait")
				}}

				require.NoError(t, runHandler(t, c, stream, tc.handler))

				require.Equal(t, maxRateLimitWait+time.Duration(tc.cut)*stream.chunkTime, time.Since(stream.start))
				require.Len(t, responseChunkEnds(t, stream.response.Bytes()), tc.cut)
			})
		})
	}
}

func TestRateLimitedLightClientResponseIsCutToOneUpdateAfterTheLongestWait(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	fc := mock_services.NewForkChoiceStorageMock(t)
	first := cfg.SyncCommitteePeriod(altairSlot) + 1
	for period := first; period < first+3; period++ {
		update := cltypes.NewLightClientUpdate(clparams.AltairVersion, &cfg)
		update.AttestedHeader.Beacon.Slot = period * cfg.SlotsPerEpoch * cfg.EpochsPerSyncCommitteePeriod
		fc.LCUpdates[period] = update
	}
	currentSlot := getEthClock(t).GetCurrentSlot()
	synctest.Test(t, func(t *testing.T) {
		c := &ConsensusHandlers{
			ctx: t.Context(), beaconConfig: &cfg, forkChoiceReader: fc, rateLimiter: newPeerRateLimiter(),
			ethClock: eth_clock.NewEthereumClock(uint64(time.Now().Unix())-currentSlot*cfg.SecondsPerSlot, common.Hash{}, &cfg),
		}
		request := &cltypes.LightClientUpdatesByRangeRequest{StartPeriod: first, Count: 3}
		full := newHandlerTestStream(t, communication.LightClientUpdatesByRangeProtocolV1, request)
		require.NoError(t, c.lightClientUpdatesByRangeHandler(full))
		require.Len(t, responseChunkEnds(t, full.response.Bytes()), 3)
		stream := newExpiringTestStream(t, communication.LightClientUpdatesByRangeProtocolV1, request)
		setTokens(c.rateLimiter, stream, 0, 0.1)

		require.NoError(t, c.lightClientUpdatesByRangeHandler(stream))

		require.Equal(t, maxRateLimitWait+stream.chunkTime, time.Since(stream.start))
		require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 1)
	})
}

func TestStreamHandlerServesAfterTheLongestAdmissionWait(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })
	peerID := peer.ID("waiting-peer")
	key := peerProtocolKey{peerID: peerID.String(), protocol: communication.PingProtocolV1}
	synctest.Test(t, func(t *testing.T) {
		c := &ConsensusHandlers{ctx: t.Context(), host: h, rateLimiter: newPeerRateLimiter()}
		stream := &deadlineRecordingStream{
			conn:   &remotePeerConn{peerID: peerID},
			opened: time.Now().Add(-maxRateLimitWait),
			onClose: func() {
				require.NotContains(t, c.rateLimiter.concurrency, key, "the slot must be free before the peer sees the end of the response")
			},
		}
		setTokens(c.rateLimiter, stream, 0, 0.1)
		start := time.Now()
		var servedAfter time.Duration

		c.wrapStreamHandler(key.protocol, func(network.Stream) error {
			servedAfter = time.Since(start)
			require.Equal(t, 1, c.rateLimiter.concurrency[key].count)
			return nil
		})(stream)

		require.Equal(t, 4*time.Second, servedAfter, "the wait must start when the stream takes its slot")
		require.Equal(t, []int{0, 0}, stream.deadlineAfterBytes, "the stream deadline must be renewed after the wait")
		require.Zero(t, stream.written)
		require.True(t, stream.closed)
		require.False(t, stream.reset)
	})
}

func TestStreamHandlersServeTwoRequestsOfAProtocolAtATime(t *testing.T) {
	const laterChunkTime = 9 * time.Second
	f := newSlowLinkFixture(t)
	f.handlers.me = testLocalNode(t)
	db := f.handlers.indiciesDB
	for _, envelope := range f.envelopes {
		_, err := envelope.EncodeSSZ(nil)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		name      string
		chunkTime time.Duration
		tokenWait time.Duration
	}{
		{"short wait for a slot", 500 * time.Millisecond, 0},
		{"slot wait longer than the longest wait for tokens", 3 * time.Second, 0},
		{"slot wait after a wait for tokens", 3 * time.Second, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f.reset(t)
				start := time.Now()
				var mu sync.Mutex
				var began []time.Duration
				f.handlers.indiciesDB = beginHookDB{RoDB: db, onBegin: func() {
					mu.Lock()
					defer mu.Unlock()
					began = append(began, time.Since(start))
				}}
				var wg sync.WaitGroup
				var first, second []*slowLinkStream
				for _, request := range f.cases() {
					for range maxConcurrentRequests {
						first = append(first, f.start(t, &wg, request, "peer", tc.chunkTime))
					}
				}
				for _, request := range f.cases() {
					if tc.tokenWait > 0 {
						setTokens(f.handlers.rateLimiter, newPeerTestStream(t, request, "peer"), maxConcurrentRequests, maxConcurrentRequests*(slowLinkChunks-1)/tc.tokenWait.Seconds())
					}
					for range maxConcurrentRequests {
						second = append(second, f.start(t, &wg, request, "peer", laterChunkTime))
					}
				}
				otherPeer := f.start(t, &wg, f.cases()[0], "other-peer", 0)
				ping := f.start(t, &wg, slowLinkCase{"ping", communication.PingProtocolV1, &cltypes.Ping{}}, "peer", 0)
				lightClient := f.start(t, &wg, slowLinkCase{"light client updates", communication.LightClientUpdatesByRangeProtocolV1, &cltypes.LightClientUpdatesByRangeRequest{Count: 1}}, "peer", 0)
				wg.Wait()

				slotFree := slowLinkChunks * tc.chunkTime
				wantBegan := make([]time.Duration, len(first)+1, len(first)+1+len(second))
				for range second {
					wantBegan = append(wantBegan, slotFree)
				}
				require.Equal(t, wantBegan, began)
				for _, stream := range first {
					require.Len(t, responseChunkEnds(t, stream.response.Bytes()), slowLinkChunks)
					require.Equal(t, slotFree, stream.ended)
					require.False(t, stream.reset)
					require.True(t, stream.closed)
				}
				for _, stream := range second {
					require.Len(t, responseChunkEnds(t, stream.response.Bytes()), 4)
					require.Equal(t, slotFree+4*laterChunkTime, stream.ended)
					require.Equal(t, slotFree+StreamDeadline, stream.streamEnd)
					require.False(t, stream.reset)
					require.True(t, stream.closed)
				}
				require.Len(t, responseChunkEnds(t, otherPeer.response.Bytes()), slowLinkChunks)
				require.Zero(t, otherPeer.ended, "another peer must not wait")
				require.Equal(t, byte(SuccessfulResponsePrefix), ping.response.Bytes()[0])
				require.Zero(t, ping.ended, "a ping must not wait for a slot")
				require.Zero(t, lightClient.ended, "light client updates are in memory, so they need no slot")
				require.False(t, lightClient.reset)
				require.Empty(t, f.handlers.rateLimiter.concurrency)
			})
		})
	}
}

func (f *slowLinkFixture) takeAllSlots(t *testing.T, protocol string) *semaphore.Weighted {
	t.Helper()
	f.reset(t)
	rl, peerID := f.handlers.rateLimiter, peer.ID("peer").String()
	require.True(t, rl.acquireConcurrency(peerID, protocol))
	running, _, err := rl.startRequest(t.Context(), peerID, protocol)
	require.NoError(t, err)
	require.True(t, running.TryAcquire(maxConcurrentRequests-1))
	require.False(t, running.TryAcquire(1), "no slot must be left")
	return running
}

func (f *slowLinkFixture) serveWithoutFreeSlot(t *testing.T, tc slowLinkCase, stopAfter time.Duration) (stream *slowLinkStream) {
	t.Helper()
	db := f.handlers.indiciesDB
	defer func() { f.handlers.indiciesDB = db }()
	began := false
	f.handlers.indiciesDB = beginHookDB{RoDB: db, onBegin: func() { began = true }}
	synctest.Test(t, func(t *testing.T) {
		f.takeAllSlots(t, tc.protocol)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		f.handlers.ctx = ctx
		var wg sync.WaitGroup
		stream = f.start(t, &wg, tc, "peer", 0)
		time.Sleep(stopAfter)
		stop()
		wg.Wait()
	})
	require.False(t, began, "no read transaction without a slot")
	return stream
}

func TestStreamHandlersThatReadTheDBNeedASlot(t *testing.T) {
	f := newSlowLinkFixture(t)
	blobs := solid.NewStaticListSSZ[*cltypes.BlobIdentifier](1, 40)
	blobs.Append(&cltypes.BlobIdentifier{BlockRoot: f.roots[0]})
	columnRoots := solid.NewDynamicListSSZ[*cltypes.DataColumnsByRootIdentifier](1)
	columnRoots.Append(&cltypes.DataColumnsByRootIdentifier{BlockRoot: f.roots[0], Columns: f.columns})
	for _, tc := range append(f.cases(),
		slowLinkCase{"blobs by range", communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: slowLinkStartSlot, Count: 1}},
		slowLinkCase{"blobs by root", communication.BlobSidecarByRootProtocolV1, blobs},
		slowLinkCase{"columns by range", communication.DataColumnSidecarsByRangeProtocolV1, &cltypes.ColumnSidecarsByRangeRequest{StartSlot: slowLinkStartSlot, Count: 1, Columns: f.columns}},
		slowLinkCase{"columns by root", communication.DataColumnSidecarsByRootProtocolV1, columnRoots},
	) {
		t.Run(tc.name, func(t *testing.T) {
			stream := f.serveWithoutFreeSlot(t, tc, time.Minute)

			require.Equal(t, time.Minute, stream.ended, "the request must wait until the node stops")
			require.Zero(t, stream.response.Len())
		})
	}
}

func TestStartDBRequestRefusesAStreamWithoutTheWrapper(t *testing.T) {
	c := &ConsensusHandlers{ctx: t.Context(), rateLimiter: newPeerRateLimiter()}
	stream := newHandlerTestStream(t, communication.BeaconBlocksByRangeProtocolV2, &cltypes.BeaconBlocksByRangeRequest{Count: 1, Step: 1})

	_, _, err := c.startDBRequest(stream, 0)

	require.ErrorContains(t, err, "cannot limit the DB requests")
}

func TestStreamHandlersAnswerAFutureRangeAtOnce(t *testing.T) {
	f := newSlowLinkFixture(t)
	const futureSlot = 5000
	for _, tc := range append(f.rangeCases(futureSlot),
		slowLinkCase{"blocks", communication.BeaconBlocksByRangeProtocolV2, &cltypes.BeaconBlocksByRangeRequest{StartSlot: futureSlot, Count: 1, Step: 1}},
		slowLinkCase{"blobs", communication.BlobSidecarByRangeProtocolV1, &cltypes.BlobsByRangeRequest{StartSlot: futureSlot, Count: 1}},
	) {
		t.Run(tc.name, func(t *testing.T) {
			stream := f.serveWithoutFreeSlot(t, tc, time.Minute)

			require.Zero(t, stream.ended)
			require.False(t, stream.reset)
			require.Zero(t, stream.response.Len())
		})
	}
}

func TestEnvelopeRangePrunedDuringTheSlotWaitIsUnavailable(t *testing.T) {
	f := newSlowLinkFixture(t)
	f.fc.LowestAvailableSlotVal = new(uint64)
	synctest.Test(t, func(t *testing.T) {
		running := f.takeAllSlots(t, communication.ExecutionPayloadEnvelopesByRangeProtocolV1)
		var wg sync.WaitGroup
		stream := f.start(t, &wg, slowLinkCase{"envelopes by range", communication.ExecutionPayloadEnvelopesByRangeProtocolV1, &cltypes.ExecutionPayloadEnvelopesByRangeRequest{StartSlot: slowLinkStartSlot, Count: 1}}, "peer", 0)

		*f.fc.LowestAvailableSlotVal = slowLinkStartSlot + 1
		running.Release(1)
		wg.Wait()

		require.Equal(t, []byte{ResourceUnavailablePrefix}, stream.response.Next(1))
	})
}

func TestStreamHandlersReadTheCurrentSlotAfterTheSlotWait(t *testing.T) {
	f := newSlowLinkFixture(t)
	db, cfg := f.handlers.indiciesDB, f.handlers.beaconConfig
	for _, tc := range f.rangeCases(slowLinkStartSlot) {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				running := f.takeAllSlots(t, tc.protocol)
				began := false
				f.handlers.indiciesDB = beginHookDB{RoDB: db, onBegin: func() { began = true }}
				var wg sync.WaitGroup
				stream := f.start(t, &wg, tc, "peer", 0)

				f.handlers.ethClock = eth_clock.NewEthereumClock(uint64(time.Now().Unix())-(slowLinkStartSlot-1)*cfg.SecondsPerSlot, common.Hash{}, cfg)
				running.Release(1)
				wg.Wait()

				require.False(t, began, "no read transaction for a future range")
				require.False(t, stream.reset)
				require.Zero(t, stream.response.Len())
			})
		})
	}
}

func TestStreamHandlersWaitForTokensWithoutASlot(t *testing.T) {
	f := newSlowLinkFixture(t)
	synctest.Test(t, func(t *testing.T) {
		f.reset(t)
		var wg sync.WaitGroup
		var waiting []*slowLinkStream
		request := f.blockCases()[0]
		setTokens(f.handlers.rateLimiter, newPeerTestStream(t, request, "peer"), maxConcurrentRequests+1, 0.1)
		for range maxConcurrentRequests {
			waiting = append(waiting, f.start(t, &wg, request, "peer", 0))
		}

		oneBlock := f.start(t, &wg, slowLinkCase{"one block", request.protocol, &cltypes.BeaconBlocksByRangeRequest{StartSlot: slowLinkStartSlot, Count: 1, Step: 1}}, "peer", 0)
		wg.Wait()

		for _, stream := range waiting {
			require.Equal(t, maxRateLimitWait, stream.ended)
		}
		require.Zero(t, oneBlock.ended, "requests that wait for tokens must not take the slots")
		require.Len(t, responseChunkEnds(t, oneBlock.response.Bytes()), 1)
	})
}

func TestStreamHandlerReleasesTheSlotOfAFailedRequest(t *testing.T) {
	f := newSlowLinkFixture(t)
	request := f.blockCases()[0]
	key := peerProtocolKey{peerID: peer.ID("peer").String(), protocol: request.protocol}
	for _, tc := range []struct {
		name string
		fail func() error
	}{
		{"error", func() error { return errors.New("test failure") }},
		{"panic", func() error { panic("test failure") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.reset(t)
			rl := f.handlers.rateLimiter
			require.True(t, rl.acquireConcurrency(key.peerID, key.protocol))
			stream := &slowLinkStream{envelopeHandlerStream: *newPeerTestStream(t, request, "peer"), start: time.Now()}

			f.handlers.wrapStreamHandler(key.protocol, func(s network.Stream) error {
				_, _, err := f.handlers.startDBRequest(s, 0)
				require.NoError(t, err)
				require.False(t, rl.concurrency[key].running.TryAcquire(maxConcurrentRequests), "the request must hold a slot")
				return tc.fail()
			})(stream)

			require.True(t, stream.reset)
			require.Equal(t, 1, rl.concurrency[key].count)
			require.True(t, rl.concurrency[key].running.TryAcquire(maxConcurrentRequests), "all slots must be free")
		})
	}
}
