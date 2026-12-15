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

package sentinel

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/sentinel/communication"
	"github.com/erigontech/erigon/cl/sentinel/communication/ssz_snappy"
	"github.com/erigontech/erigon/cl/sentinel/handshake"
	"github.com/erigontech/erigon/cl/sentinel/httpreqresp"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
)

var refreshDigest = common.Bytes4{1, 2, 3, 4}

// refreshEnv is a sentinel whose connected peers answer status through a fake req/resp handler.
type refreshEnv struct {
	s      *Sentinel
	heads  *p2p.PeerHeads
	clock  eth_clock.EthereumClock
	cancel context.CancelFunc
	peers  []peer.ID

	mu       sync.Mutex
	headOf   map[string]uint64
	gate     chan struct{}
	hangPeer string
	hanging  atomic.Bool
	calls    atomic.Int32
	inFlight atomic.Int32
	peak     atomic.Int32
}

func newRefreshEnv(t *testing.T, peerCount int, headSlot uint64) *refreshEnv {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	heads := p2p.NewPeerHeads(local.Network())
	local.Network().Notify(heads)

	env := &refreshEnv{heads: heads, headOf: map[string]uint64{}}
	for range peerCount {
		remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = remote.Close() })
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
		env.peers = append(env.peers, remote.ID())
		env.headOf[remote.ID().String()] = headSlot
	}

	clock := eth_clock.NewMockEthereumClock(gomock.NewController(t))
	clock.EXPECT().CurrentForkDigest().Return(refreshDigest, nil).AnyTimes()
	clock.EXPECT().GetCurrentEpoch().Return(uint64(0)).AnyTimes()
	clock.EXPECT().GetCurrentSlot().Return(uint64(10_000)).AnyTimes()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	env.cancel = cancel
	env.clock = clock
	env.s = &Sentinel{
		ctx:        ctx,
		p2p:        stubP2P{host: local, heads: heads},
		logger:     log.New(),
		handshaker: handshake.New(ctx, clock, &clparams.MainnetBeaconConfig, http.HandlerFunc(env.serveStatus), nil, heads),
	}
	return env
}

func (e *refreshEnv) serveStatus(w http.ResponseWriter, r *http.Request) {
	pid := r.Header.Get("REQRESP-PEER-ID")
	e.calls.Add(1)
	cur := e.inFlight.Add(1)
	defer e.inFlight.Add(-1)
	for {
		peak := e.peak.Load()
		if cur <= peak || e.peak.CompareAndSwap(peak, cur) {
			break
		}
	}
	e.mu.Lock()
	gate, head, hangPeer := e.gate, e.headOf[pid], e.hangPeer
	hang := hangPeer == pid
	e.mu.Unlock()
	if hang {
		e.hanging.Store(true)
		<-r.Context().Done()
		return
	}
	for hangPeer != "" && !e.hanging.Load() {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(time.Millisecond):
		}
	}
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	var body bytes.Buffer
	if err := ssz_snappy.EncodeAndWrite(&body, &cltypes.Status{ForkDigest: refreshDigest, HeadSlot: head}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("REQRESP-RESPONSE-CODE", "0")
	w.Header().Set("REQRESP-TOPIC", communication.StatusProtocolV1)
	_, _ = w.Write(body.Bytes())
}

func (e *refreshEnv) setHead(headSlot uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for pid := range e.headOf {
		e.headOf[pid] = headSlot
	}
}

func (e *refreshEnv) setGate(gate chan struct{}) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.gate = gate
}

// startLoop runs the refresh loop on ticks and returns a channel that closes when it ends.
func (e *refreshEnv) startLoop(t *testing.T, ticks <-chan time.Time) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.s.statusRefreshLoop(ticks)
	}()
	t.Cleanup(func() {
		e.cancel()
		<-done
	})
	return done
}

func TestStatusRefreshSamplesConnectedPeersBeforeTheFirstTick(t *testing.T) {
	env := newRefreshEnv(t, 3, 900)
	env.startLoop(t, make(chan time.Time))
	require.Eventually(t, func() bool { return env.heads.MostPeersAheadOf(899) }, 5*time.Second, 5*time.Millisecond)
}

func TestStatusRefreshLimitsConcurrentCalls(t *testing.T) {
	env := newRefreshEnv(t, 20, 900)
	gate := make(chan struct{})
	env.setGate(gate)
	env.startLoop(t, make(chan time.Time))

	require.Eventually(t, func() bool { return env.inFlight.Load() == statusRefreshWorkers }, 5*time.Second, time.Millisecond)
	close(gate)
	require.Eventually(t, func() bool { return env.calls.Load() == 20 && env.inFlight.Load() == 0 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, statusRefreshWorkers, env.peak.Load())
}

func TestStatusRefreshSamplesPeersBehindAHangingPeer(t *testing.T) {
	env := newRefreshEnv(t, 2, 900)
	env.hangPeer = env.peers[0].String()
	env.startLoop(t, make(chan time.Time))

	require.Eventually(t, func() bool { return env.heads.MostPeersAheadOf(899) }, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return env.inFlight.Load() == 1 }, 5*time.Second, time.Millisecond, "the hanging peer is still waiting")
}

func TestStatusRefreshStopsWhenTheContextIsCancelled(t *testing.T) {
	env := newRefreshEnv(t, 20, 900)
	env.setGate(make(chan struct{}))
	done := env.startLoop(t, make(chan time.Time))
	require.Eventually(t, func() bool { return env.inFlight.Load() == statusRefreshWorkers }, 5*time.Second, time.Millisecond)

	env.cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the refresh loop did not stop")
	}
	require.Eventually(t, func() bool { return env.inFlight.Load() == 0 }, 5*time.Second, time.Millisecond)
	require.EqualValues(t, statusRefreshWorkers, env.calls.Load(), "queued peers are not called after the cancel")
}

func TestStatusRefreshRunsOnePassPerTickWithoutOverlap(t *testing.T) {
	env := newRefreshEnv(t, 12, 900)
	ticks := make(chan time.Time, 1)
	env.startLoop(t, ticks)
	require.Eventually(t, func() bool { return env.calls.Load() == 12 && env.inFlight.Load() == 0 }, 5*time.Second, time.Millisecond)
	require.False(t, env.heads.MostPeersAheadOf(900))

	env.setHead(950)
	ticks <- time.Now()
	require.Eventually(t, func() bool { return env.heads.MostPeersAheadOf(949) && !env.heads.MostPeersAheadOf(950) }, 5*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return env.calls.Load() == 24 && env.inFlight.Load() == 0 }, 5*time.Second, time.Millisecond)

	gate := make(chan struct{})
	env.setGate(gate)
	ticks <- time.Now()
	require.Eventually(t, func() bool { return env.inFlight.Load() == statusRefreshWorkers }, 5*time.Second, time.Millisecond)
	ticks <- time.Now()
	require.Never(t, func() bool { return env.calls.Load() > 24+statusRefreshWorkers }, 200*time.Millisecond, 5*time.Millisecond,
		"a tick during a pass must not start another pass")
	require.EqualValues(t, statusRefreshWorkers, env.peak.Load())

	close(gate)
	require.Eventually(t, func() bool { return env.calls.Load() == 48 }, 5*time.Second, time.Millisecond, "the pending tick runs one more pass")
}

func TestStatusRefreshDoesNotDialAPeerThatLeft(t *testing.T) {
	env := newRefreshEnv(t, 0, 0)
	local := env.s.p2p.Host()
	env.s.handshaker = handshake.New(env.s.ctx, env.clock, &clparams.MainnetBeaconConfig, httpreqresp.NewRequestHandler(local), nil, env.heads)

	gate := make(chan struct{})
	asked := make(chan peer.ID, statusRefreshWorkers+1)
	waiting := map[peer.ID]bool{}
	for range statusRefreshWorkers + 1 {
		remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		require.NoError(t, err)
		t.Cleanup(func() { _ = remote.Close() })
		remote.SetStreamHandler(protocol.ID(communication.StatusProtocolV1), func(stream network.Stream) {
			defer stream.Close()
			asked <- remote.ID()
			<-gate
		})
		require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
		waiting[remote.ID()] = true
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		env.s.refreshPeerStatuses()
	}()
	for range statusRefreshWorkers {
		delete(waiting, <-asked)
	}
	require.Len(t, waiting, 1)
	for left := range waiting {
		require.NoError(t, local.Network().ClosePeer(left))
		close(gate)
		<-done
		require.Equal(t, network.NotConnected, local.Network().Connectedness(left))
	}
}

func TestStartRefreshesPeersConnectedBeforeIt(t *testing.T) {
	ethClock := getEthClock(t)
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	manager := newTestP2PManager(t, ethClock)
	s, err := New(t.Context(), &SentinelConfig{
		P2PConfig: p2p.P2PConfig{NetworkConfig: networkConfig, BeaconConfig: beaconConfig, MaxPeerCount: 100},
	}, ethClock, nil, nil, nil, log.New(), nil, nil, newMockPeerDasStateReader(t), manager)
	require.NoError(t, err)
	t.Cleanup(s.cancel)

	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = remote.Close() })
	digest, err := ethClock.CurrentForkDigest()
	require.NoError(t, err)
	remote.SetStreamHandler(protocol.ID(communication.StatusProtocolV1), func(stream network.Stream) {
		defer stream.Close()
		_, _ = io.Copy(io.Discard, stream)
		_, _ = stream.Write([]byte{0})
		_ = ssz_snappy.EncodeAndWrite(stream, &cltypes.Status{ForkDigest: digest, HeadSlot: 1})
	})
	require.NoError(t, manager.Host().Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))

	_, err = s.Start()
	require.NoError(t, err)
	require.Eventually(t, func() bool { return manager.PeerHeads().MostPeersAheadOf(0) }, 10*time.Second, 10*time.Millisecond)
}

func TestStatusRefreshIntervalIsHalfAnEpoch(t *testing.T) {
	_, mainnet := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	require.Equal(t, 192*time.Second, statusRefreshInterval(mainnet))
	_, gnosis := clparams.GetConfigsByNetwork(chainspec.GnosisChainID)
	require.Equal(t, 40*time.Second, statusRefreshInterval(gnosis))
}
