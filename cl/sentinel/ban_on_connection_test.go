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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/metrics"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/p2p"
	"github.com/erigontech/erigon/cl/sentinel/peers"
	"github.com/erigontech/erigon/common/log/v3"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/p2p/discover"
)

// stubP2P satisfies p2p.P2PManager with only the host the connection handler needs.
type stubP2P struct {
	host          host.Host
	ps            *pubsub.PubSub
	lastUseful    map[peer.ID]time.Time
	lostDuplicate bool
}

func (s stubP2P) Pubsub() *pubsub.PubSub                      { return s.ps }
func (s stubP2P) Host() host.Host                             { return s.host }
func (s stubP2P) SetDialPolicy(func(peer.ID) bool)            {}
func (s stubP2P) SetRefusePolicy(func(peer.ID) bool)          {}
func (s stubP2P) BandwidthCounter() *metrics.BandwidthCounter { return nil }
func (s stubP2P) UDPv5Listener() *discover.UDPv5              { return nil }
func (s stubP2P) SetENRAttSubnets(subnets []uint64)           {}
func (s stubP2P) UpdateENRSyncNets(subnetIndex int, on bool)  {}
func (s stubP2P) MarkPeerUseful(peer.ID)                      {}
func (s stubP2P) PeerLastUseful(pid peer.ID) (time.Time, bool) {
	t, ok := s.lastUseful[pid]
	return t, ok
}
func (s stubP2P) PeerHeads() *p2p.PeerHeads         { return nil }
func (s stubP2P) ConsumeDuplicateLoss(peer.ID) bool { return s.lostDuplicate }

func testSentinel(t *testing.T, h host.Host) *Sentinel {
	t.Helper()
	return &Sentinel{
		peers:  peers.NewPool(h),
		p2p:    stubP2P{host: h},
		cfg:    &SentinelConfig{P2PConfig: p2p.P2PConfig{MaxPeerCount: 100}},
		logger: log.New(),
	}
}

// connectedPair returns a host acting as the local node and a peer connected to it.
func connectedPair(t *testing.T) (host.Host, host.Host) {
	return connectedPairWithListenAddr(t, "/ip4/127.0.0.1/tcp/0")
}

func connectedPairWithListenAddr(t *testing.T, listenAddr string) (host.Host, host.Host) {
	t.Helper()
	local, err := libp2p.New(libp2p.NoListenAddrs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })

	remote, err := libp2p.New(libp2p.ListenAddrStrings(listenAddr))
	require.NoError(t, err)
	t.Cleanup(func() { _ = remote.Close() })

	require.NoError(t, local.Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}))
	require.Equal(t, network.Connected, local.Network().Connectedness(remote.ID()))
	return local, remote
}

func waitDisconnected(t *testing.T, local host.Host, pid peer.ID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for local.Network().Connectedness(pid) == network.Connected {
		if time.Now().After(deadline) {
			t.Fatal("peer was still connected: the ban did not close it")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestBannedPeerIsClosedInsteadOfHandshaked(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)
	s.peers.SetBanStatus(remote.ID(), true)

	kept := s.handleNewConnection(remote.ID(), network.DirUnknown, nil, func() (bool, error) {
		t.Error("a banned peer must not be handshaked")
		return false, nil
	})
	require.False(t, kept)
	waitDisconnected(t, local, remote.ID())
}

// The connection callback must route through that check: onConnection is what libp2p calls,
// and it is the only path an inbound connection takes.
func TestOnConnectionClosesABannedPeer(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)
	s.peers.SetBanStatus(remote.ID(), true)

	conns := local.Network().ConnsToPeer(remote.ID())
	require.NotEmpty(t, conns)
	s.onConnection(local.Network(), conns[0])

	waitDisconnected(t, local, remote.ID())
}

// Closing a duplicate connection can cut a status handshake that ran over it. The peer is still
// connected, so the handshake is retried instead of counted as a failure.
func TestHandshakeCutByADuplicateCloseIsRetried(t *testing.T) {
	for _, lostDuplicate := range []bool{true, false} {
		local, remote := connectedPair(t)
		s := testSentinel(t, local)
		s.p2p = stubP2P{host: local, lostDuplicate: lostDuplicate}
		calls := 0
		kept := s.handleNewConnection(remote.ID(), network.DirOutbound, nil, func() (bool, error) {
			calls++
			if calls == 1 {
				return false, errors.New("stream reset")
			}
			return true, nil
		})
		require.True(t, kept)
		failures, _ := s.peers.RecordHandshakeFailure(remote.ID())
		if lostDuplicate {
			require.Equal(t, 2, calls)
			require.Equal(t, 1, failures, "the cut handshake must not count as a failure")
		} else {
			require.Equal(t, 1, calls)
			require.Equal(t, 2, failures)
		}
	}
}

// A status response cut while its body is read fails to decode, which ValidatePeer reports like a
// fork mismatch. Right after a duplicate close it is retried, so the peer keeps its connection.
func TestStatusReadCutByADuplicateCloseIsRetried(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)
	s.p2p = stubP2P{host: local, lostDuplicate: true}
	calls := 0
	kept := s.handleNewConnection(remote.ID(), network.DirOutbound, nil, func() (bool, error) {
		calls++
		return calls > 1, nil
	})
	require.True(t, kept)
	require.Equal(t, 2, calls)
	require.Equal(t, network.Connected, local.Network().Connectedness(remote.ID()))

	kept = s.handleNewConnection(remote.ID(), network.DirOutbound, nil, func() (bool, error) { return false, nil })
	require.False(t, kept, "a fork mismatch on the retry still disconnects the peer")
}

// A duplicate close leaves the peer connected, so a peer with no connection left is not excused.
func TestDuplicateLossDoesNotExcuseAPeerThatIsGone(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)
	s.p2p = stubP2P{host: local, lostDuplicate: true}
	require.True(t, s.ConsumeDuplicateLoss(remote.ID()))
	require.NoError(t, local.Network().ClosePeer(remote.ID()))
	waitDisconnected(t, local, remote.ID())
	require.False(t, s.ConsumeDuplicateLoss(remote.ID()))
}

func TestOnConnectionLogsActualTransport(t *testing.T) {
	tests := []struct {
		name       string
		listenAddr string
		transport  string
	}{
		{name: "TCP", listenAddr: "/ip4/127.0.0.1/tcp/0", transport: "tcp"},
		{name: "QUIC", listenAddr: "/ip4/127.0.0.1/udp/0/quic-v1", transport: "quic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			local, remote := connectedPairWithListenAddr(t, tt.listenAddr)
			s := testSentinel(t, local)
			s.peers.SetBanStatus(remote.ID(), true)
			var output bytes.Buffer
			s.logger = log.New()
			s.logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))

			conns := local.Network().ConnsToPeer(remote.ID())
			require.NotEmpty(t, conns)
			conn := conns[0]
			s.onConnection(local.Network(), conn)
			waitDisconnected(t, local, remote.ID())

			logs := output.String()
			require.Contains(t, logs, fmt.Sprintf("peer=%s", remote.ID()))
			require.Contains(t, logs, "direction=Outbound")
			require.Contains(t, logs, fmt.Sprintf("addr=%s", conn.RemoteMultiaddr()))
			require.Contains(t, logs, fmt.Sprintf("transport=%s", tt.transport))
			require.Contains(t, logs, "Closing refused peer connection")
		})
	}
}

func TestRepeatedHandshakeFailuresStopOutboundDials(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)

	failing := func() (bool, error) {
		return false, errors.New("stream reset")
	}

	for range 3 {
		require.True(t, s.handleNewConnection(remote.ID(), network.DirUnknown, nil, failing),
			"a transport error keeps the peer: it may still serve gossip")
	}
	require.NoError(t, local.Network().ClosePeer(remote.ID()))
	waitDisconnected(t, local, remote.ID())
	require.False(t, s.peers.Dialable(remote.ID()))

	err := s.ConnectWithPeer(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}, nil)
	require.EqualError(t, err, "peer is not dialable")
	require.Equal(t, network.NotConnected, local.Network().Connectedness(remote.ID()))
}

func TestNewInstallsDialPolicy(t *testing.T) {
	ethClock := getEthClock(t)
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	manager := newTestP2PManager(t, ethClock)
	sentinel, err := New(t.Context(), &SentinelConfig{
		P2PConfig: p2p.P2PConfig{
			NetworkConfig: networkConfig,
			BeaconConfig:  beaconConfig,
			MaxPeerCount:  100,
		},
	}, ethClock, nil, nil, nil, log.New(), nil, nil, nil, manager)
	require.NoError(t, err)
	t.Cleanup(sentinel.cancel)

	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, remote.Close()) })
	for range 3 {
		sentinel.peers.RecordHandshakeFailure(remote.ID())
	}
	require.False(t, sentinel.peers.Dialable(remote.ID()))

	err = sentinel.Host().Connect(t.Context(), peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()})
	require.ErrorIs(t, err, swarm.ErrGaterDisallowedConnection)
	require.Equal(t, network.NotConnected, sentinel.Host().Network().Connectedness(remote.ID()))
}

func TestNewRejectsRefusedPeerBeforeItsConnectionOpens(t *testing.T) {
	ethClock := getEthClock(t)
	networkConfig, beaconConfig := clparams.GetConfigsByNetwork(chainspec.MainnetChainID)
	manager := newTestP2PManager(t, ethClock)
	sentinel, err := New(t.Context(), &SentinelConfig{
		P2PConfig: p2p.P2PConfig{
			NetworkConfig: networkConfig,
			BeaconConfig:  beaconConfig,
			MaxPeerCount:  100,
		},
	}, ethClock, nil, nil, nil, log.New(), nil, nil, nil, manager)
	require.NoError(t, err)
	t.Cleanup(sentinel.cancel)
	local := sentinel.Host()

	opened := make(chan peer.ID, 4)
	local.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(_ network.Network, conn network.Conn) { opened <- conn.RemotePeer() },
	})

	for _, transport := range []string{"/tcp/", "/quic-v1"} {
		t.Run(transport, func(t *testing.T) {
			info := peer.AddrInfo{ID: local.ID()}
			for _, addr := range local.Network().ListenAddresses() {
				if strings.Contains(addr.String(), transport) {
					info.Addrs = append(info.Addrs, addr)
				}
			}
			require.NotEmpty(t, info.Addrs)
			newRemote := func() host.Host {
				remote, err := libp2p.New(libp2p.NoListenAddrs)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, remote.Close()) })
				return remote
			}

			refused, accepted := newRemote(), newRemote()
			sentinel.peers.SetBanStatus(refused.ID(), true)
			_ = refused.Connect(t.Context(), info)
			require.NoError(t, accepted.Connect(t.Context(), info))

			select {
			case pid := <-opened:
				require.Equal(t, accepted.ID(), pid, "the refused peer opened a connection")
			case <-time.After(5 * time.Second):
				t.Fatal("the accepted peer did not open a connection")
			}
			require.Empty(t, opened)
		})
	}
}

func TestHandshakeFailuresDoNotRefuseThePeersLaterConnection(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)

	failing := func() (bool, error) {
		return false, errors.New("stream reset")
	}
	for range 3 {
		require.True(t, s.handleNewConnection(remote.ID(), network.DirUnknown, nil, failing))
	}

	validated := false
	require.True(t, s.handleNewConnection(remote.ID(), network.DirUnknown, nil, func() (bool, error) {
		validated = true
		return true, nil
	}))
	require.True(t, validated)
	require.Equal(t, network.Connected, local.Network().Connectedness(remote.ID()))
	require.True(t, s.peers.Dialable(remote.ID()))
}

func TestHandshakeFailuresRefuseConnectionsAtLimit(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)
	failing := func() (bool, error) {
		return false, errors.New("stream reset")
	}
	for range 9 {
		require.True(t, s.handleNewConnection(remote.ID(), network.DirInbound, nil, failing))
	}
	require.Equal(t, network.Connected, local.Network().Connectedness(remote.ID()))

	tenthHandshakeCalled := false
	require.False(t, s.handleNewConnection(remote.ID(), network.DirInbound, nil, func() (bool, error) {
		tenthHandshakeCalled = true
		return false, errors.New("stream reset")
	}))
	require.True(t, tenthHandshakeCalled)
	waitDisconnected(t, local, remote.ID())

	followingHandshakeCalled := false
	require.False(t, s.handleNewConnection(remote.ID(), network.DirInbound, nil, func() (bool, error) {
		followingHandshakeCalled = true
		return true, nil
	}))
	require.False(t, followingHandshakeCalled)
}

// A peer that is not banned still reaches its handshake and is kept.
func TestUnbannedPeerIsHandshakedAndKept(t *testing.T) {
	local, remote := connectedPair(t)
	s := testSentinel(t, local)

	validations := 0
	require.True(t, s.handleNewConnection(remote.ID(), network.DirUnknown, nil, func() (bool, error) {
		validations++
		return true, nil
	}))
	require.Equal(t, 1, validations)
	require.Equal(t, network.Connected, local.Network().Connectedness(remote.ID()))
}
