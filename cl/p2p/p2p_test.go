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

package p2p

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/multiformats/go-multiaddr"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/utils/eth_clock"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/freeport"
	"github.com/erigontech/erigon/common/log/v3"
)

type synchronizedBuffer struct {
	mu sync.Mutex
	bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.Buffer.String()
}

func TestHostTCPPortReturnsBoundPort(t *testing.T) {
	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	require.NoError(t, err)
	defer host.Close()

	port := hostTCPPort(host)
	require.NotZero(t, port)

	var dialer net.Dialer
	conn, err := dialer.DialContext(t.Context(), "tcp", fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err)
	conn.Close()
}

func TestHostQUICPortReturnsBoundPort(t *testing.T) {
	host, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"))
	require.NoError(t, err)
	defer host.Close()

	require.NotZero(t, hostQUICPort(host))
}

func TestNewP2PManagerLogsBoundAndAdvertisedQUIC(t *testing.T) {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	cfg := &P2PConfig{
		NetworkConfig: &networkConfigCopy,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		TmpDir:        t.TempDir(),
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)
	var output synchronizedBuffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&output, log.LogfmtFormat()))

	ctx, cancel := context.WithCancel(t.Context())
	manager, err := NewP2Pmanager(ctx, cfg, logger, clock)
	require.NoError(t, err)
	listener := manager.UDPv5Listener()
	localNodeDB := listener.LocalNode().Database()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, manager.Host().Close())
		listener.Close()
		localNodeDB.Close()
	})

	logs := output.String()
	var advertisedTCP, advertisedQUIC string
	for _, addr := range manager.Host().Addrs() {
		if advertisedTCP == "" {
			if _, err := addr.ValueForProtocol(multiaddr.P_TCP); err == nil {
				advertisedTCP = addr.String()
			}
		}
		if advertisedQUIC == "" {
			if _, err := addr.ValueForProtocol(multiaddr.P_QUIC_V1); err == nil {
				advertisedQUIC = addr.String()
			}
		}
	}
	require.NotEmpty(t, advertisedTCP)
	require.NotEmpty(t, advertisedQUIC)
	require.Contains(t, logs, "[Caplin] P2P networking started")
	require.Contains(t, logs, fmt.Sprintf("tcp_port=%d", cfg.TCPPort))
	require.Contains(t, logs, fmt.Sprintf("quic_port=%d", cfg.QUICPort))
	require.Contains(t, logs, fmt.Sprintf("enr_quic=127.0.0.1:%d", cfg.QUICPort))
	require.Contains(t, logs, advertisedTCP)
	require.Contains(t, logs, advertisedQUIC)
}

func TestNewP2PManagerRejectsSharedDiscoveryAndQUICPort(t *testing.T) {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	cfg := &P2PConfig{
		NetworkConfig: networkConfig,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		Port:          9000,
		TCPPort:       9000,
		QUICPort:      9000,
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)

	_, err = NewP2Pmanager(t.Context(), cfg, log.Root(), clock)
	require.EqualError(t, err, "discovery and QUIC ports must differ: 9000")
}

func TestNewP2PManagerAllowsSharedDiscoveryAndQUICPortWhenQUICDisabled(t *testing.T) {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)

	for range 10 {
		discoveryPort, err := probeDiscoveryPort(0)
		require.NoError(t, err)

		cfg := &P2PConfig{
			NetworkConfig: &networkConfigCopy,
			BeaconConfig:  beaconConfig,
			IpAddr:        "127.0.0.1",
			Port:          discoveryPort,
			TCPPort:       0,
			QUICPort:      uint(discoveryPort),
			DisableQUIC:   true,
			TmpDir:        t.TempDir(),
		}
		ctx, cancel := context.WithCancel(t.Context())
		manager, err := NewP2Pmanager(ctx, cfg, log.Root(), clock)
		if errors.Is(err, syscall.EADDRINUSE) {
			cancel()
			continue
		}
		require.NoError(t, err)
		listener := manager.UDPv5Listener()
		localNodeDB := listener.LocalNode().Database()
		t.Cleanup(func() {
			cancel()
			require.NoError(t, manager.Host().Close())
			listener.Close()
			localNodeDB.Close()
		})

		require.Zero(t, cfg.QUICPort)
		_, ok := listener.LocalNode().Node().QUICEndpoint()
		require.False(t, ok, "ENR must not advertise a QUIC endpoint when QUIC is disabled")
		for _, addr := range manager.Host().Network().ListenAddresses() {
			_, err := addr.ValueForProtocol(multiaddr.P_QUIC_V1)
			require.Error(t, err, "host must not listen on QUIC when disabled")
		}
		return
	}
	t.Fatal("could not claim a discovery port after 10 attempts")
}

func TestDiscoveryAndQUICPortConflict(t *testing.T) {
	tests := []struct {
		name     string
		cfg      P2PConfig
		conflict bool
	}{
		{name: "same address", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "explicit same address", cfg: P2PConfig{IpAddr: "127.0.0.1", LocalIP: "127.0.0.1", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "different addresses", cfg: P2PConfig{IpAddr: "127.0.0.1", LocalIP: "127.0.0.2", Port: 9000, QUICPort: 9000}},
		{name: "discovery wildcard", cfg: P2PConfig{IpAddr: "0.0.0.0", LocalIP: "127.0.0.1", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "quic wildcard", cfg: P2PConfig{IpAddr: "127.0.0.1", LocalIP: "0.0.0.0", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "different families", cfg: P2PConfig{IpAddr: "127.0.0.1", LocalIP: "::1", Port: 9000, QUICPort: 9000}},
		{name: "same ipv6 address", cfg: P2PConfig{IpAddr: "::1", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "ipv6 discovery wildcard", cfg: P2PConfig{IpAddr: "::", LocalIP: "::1", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "ipv6 quic wildcard", cfg: P2PConfig{IpAddr: "::1", LocalIP: "::", Port: 9000, QUICPort: 9000}, conflict: true},
		{name: "invalid discovery address", cfg: P2PConfig{IpAddr: "invalid", Port: 9000, QUICPort: 9000}},
		{name: "invalid quic address", cfg: P2PConfig{IpAddr: "127.0.0.1", LocalIP: "invalid", Port: 9000, QUICPort: 9000}},
		{name: "ephemeral discovery", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 0, QUICPort: 0}},
		{name: "ephemeral discovery explicit quic", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 0, QUICPort: 9000}},
		{name: "explicit discovery ephemeral quic", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 9000, QUICPort: 0}},
		{name: "different ports", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 9000, QUICPort: 9001}},
		{name: "quic disabled ignores same-port collision", cfg: P2PConfig{IpAddr: "127.0.0.1", Port: 9000, QUICPort: 9000, DisableQUIC: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.conflict, discoveryAndQUICPortConflict(&tt.cfg))
		})
	}
}

func TestNewP2PManagerAllowsSharedDiscoveryAndTCPPort(t *testing.T) {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)

	for range 10 {
		discoveryPort := sharedDiscoveryTestPort(t)

		cfg := &P2PConfig{
			NetworkConfig: &networkConfigCopy,
			BeaconConfig:  beaconConfig,
			IpAddr:        "127.0.0.1",
			Port:          discoveryPort,
			TCPPort:       uint(discoveryPort),
			TmpDir:        t.TempDir(),
		}
		ctx, cancel := context.WithCancel(t.Context())
		manager, err := NewP2Pmanager(ctx, cfg, log.Root(), clock)
		if errors.Is(err, syscall.EADDRINUSE) {
			cancel()
			continue
		}
		require.NoError(t, err)
		listener := manager.UDPv5Listener()
		localNodeDB := listener.LocalNode().Database()
		t.Cleanup(func() {
			cancel()
			require.NoError(t, manager.Host().Close())
			listener.Close()
			localNodeDB.Close()
		})
		require.Equal(t, discoveryPort, listener.LocalNode().Node().UDP())
		require.Equal(t, uint(discoveryPort), hostTCPPort(manager.Host()))
		return
	}
	t.Fatal("could not start discovery and TCP on a shared port after 10 attempts")
}

func probeDiscoveryPort(port int) (int, error) {
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port})
	if err != nil {
		return 0, err
	}
	return probe.LocalAddr().(*net.UDPAddr).Port, probe.Close()
}

func sharedDiscoveryTestPort(t *testing.T) int {
	t.Helper()
	var bindErr error
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); {
		port, err := freeport.NextFreePort()
		require.NoError(t, err)
		if _, bindErr = probeDiscoveryPort(port); bindErr == nil {
			return port
		}
	}
	t.Fatalf("could not find a loopback port for both TCP and UDP: %v", bindErr)
	return 0
}

func TestNewP2PManagerClosesHostWhenDiscoveryStartupFails(t *testing.T) {
	blockedDiscovery, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer blockedDiscovery.Close()

	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	cfg := &P2PConfig{
		NetworkConfig: &networkConfigCopy,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		Port:          blockedDiscovery.LocalAddr().(*net.UDPAddr).Port,
		TmpDir:        t.TempDir(),
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)

	_, err = NewP2Pmanager(context.Background(), cfg, log.Root(), clock)
	require.Error(t, err)
	require.NotZero(t, cfg.TCPPort)
	require.NotZero(t, cfg.QUICPort)

	var listenConfig net.ListenConfig
	tcpListener, err := listenConfig.Listen(t.Context(), "tcp4", fmt.Sprintf("127.0.0.1:%d", cfg.TCPPort))
	require.NoError(t, err)
	quicListener, err := listenConfig.ListenPacket(t.Context(), "udp4", fmt.Sprintf("127.0.0.1:%d", cfg.QUICPort))
	require.NoError(t, err)
	require.NoError(t, quicListener.Close())
	require.NoError(t, tcpListener.Close())
}

func TestNewP2PManagerRejectsPartialStartupWhenTCPPortIsOccupied(t *testing.T) {
	blockedTCP, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer blockedTCP.Close()
	tcpPort := blockedTCP.Addr().(*net.TCPAddr).Port

	quicProbe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer quicProbe.Close()
	quicPort := quicProbe.LocalAddr().(*net.UDPAddr).Port

	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	cfg := &P2PConfig{
		NetworkConfig: &networkConfigCopy,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		Port:          0,
		TCPPort:       uint(tcpPort),
		QUICPort:      uint(quicPort),
		TmpDir:        t.TempDir(),
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)
	ctx, cancel := context.WithCancel(t.Context())

	require.NoError(t, quicProbe.Close())
	manager, err := NewP2Pmanager(ctx, cfg, log.Root(), clock)
	cancel()
	if manager != nil {
		listener := manager.UDPv5Listener()
		localNodeDB := listener.LocalNode().Database()
		require.NoError(t, manager.Host().Close())
		listener.Close()
		localNodeDB.Close()
	}
	require.ErrorContains(t, err, "failed to bind TCP listener")
	require.Nil(t, manager)

	reboundQUIC, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: quicPort})
	require.NoError(t, err)
	require.NoError(t, reboundQUIC.Close())
}

func TestNewP2PManagerRejectsPartialStartupWhenQUICPortIsOccupied(t *testing.T) {
	blockedQUIC, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer blockedQUIC.Close()
	quicPort := blockedQUIC.LocalAddr().(*net.UDPAddr).Port

	tcpProbe, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	defer tcpProbe.Close()
	tcpPort := tcpProbe.Addr().(*net.TCPAddr).Port

	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	cfg := &P2PConfig{
		NetworkConfig: &networkConfigCopy,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		Port:          0,
		TCPPort:       uint(tcpPort),
		QUICPort:      uint(quicPort),
		TmpDir:        t.TempDir(),
	}
	clock := eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig)
	ctx, cancel := context.WithCancel(t.Context())

	require.NoError(t, tcpProbe.Close())
	manager, err := NewP2Pmanager(ctx, cfg, log.Root(), clock)
	cancel()
	if manager != nil {
		listener := manager.UDPv5Listener()
		localNodeDB := listener.LocalNode().Database()
		require.NoError(t, manager.Host().Close())
		listener.Close()
		localNodeDB.Close()
	}
	require.ErrorContains(t, err, "failed to bind QUIC listener")
	require.Nil(t, manager)

	reboundTCP, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: tcpPort})
	require.NoError(t, err)
	require.NoError(t, reboundTCP.Close())
}

func TestNewP2PManagerPubsubOptions(t *testing.T) {
	networkConfig, beaconConfig, _, err := clparams.GetConfigsByNetworkName("mainnet")
	require.NoError(t, err)
	networkConfigCopy := *networkConfig
	networkConfigCopy.BootNodes = nil
	optionErr := errors.New("option used")
	cfg := &P2PConfig{
		NetworkConfig: &networkConfigCopy,
		BeaconConfig:  beaconConfig,
		IpAddr:        "127.0.0.1",
		TmpDir:        t.TempDir(),
		PubsubOptions: []pubsub.Option{func(*pubsub.PubSub) error { return optionErr }},
	}
	_, err = NewP2Pmanager(t.Context(), cfg, log.New(), eth_clock.NewEthereumClock(0, common.Hash{}, beaconConfig))
	require.ErrorIs(t, err, optionErr)
}
