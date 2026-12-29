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

package sentry

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/sentry"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

var _ rpchelper.ChainConfigRestartable = (*Provider)(nil)

// TestConfigureIsPure verifies Configure just stores the config without
// touching the network, starting goroutines, or allocating anything that
// needs cleanup.
func TestConfigureIsPure(t *testing.T) {
	p := &Provider{}
	cfg := Config{
		SentryCtx: t.Context(),
		Logger:    log.Root(),
	}
	p.Configure(cfg)

	require.Equal(t, cfg.SentryCtx, p.cfg.SentryCtx)
	require.NotNil(t, p.logger)
	require.Nil(t, p.Servers)
	require.Nil(t, p.Sentries)
	require.Nil(t, p.Multiplexer)
	require.Nil(t, p.StatusDataProvider)
}

// TestCloseIdempotent verifies Close is safe to call without Initialize
// and safe to call multiple times.
func TestCloseIdempotent(t *testing.T) {
	p := &Provider{}
	// Close without Configure or Initialize — no panic.
	p.Close()

	// Configure, then Close twice.
	p.Configure(Config{
		SentryCtx: t.Context(),
		Logger:    log.Root(),
	})
	p.Close()
	p.Close()
}

// helperGrpcServerWithProtocols returns a minimally-populated *sentry.GrpcServer
// suitable for startSharedP2PServer dedup / reporter-wiring tests. It does
// not start any network listeners.
func helperGrpcServerWithProtocols(protocols ...p2p.Protocol) *sentry.GrpcServer {
	ss := &sentry.GrpcServer{}
	ss.Protocols = append(ss.Protocols, protocols...)
	return ss
}

// TestBuildSharedP2PConfig_NodeDatabaseUnified verifies that the shared
// config uses a single nodes/eth path regardless of how many protocol
// versions are configured.
func TestBuildSharedP2PConfig_NodeDatabaseUnified(t *testing.T) {
	// t.TempDir() gives an OS-native path; build the expected suffix with
	// filepath.Join so the assertion holds on Windows (\) as well as Unix.
	dir := t.TempDir()
	p := &Provider{
		logger: log.Root(),
		cfg: Config{
			NodesDir: dir,
			P2P: p2p.Config{
				ListenAddr: ":30303",
			},
		},
	}
	cfg := p.buildSharedP2PConfig()
	require.Equal(t, filepath.Join(dir, "eth"), cfg.NodeDatabase)
}

// TestStartSharedP2PServer_ErrsOnEmptyServers documents the precondition.
func TestStartSharedP2PServer_ErrsOnEmptyServers(t *testing.T) {
	p := &Provider{
		logger: log.Root(),
		cfg:    Config{SentryCtx: t.Context()},
	}
	cfg := p2p.Config{}
	err := p.startSharedP2PServer(&cfg, nil, "")
	require.Error(t, err)
}

// TestStartSharedP2PServer_DedupesAndInjects is the integration test for
// the central wiring: protocols collected from all GrpcServers are
// deduplicated by (name, version), the shared p2p.Server is started once,
// and that same Server is injected into every GrpcServer. Each GrpcServer
// then reports peers from its own goodPeers subset — there is no
// designated "reporter" sentry.
func TestStartSharedP2PServer_DedupesAndInjects(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	first := helperGrpcServerWithProtocols(
		p2p.Protocol{Name: "eth", Version: 71, Length: 17},
		p2p.Protocol{Name: "aux", Version: 1, Length: 5},
	)
	second := helperGrpcServerWithProtocols(
		p2p.Protocol{Name: "eth", Version: 70, Length: 17},
		p2p.Protocol{Name: "aux", Version: 1, Length: 5},
	)

	p := &Provider{
		logger: log.Root(),
		cfg:    Config{SentryCtx: t.Context()},
	}
	p.Servers = []*sentry.GrpcServer{first, second}

	cfg := p2p.Config{
		PrivateKey:      key,
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
		NoDial:          true,
	}
	require.NoError(t, p.startSharedP2PServer(&cfg, nil, ""))
	t.Cleanup(func() { p.Close() })

	require.NotNil(t, p.sharedP2PServer)
	require.Len(t, cfg.Protocols, 3)

	require.Same(t, p.sharedP2PServer, first.GetP2PServer())
	require.Same(t, p.sharedP2PServer, second.GetP2PServer())
}

// TestProviderClose_StopsSharedP2PServer mirrors the GrpcServer-side test:
// Provider.Close must stop the shared p2p.Server it created (GrpcServer.Close
// is a no-op for external servers by design). We bind an ephemeral listener
// and dial it before/after Close — the connection must be refused once the
// Provider has shut the listener down. Avoids relying on Start-after-Stop,
// which p2p.Server documents as unsupported.
func TestProviderClose_StopsSharedP2PServer(t *testing.T) {
	key, err := crypto.GenerateKey()
	require.NoError(t, err)

	first := helperGrpcServerWithProtocols(
		p2p.Protocol{Name: "eth", Version: 71, Length: 17},
	)

	p := &Provider{
		logger: log.Root(),
		cfg:    Config{SentryCtx: t.Context()},
	}
	p.Servers = []*sentry.GrpcServer{first}

	cfg := p2p.Config{
		PrivateKey:      key,
		MaxPeers:        1,
		MaxPendingPeers: 1,
		NoDiscovery:     true,
		NoDial:          true,
		ListenAddr:      "127.0.0.1:0",
	}
	require.NoError(t, p.startSharedP2PServer(&cfg, nil, ""))
	srv := p.sharedP2PServer
	require.NotNil(t, srv)

	addr := srv.NodeInfo().ListenAddr
	var dialer net.Dialer
	dialCtx, dialCancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	c, err := dialer.DialContext(dialCtx, "tcp", addr)
	dialCancel()
	require.NoError(t, err, "listener should be up before Close")
	c.Close()

	require.NoError(t, p.Close())
	require.Nil(t, p.sharedP2PServer, "Close must clear the shared server reference")

	dialCtx2, dialCancel2 := context.WithTimeout(t.Context(), 200*time.Millisecond)
	_, err = dialer.DialContext(dialCtx2, "tcp", addr)
	dialCancel2()
	require.Error(t, err, "Provider.Close must shut the shared p2p.Server's listener down")
}

// TestRestartCycle_SwapsChainConfig verifies the ChainConfigRestartable
// contract: after Start, Stop tears down derived state; SetChainConfig
// swaps the captured chain.Config; a second Start rebuilds the stack on
// the new config. Uses Disable=true so no p2p listener is needed —
// exercises the pure lifecycle plumbing (built/started/innerCtx reset,
// StatusDataProvider rebuild).
func TestRestartCycle_SwapsChainConfig(t *testing.T) {
	cfg1 := &chain.Config{ChainID: uint256.NewInt(560048)}
	cfg2 := &chain.Config{ChainID: uint256.NewInt(9999999)}
	genesis := types.NewBlockWithHeader(&types.Header{}, nil)

	p := &Provider{}
	p.Configure(Config{
		SentryCtx:   t.Context(),
		Logger:      log.Root(),
		Disable:     true,
		ChainConfig: cfg1,
		Genesis:     genesis,
	})

	ctx := t.Context()
	require.NoError(t, p.Start(ctx))
	require.True(t, p.built)
	require.True(t, p.started)
	require.NotNil(t, p.innerCtx)
	require.NotNil(t, p.StatusDataProvider)

	require.NoError(t, p.Stop())
	require.False(t, p.built)
	require.False(t, p.started)
	require.Nil(t, p.innerCtx)
	require.Nil(t, p.StatusDataProvider)

	p.SetChainConfig(cfg2)
	require.Same(t, cfg2, p.cfg.ChainConfig)

	require.NoError(t, p.Start(ctx))
	require.True(t, p.built)
	require.True(t, p.started)
	require.NotNil(t, p.StatusDataProvider)

	require.NoError(t, p.Close())
}

// TestSetChainConfig_PanicsWhileStarted enforces the invariant: swapping
// config while goroutines run leaves them referencing stale state and
// would race the subsequent rebuild. Fail loud rather than silently.
func TestSetChainConfig_PanicsWhileStarted(t *testing.T) {
	p := &Provider{}
	p.Configure(Config{
		SentryCtx:   t.Context(),
		Logger:      log.Root(),
		Disable:     true,
		ChainConfig: &chain.Config{ChainID: uint256.NewInt(1)},
		Genesis:     types.NewBlockWithHeader(&types.Header{}, nil),
	})
	require.NoError(t, p.Start(t.Context()))
	t.Cleanup(func() { p.Close() })

	require.Panics(t, func() {
		p.SetChainConfig(&chain.Config{ChainID: uint256.NewInt(2)})
	})
}

func TestStartSharedP2PServer_DiscoveryDNS(t *testing.T) {
	chainDNS := chainspec.Mainnet.DNSNetwork
	for _, tc := range []struct {
		name    string
		urls    []string
		wantDNS []string
	}{
		{name: "unset uses the chain tree", urls: nil, wantDNS: []string{chainDNS}},
		{name: "empty disables DNS", urls: []string{}, wantDNS: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, err := crypto.GenerateKey()
			require.NoError(t, err)

			first := helperGrpcServerWithProtocols(
				p2p.Protocol{Name: "eth", Version: 71, Length: 17},
			)
			p := &Provider{
				logger: log.Root(),
				cfg:    Config{SentryCtx: t.Context()},
			}
			p.Servers = []*sentry.GrpcServer{first}

			cfg := p2p.Config{
				PrivateKey:      key,
				MaxPeers:        1,
				MaxPendingPeers: 1,
				NoDial:          true,
				ListenAddr:      "127.0.0.1:0",
				DiscoveryDNS:    tc.urls,
			}
			require.NoError(t, p.startSharedP2PServer(&cfg, nil, chainDNS))
			t.Cleanup(func() { p.Close() })

			require.Equal(t, tc.wantDNS, cfg.DiscoveryDNS)
			require.Len(t, cfg.Protocols, 1)
			require.Equal(t, len(tc.wantDNS) > 0, cfg.Protocols[0].DialCandidates != nil)
		})
	}
}
