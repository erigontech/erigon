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

package eth_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	"github.com/erigontech/erigon/cl/phase1/core/state/raw"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	erigond "github.com/erigontech/erigon/cmd/erigon/node"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

const (
	checkpointStatePath = "/eth/v2/debug/beacon/states/finalized"
	caplinCaseEnv       = "ERIGON_TEST_EMBEDDED_CAPLIN_CASE"
)

func caplinNodeCase(t *testing.T, name string, test func(*testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		if os.Getenv(caplinCaseEnv) == t.Name() {
			test(t)
			return
		}
		runCaplinChild(t)
	})
}

func runCaplinChild(t *testing.T) {
	t.Helper()
	pattern := "^" + strings.ReplaceAll(regexp.QuoteMeta(t.Name()), "/", "$/^") + "$"
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=180s", "-test.run="+pattern)
	cmd.Env = append(os.Environ(), caplinCaseEnv+"="+t.Name())
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func serveWithEmbeddedCaplin(t *testing.T, ctx context.Context, dirs datadir.Dirs, logger log.Logger, configure func(*ethconfig.Config), beforeServe func()) <-chan error {
	t.Helper()
	spec, err := chainspec.ChainSpecByName("sepolia")
	require.NoError(t, err)
	cfg := ethconfig.Defaults
	cfg.Dirs = dirs
	cfg.Genesis = spec.Genesis()
	cfg.NetworkID = chainspec.SepoliaChainID
	cfg.Snapshot.ChainName = spec.Name
	cfg.Snapshot.NoDownloader = true
	cfg.TxPool.Disable = true
	cfg.Sync.ParallelStateFlushing = false
	cfg.WarmupKzgCtxOnInit = false
	cfg.StateCacheBudget = datasize.MB
	cfg.InternalCL = true

	bootKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	cfg.CaplinConfig.BootstrapNodes = []string{enode.NewV4(&bootKey.PublicKey, net.IPv4(127, 0, 0, 1), 1, 1).URLv4()}
	cfg.CaplinConfig.StaticPeers = []string{}
	if configure != nil {
		configure(&cfg)
	}

	key, err := crypto.GenerateKey()
	require.NoError(t, err)
	nc := &nodecfg.Config{
		Dirs: dirs, MdbxDBSizeLimit: datasize.GB, DisableSentry: true,
		P2P: p2p.Config{PrivateKey: key, ListenAddr: "127.0.0.1:0", NoDiscovery: true, NoDial: true, MaxPeers: 1, ProtocolVersion: []uint{direct.ETH68}},
	}
	nc.Http.JWTSecretPath = filepath.Join(dirs.DataDir, "jwt.hex")
	nc.Http.AuthRpcHTTPListenAddress = "127.0.0.1"

	stopped := make(chan error, 1)
	go func() {
		n, err := erigond.New(ctx, nc, &cfg, nil, logger, nil)
		if err == nil {
			if beforeServe != nil {
				beforeServe()
			}
			err = n.Serve()
		}
		stopped <- err
	}()
	return stopped
}

func TestEmbeddedCaplinStartupErrorEndsServeWithCause(t *testing.T) {
	caplinNodeCase(t, "checkpoint_status", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTeapot)
		}))
		defer server.Close()
		clparams.ConfigurableCheckpointsURLs = []string{server.URL}
		stopped := serveWithEmbeddedCaplin(t, ctx, datadir.New(t.TempDir()), log.New(), nil, nil)
		select {
		case err := <-stopped:
			require.ErrorContains(t, err, "bad status code 418", "embedded Caplin failure must reach the erigon caller")
		case <-time.After(time.Minute):
			cancel()
			select {
			case err := <-stopped:
				t.Fatalf("node stayed live after the Caplin failure; it returned %v only after the caller cancelled", err)
			case <-time.After(10 * time.Second):
				t.Fatal("node still running after the caller cancelled")
			}
		}
	})
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestEmbeddedCaplinReductionAtCheckpoint(t *testing.T) {
	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	bounded := clparams.CaplinRetention{Blocks: true, Sidecars: clparams.CaplinFloor{Archive: true, Slot: 9_000_000}}
	for _, tc := range []struct {
		name     string
		previous *clparams.CaplinRetention
		next     clparams.CaplinRetention
		want     *clparams.CaplinRetention
		local    bool
	}{
		{"cancel minimal", &archive, clparams.CaplinRetention{}, &archive, false},
		{"cancel bounded", &archive, bounded, &archive, false},
		{"commit bounded", &archive, bounded, &bounded, true},
		{"upgrade cancel minimal", nil, clparams.CaplinRetention{}, nil, false},
		{"upgrade cancel bounded", nil, bounded, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const dirEnv = "ERIGON_TEST_CAPLIN_DATADIR"
			if os.Getenv(caplinCaseEnv) != t.Name() {
				dir := t.TempDir()
				t.Setenv(dirEnv, dir)
				runCaplinChild(t)
				requireStoredCaplinRetention(t, datadir.Open(dir), tc.want)
				return
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := os.Getenv(dirEnv)
			require.NotEmpty(t, dir)
			dirs := datadir.New(dir)
			db, err := caplin1.OpenCaplinIndexDb(ctx, dirs.CaplinIndexing)
			require.NoError(t, err)
			err = db.Update(ctx, func(tx kv.RwTx) error {
				return beacon_indicies.WriteHighestFinalized(tx, 0)
			})
			db.Close()
			require.NoError(t, err)

			if tc.previous != nil {
				data, err := json.Marshal(tc.previous)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), data, 0o600))
			}
			configure := func(cfg *ethconfig.Config) {
				cfg.CaplinConfig.PruneFlagsSet = true
				cfg.CaplinConfig.Retention = tc.next
				cfg.CaplinConfig.CaplinDiscoveryAddr = "127.0.0.1"
				cfg.CaplinConfig.DisabledCheckpointSync = tc.local
			}
			var stopped <-chan error
			if tc.local {
				reduced := make(chan struct{})
				logger := log.Root()
				logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
					if r.Msg == "Reduced Caplin retention" {
						close(reduced)
					}
					return false
				}, log.DiscardHandler()))
				stopped = serveWithEmbeddedCaplin(t, ctx, dirs, logger, configure, nil)
				select {
				case <-reduced:
				case serveErr := <-stopped:
					t.Fatalf("node stopped before storing the reduction: %v", serveErr)
				case <-time.After(time.Minute):
					t.Fatal("Caplin did not store the reduction")
				}
			} else {
				stopped = serveUntilCheckpoint(t, ctx, dirs, context.Canceled, configure)
			}
			requireServeEndsCleanly(t, cancel, stopped)
		})
	}
}

func keepCaplinBlobHistory(t *testing.T, dirs datadir.Dirs, floor uint64) uint64 {
	t.Helper()
	_, blobs, closeDBs, err := caplin1.OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	defer closeDBs()
	_, beacon := clparams.GetConfigsByNetwork(chainspec.SepoliaChainID)
	end, err := blobs.KeepHistory(t.Context(), floor, beacon.MinSlotsForBlobsSidecarsRequest())
	require.NoError(t, err)
	return end
}

func TestEmbeddedCaplinRetentionOnNetworkFailure(t *testing.T) {
	archive := clparams.CaplinRetention{Blocks: true, States: true, Sidecars: clparams.CaplinFloor{Archive: true}}
	for _, tc := range []struct {
		name     string
		previous *clparams.CaplinRetention
		nat      string
	}{
		{"new NAT", nil, "invalid"},
		{"archive NAT", &archive, "invalid"},
		{"new discovery", nil, ""},
		{"archive discovery", &archive, ""},
	} {
		caplinNodeCase(t, tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			var historyEnd uint64
			if tc.previous != nil {
				require.NoError(t, os.Mkdir(filepath.Join(dirs.CaplinBlobs, "0"), 0o700))
				historyEnd = keepCaplinBlobHistory(t, dirs, 200_000)
				require.Positive(t, historyEnd)
				data, err := json.Marshal(tc.previous)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), data, 0o600))
			}
			var port uint64
			var bindErr syscall.Errno
			if tc.nat == "" {
				occupied, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
				require.NoError(t, err)
				defer occupied.Close()
				addr := occupied.LocalAddr().(*net.UDPAddr)
				port = uint64(addr.Port)
				probe, err := net.ListenUDP("udp4", addr)
				if probe != nil {
					probe.Close()
				}
				require.ErrorAs(t, err, &bindErr)
			}
			stopped := serveWithEmbeddedCaplin(t, t.Context(), dirs, log.New(), func(cfg *ethconfig.Config) {
				cfg.CaplinConfig.DisabledCheckpointSync = true
				cfg.CaplinConfig.PruneFlagsSet = true
				cfg.CaplinConfig.BlobPruningDisabled = tc.previous != nil
				cfg.CaplinConfig.CaplinNAT = tc.nat
				cfg.CaplinConfig.CaplinDiscoveryAddr = "127.0.0.1"
				cfg.CaplinConfig.CaplinDiscoveryPort = port
			}, nil)
			select {
			case err := <-stopped:
				if tc.nat != "" {
					require.ErrorContains(t, err, "invalid --caplin.nat")
				} else {
					require.ErrorIs(t, err, bindErr)
				}
			case <-time.After(time.Minute):
				t.Fatal("Serve did not return after network startup failed")
			}
			if tc.previous != nil {
				require.Equal(t, historyEnd, keepCaplinBlobHistory(t, dirs, 0))
			}
			stored, err := caplin1.ReadCaplinRetention(dirs)
			require.NoError(t, err)
			require.Equal(t, tc.previous, stored)
		})
	}
}

func TestCaplinRetentionFailureClosesP2P(t *testing.T) {
	caplinNodeCase(t, "changed during startup", func(t *testing.T) {
		ip := net.ParseIP("127.0.0.1")
		udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: ip})
		require.NoError(t, err)
		udpAddr := udp.LocalAddr().(*net.UDPAddr)
		require.NoError(t, udp.Close())
		tcp, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: ip})
		require.NoError(t, err)
		tcpAddr := tcp.Addr().(*net.TCPAddr)
		require.NoError(t, tcp.Close())

		bootKey, err := crypto.GenerateKey()
		require.NoError(t, err)
		cfg := clparams.CaplinConfig{
			NetworkId:              chainspec.SepoliaChainID,
			DisabledCheckpointSync: true,
			BootstrapNodes:         []string{enode.NewV4(&bootKey.PublicKey, ip, 1, 1).URLv4()},
			StaticPeers:            []string{},
			CaplinDiscoveryAddr:    ip.String(),
			CaplinDiscoveryPort:    uint64(udpAddr.Port),
			CaplinDiscoveryTCPPort: uint64(tcpAddr.Port),
			CaplinDisableQUIC:      true,
			StoredRetention:        &clparams.CaplinRetention{Blocks: true},
		}
		var bound bool
		log.Root().SetHandler(log.FilterHandler(func(r *log.Record) bool {
			if r.Msg == "[Caplin] P2P networking started" {
				bound = true
			}
			return false
		}, log.DiscardHandler()))
		err = caplin1.RunCaplinService(t.Context(), nil, cfg, datadir.New(t.TempDir()), nil, nil, nil, nil)
		require.ErrorContains(t, err, "retention changed during startup")
		require.True(t, bound)
		udp, err = net.ListenUDP("udp4", udpAddr)
		require.NoError(t, err)
		require.NoError(t, udp.Close())
		tcp, err = net.ListenTCP("tcp4", tcpAddr)
		require.NoError(t, err)
		require.NoError(t, tcp.Close())
	})
}

func requireStoredCaplinRetention(t *testing.T, dirs datadir.Dirs, want *clparams.CaplinRetention) {
	t.Helper()
	chainDB := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	defer chainDB.Close()
	require.NoError(t, chainDB.View(t.Context(), func(tx kv.Tx) error {
		slot, err := rawdb.ReadCaplinBlobsArchiveFromSlot(tx)
		require.NoError(t, err)
		require.Zero(t, slot)
		return nil
	}))
	stored, err := caplin1.ReadCaplinRetention(dirs)
	require.NoError(t, err)
	require.Equal(t, want, stored)
	var restart clparams.CaplinConfig
	_, beacon := clparams.GetConfigsByNetwork(chainspec.SepoliaChainID)
	from, err := caplin1.ResolveCaplinRetention(t.Context(), dirs, "sepolia", &restart, beacon, false, log.New())
	require.NoError(t, err)
	require.Equal(t, want, restart.StoredRetention)
	if want != nil {
		require.Equal(t, *want, restart.Retention)
		require.Equal(t, want.Sidecars.Slot, from)
	}
}

func TestEmbeddedCaplinErrorDuringShutdownEndsServeCleanly(t *testing.T) {
	caplinNodeCase(t, "checkpoint_fails_after_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := serveUntilCheckpoint(t, ctx, datadir.New(t.TempDir()), errors.New("checkpoint failed during shutdown"), nil)
		requireServeEndsCleanly(t, cancel, stopped)
	})
}

func TestEmbeddedCaplinFailureBeforeShutdownReachesServe(t *testing.T) {
	caplinNodeCase(t, "shutdown_while_the_failure_is_unsent", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTeapot)
		}))
		defer server.Close()
		clparams.ConfigurableCheckpointsURLs = []string{server.URL}

		reporting, release := make(chan struct{}), make(chan struct{})
		logger := log.New()
		logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
			if r.Msg == "could not start caplin" {
				close(reporting)
				<-release
			}
			return false
		}, log.DiscardHandler()))
		stopped := serveWithEmbeddedCaplin(t, ctx, datadir.New(t.TempDir()), logger, nil, nil)

		select {
		case <-reporting:
		case err := <-stopped:
			t.Fatalf("Serve returned before Caplin failed: %v", err)
		case <-time.After(time.Minute):
			t.Fatal("embedded Caplin did not fail")
		}
		cancel()
		select {
		case err := <-stopped:
			t.Fatalf("Serve returned before Caplin passed on its failure: %v", err)
		case <-time.After(2 * time.Second):
		}
		close(release)
		select {
		case err := <-stopped:
			require.ErrorContains(t, err, "bad status code 418")
		case <-time.After(10 * time.Second):
			t.Fatal("Serve did not return after Caplin passed on its failure")
		}
	})
}

func useCustomChainWithForeignCaplinGenesis(t *testing.T) func(*ethconfig.Config) {
	return func(cfg *ethconfig.Config) {
		t.Helper()
		genesis, chainConfig := *cfg.Genesis, *cfg.Genesis.Config
		chainConfig.ChainID = uint256.NewInt(4242)
		chainConfig.TerminalTotalDifficulty = uint256.NewInt(0)
		chainConfig.TerminalTotalDifficultyPassed = false
		genesis.Config = &chainConfig
		genesis.ExtraData = []byte("custom chain")
		cfg.Genesis = &genesis
		cfg.NetworkID = 4242

		st, err := initial_state.GetGenesisState(t.Context(), chainspec.SepoliaChainID)
		require.NoError(t, err)
		encoded, err := st.EncodeSSZ(nil)
		require.NoError(t, err)
		cfg.CaplinConfig.CustomConfigPath = filepath.Join(cfg.Dirs.DataDir, "config.yaml")
		cfg.CaplinConfig.CustomGenesisStatePath = filepath.Join(cfg.Dirs.DataDir, "genesis.ssz")
		require.NoError(t, os.WriteFile(cfg.CaplinConfig.CustomConfigPath, []byte("PRESET_BASE: mainnet\n"), 0o600))
		require.NoError(t, os.WriteFile(cfg.CaplinConfig.CustomGenesisStatePath, encoded, 0o600))

		root := st.GenesisValidatorsRoot()
		root[0] ^= 1
		st.SetGenesisValidatorsRoot(root)
		require.NoError(t, genesisdb.NewGenesisDB(st.BeaconConfig(), cfg.Dirs.CaplinGenesis).Initialize(st))
	}
}

func TestEmbeddedCaplinForeignGenesisOnCustomChainReachesServe(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		caplinNodeCase(t, fmt.Sprintf("shutdown_before_start_%t", shutdown), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			failed := make(chan struct{})
			logger := log.New()
			logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
				if r.Msg == "could not start caplin" {
					close(failed)
				}
				return false
			}, log.DiscardHandler()))
			stopped := serveWithEmbeddedCaplin(t, ctx, datadir.New(t.TempDir()), logger, useCustomChainWithForeignCaplinGenesis(t), func() {
				<-failed
				time.Sleep(time.Second)
				if shutdown {
					cancel()
				}
			})
			select {
			case err := <-stopped:
				var mismatch *raw.GenesisValidatorsRootMismatchError
				require.ErrorAs(t, err, &mismatch)
			case <-time.After(time.Minute):
				t.Fatal("Serve did not return")
			}
		})
	}
}

func serveUntilCheckpoint(t *testing.T, ctx context.Context, dirs datadir.Dirs, failure error, configure func(*ethconfig.Config)) <-chan error {
	t.Helper()
	request := make(chan struct{}, 1)
	http.DefaultTransport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path != checkpointStatePath {
			t.Errorf("unexpected HTTP request %s", r.URL)
		}
		request <- struct{}{}
		<-r.Context().Done()
		return nil, failure
	})
	clparams.ConfigurableCheckpointsURLs = []string{"http://127.0.0.1:1"}
	stopped := serveWithEmbeddedCaplin(t, ctx, dirs, log.New(), configure, nil)
	select {
	case <-request:
	case err := <-stopped:
		t.Fatalf("Serve returned before the caller cancelled: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("embedded Caplin did not request its checkpoint")
	}
	return stopped
}

func requireServeEndsCleanly(t *testing.T, cancel context.CancelFunc, stopped <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after the caller cancelled")
	}
}

func TestMissingConfigReleasesDatadir(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	stopped := serveWithEmbeddedCaplin(t, t.Context(), dirs, log.New(), func(c *ethconfig.Config) {
		c.CaplinConfig.CustomConfigPath = filepath.Join(dirs.DataDir, "missing.yaml")
		c.CaplinConfig.CustomGenesisStatePath = filepath.Join(dirs.DataDir, "genesis.ssz")
	}, nil)
	select {
	case err := <-stopped:
		require.ErrorContains(t, err, "missing.yaml")
	case <-time.After(time.Minute):
		t.Fatal("node setup did not return")
	}
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	unlock()
}

func TestRetentionErrorReleasesDatadir(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(dirs.CaplinRetentionPath(), []byte("null"), 0o644))
	stopped := serveWithEmbeddedCaplin(t, t.Context(), dirs, log.New(), func(c *ethconfig.Config) {}, nil)
	select {
	case err := <-stopped:
		require.ErrorContains(t, err, "resolve Caplin retention")
	case <-time.After(time.Minute):
		t.Fatal("node setup did not return")
	}
	unlock, err := dirs.TryFlock()
	require.NoError(t, err)
	unlock()
}
