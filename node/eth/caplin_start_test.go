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
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/clparams/initial_state"
	"github.com/erigontech/erigon/cl/persistence/genesisdb"
	erigond "github.com/erigontech/erigon/cmd/erigon/node"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/node/direct"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/nodecfg"
	"github.com/erigontech/erigon/p2p"
	"github.com/erigontech/erigon/p2p/enode"
)

const checkpointStatePath = "/eth/v2/debug/beacon/states/finalized"

func caplinNodeCase(t *testing.T, name string, test func(*testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		const key = "ERIGON_TEST_EMBEDDED_CAPLIN_CASE"
		if os.Getenv(key) == t.Name() {
			test(t)
			return
		}
		parts := strings.Split(t.Name(), "/")
		for i, part := range parts {
			parts[i] = "^" + regexp.QuoteMeta(part) + "$"
		}
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.timeout=180s", "-test.run="+strings.Join(parts, "/"))
		cmd.Env = append(os.Environ(), key+"="+t.Name())
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
	})
}

func serveWithEmbeddedCaplin(t *testing.T, ctx context.Context, dirs datadir.Dirs) <-chan error {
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
		n, err := erigond.New(ctx, nc, &cfg, nil, log.New(), nil)
		if err == nil {
			err = n.Serve()
		}
		stopped <- err
	}()
	return stopped
}

func TestEmbeddedCaplinStartupErrorEndsServeWithCause(t *testing.T) {
	for _, tc := range []struct {
		name          string
		foreignFolder bool
		want          string
	}{
		{name: "checkpoint_status", want: "bad status code 418"},
		{name: "foreign_caplin_folder", foreignFolder: true, want: "remove the caplin folder and resync"},
	} {
		caplinNodeCase(t, tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dirs := datadir.New(t.TempDir())
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusTeapot)
			}))
			defer server.Close()
			clparams.ConfigurableCheckpointsURLs = []string{server.URL}
			if tc.foreignFolder {
				st, err := initial_state.GetGenesisState(ctx, chainspec.MainnetChainID)
				require.NoError(t, err)
				require.NoError(t, genesisdb.NewGenesisDB(st.BeaconConfig(), dirs.CaplinGenesis).Initialize(st))
			}
			stopped := serveWithEmbeddedCaplin(t, ctx, dirs)
			select {
			case err := <-stopped:
				require.ErrorContains(t, err, tc.want, "embedded Caplin failure must reach the erigon caller")
			case <-time.After(time.Minute):
				cancel()
				select {
				case err := <-stopped:
					t.Fatalf("node stayed live after the Caplin failure %q; it returned %v only after the caller cancelled", tc.want, err)
				case <-time.After(10 * time.Second):
					t.Fatal("node still running after the caller cancelled")
				}
			}
		})
	}
}

func TestEmbeddedCaplinCallerCancellationEndsServeCleanly(t *testing.T) {
	caplinNodeCase(t, "pending_checkpoint", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		request := make(chan struct{}, 1)
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			if r.URL.Path != checkpointStatePath {
				t.Errorf("unexpected checkpoint request %s", r.URL)
			}
			request <- struct{}{}
			<-r.Context().Done()
		}))
		defer server.Close()
		defer server.CloseClientConnections()
		clparams.ConfigurableCheckpointsURLs = []string{server.URL}
		requireServeEndsCleanly(t, cancel, request, serveWithEmbeddedCaplin(t, ctx, datadir.New(t.TempDir())))
	})
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestEmbeddedCaplinErrorDuringShutdownEndsServeCleanly(t *testing.T) {
	caplinNodeCase(t, "checkpoint_fails_after_cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		request := make(chan struct{}, 1)
		http.DefaultTransport = roundTrip(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path != checkpointStatePath {
				t.Errorf("unexpected HTTP request %s", r.URL)
			}
			request <- struct{}{}
			<-r.Context().Done()
			return nil, errors.New("checkpoint failed during shutdown")
		})
		clparams.ConfigurableCheckpointsURLs = []string{"http://127.0.0.1:1"}
		requireServeEndsCleanly(t, cancel, request, serveWithEmbeddedCaplin(t, ctx, datadir.New(t.TempDir())))
	})
}

func requireServeEndsCleanly(t *testing.T, cancel context.CancelFunc, request <-chan struct{}, stopped <-chan error) {
	t.Helper()
	select {
	case <-request:
	case err := <-stopped:
		t.Fatalf("Serve returned before the caller cancelled: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("embedded Caplin did not request its checkpoint")
	}
	cancel()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return after the caller cancelled")
	}
}
