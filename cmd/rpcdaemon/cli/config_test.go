// Copyright 2024 The Erigon Authors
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

package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v4"
	"github.com/holiman/uint256"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/concurrent"
	"github.com/erigontech/erigon/common/freeport"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/remotedbserver"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/protocol/rules/ethash"
	"github.com/erigontech/erigon/execution/protocol/rules/merge"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/privateapi"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/txnprovider/txpool"
)

func TestRpcdaemonRefusesChaindataOfTheOtherTrie(t *testing.T) {
	for _, tc := range []struct {
		name    string
		v3      bool
		key     []byte
		wantErr string
	}{
		{"v3 on legacy state", true, commitment.KeyCommitmentState, "holds legacy commitment state, but the commitment v3 trie is selected"},
		{"legacy on v3 state", false, commitment.KeyCommitmentV3State, "holds commitment v3 state, but the legacy commitment trie is selected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			dirs := datadir.New(t.TempDir())
			db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).RoTxsLimiter(concurrent.NewSemaphore(1)).MustOpen()
			t.Cleanup(db.Close)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.NoError(t, checkDbCompatibility(ctx, db, dirs))
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, tc.key...), []byte{1})
			}))
			require.ErrorContains(t, checkDbCompatibility(ctx, db, dirs), "chaindata "+dirs.Chaindata+" "+tc.wantErr)
		})
	}
}

func TestRpcdaemonCommitmentV3DatadirSelection(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3))
	for _, tc := range []struct {
		name string
		file string
		v3   bool
	}{
		{name: "legacy", file: "v2.0-commitment.0-1.kv"},
		{name: "v3", file: "v3.0-commitment.0-1.kv", v3: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, tc.file), nil, 0o644))
			for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{1, 2, 3, 4}, 0o644))
			}
			statecfg.SetCommitmentV3(statecfg.DefaultCommitmentV3)
			require.NoError(t, checkDatadirCompatibility(dirs))
			require.Equal(t, tc.v3, statecfg.ExperimentalCommitmentV3)
		})
	}
}

func TestRemoteServicesRefusesUnsupportedCommitmentFile(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "")
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{1, 2, 3, 4}, 0o644))
	}
	const name = "v4.0-commitment.0-1.kv"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, name), nil, 0o644))
	require.NoError(t, checkDatadirCompatibility(dirs))
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := stages.SaveStageProgress(tx, stages.Snapshots, 1); err != nil {
			return err
		}
		return rawdb.WriteChainConfig(tx, common.Hash{}, &chain.Config{ChainName: "test"})
	}))
	db.Close()
	cfg := &httpcfg.HttpCfg{WithDatadir: true, Dirs: dirs, DBReadConcurrency: 2, PrivateApiAddr: "127.0.0.1:0"}
	for range 2 {
		_, _, _, _, _, _, _, _, err := RemoteServices(t.Context(), cfg, log.New(), func() {})
		require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
		require.ErrorContains(t, err, name)
	}
}

func TestRemoteServicesErrorClosesDB(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{1, 2, 3, 4}, 0o644))
	}
	mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen().Close()
	cfg := &httpcfg.HttpCfg{WithDatadir: true, Dirs: dirs, DBReadConcurrency: 2, PrivateApiAddr: "127.0.0.1:0"}
	for range 2 {
		_, _, _, _, _, _, _, _, err := RemoteServices(t.Context(), cfg, log.New(), func() {})
		require.ErrorContains(t, err, "chain config not found")
	}
}

func TestRemoteServicesErrorWaitsForSnapshotReopen(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	for _, name := range []string{"salt-blocks.txt", "salt-state.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte{1, 2, 3, 4}, 0o644))
	}
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return rawdb.WriteChainConfig(tx, common.Hash{}, &chain.Config{ChainName: "test"})
	}))
	db.Close()
	cfg := &httpcfg.HttpCfg{WithDatadir: true, Dirs: dirs, DBReadConcurrency: 2, PrivateApiAddr: "127.0.0.1:0"}
	for range 2 {
		_, _, _, _, _, _, _, _, err := RemoteServices(t.Context(), cfg, log.New(), func() {})
		require.ErrorContains(t, err, "could not connect to txpool api")
	}
}

func TestReopenSnapshotsKeepsRunningOnReadError(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	blocks := blocksnapshots.NewRoSnapshots(ethconfig.Defaults.Snapshot, dirs.Snap, log.New())
	t.Cleanup(blocks.Close)
	var opened, stopped, logged bool
	reopenSnapshots(t.Context(), dirs, blocks, func(context.Context) error {
		opened = true
		return os.ErrPermission
	}, func() { logged = true }, log.New(), func() { stopped = true })
	require.True(t, opened)
	require.False(t, stopped)
	require.False(t, logged)
}

func TestReopenSnapshotsStopsOnIncompatibleCommitmentFiles(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(statecfg.ExperimentalCommitmentV3))
	for _, tc := range []struct {
		name string
		v3   bool
		file string
		late bool
		stop bool
	}{
		{name: "future version", v3: true, file: "v4.0-commitment.0-1.kv", stop: true},
		{name: "v3 rpcdaemon, legacy files", v3: true, file: "v2.0-commitment.0-1.kv", stop: true},
		{name: "legacy rpcdaemon, v3 files", v3: false, file: "v3.0-commitment.0-1.kv", stop: true},
		{name: "legacy file after v3 check", v3: true, file: "v2.0-commitment.0-1.kv", late: true, stop: true},
		{name: "v3 file after legacy check", v3: false, file: "v3.0-commitment.0-1.kv", late: true, stop: true},
		{name: "legacy history after v3 check", v3: true, file: "v2.0-commitment.0-1.v", late: true, stop: true},
		{name: "v3 history after legacy check", v3: false, file: "v3.0-commitment.0-1.v", late: true, stop: true},
		{name: "v3 rpcdaemon, v3 files", v3: true, file: "v3.0-commitment.0-1.kv"},
		{name: "legacy rpcdaemon, legacy files", v3: false, file: "v2.0-commitment.0-1.kv"},
		{name: "v3 rpcdaemon, no commitment files", v3: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statecfg.SetCommitmentV3(tc.v3)
			dirs := datadir.New(t.TempDir())
			db := temporaltest.NewTestDB(t, dirs).(*temporal.DB)
			blocks := blocksnapshots.NewRoSnapshots(ethconfig.Defaults.Snapshot, dirs.Snap, log.New())
			t.Cleanup(blocks.Close)
			dir := dirs.SnapDomain
			if filepath.Ext(tc.file) == ".v" {
				dir = dirs.SnapHistory
			}
			openState := db.OpenStateSnapshots
			if tc.late {
				openState = func(ctx context.Context) error {
					require.NoError(t, os.WriteFile(filepath.Join(dir, tc.file), nil, 0o644))
					err := db.OpenStateSnapshots(ctx)
					require.ErrorIs(t, err, version.ErrVersionIsNotSupported)
					require.ErrorContains(t, err, tc.file)
					return err
				}
			} else if tc.file != "" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, tc.file), nil, 0o644))
			}
			var stopped, reopened bool
			reopenSnapshots(t.Context(), dirs, blocks, openState, func() { reopened = true }, log.New(), func() { stopped = true })
			require.Equal(t, tc.stop, stopped)
			require.Equal(t, !tc.stop, reopened)
		})
	}
}

func TestRegularRpcServerWebsocketOrigin(t *testing.T) {
	handshake := func(t *testing.T, corsDomains []string, origin string) int {
		t.Helper()
		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		port := ln.Addr().(*net.TCPAddr).Port
		cfg := &httpcfg.HttpCfg{
			Enabled:           true,
			HttpServerEnabled: true,
			HttpListenAddress: "127.0.0.1",
			HttpPort:          port,
			HttpListener:      ln,
			HttpCORSDomain:    corsDomains,
			HttpVirtualHost:   []string{"localhost"},
			WebsocketEnabled:  true,
			WebsocketPort:     port,
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- StartRpcServer(ctx, cfg, nil, log.New()) }()
		defer func() {
			cancel()
			<-done
		}()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+ln.Addr().String()+"/", nil)
		require.NoError(t, err)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Sec-WebSocket-Version", "13")
		req.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		return resp.StatusCode
	}

	require.Equal(t, http.StatusForbidden, handshake(t, nil, "https://evil.example"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, nil, "http://localhost:3000"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, nil, "http://127.0.0.1:3000"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, nil, "http://[::1]:8545"))
	require.Equal(t, http.StatusForbidden, handshake(t, nil, "http://127.0.0.2:3000"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, []string{"https://dapp.example"}, "https://dapp.example"))
	require.Equal(t, http.StatusForbidden, handshake(t, []string{"https://dapp.example"}, "https://evil.example"))
	require.Equal(t, http.StatusForbidden, handshake(t, []string{"https://dapp.example"}, "https://dapp.example:8443"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, []string{"https://dapp.example"}, ""))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, []string{"https://*.example.com"}, "https://dapp.example.com"))
	require.Equal(t, http.StatusForbidden, handshake(t, []string{"https://*.example.com"}, "https://evil.example"))
	require.Equal(t, http.StatusSwitchingProtocols, handshake(t, []string{"*"}, "https://evil.example"))
}

// TestIsWebsocket tests if an incoming websocket upgrade request is detected properly.
func TestIsWebsocket(t *testing.T) {
	r, _ := http.NewRequestWithContext(t.Context(), "GET", "/", nil)

	require.False(t, isWebsocket(r))
	r.Header.Set("upgrade", "websocket")
	require.False(t, isWebsocket(r))
	r.Header.Set("connection", "upgrade")
	require.True(t, isWebsocket(r))
	r.Header.Set("connection", "upgrade,keep-alive")
	require.True(t, isWebsocket(r))
	r.Header.Set("connection", " UPGRADE,keep-alive")
	require.True(t, isWebsocket(r))
}

func TestParseSocketUrl(t *testing.T) {
	t.Run("sock", func(t *testing.T) {
		socketUrl, err := url.Parse("unix:///some/file/path.sock")
		require.NoError(t, err)
		require.Equal(t, "/some/file/path.sock", socketUrl.Host+socketUrl.EscapedPath())
	})
	t.Run("sock", func(t *testing.T) {
		socketUrl, err := url.Parse("tcp://localhost:1234")
		require.NoError(t, err)
		require.Equal(t, "localhost:1234", socketUrl.Host+socketUrl.EscapedPath())
	})
}

// TestRemoteRulesEngineFinalizeDelegates guards the BAL-regeneration path on a
// datadir-less rpcdaemon: block replay runs Initialize and Finalize on the
// remote engine wrapper, so Finalize must delegate rather than panic.
func TestRemoteRulesEngineFinalizeDelegates(t *testing.T) {
	e := &remoteRulesEngine{}
	var eng rules.Engine = merge.New(ethash.NewFaker())
	e.engine.Store(&eng)
	header := &types.Header{Number: *uint256.NewInt(1)} // zero difficulty → PoS header
	require.NotPanics(t, func() {
		_, err := e.Finalize(&chain.Config{}, header, nil, nil, nil, nil, nil, nil, false, log.New())
		require.NoError(t, err)
	})
}

func TestRegularRpcServerGraphQLHostAndCORS(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	cfg := &httpcfg.HttpCfg{
		Enabled:           true,
		HttpServerEnabled: true,
		GraphQLEnabled:    true,
		HttpListenAddress: "127.0.0.1",
		HttpPort:          port,
		HttpListener:      ln,
		HttpCORSDomain:    []string{"https://dapp.example"},
		HttpVirtualHost:   []string{"localhost"},
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- StartRpcServer(ctx, cfg, nil, log.New()) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	query := func(t *testing.T, host, origin string) (int, http.Header) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+ln.Addr().String()+"/graphql", strings.NewReader(`{"query":"{__typename}"}`))
		require.NoError(t, err)
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		return resp.StatusCode, resp.Header
	}

	status, _ := query(t, "rebind.example", "")
	require.Equal(t, http.StatusForbidden, status)
	status, header := query(t, "localhost", "https://dapp.example")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "https://dapp.example", header.Get("Access-Control-Allow-Origin"))
}

type subscribingService struct{}

func (subscribingService) Heads(ctx context.Context) (*rpc.Subscription, error) {
	notifier, ok := rpc.NotifierFromContext(ctx)
	if !ok {
		return nil, rpc.ErrNotificationsUnsupported
	}
	return notifier.CreateSubscription(), nil
}

// The authenticated endpoint applies the configured subscription limit as the regular one does.
func TestAuthenticatedRpcServerAppliesSubscriptionLimit(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := &httpcfg.HttpCfg{
		WebsocketEnabled:  true,
		AuthRpcListener:   ln,
		JWTSecretPath:     filepath.Join(t.TempDir(), "jwt.hex"),
		SubscriptionLimit: 1,
	}
	logger := log.New()
	listener, engineSrv, _, err := createEngineListener(cfg, []rpc.API{{Namespace: "test", Service: subscribingService{}}}, logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		engineSrv.Stop()
		_ = listener.Close()
	})
	jwtSecret, err := ObtainJWTSecret(cfg, logger)
	require.NoError(t, err)
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iat": time.Now().Unix()}).SignedString(jwtSecret)
	require.NoError(t, err)

	conn, resp, err := websocket.Dial(t.Context(), "ws://"+ln.Addr().String(), &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil && resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })

	subscribe := func(id int) *struct{ Code int } {
		t.Helper()
		request := fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"test_subscribe","params":["heads"]}`, id)
		require.NoError(t, conn.Write(t.Context(), websocket.MessageText, []byte(request)))
		_, data, err := conn.Read(t.Context())
		require.NoError(t, err)
		var answer struct {
			Error *struct{ Code int } `json:"error"`
		}
		require.NoError(t, json.Unmarshal(data, &answer))
		return answer.Error
	}
	require.Nil(t, subscribe(1))
	second := subscribe(2)
	require.NotNil(t, second, "second subscription accepted with a limit of 1")
	require.Equal(t, rpc.ErrCodeServerOverloaded, second.Code)
}

func TestAuthenticatedRpcServerRequiresJwtForGraphQL(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := &httpcfg.HttpCfg{
		GraphQLEnabled:  true,
		AuthRpcListener: ln,
		JWTSecretPath:   filepath.Join(t.TempDir(), "jwt.hex"),
	}
	listener, engineSrv, _, err := createEngineListener(cfg, []rpc.API{{Namespace: "test", Service: subscribingService{}}}, log.New())
	require.NoError(t, err)
	t.Cleanup(func() {
		engineSrv.Stop()
		_ = listener.Close()
	})

	for _, path := range []string{"/graphql", "/graphql/ui"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+ln.Addr().String()+path, strings.NewReader(`{"query":"{block{number}}"}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		resp.Body.Close()
		require.Equal(t, http.StatusForbidden, resp.StatusCode, path)
	}
}

func TestAuthenticatedRpcServerListensOnIPv6(t *testing.T) {
	for _, listenAddr := range []string{"::1", "[::1]"} {
		t.Run(listenAddr, func(t *testing.T) {
			cfg := &httpcfg.HttpCfg{
				AuthRpcHTTPListenAddress: listenAddr,
				JWTSecretPath:            filepath.Join(t.TempDir(), "jwt.hex"),
			}
			listener, engineSrv, addr, err := createEngineListener(cfg, nil, log.New())
			require.NoError(t, err)
			t.Cleanup(func() {
				engineSrv.Stop()
				_ = listener.Close()
			})
			host, _, err := net.SplitHostPort(addr)
			require.NoError(t, err)
			require.Equal(t, "::1", host)
		})
	}
}

func TestListenHostPort(t *testing.T) {
	for _, tc := range []struct{ host, want string }{
		{"::1", "[::1]:8545"},
		{"[::1]", "[::1]:8545"},
		{"127.0.0.1", "127.0.0.1:8545"},
		{"", ":8545"},
	} {
		require.Equal(t, tc.want, listenHostPort(tc.host, 8545), tc.host)
	}
}

func TestGraphQLHandlerAdmissionControl(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	blockFirst := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
	})
	handler := newGraphQLHandler(&httpcfg.HttpCfg{HttpVirtualHost: []string{"*"}}, blockFirst, 1)

	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/graphql", nil))
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("first request did not reach the GraphQL handler")
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/graphql", nil))
	close(release)
	<-done
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

func TestRootCommandRejectsInvalidCommitmentV3Env(t *testing.T) {
	t.Setenv("ERIGON_COMMITMENT_V3", "0")
	cmd, _ := RootCommand()
	require.ErrorContains(t, cmd.PersistentPreRunE(cmd, nil), "accepted values are true or false")
}

func TestStartRpcServerWithJwtAuthenticationSignalsListening(t *testing.T) {
	port, err := freeport.NextFreePort()
	require.NoError(t, err)
	cfg := &httpcfg.HttpCfg{
		AuthRpcHTTPListenAddress: "127.0.0.1",
		AuthRpcPort:              port,
		JWTSecretPath:            filepath.Join(t.TempDir(), "jwt.hex"),
	}
	ctx, cancel := context.WithCancel(t.Context())
	listening := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- StartRpcServerWithJwtAuthentication(ctx, cfg, []rpc.API{{Namespace: "test", Service: subscribingService{}}}, listening, log.New())
	}()
	t.Cleanup(func() {
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})

	select {
	case <-listening:
	case <-time.After(10 * time.Second):
		t.Fatal("listening was not signalled")
	}
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", fmt.Sprintf("127.0.0.1:%d", port))
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

func TestStartRpcServerWithJwtAuthenticationSignalsListeningOnFailure(t *testing.T) {
	busy, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = busy.Close() })
	cfg := &httpcfg.HttpCfg{
		AuthRpcHTTPListenAddress: "127.0.0.1",
		AuthRpcPort:              busy.Addr().(*net.TCPAddr).Port,
		JWTSecretPath:            filepath.Join(t.TempDir(), "jwt.hex"),
	}
	listening := make(chan struct{})
	require.Error(t, StartRpcServerWithJwtAuthentication(t.Context(), cfg, []rpc.API{{Namespace: "test", Service: subscribingService{}}}, listening, log.New()))
	<-listening
}

func TestGasPriceOracleFlags(t *testing.T) {
	parse := func(args ...string) *httpcfg.HttpCfg {
		cfg := &httpcfg.HttpCfg{}
		fs := pflag.NewFlagSet("rpcdaemon", pflag.ContinueOnError)
		addGasPriceOracleFlags(fs, cfg)
		require.NoError(t, fs.Parse(args))
		return cfg
	}

	require.Equal(t, ethconfig.Defaults.GPO, *parse().GasPriceOracle)

	want := ethconfig.Defaults.GPO
	want.Blocks, want.Percentile = 7, 33
	require.Equal(t, want, *parse("--gpo.blocks=7", "--gpo.percentile=33").GasPriceOracle)
	require.Equal(t, 20, ethconfig.Defaults.GPO.Blocks, "flags must not modify the shared defaults")
}

func TestRemoteServicesRulesEngineDoesNotWaitForTxPool(t *testing.T) {
	m := execmoduletester.New(t)
	logger := log.New()
	port, err := freeport.NextFreePort()
	require.NoError(t, err)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	server, err := privateapi.StartGrpc(t.Context(),
		remotedbserver.NewKvServer(t.Context(), m.DB, nil, nil, logger),
		privateapi.NewEthBackendServer(t.Context(), nil, m.DB, m.Notifications, m.BlockReader, logger, nil, m.ChainConfig),
		&txpool.GrpcDisabled{}, privateapi.NewMiningServer(t.Context(), nil, nil, logger),
		addr, 0, nil, false, logger)
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	cfg := &httpcfg.HttpCfg{PrivateApiAddr: addr, TxPoolApiAddr: addr}
	_, _, _, _, _, _, engine, _, err := RemoteServices(t.Context(), cfg, logger, func() {})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := engine.(*remoteRulesEngine).ready()
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
}
