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

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/eez"
	"github.com/erigontech/erigon/eez/l1"
	"github.com/erigontech/erigon/rpc"
)

// chainService is a chain's eth service; entered hears each gas price call,
// which then waits for release.
type chainService struct {
	id               uint64
	entered, release chan struct{}
}

func (s *chainService) ChainId() hexutil.Uint64 { return hexutil.Uint64(s.id) } //nolint:revive

func (s *chainService) GasPrice(ctx context.Context) (hexutil.Uint64, error) {
	select {
	case s.entered <- struct{}{}:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case <-s.release:
		return 7, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// ask posts a call of method to h, returning its status and body.
func ask(t *testing.T, h http.Handler, method string) (int, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"`+method+`","params":[]}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w.Code, w.Body.String()
}

// TestServeEth: this process calls every eth method of the chain, whatever
// its HTTP endpoint allows; a front forwards only the eth methods that
// endpoint's allow list has, as many at once as it admits.
func TestServeEth(t *testing.T) {
	allow := filepath.Join(t.TempDir(), "allow.json")
	require.NoError(t, os.WriteFile(allow, []byte(`{"allow":["eth_gasPrice"]}`), 0o600))
	service := &chainService{id: 9, entered: make(chan struct{}), release: make(chan struct{})}
	apis := []rpc.API{{Namespace: "debug", Service: &chainService{}}, {Namespace: "eth", Service: service}}
	cfg := &httpcfg.HttpCfg{RpcAllowListFilePath: allow, RpcMaxConcurrentRequests: 1}
	server, forward, err := serveEth(apis, cfg, "http.api", log.New())
	require.NoError(t, err)
	require.Equal(t, allow, cfg.RpcAllowListFilePath)

	node := l1.DialInProc(t.Context(), server, log.New())
	t.Cleanup(node.Close)
	id, err := node.ChainID(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(9), id)
	for _, method := range []string{"eth_chainId", "debug_chainId"} {
		_, answer := ask(t, forward, method)
		require.Contains(t, answer, "error", method)
	}

	first := make(chan string)
	go func() {
		_, answer := ask(t, forward, "eth_gasPrice")
		first <- answer
	}()
	select {
	case <-service.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the allowed call does not reach the chain")
	}
	status, _ := ask(t, forward, "eth_gasPrice")
	require.Equal(t, http.StatusServiceUnavailable, status, "over the limit")
	close(service.release)
	require.Contains(t, <-first, `"0x7"`)

	_, _, err = serveEth(apis[:1], cfg, "http.api", log.New())
	require.ErrorIs(t, err, eez.ErrConfig)
	require.ErrorContains(t, err, "--http.api")
	_, _, err = serveEth(apis, &httpcfg.HttpCfg{RpcAllowListFilePath: allow + ".none"}, "http.api", log.New())
	require.Error(t, err)
}

// TestLocalNodeDial: a composer reads the node its URL names, the chain of
// this process without one, and its front forwards there.
func TestLocalNodeDial(t *testing.T) {
	serve := func(id uint64) (*rpc.Server, http.Handler) {
		server, forward, err := serveEth([]rpc.API{{Namespace: "eth", Service: &chainService{id: id}}}, &httpcfg.HttpCfg{}, "http.api", log.New())
		require.NoError(t, err)
		return server, forward
	}
	server, forward := serve(1)
	own := localNode(func() (l1.Node, http.Handler, error) {
		return l1.DialInProc(t.Context(), server, log.New()), forward, nil
	})
	_, other := serve(2)
	remote := httptest.NewServer(other)
	t.Cleanup(remote.Close)
	for url, want := range map[string]uint64{"": 1, remote.URL: 2} {
		node, upstream, err := own.dial(context.Background(), url, log.New())
		require.NoError(t, err)
		id, err := node.ChainID(t.Context())
		require.NoError(t, err)
		require.Equal(t, want, id)
		_, answer := ask(t, upstream, "eth_chainId")
		require.Contains(t, answer, hexutil.Uint64(want).String())
		node.Close()
	}
	_, _, err := own.dial(t.Context(), "nowhere://", log.New())
	require.Error(t, err)
}
