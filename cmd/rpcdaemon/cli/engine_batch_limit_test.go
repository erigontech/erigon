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

package cli

import (
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v4"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc"
)

// TestEngineListenerAppliesBatchLimit pins that --rpc.batch.limit also bounds batches on
// the engine port.
func TestEngineListenerAppliesBatchLimit(t *testing.T) {
	call := `{"jsonrpc":"2.0","id":1,"method":"rpc_modules"}`
	batch := "[" + strings.Repeat(call+",", 2) + call + "]"
	require.Contains(t, engineCall(t, 2, batch), "batch limit 2 exceeded")
}

// TestEngineListenerTakesPayloadAboveRPCBodyLimit pins that the engine port accepts a body
// larger than the user RPC limit: a newPayload with a large block access list is one.
func TestEngineListenerTakesPayloadAboveRPCBodyLimit(t *testing.T) {
	pad := strings.Repeat("0", rpc.MaxRequestContentLength)
	got := engineCall(t, 0, `{"jsonrpc":"2.0","id":1,"method":"rpc_modules","params":[],"pad":"`+pad+`"}`)
	require.Contains(t, got, `"result"`)
}

// TestEngineListenerRejectsBodyAboveEngineLimit pins that the engine port still bounds the
// request body, only higher than the user RPC port does.
func TestEngineListenerRejectsBodyAboveEngineLimit(t *testing.T) {
	addr, token := startEngine(t, 0)
	size := int64(engineBodyLimit) + 1
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost/", io.LimitReader(zeroReader{}, size))
	require.NoError(t, err)
	req.ContentLength = size
	resp := doEngineRequest(t, addr, token, req)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusRequestEntityTooLarge, resp.StatusCode)
}

func TestCREngineWSTakesMessageAboveRPCLimit(t *testing.T) {
	addr, token := startEngine(t, 0)
	conn, resp, err := websocket.Dial(t.Context(), "ws://"+addr, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + token}},
	})
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		t.Fatalf("can't dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()
	pad := strings.Repeat("0", rpc.MaxRequestContentLength)
	msg := `{"jsonrpc":"2.0","id":1,"method":"rpc_modules","params":[],"pad":"` + pad + `"}`
	require.NoError(t, conn.Write(t.Context(), websocket.MessageText, []byte(msg)))
	_, got, err := conn.Read(t.Context())
	require.NoError(t, err)
	require.Contains(t, string(got), `"result"`)
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func startEngine(t *testing.T, batchLimit int) (addr, token string) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := &httpcfg.HttpCfg{
		AuthRpcListener:    ln,
		AuthRpcVirtualHost: []string{"localhost"},
		JWTSecretPath:      filepath.Join(t.TempDir(), "jwt.hex"),
		BatchLimit:         batchLimit,
		WebsocketEnabled:   true,
	}
	server, engine, _, err := createEngineListener(cfg, nil, log.New())
	require.NoError(t, err)
	t.Cleanup(func() {
		engine.Stop()
		require.NoError(t, server.Close())
	})
	secret, err := ObtainJWTSecret(cfg, log.New())
	require.NoError(t, err)
	token, err = jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"iat": time.Now().Unix()}).SignedString(secret)
	require.NoError(t, err)
	return ln.Addr().String(), token
}

func doEngineRequest(t *testing.T, addr, token string, req *http.Request) *http.Response {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	client := &http.Client{
		Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		}},
		Timeout: 5 * time.Second,
	}
	resp, err := client.Do(req)
	require.NoError(t, err)
	return resp
}

func engineCall(t *testing.T, batchLimit int, body string) string {
	addr, token := startEngine(t, batchLimit)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://localhost/", strings.NewReader(body))
	require.NoError(t, err)
	resp := doEngineRequest(t, addr, token, req)
	got, err := io.ReadAll(resp.Body)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	return string(got)
}
