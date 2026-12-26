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
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/rpcdaemon/cli/httpcfg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonstream"
)

// The regular server spools a big WS answer in --datadir's temp dir while the call is still running. Open files are
// read from /proc, so this runs on Linux only.
func TestRegularRpcServerSpoolsInTmp(t *testing.T) {
	t.Setenv("ERIGON_RPC_SPOOL_LIMIT", "4MB") // room for the 2 MiB answer; the default limit asks for much more free disk
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	cfg := &httpcfg.HttpCfg{
		Enabled:           true,
		HttpServerEnabled: true,
		HttpListenAddress: "127.0.0.1",
		HttpPort:          port,
		HttpListener:      ln,
		HttpVirtualHost:   []string{"localhost"},
		WebsocketEnabled:  true,
		WebsocketPort:     port,
		API:               []string{"test"},
		Dirs:              datadir.Dirs{Tmp: t.TempDir()},
	}
	svc := &holdService{held: make(chan struct{}), release: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- StartRpcServer(ctx, cfg, []rpc.API{{Namespace: "test", Service: svc}}, log.New()) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	conn, resp, err := websocket.Dial(t.Context(), "ws://"+ln.Addr().String(), nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })
	conn.SetReadLimit(-1)
	require.NoError(t, conn.Write(t.Context(), websocket.MessageText, []byte(`{"jsonrpc":"2.0","id":1,"method":"test_hold"}`)))
	select {
	case <-svc.held:
	case <-time.After(time.Minute):
		t.Fatal("test_hold did not start")
	}
	// /proc shows the resolved path, and the temp dir may sit behind a symlink.
	tmp, err := filepath.EvalSymlinks(cfg.Dirs.Tmp)
	require.NoError(t, err)
	fds, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	spooled := 0
	for _, fd := range fds {
		name, err := os.Readlink("/proc/self/fd/" + fd.Name())
		if err == nil && strings.HasPrefix(name, filepath.Join(tmp, "rpc-answer-")) && strings.HasSuffix(name, " (deleted)") {
			spooled++
		}
	}
	require.Equal(t, 1, spooled, "the held answer is in a spool file under Dirs.Tmp")

	close(svc.release)
	_, msg, err := conn.Read(t.Context())
	require.NoError(t, err)
	var answer struct{ Result []hexutil.Bytes }
	require.NoError(t, json.Unmarshal(msg, &answer))
	require.Len(t, answer.Result, 64)
	for _, b := range answer.Result {
		require.Equal(t, holdPayload, []byte(b))
	}
}

var holdPayload = bytes.Repeat([]byte{0xab}, jsonstream.FlushThreshold/16)

// holdService answers with 64 copies of holdPayload, past the stream's buffer, and stops before the
// end of the answer until release is closed.
type holdService struct {
	held, release chan struct{}
}

func (s *holdService) Hold(ctx context.Context, stream *jsonstream.Stream) error {
	stream.WriteArrayStart()
	for range 64 {
		stream.WriteHex(holdPayload)
	}
	close(s.held)
	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	stream.WriteArrayEnd()
	return nil
}
