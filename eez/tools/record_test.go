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

package tools_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/eez/tools"
)

// A run asks the L1 head more than once and scans logs up to the first
// answer; the replay must give the asks the answers the live run got, in
// order, or it asks for ranges the recording does not hold.
func TestRecordingReplaysAnswersInOrder(t *testing.T) {
	var head atomic.Int64
	head.Store(100)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), "eth_blockNumber") {
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":"0x%x"}`, head.Add(1)-1)
			return
		}
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":[]}`)
	}))
	defer upstream.Close()
	call := func(url, body string) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return string(out)
	}
	const latest = `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`
	const logs = `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"toBlock":"0x64"}]}`

	rec := tools.NewRecording()
	h, err := rec.Record("l1", upstream.URL)
	require.NoError(t, err)
	live := httptest.NewServer(h)
	defer live.Close()
	require.Contains(t, call(live.URL, latest), `"0x64"`)
	require.NotContains(t, call(live.URL, logs), "error")
	require.Contains(t, call(live.URL, latest), `"0x65"`)

	path := filepath.Join(t.TempDir(), "rec.json.zst")
	require.NoError(t, rec.Save(path))
	saved, err := tools.LoadRecording(path)
	require.NoError(t, err)
	for range 2 {
		replay := httptest.NewServer(saved.Replay("l1"))
		require.Contains(t, call(replay.URL, latest), `"0x64"`)
		require.NotContains(t, call(replay.URL, logs), "error")
		require.Contains(t, call(replay.URL, latest), `"0x65"`)
		require.Contains(t, call(replay.URL, latest), `"0x65"`, "the last answer once they run out")
		replay.Close()
	}
}

func post(t *testing.T, url string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

// An upstream URL may carry a key in its path: a failed forward names only
// its scheme and host, and an upstream a recording cannot forward to is
// refused naming no more.
func TestRecordRedactsUpstream(t *testing.T) {
	h, err := tools.NewRecording().Record("l1", "http://127.0.0.1:1/v1/secret-key")
	require.NoError(t, err)
	srv := httptest.NewServer(h)
	defer srv.Close()
	status, body := post(t, srv.URL)
	require.Equal(t, http.StatusBadGateway, status)
	require.Contains(t, body, "127.0.0.1:1")
	require.NotContains(t, body, "secret-key")

	for upstream, shown := range map[string]string{
		"http://127.0.0.1:1/v1/secret-key\n": "endpoint",
		"wss://127.0.0.1:1/v1/secret-key":    "wss://127.0.0.1:1",
	} {
		_, err := tools.NewRecording().Record("l1", upstream)
		require.ErrorContains(t, err, shown)
		require.NotContains(t, err.Error(), "secret-key")
	}
}

// A server may redirect a path that lacks its trailing slash with a 301,
// which a client follows with a GET.
func TestRecordKeepsUpstreamPath(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/rpc":
			http.Redirect(w, r, "/rpc/", http.StatusMovedPermanently)
		case r.URL.Path == "/rpc/" && r.Method == http.MethodPost:
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"jsonrpc":"2.0","id":1,"result":"0x27d8"}`)
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	h, err := tools.NewRecording().Record("l1", upstream.URL+"/rpc/")
	require.NoError(t, err)
	srv := httptest.NewServer(h)
	defer srv.Close()
	status, body := post(t, srv.URL)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, "0x27d8")
}
