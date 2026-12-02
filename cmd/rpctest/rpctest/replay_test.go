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

package rpctest

import (
	"bufio"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestReplay(t *testing.T) {
	const request = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`
	const response = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	record := request + "\n" + response + "\n\n\n"

	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
		}
		if string(body) != request {
			t.Errorf("request = %q, want %q", body, request)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := io.WriteString(w, response); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	oldRoutes := routes
	t.Cleanup(func() { routes = oldRoutes })

	for _, tc := range []struct {
		name     string
		contents string
		wantErr  error
		calls    int64
	}{
		{name: "empty"},
		{name: "one record", contents: record, calls: 1},
		{name: "two records", contents: record + record, calls: 2},
		{name: "no final newline", contents: request + "\n" + response, calls: 1},
		{name: "no final separators", contents: request + "\n" + response + "\n", calls: 1},
		{name: "one final separator", contents: request + "\n" + response + "\n\n", calls: 1},
		{name: "missing response", contents: request + "\n", wantErr: io.ErrUnexpectedEOF, calls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "record.txt")
			if err := os.WriteFile(path, []byte(tc.contents), 0o600); err != nil {
				t.Fatal(err)
			}
			calls.Store(0)
			err := Replay(server.URL, path)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Replay error = %v, want %v", err, tc.wantErr)
			}
			if got := calls.Load(); got != tc.calls {
				t.Errorf("requests = %d, want %d", got, tc.calls)
			}
		})
	}
}

func TestReplayScannerErrors(t *testing.T) {
	const request = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`
	const response = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if _, err := io.WriteString(w, response); err != nil {
			t.Errorf("write response: %v", err)
		}
	}))
	t.Cleanup(server.Close)
	oldRoutes := routes
	t.Cleanup(func() { routes = oldRoutes })

	for _, tc := range []struct {
		name   string
		prefix string
	}{
		{name: "request"},
		{name: "response", prefix: request + "\n"},
		{name: "first separator", prefix: request + "\n" + response + "\n"},
		{name: "second separator", prefix: request + "\n" + response + "\n\n"},
		{name: "next request", prefix: request + "\n" + response + "\n\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "record.txt")
			if err := os.WriteFile(path, []byte(tc.prefix), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, int64(len(tc.prefix))+64*1024*1024); err != nil {
				t.Fatal(err)
			}
			calls.Store(0)
			if err := Replay(server.URL, path); !errors.Is(err, bufio.ErrTooLong) {
				t.Fatalf("Replay error = %.200v, want %v", err, bufio.ErrTooLong)
			}
			var wantCalls int64
			if tc.prefix != "" {
				wantCalls = 1
			}
			if got := calls.Load(); got != wantCalls {
				t.Errorf("requests = %d, want %d", got, wantCalls)
			}
		})
	}
}

func TestReplayReadError(t *testing.T) {
	oldRoutes := routes
	t.Cleanup(func() { routes = oldRoutes })
	if err := Replay("", t.TempDir()); err == nil {
		t.Fatal("Replay succeeded when reading a directory")
	}
}
