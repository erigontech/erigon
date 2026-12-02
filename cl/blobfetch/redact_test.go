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

package blobfetch

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const secret = "SECRET-DUMMY-KEY"

func echoServer(t *testing.T, respond func(requestLine string) string) string {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			line, err := bufio.NewReader(conn).ReadString('\n')
			if err == nil {
				_, _ = conn.Write([]byte(respond(strings.TrimRight(line, "\r\n"))))
			}
			conn.Close()
		}
	}()
	return "http://" + ln.Addr().String()
}

func TestGetBeaconDataHidesKeyEchoedByServer(t *testing.T) {
	defer func(wait time.Duration) { RetryWait = wait }(RetryWait)
	RetryWait = time.Millisecond
	responses := map[string]func(string) string{
		"status line": func(line string) string { return line + "\r\n\r\n" },
		"trailer": func(line string) string {
			return "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n" + line + "\r\n\r\n"
		},
	}
	for name, respond := range responses {
		t.Run(name, func(t *testing.T) {
			_, err := getBeaconData(t.Context(), echoServer(t, respond)+"/?apikey="+secret, "eth/v1/beacon/blobs/0x00", 1)
			require.Error(t, err)
			require.NotContains(t, err.Error(), secret)
			require.NotContains(t, err.Error(), "/eth/v1/beacon/blobs/0x00")
		})
	}
}

func TestGetBeaconDataNamesTLSAndSchemeFailures(t *testing.T) {
	defer func(wait time.Duration) { RetryWait = wait }(RetryWait)
	RetryWait = time.Millisecond
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})

	tlsSrv := httptest.NewTLSServer(handler)
	t.Cleanup(tlsSrv.Close)
	_, err := getBeaconData(t.Context(), tlsSrv.URL+"/?apikey="+secret, "blobs", 1)
	require.EqualError(t, err, "TLS certificate verification failed")

	plainSrv := httptest.NewServer(handler)
	t.Cleanup(plainSrv.Close)
	_, err = getBeaconData(t.Context(), "https://"+plainSrv.Listener.Addr().String()+"/?apikey="+secret, "blobs", 1)
	require.ErrorIs(t, err, http.ErrSchemeMismatch)
	require.NotContains(t, err.Error(), secret)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRedactURLErrorGivesFixedTextPerCategory(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 443}, Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}}
	notFound := &net.DNSError{Err: "no such host", Name: secret + ".example", IsNotFound: true}
	cases := []struct {
		name  string
		cause error
		want  string
		is    error
	}{
		{"dial refused", refused, "dial tcp 192.0.2.1:443: " + syscall.ECONNREFUSED.Error(), syscall.ECONNREFUSED},
		{"dial diagnostics", &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("proxy said /eth/v1/node?apikey=" + secret)}, "proxyconnect tcp: HTTP request failed", nil},
		{"other", errors.New("malformed HTTP status code \"/eth/v1/node?apikey=" + secret + "\""), "HTTP request failed", nil},
		{"dns not found", notFound, "DNS lookup failed: no such host", nil},
		{"dial over dns", &net.OpError{Op: "dial", Net: "tcp", Err: notFound}, "DNS lookup failed: no such host", nil},
		{"dns over dial", &net.DNSError{Err: "server misbehaving " + secret, Name: "beacon.example", UnwrapErr: refused}, "DNS lookup failed", nil},
		{"canceled", context.Canceled, context.Canceled.Error(), context.Canceled},
		{"deadline", context.DeadlineExceeded, context.DeadlineExceeded.Error(), context.DeadlineExceeded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("request %s failed: %w", req.URL, c.cause)
			})}
			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://beacon.example/eth/v1/node?apikey="+secret, nil)
			require.NoError(t, err)
			resp, err := client.Do(req)
			if resp != nil {
				resp.Body.Close()
			}
			require.Error(t, err)
			err = RedactURLError(err)
			require.EqualError(t, err, c.want)
			if c.is != nil {
				require.ErrorIs(t, err, c.is)
			}
		})
	}
}

func TestRedactURLErrorDropsRedirectHost(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "beacon.example" {
			return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {"http://" + secret + ".example/"}}, Body: http.NoBody, Request: req}, nil
		}
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: req.URL.Hostname(), IsNotFound: true}}
	})}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://beacon.example/eth/v1/node", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	if resp != nil {
		resp.Body.Close()
	}
	require.ErrorContains(t, err, secret)
	require.NotContains(t, RedactURLError(err).Error(), secret)
}

func TestRedactURLErrorKeepsItsInput(t *testing.T) {
	cause := errors.New("malformed HTTP status code \"/eth?apikey=" + secret + "\"")
	in := &url.Error{Op: "Get", URL: "http://beacon.example/eth?apikey=" + secret, Err: cause}
	_ = RedactURLError(in)
	require.Equal(t, "http://beacon.example/eth?apikey="+secret, in.URL)
	require.Equal(t, cause, in.Err)
}
