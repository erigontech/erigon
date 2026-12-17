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
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

const secret = "SECRET-DUMMY-KEY"

func echoServer(t *testing.T, respond func(requestLine string) string) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, buf, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = buf.WriteString(respond(r.Method + " " + r.RequestURI + " " + r.Proto))
		_ = buf.Flush()
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestGetBeaconDataHidesKeyEchoedByServer(t *testing.T) {
	defer func(wait time.Duration) { RetryWait = wait }(RetryWait)
	RetryWait = time.Millisecond
	responses := map[string]struct {
		respond func(string) string
		want    string
	}{
		"status line": {func(line string) string { return line + "\r\n\r\n" }, "HTTP request failed"},
		"trailer": {func(line string) string {
			return "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n" + line + "\r\n\r\n"
		}, "read response body: HTTP request failed"},
	}
	for name, c := range responses {
		t.Run(name, func(t *testing.T) {
			_, err := getBeaconData(t.Context(), echoServer(t, c.respond)+"/?apikey="+secret, "eth/v1/beacon/blobs/0x00", 1)
			require.EqualError(t, err, c.want)
		})
	}
}

func TestGetBeaconDataKeepsTruncatedBodyCategory(t *testing.T) {
	defer func(wait time.Duration) { RetryWait = wait }(RetryWait)
	RetryWait = time.Millisecond
	srv := echoServer(t, func(string) string { return "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"data\"" })

	_, err := getBeaconData(t.Context(), srv, "blobs", 1)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.EqualError(t, err, "read response body: unexpected EOF")
}

func TestGetBeaconDataNamesTLSAndSchemeFailures(t *testing.T) {
	defer func(wait time.Duration) { RetryWait = wait }(RetryWait)
	RetryWait = time.Millisecond
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})

	tlsSrv := httptest.NewTLSServer(handler)
	t.Cleanup(tlsSrv.Close)
	_, err := getBeaconData(t.Context(), tlsSrv.URL+"/?apikey="+secret, "blobs", 1)
	require.EqualError(t, err, "TLS certificate signed by unknown authority")

	plainSrv := httptest.NewServer(handler)
	t.Cleanup(plainSrv.Close)
	_, err = getBeaconData(t.Context(), "https://"+plainSrv.Listener.Addr().String()+"/?apikey="+secret, "blobs", 1)
	require.ErrorIs(t, err, http.ErrSchemeMismatch)
	require.NotContains(t, err.Error(), secret)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestRedactBodyRedactsWrappedEOF(t *testing.T) {
	_, err := io.ReadAll(RedactBody(iotest.ErrReader(fmt.Errorf("malformed trailer %q: %w", "/eth/v1/node?apikey="+secret, io.EOF))))
	require.EqualError(t, err, "HTTP request failed")
}

type hostAddr string

func (a hostAddr) Network() string { return "tcp" }
func (a hostAddr) String() string  { return string(a) }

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
		{"dial zone", &net.OpError{Op: "dial", Net: "tcp", Addr: &net.TCPAddr{IP: net.IPv6loopback, Port: 1, Zone: secret}, Err: syscall.ECONNREFUSED}, "dial tcp [::1]:1: " + syscall.ECONNREFUSED.Error(), syscall.ECONNREFUSED},
		{"socks connect", &net.OpError{Op: "socks connect", Net: "tcp", Source: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 1080}, Addr: hostAddr(secret + ".example:80"), Err: errors.New("host unreachable")}, "socks connect tcp: HTTP request failed", nil},
		{"dial diagnostics", &net.OpError{Op: "proxyconnect", Net: "tcp", Err: errors.New("proxy said /eth/v1/node?apikey=" + secret)}, "proxyconnect tcp: HTTP request failed", nil},
		{"other", errors.New("malformed HTTP status code \"/eth/v1/node?apikey=" + secret + "\""), "HTTP request failed", nil},
		{"dns not found", notFound, "DNS lookup failed: no such host", nil},
		{"dial over dns", &net.OpError{Op: "dial", Net: "tcp", Err: notFound}, "DNS lookup failed: no such host", nil},
		{"dns over dial", &net.DNSError{Err: "server misbehaving " + secret, Name: "beacon.example", UnwrapErr: refused}, "DNS lookup failed", nil},
		{"cert unknown authority", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, "TLS certificate signed by unknown authority", nil},
		{"cert expired", &tls.CertificateVerificationError{Err: x509.CertificateInvalidError{Reason: x509.Expired, Detail: secret}}, "TLS certificate expired or not yet valid", nil},
		{"cert invalid", &tls.CertificateVerificationError{Err: x509.CertificateInvalidError{Reason: x509.IncompatibleUsage, Detail: secret}}, "TLS certificate invalid", nil},
		{"cert host", &tls.CertificateVerificationError{Err: x509.HostnameError{Certificate: &x509.Certificate{DNSNames: []string{"beacon.example"}}, Host: secret + ".example"}}, "TLS certificate not valid for the host", nil},
		{"cert other", &tls.CertificateVerificationError{Err: fmt.Errorf("x509: %s", secret)}, "TLS certificate verification failed", nil},
		{"tls alert", &net.OpError{Op: "remote error", Err: tls.AlertError(40)}, "remote error: tls: handshake failure", tls.AlertError(40)},
		{"remote error text", &net.OpError{Op: "remote error", Err: errors.New("tls: " + secret)}, "remote error: HTTP request failed", nil},
		{"canceled", context.Canceled, context.Canceled.Error(), context.Canceled},
		{"deadline", context.DeadlineExceeded, context.DeadlineExceeded.Error(), context.DeadlineExceeded},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			u := "http://beacon.example/eth/v1/node?apikey=" + secret
			err := RedactURLError(&url.Error{Op: "Get", URL: u, Err: fmt.Errorf("request %s failed: %w", u, c.cause)})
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
