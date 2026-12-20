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

package downloadercfg

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestTTLDNSDialerNoAddresses(t *testing.T) {
	const host = "no-address.example"
	d := &TTLDNSDialer{
		cache: map[string]ttlEntry{
			host: {expiry: time.Now().Add(time.Minute)},
		},
	}

	conn, err := d.DialContext(t.Context(), "tcp", net.JoinHostPort(host, "80"))
	if conn != nil {
		require.NoError(t, conn.Close())
	}
	require.Nil(t, conn)
	require.Error(t, err)
	var dnsErr *net.DNSError
	require.ErrorAs(t, err, &dnsErr)
	require.Equal(t, host, dnsErr.Name)
	require.True(t, dnsErr.IsNotFound)
}

const testHost = "webseed.example.org"

// startNameserver serves handler on one port over UDP and TCP, and counts the queries.
func startNameserver(t *testing.T, handler dns.HandlerFunc) (addr string, queries *atomic.Int32) {
	t.Helper()
	var (
		lc       net.ListenConfig
		listener net.Listener
		conn     net.PacketConn
		err      error
	)
	for range 10 { // a free TCP port can be in use for UDP
		listener, err = lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		if conn, err = lc.ListenPacket(t.Context(), "udp", listener.Addr().String()); err == nil {
			break
		}
		require.NoError(t, listener.Close())
	}
	require.NoError(t, err)
	queries = new(atomic.Int32)
	for _, srv := range []*dns.Server{{PacketConn: conn}, {Listener: listener}} {
		started := make(chan struct{})
		srv.NotifyStartedFunc = func() { close(started) }
		srv.Handler = dns.HandlerFunc(func(w dns.ResponseWriter, req *dns.Msg) {
			queries.Add(1)
			handler(w, req)
		})
		go srv.ActivateAndServe() //nolint:errcheck
		<-started
		t.Cleanup(func() { require.NoError(t, srv.Shutdown()) })
	}
	return listener.Addr().String(), queries
}

func silent(dns.ResponseWriter, *dns.Msg) {}

func respondCode(rcode int) dns.HandlerFunc {
	return func(w dns.ResponseWriter, req *dns.Msg) {
		_ = w.WriteMsg(new(dns.Msg).SetRcode(req, rcode))
	}
}

// respondA has no AAAA records.
func respondA(w dns.ResponseWriter, req *dns.Msg) {
	resp := new(dns.Msg).SetReply(req)
	if q := req.Question[0]; q.Qtype == dns.TypeA {
		hdr := dns.RR_Header{Name: q.Name, Rrtype: dns.TypeA, Class: dns.ClassINET, Ttl: 60}
		resp.Answer = []dns.RR{&dns.A{Hdr: hdr, A: net.IPv4(127, 0, 0, 1)}}
	}
	_ = w.WriteMsg(resp)
}

func truncatedThen(tcp dns.HandlerFunc) dns.HandlerFunc {
	return func(w dns.ResponseWriter, req *dns.Msg) {
		if w.LocalAddr().Network() == "tcp" {
			tcp(w, req)
			return
		}
		resp := new(dns.Msg).SetReply(req)
		resp.Truncated = true
		_ = w.WriteMsg(resp)
	}
}

func testDialer(nameservers ...string) *TTLDNSDialer {
	return &TTLDNSDialer{nameservers: func() []string { return nameservers }, cache: make(map[string]ttlEntry)}
}

func TestTTLDNSDialerTriesNextNameserver(t *testing.T) {
	t.Parallel()
	target, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	_, port, err := net.SplitHostPort(target.Addr().String())
	require.NoError(t, err)

	dial := func(t *testing.T, first string) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		second, _ := startNameserver(t, respondA)
		conn, err := testDialer(first, second).DialContext(ctx, "tcp", net.JoinHostPort(testHost, port))
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
	for name, first := range map[string]dns.HandlerFunc{
		"servfail":          respondCode(dns.RcodeServerFailure),
		"refused":           respondCode(dns.RcodeRefused),
		"silent":            silent,
		"silent over tcp":   truncatedThen(silent),
		"servfail over tcp": truncatedThen(respondCode(dns.RcodeServerFailure)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			addr, _ := startNameserver(t, first)
			dial(t, addr)
		})
	}
	t.Run("unknown nameserver host", func(t *testing.T) {
		t.Parallel()
		dial(t, "not..a..hostname:53")
	})
}

func TestTTLDNSDialerStopsAtDefinitiveAnswer(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		first dns.HandlerFunc
		want  []string
	}{
		"answer":              {respondA, []string{"127.0.0.1"}},
		"answer over tcp":     {truncatedThen(respondA), []string{"127.0.0.1"}},
		"no such name":        {respondCode(dns.RcodeNameError), nil},
		"no such name on tcp": {truncatedThen(respondCode(dns.RcodeNameError)), nil},
		"no addresses":        {respondCode(dns.RcodeSuccess), nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			first, _ := startNameserver(t, tc.first)
			second, secondQueries := startNameserver(t, respondA)

			addrs, _, _ := testDialer(first, second).resolve(t.Context(), testHost)
			require.Equal(t, tc.want, addrs)
			require.Zero(t, secondQueries.Load())
		})
	}
}

func TestTTLDNSDialerAllNameserversFail(t *testing.T) {
	t.Parallel()
	first, _ := startNameserver(t, respondCode(dns.RcodeRefused))
	second, _ := startNameserver(t, respondCode(dns.RcodeServerFailure))

	_, err := testDialer(first, second, "not..a..hostname:53").DialContext(t.Context(), "tcp", net.JoinHostPort(testHost, "80"))
	var dnsErr *net.DNSError
	require.ErrorAs(t, err, &dnsErr)
	require.False(t, dnsErr.IsNotFound)
}
