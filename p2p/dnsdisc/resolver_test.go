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

package dnsdisc

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

// testNameserver answers on one port over UDP and TCP.
type testNameserver struct {
	addr    string
	queries atomic.Int32
}

// startNameserver runs a nameserver. If tcp is nil, it drops TCP connections.
func startNameserver(t *testing.T, udp, tcp dns.HandlerFunc) *testNameserver {
	t.Helper()
	if tcp == nil {
		tcp = func(w dns.ResponseWriter, _ *dns.Msg) { _ = w.Close() }
	}
	listener, conn := listenSamePort(t)
	ns := &testNameserver{addr: listener.Addr().String()}

	serve := func(srv *dns.Server, handler dns.HandlerFunc) {
		started := make(chan struct{})
		srv.NotifyStartedFunc = func() { close(started) }
		srv.Handler = dns.HandlerFunc(func(w dns.ResponseWriter, req *dns.Msg) {
			ns.queries.Add(1)
			handler(w, req)
		})
		go srv.ActivateAndServe() //nolint:errcheck
		<-started
		t.Cleanup(func() { require.NoError(t, srv.Shutdown()) })
	}
	serve(&dns.Server{PacketConn: conn}, udp)
	serve(&dns.Server{Listener: listener}, tcp)
	return ns
}

// listenSamePort retries because a free TCP port can be in use for UDP.
func listenSamePort(t *testing.T) (listener net.Listener, conn net.PacketConn) {
	t.Helper()
	var (
		lc  net.ListenConfig
		err error
	)
	for range 10 {
		listener, err = lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		conn, err = lc.ListenPacket(t.Context(), "udp", listener.Addr().String())
		if err == nil {
			return listener, conn
		}
		require.NoError(t, listener.Close())
	}
	require.NoError(t, err)
	return nil, nil
}

func silent(dns.ResponseWriter, *dns.Msg) {}

func respondCode(rcode int) dns.HandlerFunc {
	return func(w dns.ResponseWriter, req *dns.Msg) {
		_ = w.WriteMsg(new(dns.Msg).SetRcode(req, rcode))
	}
}

func respondTruncated(w dns.ResponseWriter, req *dns.Msg) {
	resp := new(dns.Msg).SetReply(req)
	resp.Truncated = true
	_ = w.WriteMsg(resp)
}

func respondTXT(records map[string]string) dns.HandlerFunc {
	return func(w dns.ResponseWriter, req *dns.Msg) {
		name := req.Question[0].Name
		txt, ok := records[name]
		if !ok {
			respondCode(dns.RcodeNameError)(w, req)
			return
		}
		resp := new(dns.Msg).SetReply(req)
		hdr := dns.RR_Header{Name: name, Rrtype: dns.TypeTXT, Class: dns.ClassINET, Ttl: 60}
		resp.Answer = []dns.RR{&dns.TXT{Hdr: hdr, Txt: []string{txt}}}
		_ = w.WriteMsg(resp)
	}
}

var respondOK = respondTXT(map[string]string{"nodes.example.org.": "record"})

func testResolver(servers ...*testNameserver) *systemTTLResolver {
	addrs := make([]string, len(servers))
	for i, s := range servers {
		addrs[i] = s.addr
	}
	return &systemTTLResolver{nameservers: func() []string { return addrs }}
}

func TestSystemResolverHasNameservers(t *testing.T) {
	t.Parallel()
	require.NotEmpty(t, newSystemTTLResolver().nameservers())
}

func TestResolverTriesNextNameserver(t *testing.T) {
	t.Parallel()
	for name, first := range map[string]struct{ udp, tcp dns.HandlerFunc }{
		"servfail":              {udp: respondCode(dns.RcodeServerFailure)},
		"refused":               {udp: respondCode(dns.RcodeRefused)},
		"silent":                {udp: silent},
		"truncated without tcp": {udp: respondTruncated},
		"silent over tcp":       {udp: respondTruncated, tcp: silent},
		"servfail over tcp":     {udp: respondTruncated, tcp: respondCode(dns.RcodeServerFailure)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			r := testResolver(startNameserver(t, first.udp, first.tcp), startNameserver(t, respondOK, nil))

			txts, ttl, err := r.LookupTXT(ctx, "nodes.example.org")
			require.NoError(t, err)
			require.Equal(t, []string{"record"}, txts)
			require.Equal(t, time.Minute, ttl)
		})
	}
}

// The system configuration can have a hostname as a nameserver. If that host does not exist, it says nothing about
// the name that is looked up.
func TestResolverUnknownNameserverHost(t *testing.T) {
	t.Parallel()
	unknown := &testNameserver{addr: "not..a..hostname:53"}

	_, _, err := testResolver(unknown).LookupTXT(t.Context(), "nodes.example.org")
	require.ErrorContains(t, err, "not..a..hostname")
	require.False(t, isNXDomain(err))

	txts, _, err := testResolver(unknown, startNameserver(t, respondOK, nil)).LookupTXT(t.Context(), "nodes.example.org")
	require.NoError(t, err)
	require.Equal(t, []string{"record"}, txts)
}

func TestResolverPassesUnusedTimeToNextNameserver(t *testing.T) {
	t.Parallel()
	const deadline = 2 * time.Second
	slow := func(w dns.ResponseWriter, req *dns.Msg) {
		time.Sleep(deadline * 7 / 10)
		respondOK(w, req)
	}
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	r := testResolver(startNameserver(t, respondCode(dns.RcodeServerFailure), nil), startNameserver(t, slow, nil))

	txts, _, err := r.LookupTXT(ctx, "nodes.example.org")
	require.NoError(t, err)
	require.Equal(t, []string{"record"}, txts)
}

func TestResolverStopsAtDefinitiveAnswer(t *testing.T) {
	t.Parallel()
	behindCNAME := func(w dns.ResponseWriter, req *dns.Msg) {
		name := req.Question[0].Name
		resp := new(dns.Msg).SetReply(req)
		resp.Answer = []dns.RR{
			&dns.CNAME{Hdr: dns.RR_Header{Name: name, Rrtype: dns.TypeCNAME, Class: dns.ClassINET}, Target: "alias.example.org."},
			&dns.TXT{Hdr: dns.RR_Header{Name: "alias.example.org.", Rrtype: dns.TypeTXT, Class: dns.ClassINET}, Txt: []string{"record"}},
		}
		_ = w.WriteMsg(resp)
	}
	for name, tc := range map[string]struct {
		udp, tcp dns.HandlerFunc
		notFound bool
	}{
		"answer":              {udp: respondOK},
		"answer behind cname": {udp: behindCNAME},
		"answer over tcp":     {udp: respondTruncated, tcp: respondOK},
		"no such name":        {udp: respondCode(dns.RcodeNameError), notFound: true},
		"no such name on tcp": {udp: respondTruncated, tcp: respondCode(dns.RcodeNameError), notFound: true},
		"no txt records":      {udp: respondCode(dns.RcodeSuccess), notFound: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			second := startNameserver(t, respondOK, nil)

			txts, _, err := testResolver(startNameserver(t, tc.udp, tc.tcp), second).LookupTXT(t.Context(), "nodes.example.org")
			if tc.notFound {
				require.True(t, isNXDomain(err), "got %v", err)
			} else {
				require.NoError(t, err)
				require.Equal(t, []string{"record"}, txts)
			}
			require.Zero(t, second.queries.Load())
		})
	}
}

// A failing server says nothing about the name, so the client must not cache the
// failure as long as it caches a missing name.
func TestResolverAllNameserversFail(t *testing.T) {
	t.Parallel()
	first := startNameserver(t, respondCode(dns.RcodeRefused), nil)
	second := startNameserver(t, respondCode(dns.RcodeServerFailure), nil)

	_, _, err := testResolver(first, second).LookupTXT(t.Context(), "nodes.example.org")
	var dnsErr *net.DNSError
	require.ErrorAs(t, err, &dnsErr)
	require.Equal(t, "SERVFAIL", dnsErr.Err)
	require.False(t, isNXDomain(err))
}

func TestResolverReportsTimeout(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	_, _, err := testResolver(startNameserver(t, silent, nil)).LookupTXT(ctx, "nodes.example.org")
	var netErr net.Error
	require.ErrorAs(t, err, &netErr)
	require.True(t, netErr.Timeout())
}

func TestResolverStopsWhenCanceled(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	first := startNameserver(t, func(w dns.ResponseWriter, req *dns.Msg) {
		cancel()
		respondCode(dns.RcodeServerFailure)(w, req)
	}, nil)
	second := startNameserver(t, respondOK, nil)

	_, _, err := testResolver(first, second).LookupTXT(ctx, "nodes.example.org")
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, second.queries.Load())
}

func TestNameserverTimeout(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		deadline time.Duration // none if zero
		servers  int
		want     time.Duration
	}{
		"no deadline":                   {servers: 3, want: 5 * time.Second},
		"only server gets all the time": {deadline: 4 * time.Second, servers: 1, want: 4 * time.Second},
		"shared between servers":        {deadline: 3 * time.Second, servers: 3, want: time.Second},
		"capped":                        {deadline: time.Minute, servers: 2, want: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				if tc.deadline != 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				require.Equal(t, tc.want, nameserverTimeout(ctx, tc.servers))
			})
		})
	}
}

func TestClientSyncTreeWithFailingNameserver(t *testing.T) {
	t.Parallel()
	nodes := testNodes(testKeys(3))
	tree, url := makeTestTree("nodes.example.org", nodes, nil)
	records := tree.ToTXT("nodes.example.org.")
	resolver := testResolver(startNameserver(t, respondCode(dns.RcodeServerFailure), nil), startNameserver(t, respondTXT(records), nil))

	synced, err := NewClient(Config{Resolver: resolver, Logger: log.New()}).SyncTree(url)
	require.NoError(t, err)
	require.ElementsMatch(t, nodes, synced.Nodes())
}
