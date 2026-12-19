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
	"errors"
	"net"
	"testing"
	"time"

	"github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func startLocalDNSServer(t *testing.T, handler dns.HandlerFunc) string {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := &dns.Server{PacketConn: pc, Handler: handler}
	go func() { _ = srv.ActivateAndServe() }()
	t.Cleanup(func() { _ = srv.Shutdown() })
	return pc.LocalAddr().String()
}

func startLocalTCPDNSServer(t *testing.T, addr string, handler dns.HandlerFunc) {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	srv := &dns.Server{Listener: ln, Handler: handler}
	go func() { _ = srv.ActivateAndServe() }()
	t.Cleanup(func() { _ = srv.Shutdown() })
}

func writeTXTResponse(w dns.ResponseWriter, r *dns.Msg, value string, truncated bool) {
	resp := new(dns.Msg)
	resp.SetReply(r)
	resp.Truncated = truncated
	resp.Answer = append(resp.Answer, &dns.TXT{
		Hdr: dns.RR_Header{Name: r.Question[0].Name, Rrtype: dns.TypeTXT, Class: dns.ClassINET, Ttl: 60},
		Txt: []string{value},
	})
	_ = w.WriteMsg(resp)
}

func TestSystemTTLResolverFallbacksOnServfail(t *testing.T) {
	nsFail := startLocalDNSServer(t, func(w dns.ResponseWriter, r *dns.Msg) {
		resp := new(dns.Msg)
		resp.SetRcode(r, dns.RcodeServerFailure)
		_ = w.WriteMsg(resp)
	})
	nsOK := startLocalDNSServer(t, func(w dns.ResponseWriter, r *dns.Msg) {
		writeTXTResponse(w, r, "enrtree-root=v1", false)
	})

	resolver := &systemTTLResolver{getServers: func() []string { return []string{nsFail, nsOK} }}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	txts, ttl, err := resolver.LookupTXT(ctx, "example.org")
	require.NoError(t, err)
	require.Equal(t, []string{"enrtree-root=v1"}, txts)
	require.Equal(t, 60*time.Second, ttl)
}

func TestSystemTTLResolverFallbacksOnSilentNameserver(t *testing.T) {
	// Listen on UDP and never reply so the first nameserver times out.
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pc.Close() })

	nsOK := startLocalDNSServer(t, func(w dns.ResponseWriter, r *dns.Msg) {
		writeTXTResponse(w, r, "enrtree-root=v2", false)
	})

	resolver := &systemTTLResolver{getServers: func() []string { return []string{pc.LocalAddr().String(), nsOK} }}
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer cancel()

	txts, _, err := resolver.LookupTXT(ctx, "example.org")
	require.NoError(t, err)
	require.Equal(t, []string{"enrtree-root=v2"}, txts)
}

func TestSystemTTLResolverReturnsErrorWhenAllServersServfail(t *testing.T) {
	servfail := func(w dns.ResponseWriter, r *dns.Msg) {
		resp := new(dns.Msg)
		resp.SetRcode(r, dns.RcodeServerFailure)
		_ = w.WriteMsg(resp)
	}
	ns1 := startLocalDNSServer(t, servfail)
	ns2 := startLocalDNSServer(t, servfail)

	resolver := &systemTTLResolver{getServers: func() []string { return []string{ns1, ns2} }}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, _, err := resolver.LookupTXT(ctx, "example.org")
	var dnsErr *net.DNSError
	require.True(t, errors.As(err, &dnsErr))
	require.Equal(t, dns.RcodeToString[dns.RcodeServerFailure], dnsErr.Err)
}

func TestSystemTTLResolverTCPFallbackOnServfail(t *testing.T) {
	ns1 := startLocalDNSServer(t, func(w dns.ResponseWriter, r *dns.Msg) {
		writeTXTResponse(w, r, "truncated", true)
	})
	ns2 := startLocalDNSServer(t, func(w dns.ResponseWriter, r *dns.Msg) {
		writeTXTResponse(w, r, "truncated", true)
	})
	startLocalTCPDNSServer(t, ns1, func(w dns.ResponseWriter, r *dns.Msg) {
		resp := new(dns.Msg)
		resp.SetRcode(r, dns.RcodeServerFailure)
		_ = w.WriteMsg(resp)
	})
	startLocalTCPDNSServer(t, ns2, func(w dns.ResponseWriter, r *dns.Msg) {
		writeTXTResponse(w, r, "enrtree-root=tcp", false)
	})

	resolver := &systemTTLResolver{getServers: func() []string { return []string{ns1, ns2} }}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	txts, _, err := resolver.LookupTXT(ctx, "example.org")
	require.NoError(t, err)
	require.Equal(t, []string{"enrtree-root=tcp"}, txts)
}
