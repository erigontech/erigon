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
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"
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

// The net package keeps the system DNS configuration in global state, which must not be created inside a synctest bubble.
func init() {
	offline := func(context.Context, string, string) (net.Conn, error) { return nil, net.ErrClosed }
	_, _ = (&net.Resolver{PreferGo: true, Dial: offline}).LookupHost(context.Background(), "example.org")
}

type nameserver func(q dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody)

// testResolver sends the n-th attempt of each question to servers[n]. A nil server never replies.
func testResolver(servers ...nameserver) (*net.Resolver, *atomic.Int32) {
	var (
		mu       sync.Mutex
		attempts = map[dnsmessage.Question]int{}
		queries  atomic.Int32
	)
	return &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		go func() {
			defer server.Close()
			var size uint16
			if binary.Read(server, binary.BigEndian, &size) != nil {
				return
			}
			buf := make([]byte, size)
			if _, err := io.ReadFull(server, buf); err != nil {
				return
			}
			var msg dnsmessage.Message
			if msg.Unpack(buf) != nil {
				return
			}
			queries.Add(1)
			q := msg.Questions[0]
			mu.Lock()
			n := attempts[q]
			attempts[q]++
			mu.Unlock()
			if n >= len(servers) || servers[n] == nil {
				_, _ = server.Read(buf) // until the client gives up
				return
			}
			rcode, body := servers[n](q)
			msg.Header.Response, msg.Header.RecursionAvailable, msg.Header.RCode = true, true, rcode
			msg.Additionals = nil
			if body != nil {
				msg.Answers = []dnsmessage.Resource{{Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class}, Body: body}}
			}
			packed, err := msg.Pack()
			if err != nil {
				return
			}
			_, _ = server.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(packed))), packed...))
		}()
		return client, nil
	}}, &queries
}

func respondCode(rcode dnsmessage.RCode) nameserver {
	return func(dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody) { return rcode, nil }
}

func respondA(q dnsmessage.Question) (dnsmessage.RCode, dnsmessage.ResourceBody) {
	if q.Type != dnsmessage.TypeA {
		return dnsmessage.RCodeSuccess, nil
	}
	return dnsmessage.RCodeSuccess, &dnsmessage.AResource{A: [4]byte{127, 0, 0, 1}}
}

func TestTTLDNSDialerTriesNextNameserver(t *testing.T) {
	for name, first := range map[string]nameserver{
		"servfail": respondCode(dnsmessage.RCodeServerFailure),
		"refused":  respondCode(dnsmessage.RCodeRefused),
		"silent":   nil,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := NewTTLDNSDialer()
				d.resolver, _ = testResolver(first, respondA)
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second) // the tracker announce timeout
				defer cancel()

				addrs, err := d.lookupCached(ctx, "tracker.example.org")
				require.NoError(t, err)
				require.Equal(t, []string{"127.0.0.1"}, addrs)
			})
		})
	}
}

func TestTTLDNSDialerCacheExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewTTLDNSDialer()
		var queries *atomic.Int32
		d.resolver, queries = testResolver(respondA, respondA) //nolint:gocritic // one answer per lookup
		lookup := func() int32 {
			_, err := d.lookupCached(t.Context(), "tracker.example.org")
			require.NoError(t, err)
			return queries.Load()
		}

		first := lookup()
		time.Sleep(dnsCacheTTL - time.Second)
		require.Equal(t, first, lookup())
		time.Sleep(time.Second)
		require.Greater(t, lookup(), first)
	})
}

func TestTTLDNSDialerDials(t *testing.T) {
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)

	d := NewTTLDNSDialer()
	d.resolver, _ = testResolver(respondA)
	conn, err := d.DialContext(t.Context(), "tcp", net.JoinHostPort("tracker.example.org", port))
	require.NoError(t, err)
	require.NoError(t, conn.Close())
}

func TestTTLDNSDialerErrors(t *testing.T) {
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddr := listener.Addr().String()
	require.NoError(t, listener.Close())

	d := NewTTLDNSDialer()
	d.resolver, _ = testResolver(respondCode(dnsmessage.RCodeNameError))
	dial := func(address string) error {
		conn, err := d.DialContext(t.Context(), "tcp", address)
		require.Nil(t, conn)
		return err
	}

	var addrErr *net.AddrError
	require.ErrorAs(t, dial("tracker.example.org"), &addrErr)
	var dnsErr *net.DNSError
	require.ErrorAs(t, dial("tracker.example.org:80"), &dnsErr)
	require.True(t, dnsErr.IsNotFound)
	require.Empty(t, d.cache)
	var opErr *net.OpError
	require.ErrorAs(t, dial(closedAddr), &opErr)
	require.Equal(t, "dial", opErr.Op)
}
