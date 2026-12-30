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
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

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

func lookupReturns(ips ...string) func(context.Context, string) ([]net.IPAddr, error) {
	addrs := make([]net.IPAddr, len(ips))
	for i, ip := range ips {
		addrs[i].IP = net.ParseIP(ip)
	}
	return func(context.Context, string) ([]net.IPAddr, error) { return addrs, nil }
}

func TestTTLDNSDialerLooksUpRootedNames(t *testing.T) {
	for _, host := range []string{"tracker.example.org", "tracker.example.org.", "tracker"} {
		t.Run(host, func(t *testing.T) {
			d := NewTTLDNSDialer()
			var got string
			d.lookup = func(_ context.Context, name string) ([]net.IPAddr, error) {
				got = name
				return nil, nil
			}
			_, err := d.lookupCached(t.Context(), host)
			require.NoError(t, err)
			require.Equal(t, strings.TrimSuffix(host, ".")+".", got)
		})
	}
}

func TestTTLDNSDialerCacheExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewTTLDNSDialer()
		lookups := 0
		d.lookup = func(context.Context, string) ([]net.IPAddr, error) {
			lookups++
			return []net.IPAddr{{IP: net.IPv6loopback}, {IP: net.IPv4(127, 0, 0, 1)}}, nil
		}
		lookup := func() int {
			addrs, err := d.lookupCached(t.Context(), "tracker.example.org")
			require.NoError(t, err)
			require.Equal(t, []string{"::1", "127.0.0.1"}, addrs)
			return lookups
		}

		require.Equal(t, 1, lookup())
		time.Sleep(dnsCacheTTL - time.Nanosecond)
		require.Equal(t, 1, lookup())
		time.Sleep(time.Nanosecond)
		require.Equal(t, 2, lookup())
	})
}

type peer int

const (
	accepts peer = iota
	acceptsLate
	refuses
	silent
	peerKinds
)

type trackedConn struct {
	net.Conn
	open *atomic.Int32
}

func (c trackedConn) Close() error {
	c.open.Add(-1)
	return nil
}

// Every mix of up to four peers: the dial succeeds if and only if one of them accepts, and keeps no other connection.
func TestTTLDNSDialerTriesAllAddresses(t *testing.T) {
	ips := []string{"2001:db8::1", "2001:db8::2", "192.0.2.1", "192.0.2.2"}
	for n := 1; n <= len(ips); n++ {
		peers := make([]peer, n)
		var forEach func(i int)
		forEach = func(i int) {
			if i < n {
				for kind := range peerKinds {
					peers[i] = kind
					forEach(i + 1)
				}
				return
			}
			t.Run(fmt.Sprint(peers), func(t *testing.T) { testDialPeers(t, ips[:n], peers) })
		}
		forEach(0)
	}
}

func testDialPeers(t *testing.T, ips []string, peers []peer) {
	synctest.Test(t, func(t *testing.T) {
		var open atomic.Int32
		d := NewTTLDNSDialer()
		d.lookup = lookupReturns(ips...)
		d.dial = func(ctx context.Context, _, address string) (net.Conn, error) {
			ip, port, err := net.SplitHostPort(address)
			require.NoError(t, err)
			require.Equal(t, "80", port)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			switch peers[slices.Index(ips, ip)] {
			case refuses:
				return nil, syscall.ECONNREFUSED
			case silent:
				<-ctx.Done()
				return nil, ctx.Err()
			case acceptsLate:
				time.Sleep(time.Second)
			}
			open.Add(1)
			return trackedConn{open: &open}, nil
		}

		// http.Transport removes the request deadline from the dial context, so only a cancel ends the dial.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stop := time.AfterFunc(5*time.Second, cancel)
		defer stop.Stop()
		conn, err := d.DialContext(ctx, "tcp", "tracker.example.org:80")
		time.Sleep(time.Minute) // let the other attempts finish

		switch {
		case slices.Contains(peers, accepts) || slices.Contains(peers, acceptsLate):
			require.NoError(t, err)
			require.NotNil(t, conn)
			require.EqualValues(t, 1, open.Load())
		case slices.Contains(peers, silent):
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, open.Load())
		default:
			require.ErrorIs(t, err, syscall.ECONNREFUSED)
			require.Zero(t, open.Load())
		}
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
	d.lookup = lookupReturns("127.0.0.1")
	conn, err := d.DialContext(t.Context(), "tcp", net.JoinHostPort("tracker.example.org", port))
	require.NoError(t, err)
	defer conn.Close()
	accepted, err := listener.Accept()
	require.NoError(t, err)
	defer accepted.Close()

	// The connection must stay usable after the dial context is released.
	_, err = conn.Write([]byte("x"))
	require.NoError(t, err)
	_, err = io.ReadFull(accepted, make([]byte, 1))
	require.NoError(t, err)
}

func TestTTLDNSDialerErrors(t *testing.T) {
	d := NewTTLDNSDialer()
	lookupErr := &net.DNSError{Err: "no such host", IsNotFound: true}
	d.lookup = func(context.Context, string) ([]net.IPAddr, error) { return nil, lookupErr }

	_, err := d.DialContext(t.Context(), "tcp", "tracker.example.org")
	var addrErr *net.AddrError
	require.ErrorAs(t, err, &addrErr)

	_, err = d.DialContext(t.Context(), "tcp", "tracker.example.org:80")
	require.ErrorIs(t, err, lookupErr)
	require.Empty(t, d.cache)
}
