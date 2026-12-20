// Copyright 2024 The Erigon Authors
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
	"sync"
	"time"
)

const dnsCacheTTL = time.Minute

// TTLDNSDialer is a DialContext-compatible resolver that caches address lookups
// for dnsCacheTTL. Entries are refreshed lazily on demand — no background
// goroutine is needed.
type TTLDNSDialer struct {
	mu       sync.RWMutex
	resolver *net.Resolver
	cache    map[string]ttlEntry
}

type ttlEntry struct {
	addrs  []string
	expiry time.Time
}

// NewTTLDNSDialer creates a dialer that uses the system resolver.
func NewTTLDNSDialer() *TTLDNSDialer {
	return &TTLDNSDialer{
		resolver: net.DefaultResolver,
		cache:    make(map[string]ttlEntry),
	}
}

// DialContext resolves host to an IP address (using the cache) and
// then dials the resulting address.  It tries each resolved IP in turn and
// returns the first successful connection.
func (d *TTLDNSDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs, err := d.lookupCached(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	var dialErr error
	for _, ip := range addrs {
		var dialer net.Dialer
		conn, connErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip, port))
		if connErr == nil {
			return conn, nil
		}
		dialErr = connErr
	}
	return nil, dialErr
}

func (d *TTLDNSDialer) lookupCached(ctx context.Context, host string) ([]string, error) {
	// Literal IP addresses are returned directly without caching.
	if net.ParseIP(host) != nil {
		return []string{host}, nil
	}

	// Fast path: valid (non-expired) cache hit.
	d.mu.RLock()
	if e, ok := d.cache[host]; ok && time.Now().Before(e.expiry) {
		addrs := e.addrs
		d.mu.RUnlock()
		return addrs, nil
	}
	d.mu.RUnlock()

	// Slow path: DNS lookup.
	ips, err := d.resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	addrs := make([]string, len(ips))
	for i, ip := range ips {
		addrs[i] = ip.String()
	}

	d.mu.Lock()
	d.cache[host] = ttlEntry{addrs: addrs, expiry: time.Now().Add(dnsCacheTTL)}
	d.mu.Unlock()

	return addrs, nil
}
