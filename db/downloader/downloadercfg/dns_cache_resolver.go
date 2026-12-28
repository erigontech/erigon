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
	"strings"
	"sync"
	"time"
)

const (
	dnsCacheTTL       = time.Minute
	dialFallbackDelay = 300 * time.Millisecond // same as the net.Dialer default
)

// TTLDNSDialer is a DialContext-compatible resolver that caches address lookups
// for dnsCacheTTL. Entries are refreshed lazily on demand — no background
// goroutine is needed.
type TTLDNSDialer struct {
	mu     sync.RWMutex
	cache  map[string]ttlEntry
	lookup func(ctx context.Context, host string) ([]net.IPAddr, error)
	dial   func(ctx context.Context, network, address string) (net.Conn, error)
}

type ttlEntry struct {
	addrs  []string
	expiry time.Time
}

// NewTTLDNSDialer creates a dialer that uses the system resolver.
func NewTTLDNSDialer() *TTLDNSDialer {
	return &TTLDNSDialer{
		cache:  make(map[string]ttlEntry),
		lookup: net.DefaultResolver.LookupIPAddr,
		dial:   new(net.Dialer).DialContext,
	}
}

// DialContext resolves host to an IP address (using the cache) and
// returns the first successful connection to any of the resolved addresses.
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
	return d.dialAny(ctx, network, port, addrs)
}

// dialAny starts one attempt per address, each after the previous one fails or
// after dialFallbackDelay, so an address that never answers does not block the
// next one. It cannot rely on a deadline: http.Transport removes it from ctx.
func (d *TTLDNSDialer) dialAny(ctx context.Context, network, port string, addrs []string) (net.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type result struct {
		conn net.Conn
		err  error
	}
	results := make(chan result)
	var dialErr error
	for next, pending := 0, 0; next < len(addrs) || pending > 0; {
		var fallback <-chan time.Time
		if next < len(addrs) {
			address := net.JoinHostPort(addrs[next], port)
			go func() {
				conn, err := d.dial(ctx, network, address)
				select {
				case results <- result{conn, err}:
				case <-ctx.Done():
					if err == nil {
						conn.Close()
					}
				}
			}()
			next++
			pending++
			if next < len(addrs) {
				fallback = time.After(dialFallbackDelay)
			}
		}
		select {
		case r := <-results:
			if r.err == nil {
				return r.conn, nil
			}
			pending--
			dialErr = r.err
		case <-fallback:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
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

	// Slow path: DNS lookup. The trailing dot keeps the resolver from trying the search list.
	ips, err := d.lookup(ctx, strings.TrimSuffix(host, ".")+".")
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
