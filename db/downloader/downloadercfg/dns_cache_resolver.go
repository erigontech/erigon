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
	"errors"
	"net"
	"sync"
	"time"

	"github.com/miekg/dns"

	"github.com/erigontech/erigon/common/dnsutil"
)

// TTLDNSDialer is a DialContext-compatible resolver that caches A/AAAA record
// lookups for the duration of their actual DNS TTL.  Entries are refreshed
// lazily on demand — no background goroutine is needed.
type TTLDNSDialer struct {
	mu          sync.RWMutex
	nameservers func() []string
	cache       map[string]ttlEntry
}

type ttlEntry struct {
	addrs  []string
	expiry time.Time
}

// NewTTLDNSDialer creates a dialer that uses the system nameservers, refreshing
// them lazily when the underlying OS configuration changes.
func NewTTLDNSDialer() *TTLDNSDialer {
	return &TTLDNSDialer{
		nameservers: dnsutil.NewNameserverConfig().Get,
		cache:       make(map[string]ttlEntry),
	}
}

// DialContext resolves host to an IP address (honouring the DNS TTL cache) and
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
	addrs, ttl, err := d.resolve(ctx, host)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	d.cache[host] = ttlEntry{addrs: addrs, expiry: time.Now().Add(ttl)}
	d.mu.Unlock()

	return addrs, nil
}

// resolve queries A records first; if that yields no addresses it falls back
// to AAAA.  Returns all found addresses and the minimum TTL across all records.
func (d *TTLDNSDialer) resolve(ctx context.Context, host string) ([]string, time.Duration, error) {
	addrs, ttl, err := d.queryRR(ctx, host, dns.TypeA)
	if err == nil && len(addrs) > 0 {
		return addrs, ttl, nil
	}
	return d.queryRR(ctx, host, dns.TypeAAAA)
}

// queryRR tries the nameservers in order until one gives a definitive answer.
func (d *TTLDNSDialer) queryRR(ctx context.Context, host string, qtype uint16) (addrs []string, ttl time.Duration, err error) {
	servers := d.nameservers()
	for i, ns := range servers {
		addrs, ttl, err = queryNameserver(ctx, dns.Fqdn(host), qtype, ns, nameserverTimeout(ctx, len(servers)-i))
		var dnsErr *net.DNSError
		if err == nil || errors.As(err, &dnsErr) && dnsErr.IsNotFound {
			break
		}
	}
	return addrs, ttl, err
}

func queryNameserver(ctx context.Context, host string, qtype uint16, ns string, timeout time.Duration) ([]string, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	msg := new(dns.Msg)
	msg.SetQuestion(host, qtype)

	resp, _, err := (&dns.Client{Timeout: timeout}).ExchangeContext(ctx, msg, ns)
	if err == nil && resp.Truncated {
		resp, _, err = (&dns.Client{Net: "tcp", Timeout: timeout}).ExchangeContext(ctx, msg, ns)
	}
	if err != nil {
		// err can wrap a "not found" error for the host of the nameserver. The outer error keeps queryRR from reading
		// it as a missing host.
		var netErr net.Error
		isTimeout := errors.As(err, &netErr) && netErr.Timeout()
		return nil, 0, &net.DNSError{UnwrapErr: err, Err: err.Error(), Name: host, Server: ns, IsTimeout: isTimeout}
	}

	switch resp.Rcode {
	case dns.RcodeNameError:
		return nil, 0, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	case dns.RcodeSuccess:
		// handled below
	default:
		return nil, 0, &net.DNSError{Err: dns.RcodeToString[resp.Rcode], Name: host}
	}

	maxInitialTTL := time.Duration(^uint32(0)) * time.Second
	minTTL := maxInitialTTL

	var addrs []string
	for _, rr := range resp.Answer {
		if ttl := time.Duration(rr.Header().Ttl) * time.Second; ttl < minTTL {
			minTTL = ttl
		}
		switch r := rr.(type) {
		case *dns.A:
			addrs = append(addrs, r.A.String())
		case *dns.AAAA:
			addrs = append(addrs, r.AAAA.String())
		}
	}
	if len(addrs) == 0 {
		// NOERROR but no address records — caller will try the other record type.
		return nil, 0, nil
	}
	if minTTL == maxInitialTTL {
		minTTL = 5 * time.Minute // safety fallback if no TTL was present
	}
	return addrs, minTTL, nil
}

// nameserverTimeout returns the time the next nameserver may take to answer. It leaves an equal share of the time until
// the deadline of ctx to each of the remaining servers, so that a silent one can't use up all of it.
func nameserverTimeout(ctx context.Context, remaining int) time.Duration {
	const maxTimeout = 5 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		return min(time.Until(dl)/time.Duration(remaining), maxTimeout)
	}
	return maxTimeout
}
