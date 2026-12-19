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
	"strings"
	"time"

	"github.com/miekg/dns"

	"github.com/erigontech/erigon/common/dnsutil"
)

// systemTTLResolver performs DNS TXT lookups via the system nameservers using
// raw DNS messages so that the actual record TTL can be extracted and honored
// by the caller's cache.
type systemTTLResolver struct {
	ns         *dnsutil.NameserverConfig
	getServers func() []string
}

func newSystemTTLResolver() *systemTTLResolver {
	return &systemTTLResolver{ns: dnsutil.NewNameserverConfig()}
}

func (r *systemTTLResolver) servers() []string {
	if r.getServers != nil {
		return r.getServers()
	}
	return r.ns.Get()
}

// LookupTXT queries TXT records for the given domain and returns the records
// together with the minimum TTL found in the DNS answer section.  The TTL
// allows callers to honour the authoritative caching lifetime instead of using
// a hard-coded interval.
func (r *systemTTLResolver) LookupTXT(ctx context.Context, domain string) ([]string, time.Duration, error) {
	if !dns.IsFqdn(domain) {
		domain += "."
	}

	msg := new(dns.Msg)
	msg.SetQuestion(domain, dns.TypeTXT)
	msg.RecursionDesired = true

	servers := r.servers()
	resp, err := exchangeWithFallback(ctx, "", msg, servers)
	if err != nil {
		return nil, 0, err
	}

	// TCP fallback when the UDP response was truncated.
	if resp.Truncated {
		resp, err = exchangeWithFallback(ctx, "tcp", msg, servers)
		if err != nil {
			return nil, 0, err
		}
	}

	switch resp.Rcode {
	case dns.RcodeNameError:
		return nil, 0, &net.DNSError{
			Err:        "no such host",
			Name:       domain,
			IsNotFound: true,
		}
	case dns.RcodeSuccess:
		// handled below
	default:
		return nil, 0, &net.DNSError{
			Err:  dns.RcodeToString[resp.Rcode],
			Name: domain,
		}
	}

	var (
		txts   []string
		minTTL = time.Duration(^uint32(0)) * time.Second // initialise to max uint32 seconds
	)
	for _, rr := range resp.Answer {
		txt, ok := rr.(*dns.TXT)
		if !ok {
			continue
		}
		// A single TXT RR can contain multiple character-strings (each ≤255 B).
		// Join them the same way net.Resolver.LookupTXT does, otherwise long
		// ENR entries get split and the Keccak hash check fails.
		txts = append(txts, strings.Join(txt.Txt, ""))
		if ttl := time.Duration(rr.Header().Ttl) * time.Second; ttl < minTTL {
			minTTL = ttl
		}
	}
	if len(txts) == 0 {
		// NOERROR but no TXT records — treat as "not found" so callers can
		// handle it uniformly.
		return nil, 0, &net.DNSError{
			Err:        "no TXT records",
			Name:       domain,
			IsNotFound: true,
		}
	}
	return txts, minTTL, nil
}

// exchangeWithFallback queries nameservers in order until one returns a
// definitive response (NOERROR or NXDOMAIN), dividing any remaining deadline
// across the servers that have not been asked yet.
func exchangeWithFallback(ctx context.Context, netProto string, msg *dns.Msg, servers []string) (*dns.Msg, error) {
	if len(servers) == 0 {
		return nil, &net.DNSError{Err: "no nameservers configured", Name: msg.Question[0].Name}
	}
	var (
		lastResp *dns.Msg
		lastErr  error
	)
	for i, ns := range servers {
		if ctx.Err() != nil {
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, ctx.Err()
		}
		client := &dns.Client{
			Net:     netProto,
			Timeout: resolveTimeout(ctx, len(servers)-i),
		}
		resp, _, err := client.ExchangeContext(ctx, msg, ns)
		if err != nil {
			lastErr = err
			continue
		}
		if resp.Rcode == dns.RcodeSuccess || resp.Rcode == dns.RcodeNameError {
			return resp, nil
		}
		lastResp = resp
		lastErr = nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	if lastResp != nil {
		return lastResp, nil
	}
	return nil, ctx.Err()
}

// resolveTimeout returns a deadline-aware timeout for an individual DNS
// exchange, capped at 5 s and split across remainingServers so a silent server
// does not consume the whole budget.
func resolveTimeout(ctx context.Context, remainingServers int) time.Duration {
	const maxTimeout = 5 * time.Second
	timeout := maxTimeout
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem < timeout {
			timeout = rem
		}
	}
	if timeout <= 0 {
		return 0
	}
	if remainingServers > 1 {
		timeout /= time.Duration(remainingServers)
	}
	return timeout
}
