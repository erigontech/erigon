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
	"strings"
	"time"

	"github.com/miekg/dns"

	"github.com/erigontech/erigon/common/dnsutil"
)

// systemTTLResolver performs DNS TXT lookups via the system nameservers using
// raw DNS messages so that the actual record TTL can be extracted and honored
// by the caller's cache.
type systemTTLResolver struct {
	nameservers func() []string
}

func newSystemTTLResolver() *systemTTLResolver {
	return &systemTTLResolver{nameservers: dnsutil.NewNameserverConfig().Get}
}

// LookupTXT queries TXT records for the given domain and returns the records
// together with the minimum TTL across the TXT records.  The TTL allows callers
// to honour the authoritative caching lifetime instead of using a hard-coded
// interval.
//
// Nameservers are tried in order until one gives a definitive answer: either
// the records, or that there are none.
func (r *systemTTLResolver) LookupTXT(ctx context.Context, domain string) (txts []string, ttl time.Duration, err error) {
	servers := r.nameservers()
	for i, ns := range servers {
		txts, ttl, err = lookupTXT(ctx, dns.Fqdn(domain), ns, nameserverTimeout(ctx, len(servers)-i))
		if err == nil || isNXDomain(err) {
			break
		}
	}
	return txts, ttl, err
}

func lookupTXT(ctx context.Context, domain, ns string, timeout time.Duration) ([]string, time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	msg := new(dns.Msg)
	msg.SetQuestion(domain, dns.TypeTXT)

	resp, _, err := (&dns.Client{Timeout: timeout}).ExchangeContext(ctx, msg, ns)
	if err == nil && resp.Truncated {
		resp, _, err = (&dns.Client{Net: "tcp", Timeout: timeout}).ExchangeContext(ctx, msg, ns)
	}
	if err != nil {
		// err can wrap a "not found" error for the host of the nameserver. The outer error keeps isNXDomain from
		// reading it as a missing domain.
		var netErr net.Error
		isTimeout := errors.As(err, &netErr) && netErr.Timeout()
		return nil, 0, &net.DNSError{UnwrapErr: err, Err: err.Error(), Name: domain, Server: ns, IsTimeout: isTimeout}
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

// nameserverTimeout returns the time the next nameserver may take to answer. It
// leaves an equal share of the time until the deadline of ctx to each of the
// remaining servers, so that a silent one can't use up all of it.
func nameserverTimeout(ctx context.Context, remaining int) time.Duration {
	const maxTimeout = 5 * time.Second
	if dl, ok := ctx.Deadline(); ok {
		return min(time.Until(dl)/time.Duration(remaining), maxTimeout)
	}
	return maxTimeout
}
