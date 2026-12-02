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

package attester

import (
	"context"
	"crypto/sha256"
	"net"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Admission bounds what clients take of an attester, which may rate limit or
// ban those wasting its resources (Rollup0 §1.3).
type Admission struct {
	// Streams bounds the open streams of all clients.
	Streams int
	// StreamRate bounds the streams a client opens per second, in bursts of
	// up to ten seconds' worth.
	StreamRate int
	// Malformed is how many malformed requests a client may send per
	// minute before it is banned for Ban. A well-formed candidate that a
	// gate refuses does not count: composers learn from those refusals
	// which effect to drop.
	Malformed int
	Ban       time.Duration
}

// DefaultAdmission leaves a composer's reconnects and its prevalidation far
// below its limits.
var DefaultAdmission = Admission{Streams: 128, StreamRate: 20, Malformed: 100, Ban: 10 * time.Minute}

// forgetAfter is how long a client without streams, requests or a ban is
// remembered.
const forgetAfter = 10 * time.Minute

type client struct {
	streams, malformed *rate.Limiter
	banned, seen       time.Time
	open               int
}

// clients admits streams by client: the certificate a client presents, else
// its host address.
type clients struct {
	limits Admission
	mu     sync.Mutex
	open   int
	byID   map[string]*client
	swept  time.Time
}

func newClients(limits Admission) *clients {
	return &clients{limits: limits, byID: map[string]*client{}}
}

// clientID identifies the peer of ctx.
func clientID(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ""
	}
	if info, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(info.State.PeerCertificates) > 0 {
		sum := sha256.Sum256(info.State.PeerCertificates[0].Raw)
		return "cert:" + string(sum[:])
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return p.Addr.String()
	}
	return host
}

// admit opens a stream of client id, to be closed by the returned function.
func (c *clients) admit(id string, now time.Time) (func(), error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(now)
	cl := c.byID[id]
	if cl == nil {
		cl = &client{
			streams:   rate.NewLimiter(rate.Limit(c.limits.StreamRate), 10*c.limits.StreamRate),
			malformed: rate.NewLimiter(rate.Limit(float64(c.limits.Malformed)/60), c.limits.Malformed),
		}
		c.byID[id] = cl
	}
	cl.seen = now
	switch {
	case now.Before(cl.banned):
		return nil, status.Error(codes.PermissionDenied, "banned for malformed requests")
	case c.open >= c.limits.Streams:
		return nil, status.Error(codes.ResourceExhausted, "too many streams")
	case !cl.streams.AllowN(now, 1):
		return nil, status.Error(codes.ResourceExhausted, "too many streams opened")
	}
	c.open++
	cl.open++
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.open--
		cl.open--
		cl.seen = time.Now()
	}, nil
}

// refused records a malformed request of client id and reports whether it
// bans the client.
func (c *clients) refused(id string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	cl := c.byID[id]
	if cl == nil || cl.malformed.AllowN(now, 1) {
		return false
	}
	cl.banned = now.Add(c.limits.Ban)
	return true
}

// sweep forgets the clients gone for forgetAfter. Called with c.mu held.
func (c *clients) sweep(now time.Time) {
	if now.Sub(c.swept) < time.Minute {
		return
	}
	c.swept = now
	for id, cl := range c.byID {
		if cl.open == 0 && now.After(cl.banned) && now.Sub(cl.seen) > forgetAfter {
			delete(c.byID, id)
		}
	}
}
