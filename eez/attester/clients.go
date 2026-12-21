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
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/erigontech/erigon/common/log/v3"
)

// Admission bounds what clients take of an endpoint, which may rate limit or
// ban those wasting its resources (Rollup0 §1.3). A client is the
// certificate it presents. One without, on loopback, shares its address with
// every other, so that each of its streams is bounded as a client of its
// own: no local process can use up the composer's limits or get it banned,
// but Streams bounds them all.
type Admission struct {
	// Streams bounds the open streams of all clients, ClientStreams those
	// of one.
	Streams, ClientStreams int
	// StreamRate bounds the streams a client opens per second, in bursts of
	// up to ten seconds' worth.
	StreamRate int
	// Malformed is how many malformed requests a client may send per
	// minute, and at once, before its streams end and, with a certificate,
	// it is banned for Ban. A well-formed
	// candidate that a gate refuses does not count: composers learn from
	// those refusals which effect to drop.
	Malformed int
	Ban       time.Duration
}

// DefaultAdmission leaves a composer, which keeps one stream open, room to
// reconnect.
var DefaultAdmission = Admission{Streams: 128, ClientStreams: 4, StreamRate: 20, Malformed: 100, Ban: 10 * time.Minute}

// streamBurst is how many seconds' worth of streams a client opens at once.
const streamBurst = 10

// refusalWarnings is how many refusals of a client per minute, and at once,
// log as warnings; the rest log at debug.
const refusalWarnings = 10

func (a Admission) validate() error {
	for _, n := range []int{a.Streams, a.ClientStreams, a.StreamRate, a.Malformed} {
		if n <= 0 || n >= 1<<27 {
			return errors.New("every admission limit must be positive and below 2^27")
		}
	}
	if a.Ban <= 0 {
		return errors.New("the ban must be positive")
	}
	return nil
}

var errMalformed = status.Error(codes.PermissionDenied, "too many malformed requests")

type client struct {
	// id is the certificate hash, empty without one: only clients with one
	// outlive their streams.
	id, name                   string
	streams, malformed, warned *rate.Limiter
	banned                     time.Time
	// open ends each open stream.
	open map[*admitted]context.CancelCauseFunc
}

// clients admits the streams of an endpoint by client.
type clients struct {
	limits Admission
	logger log.Logger
	mu     sync.Mutex
	open   int
	// byID holds the clients with a certificate, by its hash.
	byID  map[string]*client
	swept time.Time
	// warned limits the refusal warnings of the clients without a
	// certificate, each a stream of its own, together.
	warned *rate.Limiter
	// ended limits, together, the warnings of the streams without a
	// certificate ended for malformed requests.
	ended *rate.Limiter
}

func newClients(limits Admission, logger log.Logger) *clients {
	return &clients{limits: limits, logger: logger, byID: map[string]*client{}, warned: perMinute(refusalWarnings), ended: perMinute(refusalWarnings)}
}

// identify returns the certificate hash of the peer of ctx, empty without a
// certificate, and the name logs give it. Only a stream in process has no
// peer.
func identify(ctx context.Context) (id, name string) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return "", "in-process"
	}
	if info, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(info.State.PeerCertificates) > 0 {
		cert := info.State.PeerCertificates[0]
		sum := sha256.Sum256(cert.Raw)
		return string(sum[:]), cert.Subject.CommonName + " " + hex.EncodeToString(sum[:4])
	}
	return "", p.Addr.String()
}

// admitted is an open stream of a client.
type admitted struct {
	clients *clients
	client  *client
}

// admit opens a stream of client id, whose context is the one returned.
func (c *clients) admit(ctx context.Context, id, name string, now time.Time) (context.Context, *admitted, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sweep(now)
	cl := c.byID[id]
	if cl == nil {
		cl = &client{
			id:        id,
			name:      name,
			streams:   rate.NewLimiter(rate.Limit(c.limits.StreamRate), streamBurst*c.limits.StreamRate),
			malformed: perMinute(c.limits.Malformed),
			warned:    c.warned,
			open:      map[*admitted]context.CancelCauseFunc{},
		}
		if id != "" {
			cl.warned = perMinute(refusalWarnings)
			c.byID[id] = cl
		}
	}
	switch {
	case now.Before(cl.banned):
		return nil, nil, errMalformed
	case c.open >= c.limits.Streams:
		return nil, nil, status.Error(codes.ResourceExhausted, "too many streams")
	case len(cl.open) >= c.limits.ClientStreams:
		return nil, nil, status.Error(codes.ResourceExhausted, "too many streams of the client")
	case !cl.streams.AllowN(now, 1):
		return nil, nil, status.Error(codes.ResourceExhausted, "too many streams opened")
	}
	a := &admitted{clients: c, client: cl}
	ctx, end := context.WithCancelCause(ctx)
	c.open++
	cl.open[a] = end
	return ctx, a, nil
}

func (a *admitted) leave() {
	a.clients.mu.Lock()
	defer a.clients.mu.Unlock()
	a.client.open[a](nil)
	delete(a.client.open, a)
	a.clients.open--
}

// malformed records a malformed request; past the limit the client's streams
// end, and a certified client is banned.
func (a *admitted) malformed(now time.Time) {
	c, cl := a.clients, a.client
	c.mu.Lock()
	defer c.mu.Unlock()
	if now.Before(cl.banned) || cl.malformed.AllowN(now, 1) {
		return
	}
	for _, end := range cl.open {
		end(errMalformed)
	}
	if cl.id == "" {
		logf := c.logger.Debug
		if c.ended.AllowN(now, 1) {
			logf = c.logger.Warn
		}
		logf("[eez] stream ended for malformed requests", "event", "eez.proof_signer.stream_ended", "client", cl.name)
		return
	}
	cl.banned = now.Add(c.limits.Ban)
	loadMetrics().banned.Inc()
	c.logger.Warn("[eez] client banned for malformed requests", "event", "eez.proof_signer.client_banned", "client", cl.name, "for", c.limits.Ban)
}

func (a *admitted) name() string { return a.client.name }

// owner names the client to the sessions it begins: clients without a
// certificate share one name.
func (a *admitted) owner() string { return a.client.id }

// warn reports whether a refusal of the client logs as a warning.
func (a *admitted) warn(now time.Time) bool { return a.client.warned.AllowN(now, 1) }

// sweep forgets the clients no limit of which would be any different for a
// new one. Called with c.mu held.
func (c *clients) sweep(now time.Time) {
	if now.Sub(c.swept) < time.Minute {
		return
	}
	c.swept = now
	for id, cl := range c.byID {
		if len(cl.open) == 0 && !now.Before(cl.banned) &&
			full(cl.streams, now) && full(cl.malformed, now) && full(cl.warned, now) {
			delete(c.byID, id)
		}
	}
}

// perMinute allows n events a minute, and n at once.
func perMinute(n int) *rate.Limiter { return rate.NewLimiter(rate.Limit(float64(n)/60), n) }

func full(l *rate.Limiter, now time.Time) bool { return l.TokensAt(now) >= float64(l.Burst()) }
