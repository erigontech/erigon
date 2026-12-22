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

package execution_client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"
)

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

const maxTrackedFailures = 64

type dialFailure struct{ start, end time.Time }

func (f dialFailure) union(other dialFailure) dialFailure {
	if other.start.Before(f.start) {
		f.start = other.start
	}
	if other.end.After(f.end) {
		f.end = other.end
	}
	return f
}

// reachability tracks whether the remote EL can be reached. Failures are recorded
// per dial, not per request, so that a slow or busy EL never counts as one.
type reachability struct {
	mu           sync.Mutex
	lastResponse time.Time
	failures     []dialFailure // started at or after lastResponse
}

// transport returns base as it is when base has no dial function to observe.
func (r *reachability) transport(base http.RoundTripper) http.RoundTripper {
	t, ok := base.(*http.Transport)
	if !ok || t.DialContext == nil {
		return base
	}
	t = t.Clone()
	t.DialContext = r.dialContext(t.DialContext)
	return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := t.RoundTrip(req)
		if err == nil {
			r.responded(time.Now())
		}
		return resp, err
	})
}

func (r *reachability) dialContext(dial dialFunc) dialFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		start := time.Now()
		conn, err := dial(ctx, network, addr)
		if err != nil && !errors.Is(err, context.Canceled) {
			r.failed(start, time.Now())
		}
		return conn, err
	}
}

func (r *reachability) failed(start, end time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if start.Before(r.lastResponse) {
		return
	}
	if len(r.failures) == maxTrackedFailures {
		r.failures[1] = r.failures[0].union(r.failures[1])
		r.failures = slices.Delete(r.failures, 0, 1)
	}
	r.failures = append(r.failures, dialFailure{start, end})
}

// responded can run after a later failure is recorded, so it drops only the earlier ones.
func (r *reachability) responded(at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !at.After(r.lastResponse) {
		return
	}
	r.lastResponse = at
	r.failures = slices.DeleteFunc(r.failures, func(f dialFailure) bool { return f.start.Before(at) })
}

// unreachableFor is measured between observed failures only, never up to now.
func (r *reachability) unreachableFor() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.failures) == 0 {
		return 0
	}
	outage := r.failures[0]
	for _, f := range r.failures[1:] {
		outage = outage.union(f)
	}
	return outage.end.Sub(outage.start)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
