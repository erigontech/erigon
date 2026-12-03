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
package ucanhttp

import (
	"sync"
	"time"
)

// Cache holds the proofs and identity logs callers have sent, so that later
// requests can name them by CID. It holds bytes, never verdicts: every request
// is checked in full against what the cache returns.
type Cache struct {
	mu        sync.Mutex
	ttl       time.Duration
	perIssuer int
	proofs    map[string]cachedProof
	logs      map[string]cachedLog
}

type cachedProof struct {
	raw     []byte
	issuer  string
	expires time.Time
}

type cachedLog struct {
	entries []map[string]any
	expires time.Time
}

// NewCache keeps each entry for ttl, and at most perIssuer proofs for any one
// caller.
func NewCache(ttl time.Duration, perIssuer int) *Cache {
	return &Cache{ttl: ttl, perIssuer: perIssuer, proofs: map[string]cachedProof{}, logs: map[string]cachedLog{}}
}

func (c *Cache) proof(cid string, now time.Time) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.proofs[cid]
	if !ok || now.After(p.expires) {
		return nil, false
	}
	return p.raw, true
}

func (c *Cache) log(id string, now time.Time) []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	l, ok := c.logs[id]
	if !ok || now.After(l.expires) {
		return nil
	}
	return l.entries
}

// keep stores what an authenticated caller sent and returns when it lapses.
// A log replaces a held one only if it is longer, so the cache never steps
// back to a version before a rotation it has seen.
func (c *Cache) keep(issuer string, proofs map[string][]byte, logs map[string][]map[string]any, now time.Time) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	expires := now.Add(c.ttl)
	c.sweep(now)
	for cid, raw := range proofs {
		c.proofs[cid] = cachedProof{raw: raw, issuer: issuer, expires: expires}
	}
	c.trim(issuer)
	for id, entries := range logs {
		if held, ok := c.logs[id]; ok && len(held.entries) > len(entries) {
			held.expires = expires
			c.logs[id] = held
			continue
		}
		c.logs[id] = cachedLog{entries: entries, expires: expires}
	}
	return expires
}

func (c *Cache) sweep(now time.Time) {
	for cid, p := range c.proofs {
		if now.After(p.expires) {
			delete(c.proofs, cid)
		}
	}
	for id, l := range c.logs {
		if now.After(l.expires) {
			delete(c.logs, id)
		}
	}
}

func (c *Cache) trim(issuer string) {
	for {
		var count int
		var oldest string
		for cid, p := range c.proofs {
			if p.issuer != issuer {
				continue
			}
			count++
			if oldest == "" || p.expires.Before(c.proofs[oldest].expires) {
				oldest = cid
			}
		}
		if count <= c.perIssuer {
			return
		}
		delete(c.proofs, oldest)
	}
}
