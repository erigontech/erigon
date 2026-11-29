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

package snapshotsync

import (
	"sync"
	"time"
)

// QuorumShortfall decides when to announce that too few authorities have
// advertised for anything above genesis to become canonical. A node in that
// state downloads nothing while every other sign of health stays normal, so
// it has to say so itself; the interval keeps it to one line rather than one
// per peer advertisement.
type QuorumShortfall struct {
	every time.Duration
	now   func() time.Time

	mu     sync.Mutex
	last   time.Time
	spoken bool
}

func NewQuorumShortfall(every time.Duration) *QuorumShortfall {
	return &QuorumShortfall{every: every, now: time.Now}
}

// Reportable is true when the caller should announce the shortfall.
// Recovering and falling back below quorum reports again immediately: that
// is a change of state, not a repeat.
func (q *QuorumShortfall) Reportable(issuers, required int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	if issuers >= required {
		q.spoken = false
		return false
	}
	now := q.now()
	if q.spoken && now.Sub(q.last) < q.every {
		return false
	}
	q.last, q.spoken = now, true
	return true
}
