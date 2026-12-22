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

package composer

import (
	"fmt"
	"sync"

	"github.com/erigontech/erigon/diagnostics/metrics"
)

// heldGauges are the held pool's gauges by direction, registered with the
// first pool, so that a node without one exports none.
var heldGauges = sync.OnceValue(func() (g [2]struct{ queued, inFlight metrics.Gauge }) {
	for _, d := range []Direction{Inbound, Outbound} {
		g[d].queued = metrics.GetOrCreateGauge(fmt.Sprintf(`eez_held_queued{direction=%q}`, d))
		g[d].inFlight = metrics.GetOrCreateGauge(fmt.Sprintf(`eez_held_in_flight{direction=%q}`, d))
	}
	return g
})

// exitReason is why a held transaction left the pool unsettled.
type exitReason string

const (
	// exitRefused: the provers refused its batch for it.
	exitRefused exitReason = "refused"
	// exitAttempts and exitExclusions: its blocks or bundles failed, or its
	// bundles missed their target, too often.
	exitAttempts   exitReason = "attempts"
	exitExclusions exitReason = "exclusions"
	// exitCannotCompose: its effects cannot compose or be posted.
	exitCannotCompose exitReason = "cannot_compose"
	// exitNonceSpent: its nonce is final, spent outside this composer's
	// blocks.
	exitNonceSpent exitReason = "nonce_spent"
	// exitBehindRefused and exitBehindEvicted: one ahead of it in its chain
	// left as refused, or for another reason.
	exitBehindRefused exitReason = "behind_refused"
	exitBehindEvicted exitReason = "behind_evicted"
)

// exited counts n held transactions that left the pool unsettled, for
// reason.
func exited(reason exitReason, n int) {
	if n > 0 {
		metrics.GetOrCreateCounter(fmt.Sprintf(`eez_held_exits_total{reason=%q}`, reason)).AddInt(n)
	}
}

// syncSlotAnswered counts a rich Sync ticket answered with outcome.
func syncSlotAnswered(outcome SlotOutcome) {
	metrics.GetOrCreateCounter(fmt.Sprintf(`eez_composer_sync_slots_total{outcome=%q}`, outcome)).Inc()
}

// postingKinds name the postings of each emission kind.
var postingKinds = map[emitKind]string{emitAnchor: "anchor", emitChunk: "chunk", emitEffects: "effects"}

// postingSent counts a posting of kind handed to L1, or that may have been.
func postingSent(kind emitKind) {
	metrics.GetOrCreateCounter(fmt.Sprintf(`eez_poster_sent_total{kind=%q}`, postingKinds[kind])).Inc()
}

// postingNotSent counts a posting the poster could not send.
func postingNotSent() { metrics.GetOrCreateCounter("eez_poster_send_failures_total").Inc() }

// postingJudged counts a posting's verdict.
func postingJudged(r Resolution) {
	metrics.GetOrCreateCounter(fmt.Sprintf(`eez_poster_verdicts_total{verdict=%q}`, r)).Inc()
}
