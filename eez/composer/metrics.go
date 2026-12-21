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
	"strings"
	"sync"

	"github.com/erigontech/erigon/common"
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

// exited counts n held transactions that left the pool unsettled, for
// reason.
func exited(reason string, n int) {
	if n > 0 {
		metrics.GetOrCreateCounter(fmt.Sprintf(`eez_held_exits_total{reason=%q}`, reason)).AddInt(n)
	}
}

// evictedFor counts evicted, the held transaction hash and the later nonces of
// its chain: hash left for reason, the others for behind.
func evictedFor(reason, behind string, hash common.Hash, evicted []*Held) {
	for _, tx := range evicted {
		if tx.Hash == hash {
			exited(reason, 1)
		} else {
			exited(behind, 1)
		}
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
	metrics.GetOrCreateCounter(fmt.Sprintf(`eez_poster_verdicts_total{verdict=%q}`, strings.ReplaceAll(r.String(), " ", "_"))).Inc()
}
