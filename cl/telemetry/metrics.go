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

package telemetry

import "github.com/erigontech/erigon/diagnostics/metrics"

const (
	dropQueueFull      = "queue_full"
	dropShutdown       = "shutdown"
	dropExportRejected = "export_rejected"
	dropExportFailed   = "export_failed"
	// A collector reports how many records it rejected, not which, so a batch of several events has no event to name.
	unknownEvent = "unknown"

	lossCapacity = "capacity"
)

var dropReasons = []string{dropQueueFull, dropShutdown, dropExportRejected, dropExportFailed}

// Exporter health counters of the eth.telemetry contract, with its recommended names.
var (
	eventsGenerated = metrics.GetOrCreateCounterVec("pq_measurement_generated_total", []string{"event"},
		"Measurement records built, before the export queue. A record sent again is not counted again.")
	eventsDropped = metrics.GetOrCreateCounterVec("pq_measurement_dropped_total", []string{"event", "reason"},
		"Measurement records this node gave up on, each counted once.")
	eventsExported = metrics.GetOrCreateCounterVec("pq_measurement_export_unconfirmed_total", []string{"event"},
		"Measurement records the collector acknowledged. Storage behind the collector is not confirmed.")
	exportErrors      = metrics.GetOrCreateCounter("pq_measurement_export_errors_total")
	observationLosses = metrics.GetOrCreateCounterVec("pq_measurement_observation_losses_total", []string{"event", "reason"},
		"Observations lost before a record existed, for example a delivery whose receipt could not be tracked.")
)

// Series exist at zero from the start, so a zero loss can be told apart from a missing metric.
func registerEvents(families []string) {
	for _, family := range families {
		for _, event := range familyEvents[family] {
			eventsGenerated.WithLabelValues(event)
			eventsExported.WithLabelValues(event)
			for _, reason := range dropReasons {
				eventsDropped.WithLabelValues(event, reason)
			}
		}
	}
	eventsExported.WithLabelValues(unknownEvent)
	eventsDropped.WithLabelValues(unknownEvent, dropExportRejected)
}
