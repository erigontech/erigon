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

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

const (
	FamilyPQ = "pq"
	FamilyCL = "cl"
)

// pq.validation_batch is left out: every aggregate is verified by its own call.
var familyEvents = map[string][]string{
	FamilyPQ: {
		"pq.context",
		"pq.aggregate_received",
		"pq.aggregate_processed",
		"pq.aggregate_publication",
		"pq.operation_admitted",
		"pq.operation_completed",
		"pq.duty_scheduled",
		"pq.duty_completed",
		"pq.aggregate_traffic",
	},
	FamilyCL: {
		"eth.cl.context",
		"eth.cl.object_received",
		"eth.cl.object_processed",
		"eth.cl.object_publication",
		"eth.cl.object_stage",
	},
}

// ParseFamilies reads the comma-separated value of the telemetry events flag. Repeated families are kept once.
func ParseFamilies(value string) ([]string, error) {
	if value == "" {
		return nil, errors.New("telemetry events: no event family given")
	}
	var families []string
	for item := range strings.SplitSeq(value, ",") {
		if _, ok := familyEvents[item]; !ok {
			return nil, fmt.Errorf("telemetry events: unknown event family %q in %q, use %s or %s", item, value, FamilyPQ, FamilyCL)
		}
		if !slices.Contains(families, item) {
			families = append(families, item)
		}
	}
	return families, nil
}
