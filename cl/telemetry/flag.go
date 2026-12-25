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
	"strconv"
	"strings"
)

const (
	FamilyCL            = "cl"
	FamilyOrbit         = "orbit"
	FamilyCLAttestation = "cl-attestation"

	maxSlotsPerEpoch = 64
)

var familyEvents = map[string][]string{
	FamilyCL: {
		"eth.cl.context",
		"eth.cl.object_received",
		"eth.cl.object_processed",
		"eth.cl.object_publication",
		"eth.cl.object_stage",
	},
	FamilyOrbit: {
		"eth.orbit.context",
		"eth.orbit.duty_scheduled",
		"eth.orbit.duty_completed",
		"eth.orbit.proposal_attempt",
		"eth.orbit.block_verification",
	},
	FamilyCLAttestation: {
		"eth.cl.context",
		"eth.cl.object_received",
		"eth.cl.object_publication",
		"eth.cl.attestation_subscription",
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
			return nil, fmt.Errorf("telemetry events: unknown event family %q in %q, use %s, %s or %s", item, value, FamilyCL, FamilyOrbit, FamilyCLAttestation)
		}
		if !slices.Contains(families, item) {
			families = append(families, item)
		}
	}
	return families, nil
}

// ParseAttestationSlots reads comma-separated unique zero-based slot offsets within an epoch.
// Values are validated against slotsPerEpoch and returned in ascending order.
func ParseAttestationSlots(value string, slotsPerEpoch uint64) ([]uint64, error) {
	if slotsPerEpoch == 0 || slotsPerEpoch > maxSlotsPerEpoch {
		return nil, fmt.Errorf("telemetry attestation slots: unsupported slots per epoch %d", slotsPerEpoch)
	}
	if value == "" {
		return nil, errors.New("telemetry attestation slots: value cannot be empty")
	}
	var seen uint64
	var slots []uint64
	for item := range strings.SplitSeq(value, ",") {
		if item == "" {
			return nil, fmt.Errorf("telemetry attestation slots: empty entry in %q", value)
		}
		for i := range len(item) {
			if item[i] < '0' || item[i] > '9' {
				return nil, fmt.Errorf("telemetry attestation slots: invalid slot %q in %q", item, value)
			}
		}
		slot, err := strconv.ParseUint(item, 10, 64)
		if err != nil || slot >= slotsPerEpoch {
			return nil, fmt.Errorf("telemetry attestation slots: slot %q out of range 0..%d", item, slotsPerEpoch-1)
		}
		bit := uint64(1) << slot
		if seen&bit != 0 {
			return nil, fmt.Errorf("telemetry attestation slots: duplicate slot %d in %q", slot, value)
		}
		seen |= bit
		slots = append(slots, slot)
	}
	slices.Sort(slots)
	return slots, nil
}
