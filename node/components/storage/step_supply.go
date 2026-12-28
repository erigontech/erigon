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

package storage

import (
	"fmt"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/components/storage/validation"
)

// stepSupply says who can supply a txNum range. A validator that cannot read
// the range needs this to know whether waiting can end at all.
type stepSupply int

const (
	// stepSupplyUnknown: no catalogue has been read, so whether a supplier
	// offers the range is not knowable yet. Waiting is the only safe answer.
	stepSupplyUnknown stepSupply = iota

	// stepSupplyOffered: a non-local entry covers part or all of the range,
	// so bytes are still expected to arrive.
	stepSupplyOffered

	// stepSupplyOwnProduction: a catalogue has been read and names nothing
	// over the range, so only this node can produce it. Nothing was requested
	// and nothing is in flight, so waiting cannot end on its own.
	stepSupplyOwnProduction
)

func (s stepSupply) String() string {
	switch s {
	case stepSupplyOffered:
		return "offered"
	case stepSupplyOwnProduction:
		return "own-production"
	default:
		return "unknown"
	}
}

// supplyForTxNumRange answers who can supply [fromTxNum, toTxNum) of a domain.
// Coverage is read off TxNumRange, never off the step range: a v4 file carries
// zero FromStep/ToStep, so a step-range reading would see [0, 0) and miss both
// the local file that leaves the hole and a remote one that would fill it.
func supplyForTxNumRange(inv *snapshot.Inventory, domain snapshot.Domain, fromTxNum, toTxNum, stepSize uint64) stepSupply {
	if inv == nil || stepSize == 0 || fromTxNum >= toTxNum {
		return stepSupplyUnknown
	}
	for _, e := range inv.AllDomainFiles(domain) {
		if e.Local {
			continue
		}
		from, to := e.TxNumRange(stepSize)
		if from < toTxNum && fromTxNum < to {
			return stepSupplyOffered
		}
	}
	if !catalogueRead(inv) {
		return stepSupplyUnknown
	}
	return stepSupplyOwnProduction
}

// catalogueRead reports whether any supplier's catalogue has been read at all.
// A single non-local entry anywhere is the evidence; without one, an inventory
// that names nothing and one nobody has populated yet are indistinguishable.
func catalogueRead(inv *snapshot.Inventory) bool {
	for _, domain := range inv.Domains() {
		for _, e := range inv.AllDomainFiles(domain) {
			if !e.Local {
				return true
			}
		}
	}
	return false
}

// absentDataPause builds the pause for a step whose own data cannot be read.
// It always pauses: the file's bytes may be fine and what is missing is
// coverage of the range beside it, so a real error here would tick the per-file
// failure counter and quarantine a good file. Supply only changes what the
// pause says — own production was never requested, so no download is in flight
// that could end the wait, and that is worth naming rather than retrying in
// silence.
func absentDataPause(fromStep, toStep uint64, cause error, supply stepSupply) error {
	if supply == stepSupplyOwnProduction {
		return fmt.Errorf("commitment step [%d, %d): %w; supply=%s: no supplier offers this range and no catalogue names it, so only local production can fill it; pausing: %w",
			fromStep, toStep, cause, supply, validation.ErrPause)
	}
	return fmt.Errorf("commitment step [%d, %d): %w; pausing: %w",
		fromStep, toStep, cause, validation.ErrPause)
}
