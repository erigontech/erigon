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

// Reacquisition is where a range a removed file used to cover comes back from.
type Reacquisition int

const (
	// ReacquireWithdrawn means the range is no longer wanted, so the node
	// stops claiming it rather than leaving it missing.
	ReacquireWithdrawn Reacquisition = iota
	// ReacquireRefetch means from the network: the range starts below the
	// unwind boundary, which re-execution never reaches.
	ReacquireRefetch
	// ReacquireRebuild means locally: the range lies inside the span the
	// unwind replays.
	ReacquireRebuild
)

func (r Reacquisition) String() string {
	switch r {
	case ReacquireWithdrawn:
		return "withdrawn"
	case ReacquireRefetch:
		return "refetch"
	case ReacquireRebuild:
		return "rebuild"
	default:
		return "unknown"
	}
}

// spec:Lookup.Reacquisition
// spec:Lookup.reacquire
// spec:Lookup.a_wanted_range_below_the_unwind_is_refetched
// spec:Lookup.a_wanted_range_above_the_unwind_is_rebuilt
// spec:Lookup.an_unwanted_range_is_withdrawn
//
// reacquisitionFor says where a removed file's range comes back from. A file
// removed because the history it would be regenerated from is gone still
// covered a range the node wants, and which side of the unwind boundary that
// range starts on is what decides the answer: re-execution begins at the
// boundary and runs forward, so it never reaches a range below it.
func reacquisitionFor(wanted bool, fromStep, boundaryStep uint64) Reacquisition {
	if !wanted {
		return ReacquireWithdrawn
	}
	if fromStep < boundaryStep {
		return ReacquireRefetch
	}
	return ReacquireRebuild
}
