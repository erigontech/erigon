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
	// ReacquireRefetch means from the network: the range ends at or below the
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

// reacquisitionFor says where a removed file's range comes back from. Whether
// the range reaches past the unwind boundary decides it: re-execution begins at
// the boundary and runs forward, so it reaches every range ending above it and
// none ending below.
//
// Asked of the whole range rather than of where it starts, and in txNums rather
// than steps, because a target inside a step is a boundary no step coordinate
// can express. A range holding content above the boundary is this node's: a
// supplier's copy carries that content, which is what the cut removed.
//
// The boundary is asked first. Execution recovers a set and cannot replay a
// span while skipping one range inside it, so retention has no say there;
// asking what the node wants first would let the floor take a range out of the
// set the replay is restoring.
func reacquisitionFor(wanted bool, pastTxNum, boundaryTxNum uint64) Reacquisition {
	if pastTxNum > boundaryTxNum {
		return ReacquireRebuild
	}
	if wanted {
		return ReacquireRefetch
	}
	return ReacquireWithdrawn
}

// namesAPeerMaySupply narrows the names a cut retracted to those it owes to the
// network. A retraction only says no producer will rebuild the name; the cut
// removed most of them because their range starts past the target, and
// re-execution produces that range under a name whose bytes a rebuild will not
// reproduce. Only a range a rebuild cannot reach — refetchable, as the plan's
// boundary read classified it — comes back from a peer.
func namesAPeerMaySupply(retracted, refetchable []string) []string {
	if len(retracted) == 0 || len(refetchable) == 0 {
		return nil
	}
	owed := make(map[string]struct{}, len(refetchable))
	for _, name := range refetchable {
		owed[name] = struct{}{}
	}
	out := make([]string, 0, len(refetchable))
	for _, name := range retracted {
		if _, ok := owed[name]; ok {
			out = append(out, name)
		}
	}
	return out
}
