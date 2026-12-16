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
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// historyProbe answers what a domain's history covers. A prune floor sits on a
// step boundary and the first record above it belongs to the step below, so the
// coverage start is the question and the first record is not.
type historyProbe interface {
	HistoryCoverageStart(kv.Domain) uint64
}

// unwindConditions is what the node can say about itself at an unwind target:
// what its own history reaches, what a map that re-executes the range could
// read, and that the range is below the tip.
func unwindConditions(probe historyProbe, lastTxNum uint64) snapshot.Conditions {
	target := lastTxNum + 1
	covers := func(d kv.Domain) bool { return probe.HistoryCoverageStart(d) <= target }
	return snapshot.Conditions{
		Held: func(r snapshot.Read) bool {
			switch {
			case r.Namespace == snapshot.NamespaceBlocks:
				return true
			case r.Namespace == snapshot.NamespaceDomains && r.History:
				for _, d := range kv.StateDomains {
					if !covers(d) {
						return false
					}
				}
				return true
			default:
				return false
			}
		},
		Obtainable: func(snapshot.Read) bool { return false },
		OwnHistory: func(typ string) bool {
			d, err := kv.String2Domain(typ)
			return err == nil && covers(d)
		},
	}
}
