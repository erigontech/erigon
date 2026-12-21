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

// OffersHistoryAt reports whether the canonical manifest offers a history file
// for d covering txNum. Peers' offers are recorded whole, including ranges
// retention declined to fetch, so this answers what could be had and not what
// is held.
func (p *Provider) OffersHistoryAt(d kv.Domain, txNum uint64) bool {
	if p == nil || p.Orchestrator == nil || p.Aggregator == nil {
		return false
	}
	stepSize := p.Aggregator.StepSize()
	if stepSize == 0 {
		return false
	}
	names := make([]string, 0, len(p.Orchestrator.Offered()))
	for name := range p.Orchestrator.Offered() {
		names = append(names, name)
	}
	return offerCoversHistory(names, d, txNum, stepSize)
}

// offerCoversHistory reports whether any offered name is a history file for d
// whose step range contains txNum. A file named for steps [from, to) carries
// txNums [from*stepSize, to*stepSize), so the upper step is the first txNum it
// does not carry.
func offerCoversHistory(names []string, d kv.Domain, txNum, stepSize uint64) bool {
	for _, name := range names {
		entry := snapshot.FileEntry{Name: name}
		snapshot.PopulateFromName(&entry)
		if entry.Kind != snapshot.KindHistory || string(entry.Domain) != d.String() {
			continue
		}
		if entry.ToStep == 0 {
			continue
		}
		if entry.FromStep*stepSize <= txNum && txNum < entry.ToStep*stepSize {
			return true
		}
	}
	return false
}
