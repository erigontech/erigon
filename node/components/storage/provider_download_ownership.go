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

// OwnedByDownloader answers whether a name is the downloader's to supply.
// Publication and a live transfer each say the downloader serves the name; a
// standing claim of this node's own says whose the name is here, and the claim
// wins. A cut removes content a supplier's copy of the range would put back, so
// what the cut owes is this node's to produce until the rebuild delivers it or
// gives it up.
//
// Both halves must read the claim. A producer that defers to publication while
// a fetcher defers to the claim leaves the name to neither.
func (p *Provider) OwnedByDownloader(name string, coming func(string) bool) bool {
	if p == nil {
		return false
	}
	if p.Inventory != nil && p.Inventory.IsProducing(name) {
		return false
	}
	if p.Orchestrator != nil && p.Orchestrator.IsPublished(name) {
		return true
	}
	return coming != nil && coming(name)
}
