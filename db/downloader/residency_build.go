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

package downloader

import (
	"sort"
	"time"
)

// spec:Residency.Holding
// BuildResidency states what this node holds of the artefacts it advertises.
// A publisher holds whole files, so each claim is the file's every piece.
//
// pieces gives a file's piece count, which is the unit a claim is expressed
// in. A file with no root or no known piece count is left out: the first has
// no generation to claim and the second nothing to count.
func BuildResidency(m *ChainTomlV2, pieces map[string]uint64, seq uint64, issuer string, lease time.Duration, now time.Time) *ResidencyDoc {
	doc := &ResidencyDoc{Version: ResidencyVersion, Seq: seq, Issuer: issuer}
	if m == nil {
		return doc
	}
	expires := now.Add(lease)
	add := func(name, root string) {
		if root == "" {
			return
		}
		count := pieces[name]
		if count == 0 {
			return
		}
		doc.Entries = append(doc.Entries, ResidencyEntry{
			Name:    name,
			Root:    root,
			Data:    [][2]uint64{{0, count}},
			Expires: expires,
		})
	}
	for bi := range m.Blocks {
		b := &m.Blocks[bi]
		add(b.Name, b.Root)
	}
	for ci := range m.Caplin {
		c := &m.Caplin[ci]
		add(c.Name, c.Root)
	}
	for _, dm := range m.Domains {
		if dm == nil {
			continue
		}
		for fi := range dm.Files {
			f := &dm.Files[fi]
			add(f.Name, f.Root)
		}
	}
	sort.Slice(doc.Entries, func(i, j int) bool {
		if doc.Entries[i].Name != doc.Entries[j].Name {
			return doc.Entries[i].Name < doc.Entries[j].Name
		}
		return doc.Entries[i].Root < doc.Entries[j].Root
	})
	return doc
}
