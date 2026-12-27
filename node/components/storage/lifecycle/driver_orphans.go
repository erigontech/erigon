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

package lifecycle

import (
	"github.com/erigontech/erigon/common/log/v3"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// OrphanedSetMembers names members the last sweep found on disk whose primary
// had gone. The sweep only reports them: ending a set's life belongs to the
// verb that began it, and a sweep that deleted what it is there to observe
// would be making the same mistake one layer down.
func (d *Driver) OrphanedSetMembers() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.orphanedMembers...)
}

// orphansOf names accessors still on disk whose primary is among the files
// that have just left it. Members are matched on coordinate, never by
// spelling: a member's version prefix is independent of its primary's, so a
// schema-declared name asks disk about files that may never have been written
// under that version.
func (d *Driver) orphansOf(gone []string) []string {
	orphans := make([]string, 0, len(gone))
	for _, primary := range gone {
		orphans = append(orphans, snapshot.AccessorsOnDisk(d.SnapDir, primary)...)
	}
	return orphans
}

// reclaimUnusableMembers gives back members on disk whose primary neither sits
// beside them nor is on its way. Such a member is a file the node can neither
// read nor advertise: nothing opens an accessor without the bytes it indexes,
// and nothing produces those bytes from the accessor, so the set it belongs to
// cannot complete. Holding it costs disk and hides a range the node will fill
// again from somewhere else.
//
// A primary is matched on coordinate, never on spelling — a member's version
// prefix is independent of its primary's — and a primary the inventory knows
// but has not yet landed counts, because a member arriving ahead of the bytes
// it describes is the ordinary order of a fetch.
func (d *Driver) reclaimUnusableMembers(logger log.Logger) {
	if d.Reclaim == nil || d.SnapDir == "" || d.Inv == nil {
		return
	}
	type member struct {
		name  string
		coord snapshot.Coordinate
	}
	primaries := make(map[snapshot.Coordinate]struct{})
	var members []member

	view := d.Inv.View()
	eachEntry(view, func(e *snapshot.FileEntry) {
		coord, ok := snapshot.CoordinateOf(e.Name)
		if !ok {
			return
		}
		if snapshot.HasAccessors(e.Name) {
			primaries[coord] = struct{}{}
			return
		}
		if e.Local {
			members = append(members, member{name: e.Name, coord: coord})
		}
	})
	view.Close()

	var unusable []string
	if len(members) > 0 {
		// One reading of the snapshot directories for the whole pass: the
		// question is asked of every member, and the schema-spelled name
		// cannot answer it, since a file's version prefix is whatever wrote it.
		onDisk := snapshot.NewAccessorIndex(d.SnapDir)
		for _, m := range members {
			if _, expected := primaries[m.coord]; expected {
				continue
			}
			if onDisk.HasPrimary(m.name) {
				continue
			}
			unusable = append(unusable, m.name)
		}
	}
	if len(unusable) == 0 {
		return
	}
	logger.Info("[storage-lifecycle] reclaiming members whose primary is neither held nor coming",
		"count", len(unusable), "first", unusable[0])
	d.Reclaim(unusable)
}
