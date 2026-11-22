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

import "github.com/erigontech/erigon/node/components/storage/snapshot"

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
