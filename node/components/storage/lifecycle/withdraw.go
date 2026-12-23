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

// eachEntry walks every entry a view holds, in the order sweep dispatches
// them. One definition of "every entry" keeps a pass that re-evaluates the
// inventory from missing a category as new ones are added.
func eachEntry(view *snapshot.InventoryView, fn func(*snapshot.FileEntry)) {
	for _, domain := range snapshot.AllDomains {
		for _, e := range view.Files(domain) {
			fn(e)
		}
	}
	for _, e := range view.BlockFiles() {
		fn(e)
	}
	for _, e := range view.MetaFiles() {
		fn(e)
	}
	for _, e := range view.SaltFiles() {
		fn(e)
	}
	for _, e := range view.CaplinFiles() {
		fn(e)
	}
}

// withdrawUnretained drops entries this node declared and no longer wants. The
// floor rises as the chain moves, so a range declared while it was above the
// floor can fall below it before the fetch lands; nothing else revisits that
// declaration, which leaves a name neither held nor fetchable.
//
// Only a bare declaration is withdrawn. A file on disk is reclamation's to
// answer, and withdrawing it would leave the disk scan to add it straight back;
// a fetch already in flight is serving an operation that has to complete, which
// is how an unwind obtains the intermediates retention will not keep.
func (d *Driver) withdrawUnretained(logger log.Logger) {
	if d.Inv == nil || d.Unretained == nil {
		return
	}
	var declared []string
	view := d.Inv.View()
	eachEntry(view, func(e *snapshot.FileEntry) {
		if e.Local || e.State != snapshot.LifecycleDeclared {
			return
		}
		declared = append(declared, e.Name)
	})
	view.Close()

	withdrawn := d.Unretained(declared)
	for _, name := range withdrawn {
		d.Inv.RemoveFile(name)
	}
	if len(withdrawn) > 0 {
		logger.Info("[storage-lifecycle] withdrew declared entries — retention no longer reaches their range",
			"count", len(withdrawn), "first", withdrawn[0])
	}
}
