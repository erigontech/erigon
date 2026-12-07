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
	"os"
	"path/filepath"

	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// alreadySeeded reports whether relPath still needs handing to the downloader.
// queued holds the names this batch has already picked up.
//
// The metainfo sidecar is the record of a completed seed, not the fact that a
// Seed call returned: GenerateChainToml builds the manifest by scanning
// sidecars, so a file that has none is absent from every manifest and the
// set-atomicity rule withholds its whole set with it. Asking the disk each
// time is what lets the periodic scan heal that.
func alreadySeeded(snapDir, relPath string, queued map[string]struct{}) bool {
	if _, dup := queued[relPath]; dup {
		return true
	}
	// A file the unwind's trim deleted after the ChangeSet named it has
	// nothing left to seed. The downloader lstats every member of a batch
	// and rejects the whole batch on the first miss, taking the files that
	// are still there down with it.
	if _, err := os.Lstat(filepath.Join(snapDir, relPath)); err != nil {
		return true
	}
	_, err := os.Lstat(filepath.Join(snapDir, relPath+".torrent"))
	return err == nil
}

// seedInventory is the part of the inventory the seed scan consults.
type seedInventory interface {
	IsWriting(name string) bool
}

// seedAction is what the periodic scan should do with one inventory entry.
type seedAction int

const (
	seedSkip   seedAction = iota // nothing to do for this entry
	seedQueue                    // hand the returned relPath to the downloader
	seedForget                   // disk no longer backs it; drop the entry
)

// seedDecision decides one entry of the periodic scan, returning the relative
// path to seed when the action is seedQueue.
//
// The producer question asked here is "are bytes still moving", not "does this
// set have a hole": a hash taken mid-write describes a file that will not
// exist, whereas a member removed with intent to rebuild stays missing until
// something fills it. Deferring a sibling on that hole never ends if the
// rebuild stalls, and without a sidecar the sibling is in no manifest at all.
func seedDecision(inv seedInventory, snapDir string, e *snapshot.FileEntry, queued map[string]struct{}) (seedAction, string) {
	if e == nil || !e.Local {
		return seedSkip, ""
	}
	if inv != nil && inv.IsWriting(e.Name) {
		return seedSkip, ""
	}
	relPath := snapshot.RelPathForName(e.Name)
	if alreadySeeded(snapDir, relPath, queued) {
		return seedSkip, ""
	}
	// An entry marked Local whose file is gone — a merge superseded it, or
	// something removed it out of band — must not reach the downloader:
	// Seed's lstat would fail and take the whole batch with it. Disk is
	// authoritative, so drop the entry.
	if _, err := os.Lstat(filepath.Join(snapDir, relPath)); os.IsNotExist(err) {
		return seedForget, relPath
	}
	return seedQueue, relPath
}
