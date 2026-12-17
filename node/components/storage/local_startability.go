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

	"github.com/erigontech/erigon/db/snapshotsync"
)

// startabilityGapOnDisk answers `Storage.Startability` over the set this
// node holds, which is the agreed manifest plus what it has produced and
// not yet published, plus what it holds and never will publish, plus what
// it holds at a generation no longer canonical. Execution resumes from all
// of it whatever its publication status, so the question is put to the disk
// and not to a manifest.
func startabilityGapOnDisk(snapDir string) (uint64, bool) {
	if snapDir == "" {
		return 0, false
	}
	return snapshotsync.StartabilityGap(snapshotFileNamesOnDisk(snapDir))
}

// snapshotFileNamesOnDisk lists the snapshot directory and its immediate
// subdirectories, which is where every state file of either spelling lands.
func snapshotFileNamesOnDisk(snapDir string) []string {
	entries, err := os.ReadDir(snapDir)
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			names = append(names, entry.Name())
			continue
		}
		sub, err := os.ReadDir(filepath.Join(snapDir, entry.Name()))
		if err != nil {
			continue
		}
		for _, f := range sub {
			if !f.IsDir() {
				names = append(names, f.Name())
			}
		}
	}
	return names
}
