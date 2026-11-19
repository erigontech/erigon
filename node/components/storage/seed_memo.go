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
	_, err := os.Lstat(filepath.Join(snapDir, relPath+".torrent"))
	return err == nil
}
