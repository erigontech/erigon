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
	"context"
	"os"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/node/components/storage/snapshot"
)

// reclaim gives a set of names back. The offer comes down first — the seed and
// the inventory entry — and only then do the bytes go. The other order leaves a
// window in which a peer is pointed at a file that is already gone, and since
// reclaiming interleaves with a peer's read, that window is one a peer can land
// in: it is as long as the gap between the two steps.
func (p *Provider) reclaim(names []string, paths []string) {
	if len(names) > 0 && p.downloaderClient != nil {
		if err := p.downloaderClient.Delete(context.Background(), names); err != nil && p.logger != nil {
			p.logger.Warn("[storage] reclaim: downloader delete failed (continuing)", "err", err)
		}
	}
	for _, path := range paths {
		if err := dir.RemoveFile(path); err != nil && !os.IsNotExist(err) && p.logger != nil {
			p.logger.Warn("[storage] reclaim: remove failed (continuing)", "err", err, "path", path)
			continue
		}
		_ = dir.RemoveFile(path + ".torrent")
	}
}

// ReclaimNames gives back the named files. Resolving a name to the path it
// occupies is storage's, not the sweep's: a file's layout is not part of its
// name, so only the side that placed it can say where it went.
func (p *Provider) ReclaimNames(names []string) {
	if len(names) == 0 {
		return
	}
	paths := make([]string, 0, len(names))
	for _, name := range names {
		paths = append(paths, snapshot.ResolveExistingPath(p.snapDir, name))
	}
	p.reclaim(names, paths)
}
