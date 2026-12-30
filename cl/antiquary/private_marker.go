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

package antiquary

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
)

func CheckPrivateMarker(dirs datadir.Dirs, config clparams.CaplinConfig) error {
	private, err := snaptype.HasPrivateMarker(dirs.Snap)
	if err != nil || !private || !config.Retention.Blocks {
		return err
	}
	kept, err := removeUnusedPrivateMarker(dirs, nil)
	if err != nil || !kept {
		return err
	}
	return fmt.Errorf("private Caplin marker %s prevents keeping all beacon blocks (--caplin.prune.mode=archive or --caplin.prune.distance=keep-all). It also rejects --caplin.blocks-archive, --caplin.states-archive, --caplin.blobs-archive and --caplin.blobs-archive-from-slot. To switch modes, %s",
		filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), privateResyncSteps(dirs))
}

func privateResyncSteps(dirs datadir.Dirs) string {
	return fmt.Sprintf("remove %s, the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in %s), and the marker %s, then resync. This also deletes published beacon segments. With preverified.toml present, Caplin skips the snapshot download and peers may lack older blocks",
		filepath.Join(dirs.DataDir, "caplin"), dirs.Snap, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
}

func beaconBlockSegments(dirs datadir.Dirs) ([]string, error) {
	entries, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return nil, err
	}
	suffix := "-" + snaptype.BeaconBlocks.Name() + ".seg"
	var names []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), suffix) {
			names = append(names, entry.Name())
		}
	}
	return names, nil
}

func removeUnusedPrivateMarker(dirs datadir.Dirs, unpublished []string) (kept bool, err error) {
	firstSlot, private, err := snaptype.ReadPrivateMarker(dirs.Snap)
	if err != nil || !private {
		return false, err
	}
	segments, err := beaconBlockSegments(dirs)
	if err != nil {
		return false, err
	}
	past := slices.ContainsFunc(segments, func(name string) bool {
		info, _, ok := snaptype.ParseFileName(dirs.Snap, name)
		return !ok || info.To > firstSlot
	})
	if past && !slices.Equal(segments, unpublished) {
		return true, nil
	}
	if err := dir.RemoveFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)); err != nil {
		return false, err
	}
	return false, dir.FsyncDir(dirs.Snap)
}
