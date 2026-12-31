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
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
)

func CheckPrivateMarker(dirs datadir.Dirs, config clparams.CaplinConfig) error {
	if !config.Retention.Blocks {
		_, err := snaptype.HasPrivateMarker(dirs.Snap)
		return err
	}
	files, err := snaptype.ReadPrivateBeaconFiles(dirs.Snap)
	if err != nil {
		return err
	}
	if present, err := keepPrivateMarker(dirs, files); err != nil || !present {
		return err
	}
	return fmt.Errorf("private Caplin marker %s prevents keeping all beacon blocks (--caplin.prune.mode=archive or --caplin.prune.distance=keep-all). It also rejects --caplin.blocks-archive, --caplin.states-archive, --caplin.blobs-archive and --caplin.blobs-archive-from-slot. To switch modes, %s",
		filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), privateResyncSteps(dirs))
}

func privateResyncSteps(dirs datadir.Dirs) string {
	return fmt.Sprintf("remove %s, the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in %s), and the marker %s, then resync. This also deletes published beacon segments. With preverified.toml present, Caplin skips the snapshot download and peers may lack older blocks",
		filepath.Join(dirs.DataDir, "caplin"), dirs.Snap, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
}

func keepPrivateMarker(dirs datadir.Dirs, files *snaptype.PrivateBeaconFiles) (bool, error) {
	if files == nil {
		return false, nil
	}
	if files.MissingFirst() {
		return false, snaptype.RemovePrivateMarker(dirs.Snap)
	}
	if files.Pending != nil || files.Unverified != nil {
		return true, nil
	}
	entries, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return false, err
	}
	suffix := "-" + snaptype.BeaconBlocks.Name() + ".seg"
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), suffix) {
			continue
		}
		info, _, ok := snaptype.ParseFileName(dirs.Snap, entry.Name())
		if !ok || info.To > files.FirstSlot {
			return true, nil
		}
	}
	return false, snaptype.RemovePrivateMarker(dirs.Snap)
}
