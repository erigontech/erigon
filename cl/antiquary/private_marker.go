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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
)

func CheckPrivateMarker(dirs datadir.Dirs, config clparams.CaplinConfig) error {
	if !config.Retention.Blocks {
		_, err := snaptype.HasPrivateMarker(dirs.Snap)
		return err
	}
	kept, _, err := keepPrivateMarker(dirs)
	if err != nil || !kept {
		return err
	}
	return fmt.Errorf("private Caplin marker %s prevents keeping all beacon blocks (--caplin.prune.mode=archive or --caplin.prune.distance=keep-all). It also rejects --caplin.blocks-archive, --caplin.states-archive, --caplin.blobs-archive and --caplin.blobs-archive-from-slot. To switch modes, %s",
		filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), privateResyncSteps(dirs))
}

func privateResyncSteps(dirs datadir.Dirs) string {
	return fmt.Sprintf("stop Erigon first, then remove %s, the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in %s), and the marker %s, then resync. This also deletes published beacon segments. With preverified.toml present, Caplin skips the snapshot download and peers may lack older blocks",
		filepath.Join(dirs.DataDir, "caplin"), dirs.Snap, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
}

func writePrivateMarker(dirs datadir.Dirs, first uint64) (bool, error) {
	if present, err := snaptype.HasPrivateMarker(dirs.Snap); err != nil || present {
		return false, err
	}
	marker := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)
	tmp := marker + ".tmp"
	if err := dir.RemoveFile(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if err := dir.WriteExclusiveFileWithFsync(tmp, fmt.Appendf(nil, "private\n%d\n", first), 0o600); err != nil {
		return false, err
	}
	if err := os.Rename(tmp, marker); err != nil {
		return false, errors.Join(err, dir.RemoveFile(tmp))
	}
	return true, nil
}

func keepPrivateMarker(dirs datadir.Dirs) (kept bool, end uint64, err error) {
	present, err := snaptype.HasPrivateMarker(dirs.Snap)
	if err != nil || !present {
		return false, 0, err
	}
	marker := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)
	content, err := os.ReadFile(marker)
	if err != nil {
		return false, 0, err
	}
	var first uint64
	if slot := strings.TrimSuffix(strings.TrimPrefix(string(content), "private\n"), "\n"); slot != "" {
		first, err = strconv.ParseUint(slot, 10, 64)
		if err != nil {
			return false, 0, err
		}
	}
	entries, err := os.ReadDir(dirs.Snap)
	if err != nil {
		return false, 0, err
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), "-beaconblocks.seg") {
			continue
		}
		info, _, ok := snaptype.ParseFileName(dirs.Snap, entry.Name())
		kept = kept || !ok || info.To > first
		end = max(end, info.To)
	}
	if kept {
		return true, end, nil
	}
	if err := dir.RemoveFile(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, 0, err
	}
	return false, 0, dir.FsyncDir(dirs.Snap)
}
