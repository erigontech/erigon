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

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snaptype"
)

const privateMarkerName = "caplin-private.txt"

func CaplinArchiveFlag(config clparams.CaplinConfig) string {
	switch {
	case config.ArchiveStates:
		return "--caplin.states-archive"
	case config.ArchiveBlobs:
		return "--caplin.blobs-archive or --caplin.blobs-archive-from-slot"
	case config.ArchiveBlocks:
		return "--caplin.blocks-archive"
	default:
		return ""
	}
}

func CheckPrivateMarker(dirs datadir.Dirs, archiveFlag string) error {
	path := filepath.Join(dirs.Snap, privateMarkerName)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if archiveFlag != "" {
		return fmt.Errorf("private Caplin marker %s rejects %s; remove the caplin folder, beacon block segments, and the marker, then resync", path, archiveFlag)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("private Caplin marker %s is not a regular file", path)
	}
	return nil
}

func hasPrivateMarker(dirs datadir.Dirs) bool {
	_, err := os.Lstat(filepath.Join(dirs.Snap, privateMarkerName))
	return err == nil
}

func writePrivateMarker(dirs datadir.Dirs) (created bool, err error) {
	path := filepath.Join(dirs.Snap, privateMarkerName)
	info, err := os.Lstat(path)
	switch {
	case err == nil:
		if !info.Mode().IsRegular() {
			return false, fmt.Errorf("private Caplin marker %s is not a regular file", path)
		}
	case os.IsNotExist(err):
		tmp := path + ".tmp"
		if err := dir.WriteFileWithFsync(tmp, []byte("private\n"), 0o600); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", path, err)
		}
		if err := os.Rename(tmp, path); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", path, err)
		}
		created = true
	default:
		return false, err
	}
	if err := dir.FsyncDir(dirs.Snap); err != nil {
		return created, fmt.Errorf("sync private Caplin marker %s: %w", path, err)
	}
	return created, nil
}

func removeUnusedPrivateMarker(dirs datadir.Dirs) error {
	segments, err := filepath.Glob(filepath.Join(dirs.Snap, "*-"+snaptype.BeaconBlocks.Name()+".seg"))
	if err != nil || len(segments) != 0 {
		return err
	}
	if err := dir.RemoveFile(filepath.Join(dirs.Snap, privateMarkerName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return dir.FsyncDir(dirs.Snap)
}
