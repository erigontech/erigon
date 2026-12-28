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

const privateMarkerName = "caplin-private.txt"

func caplinArchiveFlag(config clparams.CaplinConfig) string {
	switch {
	case config.Retention.States:
		return "--caplin.states-archive"
	case config.Retention.Sidecars.Archive:
		return "--caplin.blobs-archive or --caplin.blobs-archive-from-slot"
	case config.Retention.Blocks:
		return "--caplin.blocks-archive"
	default:
		return ""
	}
}

func CheckPrivateMarker(dirs datadir.Dirs, config clparams.CaplinConfig) error {
	path := filepath.Join(dirs.Snap, privateMarkerName)
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if archiveFlag := caplinArchiveFlag(config); archiveFlag != "" {
		if segments, err := beaconBlockSegments(dirs); err == nil && len(segments) == 0 && info.Mode().IsRegular() {
			if err := dir.RemoveFile(path); err != nil {
				return err
			}
			return dir.FsyncDir(dirs.Snap)
		}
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

func removeUnusedPrivateMarker(dirs datadir.Dirs, created bool, entrySegments []string) error {
	if !hasPrivateMarker(dirs) {
		return nil
	}
	segments, err := beaconBlockSegments(dirs)
	if err != nil || len(segments) != 0 && (!created || !slices.Equal(segments, entrySegments)) {
		return err
	}
	if err := dir.RemoveFile(filepath.Join(dirs.Snap, privateMarkerName)); err != nil {
		return err
	}
	return dir.FsyncDir(dirs.Snap)
}
