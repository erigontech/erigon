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

const privateMarkerName = snaptype.PrivateMarkerName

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
	present, err := snaptype.HasPrivateMarker(dirs.Snap)
	archiveFlag := caplinArchiveFlag(config)
	if err != nil {
		if archiveFlag != "" {
			return fmt.Errorf("%s: %w", archiveFlag, err)
		}
		return err
	}
	if !present || archiveFlag == "" {
		return nil
	}
	if segments, err := beaconBlockSegments(dirs); err == nil && len(segments) == 0 {
		if err := dir.RemoveFile(path); err != nil {
			return err
		}
		return dir.FsyncDir(dirs.Snap)
	}
	return fmt.Errorf("private Caplin marker %s rejects %s; remove the caplin folder, beacon block segments, and the marker, then resync", path, archiveFlag)
}

func writePrivateMarker(dirs datadir.Dirs) (created bool, err error) {
	path := filepath.Join(dirs.Snap, privateMarkerName)
	present, err := snaptype.HasPrivateMarker(dirs.Snap)
	if err != nil {
		return false, err
	}
	if !present {
		tmp := path + ".tmp"
		if err := dir.WriteFileWithFsync(tmp, []byte("private\n"), 0o600); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", path, err)
		}
		if err := os.Rename(tmp, path); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", path, err)
		}
		created = true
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
	present, err := snaptype.HasPrivateMarker(dirs.Snap)
	if err != nil || !present {
		return err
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
