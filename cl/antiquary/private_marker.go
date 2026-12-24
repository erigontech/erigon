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

func caplinArchiveFlag(config clparams.CaplinConfig) string {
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

func CheckPrivateMarker(dirs datadir.Dirs, config clparams.CaplinConfig) error {
	private, err := hasPrivateMarker(dirs)
	archiveFlag := caplinArchiveFlag(config)
	if err != nil || !private || archiveFlag == "" {
		return err
	}
	segments, err := beaconBlockSegments(dirs)
	if err != nil {
		return err
	}
	if len(segments) == 0 {
		return removePrivateMarker(dirs)
	}
	return fmt.Errorf("private Caplin marker %s rejects %s; %s", filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), archiveFlag, privateResyncSteps(dirs))
}

func privateResyncSteps(dirs datadir.Dirs) string {
	return fmt.Sprintf("remove %s, the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in %s), and the marker %s, then resync",
		filepath.Join(dirs.DataDir, "caplin"), dirs.Snap, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
}

func hasPrivateMarker(dirs datadir.Dirs) (bool, error) {
	isPrivate, err := snaptype.PrivateNames(dirs.Snap)
	if err != nil {
		return false, err
	}
	return isPrivate(snaptype.PrivateMarkerName), nil
}

func removePrivateMarker(dirs datadir.Dirs) error {
	if err := dir.RemoveFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)); err != nil {
		return err
	}
	return dir.FsyncDir(dirs.Snap)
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
	private, err := hasPrivateMarker(dirs)
	if err != nil || !private {
		return err
	}
	segments, err := beaconBlockSegments(dirs)
	if err != nil || len(segments) != 0 && (!created || !slices.Equal(segments, entrySegments)) {
		return err
	}
	return removePrivateMarker(dirs)
}
