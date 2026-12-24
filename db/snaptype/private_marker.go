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

package snaptype

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/erigontech/erigon/common/dir"
)

const (
	PrivateMarkerName    = "caplin-private.txt"
	privateMarkerContent = "private\n"
)

func PrivateNames(snapDir string) (func(name string) bool, error) {
	present, err := hasPrivateMarker(snapDir)
	if err != nil {
		return nil, err
	}
	return func(name string) bool { return present && isPrivateName(name) }, nil
}

func hasPrivateMarker(snapDir string) (bool, error) {
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	info, err := os.Lstat(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("private Caplin marker: %w", err)
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("private Caplin marker %s is not a regular file", markerPath)
	}
	content, err := os.ReadFile(markerPath)
	if err != nil {
		return false, fmt.Errorf("private Caplin marker: %w", err)
	}
	if string(content) != privateMarkerContent {
		return false, fmt.Errorf("private Caplin marker %s has unexpected content", markerPath)
	}
	return true, nil
}

func WritePrivateMarker(snapDir string) (created bool, err error) {
	present, err := hasPrivateMarker(snapDir)
	if err != nil {
		return false, err
	}
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	if !present {
		tmp := markerPath + ".tmp"
		if err := dir.WriteFileWithFsync(tmp, []byte(privateMarkerContent), 0o600); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
		}
		if err := os.Rename(tmp, markerPath); err != nil {
			return false, fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
		}
		created = true
	}
	if err := dir.FsyncDir(snapDir); err != nil {
		return created, fmt.Errorf("sync private Caplin marker %s: %w", markerPath, err)
	}
	return created, nil
}

func isPrivateName(name string) bool {
	name = path.Base(strings.ReplaceAll(strings.TrimSuffix(name, ".torrent"), `\`, "/"))
	return name == PrivateMarkerName || isFileOfType(name, BeaconBlocks.Enum())
}
