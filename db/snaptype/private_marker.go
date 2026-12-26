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
	"strconv"
	"strings"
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
	slot, ok := strings.CutPrefix(string(content), privateMarkerContent)
	if ok && slot != "" {
		slot, ok = strings.CutSuffix(slot, "\n")
		_, err = strconv.ParseUint(slot, 10, 64)
		ok = ok && err == nil
	}
	if !ok {
		return false, fmt.Errorf("private Caplin marker %s has unexpected content", markerPath)
	}
	return true, nil
}

func isPrivateName(name string) bool {
	name = path.Base(strings.ReplaceAll(strings.TrimSuffix(name, ".torrent"), `\`, "/"))
	return name == PrivateMarkerName || isFileOfType(name, BeaconBlocks.Enum())
}
