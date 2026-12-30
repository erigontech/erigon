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

	"github.com/erigontech/erigon/common/dir"
)

const (
	PrivateMarkerName    = "caplin-private.txt"
	privateMarkerContent = "private\n"
)

func PrivateNames(snapDir string) (func(name string) bool, error) {
	present, err := HasPrivateMarker(snapDir)
	if err != nil {
		return nil, err
	}
	return func(name string) bool { return present && IsPrivateName(name) }, nil
}

func HasPrivateMarker(snapDir string) (bool, error) {
	_, present, err := ReadPrivateMarker(snapDir)
	return present, err
}

func ReadPrivateMarker(snapDir string) (firstSlot uint64, present bool, err error) {
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	info, err := os.Lstat(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("private Caplin marker: %w", err)
	}
	if !info.Mode().IsRegular() {
		return 0, false, fmt.Errorf("private Caplin marker %s is not a regular file", markerPath)
	}
	content, err := os.ReadFile(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("private Caplin marker: %w", err)
	}
	slot, ok := strings.CutPrefix(string(content), privateMarkerContent)
	if ok && slot != "" {
		slot, ok = strings.CutSuffix(slot, "\n")
		firstSlot, err = strconv.ParseUint(slot, 10, 64)
		ok = ok && err == nil
	}
	if !ok {
		return 0, false, fmt.Errorf("private Caplin marker %s has unexpected content", markerPath)
	}
	return firstSlot, true, nil
}

func WritePrivateMarker(snapDir string, firstSlot uint64) error {
	stored, present, err := ReadPrivateMarker(snapDir)
	if err != nil {
		return err
	}
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	if !present || firstSlot < stored {
		tmp := markerPath + ".tmp"
		if err := dir.RemoveFile(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
		}
		data := fmt.Appendf(nil, "%s%d\n", privateMarkerContent, firstSlot)
		if err := dir.WriteExclusiveFileWithFsync(tmp, data, 0o600); err != nil {
			return fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
		}
		if err := os.Rename(tmp, markerPath); err != nil {
			return fmt.Errorf("write private Caplin marker %s: %w", markerPath, errors.Join(err, dir.RemoveFile(tmp)))
		}
	}
	if err := dir.FsyncDir(snapDir); err != nil {
		return fmt.Errorf("sync private Caplin marker %s: %w", markerPath, err)
	}
	return nil
}

func IsPrivateName(name string) bool {
	name = path.Base(strings.ReplaceAll(strings.TrimSuffix(name, ".torrent"), `\`, "/"))
	return name == PrivateMarkerName || isFileOfType(name, BeaconBlocks.Enum())
}
