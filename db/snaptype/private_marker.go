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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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

type PrivateBeaconFiles struct {
	FirstSlot   uint64
	Segments    []FileInfo
	Pending     *FileInfo
	Legacy      bool
	pendingHash string
}

func ReadPrivateMarker(snapDir string) (firstSlot uint64, present bool, err error) {
	files, err := readPrivateBeaconFiles(snapDir)
	if files == nil {
		return 0, false, err
	}
	return files.FirstSlot, true, nil
}

func ReadPrivateBeaconFiles(snapDir string) (*PrivateBeaconFiles, error) {
	files, err := readPrivateBeaconFiles(snapDir)
	if err != nil || files == nil || files.Pending == nil {
		return files, err
	}
	sum, err := beaconSegmentHash(files.Pending.Path)
	if errors.Is(err, fs.ErrNotExist) {
		files.Pending = nil
		return files, nil
	}
	if err != nil {
		return nil, err
	}
	if sum != files.pendingHash {
		return nil, fmt.Errorf("private beacon segment %s does not match the staged file", files.Pending.Name())
	}
	return files, nil
}

func beaconSegmentHash(name string) (string, error) {
	f, err := os.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func readPrivateBeaconFiles(snapDir string) (*PrivateBeaconFiles, error) {
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	info, err := os.Lstat(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("private Caplin marker: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("private Caplin marker %s is not a regular file", markerPath)
	}
	content, err := os.ReadFile(markerPath)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("private Caplin marker: %w", err)
	}
	invalid := fmt.Errorf("private Caplin marker %s has unexpected content", markerPath)
	data, ok := strings.CutPrefix(string(content), privateMarkerContent)
	if !ok {
		return nil, invalid
	}
	if data == "" {
		return &PrivateBeaconFiles{Legacy: true}, nil
	}
	files := &PrivateBeaconFiles{FirstSlot: ^uint64(0)}
	for data != "" {
		line, rest, ok := strings.Cut(data, "\n")
		if !ok || files.Pending != nil {
			return nil, invalid
		}
		data = rest
		if strings.HasPrefix(line, "start ") && files.FirstSlot == ^uint64(0) && data == "" {
			slot, err := strconv.ParseUint(strings.TrimPrefix(line, "start "), 10, 64)
			if err != nil {
				return nil, invalid
			}
			return &PrivateBeaconFiles{FirstSlot: slot}, nil
		}
		if !files.Legacy && len(files.Segments) == 0 {
			if slot, err := strconv.ParseUint(line, 10, 64); err == nil {
				files.FirstSlot, files.Legacy = slot, true
				continue
			}
		}
		name, pending := strings.CutPrefix(line, "pending ")
		if pending {
			files.pendingHash, name, ok = strings.Cut(name, " ")
			if !ok || len(files.pendingHash) != 2*sha256.Size {
				return nil, invalid
			}
			if _, err := hex.DecodeString(files.pendingHash); err != nil {
				return nil, invalid
			}
		}
		f, _, ok := ParseFileName(snapDir, name)
		if !ok || f.Type == nil || f.Type.Enum() != BeaconBlocks.Enum() || f.To <= f.From || name != BeaconBlocks.FileName(f.Version, f.From, f.To) {
			return nil, invalid
		}
		files.FirstSlot = min(files.FirstSlot, f.From)
		if pending {
			files.Pending = &f
		} else {
			files.Segments = append(files.Segments, f)
		}
	}
	return files, nil
}

func WritePrivateMarker(snapDir string, firstSlot uint64) error {
	files, err := ReadPrivateBeaconFiles(snapDir)
	if err != nil {
		return err
	}
	switch {
	case files == nil:
		files = &PrivateBeaconFiles{FirstSlot: firstSlot, Legacy: true}
	case firstSlot >= files.FirstSlot:
		return dir.FsyncDir(snapDir)
	default:
		files.FirstSlot, files.Legacy = firstSlot, true
	}
	return files.write(snapDir)
}

func PreparePrivateSegment(snapDir string, segment FileInfo) (*PrivateBeaconFiles, error) {
	files, err := ReadPrivateBeaconFiles(snapDir)
	if err != nil {
		return nil, err
	}
	if files == nil {
		files = &PrivateBeaconFiles{FirstSlot: segment.From}
		if err := files.write(snapDir); err != nil {
			return nil, err
		}
	}
	if prev := files.Pending; prev != nil && prev.Name() != segment.Name() {
		return nil, fmt.Errorf("private beacon segment %s is still pending", prev.Name())
	}
	files.Pending = &segment
	return files, nil
}

func (files *PrivateBeaconFiles) WritePending(snapDir string) error {
	sum, err := beaconSegmentHash(files.Pending.Path + ".tmp")
	if err != nil {
		return err
	}
	files.pendingHash = sum
	return files.write(snapDir)
}

func (files *PrivateBeaconFiles) FinishPending(snapDir string, installed bool) error {
	if installed {
		files.Segments = append(files.Segments, *files.Pending)
	}
	files.Pending = nil
	return files.write(snapDir)
}

func (files *PrivateBeaconFiles) write(snapDir string) error {
	markerPath := filepath.Join(snapDir, PrivateMarkerName)
	tmp := markerPath + ".tmp"
	if err := dir.RemoveFile(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
	}
	data := []byte(privateMarkerContent)
	if files.Legacy {
		data = fmt.Appendf(data, "%d\n", files.FirstSlot)
	} else if len(files.Segments) == 0 && files.Pending == nil {
		data = fmt.Appendf(data, "start %d\n", files.FirstSlot)
	}
	for i := range files.Segments {
		data = fmt.Appendf(data, "%s\n", files.Segments[i].Name())
	}
	if files.Pending != nil {
		data = fmt.Appendf(data, "pending %s %s\n", files.pendingHash, files.Pending.Name())
	}
	if err := dir.WriteExclusiveFileWithFsync(tmp, data, 0o600); err != nil {
		return fmt.Errorf("write private Caplin marker %s: %w", markerPath, err)
	}
	if err := os.Rename(tmp, markerPath); err != nil {
		return fmt.Errorf("write private Caplin marker %s: %w", markerPath, errors.Join(err, dir.RemoveFile(tmp)))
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
