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
	"cmp"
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
	"sync"
	"syscall"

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
	files, err := readPrivateBeaconFiles(snapDir)
	return files != nil, err
}

type PrivateBeaconFiles struct {
	FirstSlot   uint64
	Segments    []FileInfo
	Pending     *FileInfo
	Unverified  *FileInfo
	Legacy      bool
	pendingHash string
}

func (files *PrivateBeaconFiles) MissingFirst() bool {
	if files.Legacy || len(files.Segments) != 0 {
		return false
	}
	f := cmp.Or(files.Unverified, files.Pending)
	if f == nil {
		return false
	}
	entries, err := os.ReadDir(f.Dir())
	if err != nil {
		return false
	}
	for _, entry := range entries {
		other, _, ok := ParseFileName(f.Dir(), entry.Name())
		if ok && other.Type != nil && other.Type.Enum() == BeaconBlocks.Enum() && other.Ext == ".seg" && other.From == f.From && other.To == f.To {
			return false
		}
	}
	return true
}

type PrivateBeaconCache struct {
	mu   sync.Mutex
	info os.FileInfo
	hash string
}

func ReadPrivateBeaconFiles(snapDir string) (*PrivateBeaconFiles, error) {
	var cache PrivateBeaconCache
	return cache.Read(snapDir)
}

func (c *PrivateBeaconCache) Read(snapDir string) (*PrivateBeaconFiles, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	files, err := readPrivateBeaconFiles(snapDir)
	if err != nil || files == nil || files.Pending == nil {
		c.info = nil
		return files, err
	}
	info, err := os.Lstat(files.Pending.Path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if info != nil && info.Mode().IsRegular() && files.pendingHash != "-" {
		if c.info != nil && c.hash == files.pendingHash && sameBeaconSegment(info, c.info) {
			return files, nil
		}
		sum, err := beaconSegmentHash(files.Pending.Path, info)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if sum == files.pendingHash {
			c.info, c.hash = info, sum
			return files, nil
		}
	}
	c.info = nil
	files.Unverified, files.Pending = files.Pending, nil
	return files, nil
}

func sameBeaconSegment(a, b os.FileInfo) bool {
	return a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

func beaconSegmentHash(name string, expected os.FileInfo) (string, error) {
	f, err := os.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() || expected != nil && !sameBeaconSegment(info, expected) {
		return "", fmt.Errorf("invalid private beacon segment %s", name)
	}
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
		if !files.Legacy && len(files.Segments) == 0 {
			if slot, err := strconv.ParseUint(line, 10, 64); err == nil {
				files.FirstSlot, files.Legacy = slot, true
				continue
			}
		}
		name, pending := strings.CutPrefix(line, "pending ")
		if pending {
			files.pendingHash, name, ok = strings.Cut(name, " ")
			if !ok {
				return nil, invalid
			}
			if files.pendingHash != "-" {
				if _, err := hex.DecodeString(files.pendingHash); err != nil || len(files.pendingHash) != 2*sha256.Size {
					return nil, invalid
				}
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

func PreparePrivateSegment(snapDir string, segment FileInfo) (*PrivateBeaconFiles, error) {
	files, err := readPrivateBeaconFiles(snapDir)
	if err != nil {
		return nil, err
	}
	if files == nil {
		files = &PrivateBeaconFiles{FirstSlot: segment.From, Pending: &segment}
		if err := files.write(snapDir); err != nil {
			return nil, err
		}
		return files, nil
	}
	if prev := files.Pending; prev != nil && prev.Name() != segment.Name() && !files.MissingFirst() {
		return nil, fmt.Errorf("private beacon segment %s is still pending", prev.Name())
	}
	files.Pending = &segment
	return files, nil
}

func (files *PrivateBeaconFiles) CancelPrepare(snapDir string) error {
	if files.pendingHash != "" || files.Legacy || len(files.Segments) != 0 {
		return nil
	}
	return RemovePrivateMarker(snapDir)
}

func (files *PrivateBeaconFiles) WritePending(snapDir string) error {
	sum, err := beaconSegmentHash(files.Pending.Path+".tmp", nil)
	if err != nil {
		return err
	}
	files.pendingHash = sum
	return files.write(snapDir)
}

func (files *PrivateBeaconFiles) FinishPending(snapDir string) error {
	files.Segments = append(files.Segments, *files.Pending)
	files.Pending = nil
	return files.write(snapDir)
}

func RemovePrivateMarker(snapDir string) error {
	if err := dir.RemoveFile(filepath.Join(snapDir, PrivateMarkerName)); err != nil {
		return err
	}
	return dir.FsyncDir(snapDir)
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
	}
	for i := range files.Segments {
		data = fmt.Appendf(data, "%s\n", files.Segments[i].Name())
	}
	if files.Pending != nil {
		data = fmt.Appendf(data, "pending %s %s\n", cmp.Or(files.pendingHash, "-"), files.Pending.Name())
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
