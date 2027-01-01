// Copyright 2021 The Erigon Authors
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

package dir

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
)

var (
	removedFilesChan chan string
	removedFiles     []string
)

func init() {
	if dbg.AssertEnabled {
		removedFilesChan = make(chan string, 100)
		go trackRemovedFiles()
	}
}

func trackRemovedFiles() {
	// Use a single ticker to avoid leaking timers created by time.Tick
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case path := <-removedFilesChan:
			if len(removedFiles) > 10_000 {
				removedFiles = make([]string, 0)
			}
			removedFiles = append(removedFiles, path)
		case <-ticker.C:
			for _, path := range removedFiles {
				if exists, _ := FileExist(path); exists {
					log.Warn("Removed file unexpectedly exists", "path", path)
				}
			}
		}
	}
}

// user rwx, group rwx, other rx
// x is required to navigate through directories. umask 0o022 is the default and will mask final
// permissions to 0o755 for newly created files (and directories).
const DirPerm = 0o775

func MustExist(path ...string) {
	for _, p := range path {
		exist, err := Exist(p)
		if err != nil {
			panic(err)
		}
		if exist {
			continue
		}
		if err := os.MkdirAll(p, DirPerm); err != nil {
			panic(err)
		}
	}
}

func Exist(path string) (exists bool, err error) {
	_, err = os.Stat(path)
	switch {
	case err == nil:
		return true, nil
	case os.IsNotExist(err):
		return false, nil
	default:
		return false, err
	}
}

func FileExist(path string) (exists bool, err error) {
	fi, err := os.Stat(path)
	switch {
	case os.IsNotExist(err):
		return false, nil
	case err != nil:
		return false, err
	default:
	}
	if fi == nil {
		return false, nil
	}
	if !fi.Mode().IsRegular() {
		return false, nil
	}
	return true, nil
}

// Writes an entire file from data. Extra flags can be provided.
func writeFileWithFsyncAndFlags(name string, data []byte, perm os.FileMode, flags int) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC|flags, perm)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(data)
	if err != nil {
		return err
	}
	err = f.Sync()
	if err != nil {
		return err
	}
	return err
}

// nolint
func WriteFileWithFsync(name string, data []byte, perm os.FileMode) error {
	return writeFileWithFsyncAndFlags(name, data, perm, 0)
}

func OpenShared(path string) (*os.File, error) {
	if runtime.GOOS == "windows" {
		f, err := os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
		if err == nil {
			return f, nil
		}
	}
	return os.Open(path)
}

func RemoveShared(path string) error {
	if runtime.GOOS != "windows" {
		return RemoveFile(path)
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	return root.Remove(filepath.Base(path))
}

func RenameFile(from, to string) error {
	if runtime.GOOS != "windows" || filepath.Dir(from) != filepath.Dir(to) {
		return os.Rename(from, to)
	}
	root, err := os.OpenRoot(filepath.Dir(to))
	if err != nil {
		return err
	}
	defer root.Close()
	err = root.Rename(filepath.Base(from), filepath.Base(to))
	if linkErr, ok := errors.AsType[*os.LinkError](err); ok {
		linkErr.Old, linkErr.New = from, to
	}
	return err
}

func WriteFileAtomic(path string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = tmp.Close()
		_ = RemoveFile(tmpPath)
	}()
	if err := tmp.Chmod(perm); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := renameAtomic(tmpPath, path); err != nil {
		return err
	}
	return FsyncDir(filepath.Dir(path))
}

func WriteExclusiveFileWithFsync(name string, data []byte, perm os.FileMode) error {
	return writeFileWithFsyncAndFlags(name, data, perm, os.O_EXCL)
}

// nolint
func DeleteFiles(dirs ...string) error {
	g := errgroup.Group{}
	for _, dir := range dirs {
		files, err := ListFiles(dir)
		if errors.Is(err, os.ErrNotExist) {
			log.Debug("directory does not exist, skipping deletion", "dir", dir)
			continue
		}
		if err != nil {
			return err
		}
		for _, fPath := range files {
			g.Go(func() error { return RemoveFile(fPath) })
		}
	}
	return g.Wait()
}

func ListFiles(dir string, extensions ...string) (paths []string, err error) {
	files, err := ReadDir(dir)
	if err != nil {
		return nil, err
	}

	paths = make([]string, 0, len(files))
	for _, f := range files {
		if f.IsDir() && !f.Type().IsRegular() {
			continue
		}
		if strings.HasPrefix(f.Name(), ".") {
			continue
		}
		match := false
		if len(extensions) == 0 {
			match = true
		}
		for _, ext := range extensions {
			if filepath.Ext(f.Name()) == ext { // filter out only compressed files
				match = true
			}
		}
		if !match {
			continue
		}
		paths = append(paths, filepath.Join(dir, f.Name()))
	}
	return paths, nil
}

func Glob(pattern string) ([]string, error) {
	d, base := filepath.Split(pattern)
	if d == "" {
		d = "."
	}
	matches, err := fs.Glob(os.DirFS(d), base)
	if err != nil {
		return nil, err
	}
	for i, m := range matches {
		matches[i] = filepath.Join(d, m)
	}
	return matches, nil
}

func RemoveFilesByMask(path string) error {
	matches, err := Glob(path)
	if err != nil {
		return fmt.Errorf("invalid pattern: %w", err)
	}
	for _, match := range matches {
		if err := RemoveFile(match); err != nil {
			return err
		}
	}
	return nil
}

func RemoveFile(path string) error {
	if dbg.TraceDeletion {
		log.Debug("[removing] removing file", "path", path, "stack", dbg.Stack())
	}

	if err := os.Remove(path); err != nil { //nolint
		return err
	}
	if dbg.AssertEnabled {
		select {
		case removedFilesChan <- path:
		default:
		}
	}
	return nil
}

func RemoveAll(path string) error {
	if dbg.TraceDeletion {
		log.Debug("[removing] removing dir", "path", path, "stack", dbg.Stack())
	}
	return os.RemoveAll(path) //nolint
}

// CreateTemp creates a temporary file using `file` as base
func CreateTemp(file string) (*os.File, error) {
	return CreateTempWithExtension(file, "tmp")
}

func CreateTempWithExtension(file string, extension string) (*os.File, error) {
	directory := filepath.Dir(file)
	filename := filepath.Base(file)
	pattern := fmt.Sprintf("%s.*.%s", filename, extension)
	if !strings.HasSuffix(pattern, ".tmp") {
		return nil, fmt.Errorf("extension must end with .tmp, erigon cleans these up at restart. pattern: %s", pattern)
	}
	return os.CreateTemp(directory, pattern)
}

// FsyncDir flushes the directory's metadata (including any pending rename
// entries inside it) to disk. Required on POSIX filesystems to make a rename
// durable across power loss.
func FsyncDir(path string) error {
	if runtime.GOOS == "windows" {
		// Windows rejects Sync on a directory handle opened via os.Open;
		// directory-entry fsync for rename durability is a POSIX-only concern.
		return nil
	}
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return err
	}
	return d.Close()
}

func ShellQuote(path string) string {
	return "'" + strings.ReplaceAll(path, "'", `'\''`) + "'"
}

func ShellArg(path string) string {
	if runtime.GOOS == "windows" {
		return `"` + path + `"`
	}
	return ShellQuote(path)
}
