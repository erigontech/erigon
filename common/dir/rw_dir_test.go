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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func Test_CreateTemp(t *testing.T) {
	dir := t.TempDir()
	ogfile := filepath.Join(dir, "hello_world")
	tmpfile, err := CreateTemp(ogfile)
	if err != nil {
		t.Fatal(err)
	}
	defer tmpfile.Close()
	dir1 := filepath.Dir(tmpfile.Name())
	dir2 := filepath.Dir(ogfile)
	require.True(t, dir1 == dir2)

	base1 := filepath.Base(tmpfile.Name())
	base2 := filepath.Base(ogfile)
	require.True(t, strings.HasPrefix(base1, base2))
}

func Test_CreateTempWithExt(t *testing.T) {
	dir := t.TempDir()
	ogfile := filepath.Join(dir, "hello_world")

	_, err := CreateTempWithExtension(ogfile, "existence")
	require.Error(t, err)

	tmpfile, err := CreateTempWithExtension(ogfile, "existence.tmp")
	if err != nil {
		t.Fatal(err)
	}
	defer tmpfile.Close()
	dir1 := filepath.Dir(tmpfile.Name())
	dir2 := filepath.Dir(ogfile)
	require.True(t, dir1 == dir2)

	base1 := filepath.Base(tmpfile.Name())
	base2 := filepath.Base(ogfile)
	require.True(t, strings.HasPrefix(base1, base2))
}

func TestDeletedOpenFilesListsADeletedFileUntilClose(t *testing.T) {
	d, err := filepath.EvalSymlinks(t.TempDir()) // /proc shows resolved paths
	require.NoError(t, err)
	p := filepath.Join(d, "f.seg")
	require.NoError(t, os.WriteFile(p, []byte{1}, 0o600))
	f, err := os.Open(p)
	require.NoError(t, err)
	paths, err := DeletedOpenFiles(d)
	if errors.Is(err, errors.ErrUnsupported) {
		_ = f.Close()
		return // no /proc/self/fd on this platform
	}
	require.NoError(t, err)
	require.Empty(t, paths, "an open file that still exists is not listed")

	require.NoError(t, RemoveFile(p))
	paths, err = DeletedOpenFiles(d)
	require.NoError(t, err)
	require.Equal(t, []string{p}, paths)
	paths, err = DeletedOpenFiles(d[:len(d)-1])
	require.NoError(t, err)
	require.Empty(t, paths, "a sibling directory with the same prefix is not listed")

	require.NoError(t, f.Close())
	paths, err = DeletedOpenFiles(d)
	require.NoError(t, err)
	require.Empty(t, paths)
}

func TestShellQuote(t *testing.T) {
	for in, want := range map[string]string{
		"/data/chaindata":       `'/data/chaindata'`,
		"/data/my node":         `'/data/my node'`,
		"/data/it's":            `'/data/it'\''s'`,
		"/data/$HOME/`id`/$(x)": "'/data/$HOME/`id`/$(x)'",
		"":                      `''`,
	} {
		require.Equal(t, want, ShellQuote(in), in)
	}
}

func TestShellArg(t *testing.T) {
	for in, want := range map[string]struct{ posix, windows string }{
		"/data/chaindata": {`'/data/chaindata'`, `"/data/chaindata"`},
		"/data/my node":   {`'/data/my node'`, `"/data/my node"`},
		"/data/it's":      {`'/data/it'\''s'`, `"/data/it's"`},
		"":                {`''`, `""`},
	} {
		expected := want.posix
		if runtime.GOOS == "windows" {
			expected = want.windows
		}
		require.Equal(t, expected, ShellArg(in), in)
	}
}
