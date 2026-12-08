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

//go:build unix

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/common"
)

// Fixtures from a pipe are read once: a pipe cannot be read again or at an offset.
func TestLoadEngineXGroupsReadsAPipeOnce(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	_, err = w.WriteString(`{"one": {"network":"Prague","preHash":"0x01","lastblockhash":"0x000000000000000000000000000000000000000000000000000000000000000a"}}`)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	groups, total, err := loadEngineXGroups(pipePath(r), regexp.MustCompile(""))
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.NotEmpty(t, groups)
	require.NoError(t, r.Close())
	for _, tests := range groups {
		def, err := tests[0].definition()
		require.NoError(t, err)
		require.Equal(t, common.HexToHash("0x0a"), *def.LastBlockHash)
	}
}

// pipePath is the path a shell gives a piped input. On Linux its /proc/self/fd link points
// at "pipe:[N]", which filepath.EvalSymlinks can not resolve.
func pipePath(r *os.File) string {
	if _, err := os.Stat("/proc/self/fd"); err == nil {
		return fmt.Sprintf("/proc/self/fd/%d", r.Fd())
	}
	return fmt.Sprintf("/dev/fd/%d", r.Fd())
}

// A piped input is a file, not a directory: collectFiles returns it as given.
func TestCollectFilesKeepsAPipe(t *testing.T) {
	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()
	path := pipePath(r)
	files, err := collectFiles(path)
	require.NoError(t, err)
	require.Equal(t, []string{path}, files)
}

// Opening a FIFO waits for a writer, and a writer serves one open only.
func TestCollectArgFilesDoesNotOpenFIFO(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "fixtures.json")
	require.NoError(t, syscall.Mkfifo(fifo, 0o600))
	done := make(chan []string, 1)
	cmd := &cli.Command{Action: func(_ context.Context, cmd *cli.Command) error {
		files, err := collectArgFiles(cmd, testFilter{})
		done <- files
		return err
	}}
	go func() { _ = cmd.Run(t.Context(), []string{"evm", fifo}) }()
	select {
	case files := <-done:
		require.Equal(t, []string{fifo}, files)
	case <-time.After(5 * time.Second):
		if w, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			w.Close()
		}
		t.Fatal("collectArgFiles opened the FIFO")
	}
}
