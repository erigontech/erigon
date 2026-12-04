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

package main

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"

	"github.com/erigontech/erigon/internal/reexec"
)

// A file without fixtures has an empty result list, not none: batch mode reports
// it as zero tests.
func TestRunBlockTestWithoutFixturesHasEmptyResults(t *testing.T) {
	fname := filepath.Join(t.TempDir(), "empty.json")
	require.NoError(t, os.WriteFile(fname, []byte("{}"), 0o600))
	results, err := runBlockTest(&cli.Command{}, fname, testFilter{}, nil)
	require.NoError(t, err)
	require.NotNil(t, results)
	require.Empty(t, results)
}

func TestRunBlockTestNamesAFixtureWithASyntaxError(t *testing.T) {
	fname := filepath.Join(t.TempDir(), "bad.json")
	for body, wantErr := range map[string]string{
		`{"a": {"network": tru}, "b": {}}`: "invalid character",
		`{"a": {"network": "`:              "unexpected EOF",
		`{"a":`:                            "EOF",
	} {
		require.NoError(t, os.WriteFile(fname, []byte(body), 0o600))
		_, err := runBlockTest(&cli.Command{}, fname, testFilter{run: regexp.MustCompile("")}, nil)
		require.ErrorContains(t, err, "fixture a: ")
		require.ErrorContains(t, err, wantErr)
	}
}

func TestBlockTestReportsStdinReadError(t *testing.T) {
	dir := t.TempDir()
	fixture := filepath.Join(dir, "empty.json")
	require.NoError(t, os.WriteFile(fixture, []byte("{}"), 0o600))
	writeOnly, err := os.OpenFile(filepath.Join(dir, "stdin"), os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	defer writeOnly.Close()

	longLine := strings.Repeat("x", bufio.MaxScanTokenSize)
	for _, tc := range []struct {
		name       string
		stdin      io.Reader
		wantStdout string
		wantStderr string
	}{
		{"EOF", strings.NewReader(fixture), "[]\n", ""},
		{"blank line", strings.NewReader(fixture + "\n\n" + longLine), "[]\n", ""},
		{"filename too long", strings.NewReader(fixture + "\n" + longLine), "[]\n", "read test filenames: bufio.Scanner: token too long"},
		{"stdin read failure", writeOnly, "", "read test filenames: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), reexec.Self(), "blocktest", "--jsonout")
			cmd.Args[0] = "evm-test"
			cmd.Stdin = tc.stdin
			stdout, err := cmd.Output()
			if tc.wantStderr == "" {
				require.NoError(t, err)
			} else {
				var exitErr *exec.ExitError
				require.ErrorAs(t, err, &exitErr)
				require.Equal(t, exitIncompleteRun, exitErr.ExitCode())
				require.Contains(t, string(exitErr.Stderr), tc.wantStderr)
			}
			require.Equal(t, tc.wantStdout, string(stdout))
		})
	}
}
