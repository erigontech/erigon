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
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cmd/utils/cmdtest"
)

// Each runner runs the fixtures under every path argument, files and
// directories alike, not only the first.
func TestRunnersRunEveryPathArgument(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	const (
		blockFixtures  = "../../execution/tests/testdata/delivered_access_list/"
		engineFixtures = "../../execution/tests/testdata/engine/"
	)
	blockFixturesDir, err := filepath.Abs(blockFixtures)
	require.NoError(t, err)
	linkedDir := filepath.Join(t.TempDir(), "linked")
	require.NoError(t, os.Symlink(blockFixturesDir, linkedDir))
	for _, tc := range []struct {
		command string
		paths   []string
		want    int
	}{
		{"blocktest", []string{blockFixtures + "valid.json", blockFixtures + "invalid_list.json"}, 2},
		// A symlink to a directory runs the directory's two fixtures.
		{"blocktest", []string{linkedDir}, 2},
		// The directory holds the file and one more fixture.
		{"enginetest", []string{engineFixtures + "bal_cross_block_ripemd160_state_leak.json", engineFixtures}, 3},
	} {
		t.Run(tc.command, func(t *testing.T) {
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", append([]string{tc.command, "--jsonout"}, tc.paths...)...)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, 0, tt.ExitStatus())

			var results []testResult
			require.NoError(t, json.Unmarshal(stdout, &results))
			require.Len(t, results, tc.want)
			for _, r := range results {
				require.True(t, r.Pass, r.Name)
			}
		})
	}
}

// A path argument that does not exist fails the run with exit status 2 before
// any fixture runs, instead of being skipped.
func TestRunnersRejectMissingPathArgument(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	const missing = "../../execution/tests/testdata/does-not-exist.json"
	for _, tc := range []struct {
		command string
		path    string
	}{
		{"blocktest", "../../execution/tests/testdata/delivered_access_list/valid.json"},
		{"enginetest", "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", tc.command, "--jsonout", tc.path, missing)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Empty(t, stdout)
			require.Contains(t, tt.StderrText(), "does-not-exist.json")
		})
	}
}

// A fixture file that holds null instead of an object of fixtures cannot run,
// so the run exits 2.
func TestRunnersRejectNullFixtureFile(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	path := filepath.Join(t.TempDir(), "null.json")
	require.NoError(t, os.WriteFile(path, []byte("null"), 0o644))
	for _, command := range []string{"blocktest", "enginetest"} {
		t.Run(command, func(t *testing.T) {
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", command, "--jsonout", path)
			tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Contains(t, tt.StderrText(), "not a JSON object of fixtures")
		})
	}
}

// An argument the runner cannot run with exits 2 before any fixture runs.
func TestRunnersRejectBadArguments(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	const (
		blockFixture  = "../../execution/tests/testdata/delivered_access_list/valid.json"
		engineFixture = "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"
	)
	for _, tc := range []struct {
		name   string
		args   []string
		stderr string
	}{
		{"blocktest no workers", []string{"blocktest", "--workers", "0", blockFixture}, "--workers must be >= 1"},
		{"blocktest bad run regex", []string{"blocktest", "--run", "(", blockFixture}, "invalid regex --run"},
		{"blocktest bad exclude regex", []string{"blocktest", "--exclude", "(", blockFixture}, "invalid regex --exclude"},
		{"enginetest no path", []string{"enginetest"}, "path argument required"},
		{"enginetest no workers", []string{"enginetest", "--workers", "0", engineFixture}, "--workers must be >= 1"},
		{"enginetest zero syncing timeout", []string{"enginetest", "--syncing-timeout", "0s", engineFixture}, "--syncing-timeout must be positive"},
		{"enginetest bad run regex", []string{"enginetest", "--run", "(", engineFixture}, "invalid regex --run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", append([]string{tc.args[0], "--jsonout"}, tc.args[1:]...)...)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Empty(t, stdout)
			require.Contains(t, tt.StderrText(), tc.stderr)
		})
	}
}

// A fixture that cannot be decoded fails on its own with the decoder's error,
// also on stderr; the other fixtures in its file run as usual, and the run
// exits 2.
func TestRunnersRunFixturesBesideAnUnreadableOne(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	for _, tc := range []struct {
		command string
		fixture string
	}{
		{"blocktest", "../../execution/tests/testdata/delivered_access_list/valid.json"},
		{"enginetest", "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			data, err := os.ReadFile(tc.fixture)
			require.NoError(t, err)
			var fixtures map[string]map[string]any
			require.NoError(t, json.Unmarshal(data, &fixtures))
			require.Len(t, fixtures, 1)
			var fixture map[string]any
			for _, f := range fixtures {
				fixture = f
			}
			unreadable := maps.Clone(fixture)
			unreadable["genesisBlockHeader"] = map[string]any{"gasLimit": "0xzz"}
			data, err = json.Marshal(map[string]any{"a": fixture, "b": unreadable, "c": fixture})
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "batch.json")
			require.NoError(t, os.WriteFile(path, data, 0o644))

			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", tc.command, "--jsonout", path)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Contains(t, tt.StderrText(), `fixture b: `)

			var results []testResult
			require.NoError(t, json.Unmarshal(stdout, &results))
			require.Len(t, results, 3)
			for i, name := range []string{"a", "b", "c"} {
				r := results[i]
				require.Equal(t, name, r.Name)
				require.NotNil(t, r.Rejections, name)
				require.Empty(t, r.Rejections, name)
				if name == "b" {
					require.False(t, r.Pass)
					require.Contains(t, r.Error, `invalid hex or decimal integer "0xzz"`)
					continue
				}
				require.True(t, r.Pass, r.Error)
			}
		})
	}
}

// A fixture file that is not a JSON object is reported on stderr; the other
// files run and are reported, and the run exits 2.
func TestRunnersRunFilesBesideOneThatIsNotAnObject(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	for _, tc := range []struct {
		command string
		fixture string
	}{
		{"blocktest", "../../execution/tests/testdata/delivered_access_list/valid.json"},
		{"enginetest", "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			array := filepath.Join(t.TempDir(), "array.json")
			require.NoError(t, os.WriteFile(array, []byte("[1,2]"), 0o644))

			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", tc.command, "--jsonout", array, tc.fixture)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Contains(t, tt.StderrText(), "array.json: not a JSON object of fixtures")

			var results []testResult
			require.NoError(t, json.Unmarshal(stdout, &results))
			require.Len(t, results, 1)
			require.True(t, results[0].Pass, results[0].Error)
		})
	}
}

// A fixture that fails exits 1 once every fixture has run.
func TestRunnersExitOneWhenAFixtureFails(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	wrongLastBlock := func(fixture map[string]any) {
		fixture["lastblockhash"] = "0x" + strings.Repeat("11", 32)
	}
	for _, tc := range []struct {
		command string
		fixture string
	}{
		{"blocktest", "../../execution/tests/testdata/delivered_access_list/valid.json"},
		{"enginetest", "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", tc.command, "--jsonout", writeEditedFixture(t, tc.fixture, wrongLastBlock))
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, exitFailedRun, tt.ExitStatus(), tt.StderrText())

			var results []testResult
			require.NoError(t, json.Unmarshal(stdout, &results))
			require.Len(t, results, 1)
			require.False(t, results[0].Pass)
		})
	}
}

// In batch mode, blocktest reports a file it cannot read on stderr, runs the
// rest, and exits 2.
func TestBlocktestBatchModeReportsAnUnreadableFile(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	const (
		valid   = "../../execution/tests/testdata/delivered_access_list/valid.json"
		missing = "../../execution/tests/testdata/does-not-exist.json"
	)
	tt := cmdtest.NewTestCmd(t, nil)
	tt.Run("evm-test", "blocktest", "--jsonout")
	_, err := tt.InputLine(missing + "\n" + valid)
	require.NoError(t, err)
	tt.CloseStdin()
	stdout := tt.Output()
	tt.WaitExit()
	require.Equal(t, exitIncompleteRun, tt.ExitStatus())
	require.Contains(t, tt.StderrText(), "does-not-exist.json")

	var results []testResult
	require.NoError(t, json.Unmarshal(stdout, &results))
	require.Len(t, results, 1)
	require.True(t, results[0].Pass, results[0].Error)
}

// collectFiles names files under the path it was given, even when that path is
// or goes through a symlink, so path-based names and excludes keep matching.
func TestCollectFilesKeepsTheGivenPath(t *testing.T) {
	dir := t.TempDir()
	fixtures := filepath.Join(dir, "fixtures")
	require.NoError(t, os.MkdirAll(filepath.Join(fixtures, "sub"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(fixtures, "sub", "a.json"), []byte("{}"), 0o644))
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Symlink(fixtures, link))

	for _, path := range []string{link, filepath.Join(link, "sub")} {
		files, err := collectFiles(path)
		require.NoError(t, err)
		require.Len(t, files, 1)
		rel, err := filepath.Rel(path, files[0])
		require.NoError(t, err)
		require.False(t, strings.HasPrefix(rel, ".."), files[0])
	}
}

// A file that --exclude drops is never opened, so an unreadable one does not
// stop the run.
func TestRunnersSkipAnExcludedUnreadableFile(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	for _, tc := range []struct {
		command string
		fixture string
	}{
		{"blocktest", "../../execution/tests/testdata/delivered_access_list/valid.json"},
		{"enginetest", "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			dir := t.TempDir()
			data, err := os.ReadFile(tc.fixture)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "fixture.json"), data, 0o644))
			require.NoError(t, os.Symlink(filepath.Join(dir, "missing"), filepath.Join(dir, "broken.json")))

			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", tc.command, "--jsonout", "--exclude", "broken", dir)
			stdout := tt.Output()
			tt.WaitExit()
			require.Equal(t, 0, tt.ExitStatus(), tt.StderrText())

			var results []testResult
			require.NoError(t, json.Unmarshal(stdout, &results))
			require.Len(t, results, 1)
			require.True(t, results[0].Pass, results[0].Error)
		})
	}
}

// A malformed errorCode is bad input, not a failed payload, so the run exits 2.
// An omitted errorCode stays valid.
func TestEngineTestRejectsMalformedErrorCode(t *testing.T) {
	if testing.Short() {
		t.Skip("too slow for testing.Short")
	}
	const engineFixture = "../../execution/tests/testdata/engine/bal_cross_block_ripemd160_state_leak.json"
	for _, code := range []string{"", "x"} {
		t.Run(fmt.Sprintf("%q", code), func(t *testing.T) {
			path := writeEditedFixture(t, engineFixture, func(fixture map[string]any) {
				fixture["engineNewPayloads"].([]any)[1].(map[string]any)["errorCode"] = code
			})
			tt := cmdtest.NewTestCmd(t, nil)
			tt.Run("evm-test", "enginetest", "--jsonout", path)
			tt.Output()
			tt.WaitExit()
			require.Equal(t, exitIncompleteRun, tt.ExitStatus())
			require.Contains(t, tt.StderrText(), "invalid errorCode")
		})
	}
}
