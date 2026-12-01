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
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/state/statecfg"
)

func TestTorrentHashesReturnsErrorOnUnreadableTorrent(t *testing.T) {
	dataDir := t.TempDir()
	dirs := datadir.New(dataDir)
	corrupt := filepath.Join(dirs.SnapDomain, "v1.1-accounts.0-64.kv.torrent")
	require.NoError(t, os.WriteFile(corrupt, []byte("not a torrent"), 0o644))

	rootCmd.SetArgs([]string{"torrent_hashes", "--datadir", dataDir, "--chain", "mainnet", "--log.dir.disable"})
	err := rootCmd.ExecuteContext(t.Context())

	require.ErrorContains(t, err, corrupt)
}

func TestRootRejectsInvalidCommitmentV3Env(t *testing.T) {
	clearCommitmentV3Env(t)
	t.Setenv("ERIGON_COMMITMENT_V3", "0")
	require.NotNil(t, rootCmd.PersistentPreRunE)
	require.ErrorContains(t, rootCmd.PersistentPreRunE(rootCmd, nil), "accepted values are true or false")
}

func clearCommitmentV3Env(t *testing.T) {
	t.Helper()
	for _, name := range []string{"COMMITMENT_V3", "ERIGON_COMMITMENT_V3"} {
		t.Setenv(name, "")
		require.NoError(t, os.Unsetenv(name))
	}
}

func TestManifestReturnsSnapshotReadError(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	require.NoError(t, os.Mkdir(dirs.Snap, 0o755))
	require.NoError(t, os.WriteFile(dirs.SnapIdx, nil, 0o644))
	rootCmd.SetArgs([]string{"manifest", "--datadir", dirs.DataDir, "--chain", "mainnet", "--log.dir.disable"})
	require.ErrorContains(t, rootCmd.ExecuteContext(t.Context()), filepath.Base(dirs.SnapIdx))
}

func TestManifestWithMetrics(t *testing.T) {
	clearCommitmentV3Env(t)
	if dataDir := os.Getenv("DOWNLOADER_TEST_METRICS_DATADIR"); dataDir != "" {
		rootCmd.SetArgs([]string{"manifest", "--datadir", dataDir, "--chain", "mainnet", "--metrics", "--metrics.addr", "127.0.0.1", "--metrics.port", "0", "--log.dir.disable"})
		require.NoError(t, rootCmd.ExecuteContext(t.Context()))
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestManifestWithMetrics$")
	cmd.Env = append(os.Environ(), "DOWNLOADER_TEST_METRICS_DATADIR="+t.TempDir())
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func TestTorrentCleanRemovesSnapshotTorrents(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.New(t.TempDir())
	rootTorrent := filepath.Join(dirs.Snap, "a.torrent")
	domainTorrent := filepath.Join(dirs.SnapDomain, "b.torrent")
	hiddenTorrent := filepath.Join(dirs.SnapDomain, ".c.torrent")
	domainFile := filepath.Join(dirs.SnapDomain, "d.kv")
	for _, path := range []string{rootTorrent, domainTorrent, hiddenTorrent, domainFile} {
		require.NoError(t, os.WriteFile(path, nil, 0o644))
	}

	rootCmd.SetArgs([]string{"torrent_clean", "--datadir", dirs.DataDir, "--log.dir.disable"})
	require.NoError(t, rootCmd.ExecuteContext(t.Context()))
	require.NoFileExists(t, rootTorrent)
	require.NoFileExists(t, domainTorrent)
	require.FileExists(t, hiddenTorrent)
	require.FileExists(t, domainFile)
}

func TestCleanTorrentFilesReturnsWalkError(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	require.ErrorIs(t, cleanTorrentFiles(dirs, log.New()), os.ErrNotExist)
}

func TestDownloaderCommitmentTrieSelection(t *testing.T) {
	clearCommitmentV3Env(t)
	t.Run("root selects legacy trie", func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(true))
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
		require.NoError(t, rootCmd.ParseFlags([]string{"--datadir", dirs.DataDir, "--log.dir.disable"}))
		rootCmd.SetContext(t.Context())
		require.NoError(t, rootCmd.PersistentPreRunE(rootCmd, nil))
		require.False(t, statecfg.ExperimentalCommitmentV3)
	})

	t.Run("torrent clean skips chaindata", func(t *testing.T) {
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), make([]byte, 3*65536), 0o644))
		rootCmd.SetArgs([]string{"torrent_clean", "--datadir", dirs.DataDir, "--log.dir.disable"})
		require.NoError(t, rootCmd.ExecuteContext(t.Context()))
	})
}
