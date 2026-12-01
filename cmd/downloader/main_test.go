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

func TestCommandsRejectRegularFileAtSnapDomain(t *testing.T) {
	clearCommitmentV3Env(t)
	for _, command := range []string{"manifest", "torrent_clean"} {
		t.Run(command, func(t *testing.T) {
			dirs := datadir.Open(t.TempDir())
			require.NoError(t, os.Mkdir(dirs.Snap, 0o755))
			require.NoError(t, os.WriteFile(dirs.SnapDomain, nil, 0o644))
			args := []string{command, "--datadir", dirs.DataDir, "--log.dir.disable"}
			if command == "manifest" {
				args = append(args, "--chain", "mainnet")
			}
			rootCmd.SetArgs(args)
			require.ErrorContains(t, rootCmd.ExecuteContext(t.Context()), filepath.Base(dirs.SnapDomain))
		})
	}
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
