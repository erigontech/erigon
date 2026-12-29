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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/downloader"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/state/statecfg"
	chainspec "github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment"
)

func TestTorrentHashesReturnsErrorOnUnreadableTorrent(t *testing.T) {
	includeAllTorrentPaths(t)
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

func runManifest(t *testing.T, dirs datadir.Dirs) []string {
	t.Helper()
	r, w, err := os.Pipe()
	require.NoError(t, err)
	stdout := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = stdout; r.Close() })
	rootCmd.SetArgs([]string{"manifest", "--datadir", dirs.DataDir, "--chain", "mainnet", "--log.dir.disable"})
	runErr := rootCmd.ExecuteContext(t.Context())
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, runErr)
	return strings.Split(strings.TrimSpace(string(out)), "\n")
}

func TestManifestListsAccessorTorrents(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir()) // leaves snapshots/caplin absent
	require.NoError(t, os.MkdirAll(dirs.SnapAccessors, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapAccessors, "v2.0-accounts.0-16.vi.torrent"), nil, 0o644))

	require.Contains(t, runManifest(t, dirs), "accessor/v2.0-accounts.0-16.vi.torrent")
}

func TestManifestListsCaplinTorrentsOnce(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
	for _, name := range []string{"v1.0-000000-000100-beaconblocks.seg.torrent", "salt-blocks.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapCaplin, name), nil, 0o644))
	}

	files := runManifest(t, dirs)
	require.Contains(t, files, "caplin/v1.0-000000-000100-beaconblocks.seg.torrent")
	require.Contains(t, files, "caplin/salt-blocks.txt")
	require.Len(t, slices.Compact(files), len(files), "manifest lists a file twice")
}

func TestManifestReturnsErrorOnSnapshotsFile(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	require.NoError(t, os.WriteFile(dirs.Snap, nil, 0o644))
	rootCmd.SetArgs([]string{"manifest", "--datadir", dirs.DataDir, "--chain", "mainnet", "--log.dir.disable"})
	require.ErrorContains(t, rootCmd.ExecuteContext(t.Context()), dirs.Snap)
}

func TestDownloaderRefusesChaindataOfTheOtherTrie(t *testing.T) {
	t.Cleanup(statecfg.SetCommitmentV3(true))
	dirs := datadir.New(t.TempDir())
	db := mdbx.New(dbcfg.ChainDB, log.New()).Path(dirs.Chaindata).MustOpen()
	spec, err := chainspec.ChainSpecByName("mainnet")
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := rawdb.WriteCanonicalHash(tx, spec.GenesisHash, 0); err != nil {
			return err
		}
		if err := rawdb.WriteChainConfig(tx, spec.GenesisHash, spec.Config); err != nil {
			return err
		}
		return tx.Put(kv.TblCommitmentVals, append([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe}, commitment.KeyCommitmentState...), []byte{1})
	}))
	db.Close()

	require.NoError(t, checkChainName(t.Context(), dirs, "mainnet", false))
	require.ErrorContains(t, checkChainName(t.Context(), dirs, "mainnet", true), "chaindata "+dirs.Chaindata+" holds legacy commitment state")
}

func TestCommandsWithMetrics(t *testing.T) {
	clearCommitmentV3Env(t)
	if args := os.Getenv("DOWNLOADER_TEST_METRICS_ARGS"); args != "" {
		rootCmd.SetArgs(append(strings.Split(args, "\n"), "--metrics", "--metrics.addr", "127.0.0.1", "--metrics.port", "0", "--log.dir.disable"))
		require.NoError(t, rootCmd.ExecuteContext(t.Context()))
		return
	}

	for _, args := range [][]string{
		{"manifest", "--datadir", datadir.New(t.TempDir()).DataDir, "--chain", "mainnet"},
		{"torrent_hashes", "--datadir", datadir.New(t.TempDir()).DataDir, "--chain", "mainnet"},
		{"manifest_verify", "--chain", "mainnet", "--webseed", "none"},
	} {
		t.Run(args[0], func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCommandsWithMetrics$")
			cmd.Env = append(os.Environ(), "DOWNLOADER_TEST_METRICS_ARGS="+strings.Join(args, "\n"))
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
		})
	}
}

func TestFailedCommandWritesCPUProfile(t *testing.T) {
	clearCommitmentV3Env(t)
	if args := os.Getenv("DOWNLOADER_TEST_PROFILE_ARGS"); args != "" {
		rootCmd.SetArgs(append(strings.Split(args, "\n"), "--log.dir.disable"))
		require.Error(t, rootCmd.ExecuteContext(t.Context()))
		return
	}

	webseed := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(webseed.Close)
	dirs := datadir.Open(t.TempDir())
	require.NoError(t, os.Mkdir(dirs.Snap, 0o755))
	require.NoError(t, os.WriteFile(dirs.SnapIdx, nil, 0o644))
	for _, args := range [][]string{
		{"manifest", "--datadir", dirs.DataDir, "--chain", "mainnet"},
		{"manifest_verify", "--chain", "mainnet", "--webseed", webseed.URL},
	} {
		t.Run(args[0], func(t *testing.T) {
			profile := filepath.Join(t.TempDir(), "cpu.prof")
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestFailedCommandWritesCPUProfile$")
			cmd.Env = append(os.Environ(), "DOWNLOADER_TEST_PROFILE_ARGS="+strings.Join(append(args, "--pprof.cpuprofile", profile), "\n"))
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)
			info, err := os.Stat(profile)
			require.NoError(t, err, "%s", output)
			require.NotZero(t, info.Size(), "%s", output)
		})
	}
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

func TestTorrentCleanRefusesMissingSnapshotsDir(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	rootCmd.SetArgs([]string{"torrent_clean", "--datadir", dirs.DataDir, "--log.dir.disable"})
	err := rootCmd.ExecuteContext(t.Context())
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, err, dirs.Snap)
	require.NoDirExists(t, dirs.Snap)
}

func TestTorrentCleanRefusesSnapshotsFile(t *testing.T) {
	clearCommitmentV3Env(t)
	dirs := datadir.Open(t.TempDir())
	require.NoError(t, os.WriteFile(dirs.Snap, nil, 0o644))
	rootCmd.SetArgs([]string{"torrent_clean", "--datadir", dirs.DataDir, "--log.dir.disable"})
	require.ErrorContains(t, rootCmd.ExecuteContext(t.Context()), dirs.Snap)
}

func TestSubcommandsIgnoreInvalidChaindata(t *testing.T) {
	clearCommitmentV3Env(t)
	for _, args := range [][]string{{"torrent_clean"}, {"manifest", "--chain", "mainnet"}} {
		t.Run(args[0], func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Chaindata, "mdbx.dat"), make([]byte, 3*65536), 0o644))
			rootCmd.SetArgs(append(args, "--datadir", dirs.DataDir, "--log.dir.disable"))
			require.NoError(t, rootCmd.ExecuteContext(t.Context()))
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

	t.Run("subcommand keeps the selected trie", func(t *testing.T) {
		t.Cleanup(statecfg.SetCommitmentV3(true))
		dirs := datadir.New(t.TempDir())
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, "v2.0-commitment.0-1.kv"), nil, 0o644))
		rootCmd.SetArgs([]string{"torrent_clean", "--datadir", dirs.DataDir, "--log.dir.disable"})
		require.NoError(t, rootCmd.ExecuteContext(t.Context()))
		require.True(t, statecfg.ExperimentalCommitmentV3)
	})
}

func runSnapshotCommand(t *testing.T, args ...string) error {
	t.Helper()
	cmd, _, err := rootCmd.Find(args)
	require.NoError(t, err)
	cmd.SetContext(t.Context())
	rootCmd.SetArgs(append(args, "--chain", "mainnet", "--log.dir.disable"))
	return rootCmd.ExecuteContext(t.Context())
}

func TestManifestOmitsRenamedPrivateTorrent(t *testing.T) {
	clearCommitmentV3Env(t)
	const segment = "v1.1-000020-000030-beaconblocks.seg"
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, segment), []byte("local build"), 0o600))
			_, err := downloader.BuildTorrentIfNeed(t.Context(), segment, dirs.Snap, downloader.NewAtomicTorrentFS(dirs.Snap))
			require.NoError(t, err)
			require.NoError(t, os.Rename(filepath.Join(dirs.Snap, segment+".torrent"), filepath.Join(dirs.Snap, "backup.torrent")))
			if marked {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n"), 0o600))
			}

			files := runManifest(t, dirs)

			if marked {
				require.NotContains(t, files, "backup.torrent")
			} else {
				require.Contains(t, files, "backup.torrent")
			}
		})
	}
}

func TestManifestOmitsMarkedBeaconSegment(t *testing.T) {
	clearCommitmentV3Env(t)
	const marker, salt = snaptype.PrivateMarkerName, "salt-blocks.txt"
	private := []string{"v1.1-000020-000030-beaconblocks.seg", "v1.1-000020-000030-beaconblocks.seg.torrent"}
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			for _, name := range append([]string{salt}, private...) {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte("local build"), 0o600))
			}
			if marked {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, marker), []byte("private\n"), 0o600))
			}
			manifest := runManifest(t, dirs)
			require.Contains(t, manifest, salt)
			require.NotContains(t, manifest, marker)
			for _, name := range private {
				if marked {
					require.NotContains(t, manifest, name)
				} else {
					require.Contains(t, manifest, name)
				}
			}
		})
	}
}

func TestTorrentCreateOmitsPrivateBeaconSegment(t *testing.T) {
	clearCommitmentV3Env(t)
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			marker := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)
			segment := filepath.Join(dirs.Snap, "v1.1-000000-000100-beaconblocks.seg")
			salt := filepath.Join(dirs.Snap, "salt-blocks.txt")
			require.NoError(t, os.WriteFile(segment, []byte("local build"), 0o600))
			require.NoError(t, os.WriteFile(salt, []byte("salt"), 0o600))
			if marked {
				require.NoError(t, os.WriteFile(marker, []byte("private\n"), 0o600))
			}
			require.NoError(t, runSnapshotCommand(t, "torrent_create", "--datadir", dirs.DataDir))
			require.FileExists(t, salt+".torrent")
			if marked {
				require.NoFileExists(t, segment+".torrent", "torrent_create made metainfo for a marked beacon segment")
			} else {
				require.FileExists(t, segment+".torrent")
			}
			require.NoFileExists(t, marker+".torrent", "torrent_create made metainfo for the marker")
		})
	}
}

const privateHashesSegment = "v1.1-000000-000100-beaconblocks.seg"

func privateHashesDir(t *testing.T, marker string, withTorrents bool) string {
	t.Helper()
	clearCommitmentV3Env(t)
	snapDir := torrentHashesDir(t)
	t.Cleanup(func() { forceRebuild = false })
	for _, name := range []string{privateHashesSegment, "salt-blocks.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(snapDir, name), []byte("local build"), 0o600))
		if withTorrents {
			_, err := downloader.BuildTorrentIfNeed(t.Context(), name, snapDir, downloader.NewAtomicTorrentFS(snapDir))
			require.NoError(t, err)
		}
	}
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, snaptype.PrivateMarkerName), []byte(marker), 0o600))
	return snapDir
}

func TestTorrentHashesOmitsPrivateBeaconTorrent(t *testing.T) {
	for _, rebuild := range []bool{false, true} {
		t.Run(fmt.Sprintf("rebuild=%t", rebuild), func(t *testing.T) {
			privateHashesDir(t, "private\n", !rebuild)
			forceRebuild = rebuild
			hashes, err := runTorrentHashes(t)
			require.NoError(t, err)
			require.Len(t, hashes, 1)
			require.Contains(t, hashes, "salt-blocks.txt")
		})
	}
}

func TestTorrentHashesDropsPrivateEntryFromTarget(t *testing.T) {
	const public = "idx/v1.0-accounts.0-64.ef"
	for _, tc := range []struct {
		name           string
		target         []string
		publicTorrents bool
		remaining      string
	}{
		{"public entry replaced", []string{privateHashesSegment, public}, true, "salt-blocks.txt"},
		{"only a private entry", []string{privateHashesSegment}, true, "salt-blocks.txt"},
		{"public entry kept without public torrents", []string{privateHashesSegment, public}, false, public},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapDir := privateHashesDir(t, "private\n", true)
			if !tc.publicTorrents {
				require.NoError(t, dir.RemoveFile(filepath.Join(snapDir, "salt-blocks.txt.torrent")))
			}
			old := map[string]string{}
			for _, key := range tc.target {
				old[key] = strings.Repeat("a", 40)
			}
			content, err := toml.Marshal(old)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(targetFile, content, 0o600))
			hashes, err := runTorrentHashes(t)
			require.NoError(t, err)
			require.Len(t, hashes, 1)
			require.Contains(t, hashes, tc.remaining)
		})
	}
}

func TestTorrentHashesRebuildKeepsTorrentsOnBadPrivateMarker(t *testing.T) {
	snapDir := privateHashesDir(t, "not the marker line", true)
	forceRebuild = true
	_, err := runTorrentHashes(t)
	require.ErrorContains(t, err, filepath.Join(snapDir, snaptype.PrivateMarkerName))
	for _, name := range []string{privateHashesSegment, "salt-blocks.txt"} {
		assert.FileExists(t, filepath.Join(snapDir, name+".torrent"))
	}
}

func TestSnapshotCommandsRefuseBadPrivateMarker(t *testing.T) {
	clearCommitmentV3Env(t)
	includeAllTorrentPaths(t)
	t.Cleanup(func() { forceRebuild = false })
	for _, command := range [][]string{{"torrent_create"}, {"manifest"}, {"torrent_hashes", "--rebuild"}, {"torrent_hashes", "--rebuild=false"}} {
		t.Run(strings.Join(command, " "), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			marker := filepath.Join(dirs.Snap, snaptype.PrivateMarkerName)
			require.NoError(t, os.WriteFile(marker, []byte("not the marker line"), 0o600))
			require.ErrorContains(t, runSnapshotCommand(t, append(command, "--datadir", dirs.DataDir)...), marker)
		})
	}
}
