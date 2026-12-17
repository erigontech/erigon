package downloader

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

func TestManualVerificationThroughLinkedSnapshotDir(t *testing.T) {
	good := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	corrupt := bytes.Repeat([]byte{0xce}, len(good))
	torrentBytes := buildAccountsTorrent(t, t.TempDir(), good)
	for _, linked := range []bool{false, true} {
		t.Run(fmt.Sprintf("linked=%v", linked), func(t *testing.T) {
			test := newDownloaderTest(t, func(cfg *downloadercfg.Cfg) { cfg.ManualDataVerification = true })
			domain := test.dirs.SnapDomain
			if linked {
				domain = symlinkSnapDomain(t, test.dirs)
			}
			require.NoError(t, os.WriteFile(filepath.Join(domain, accountsFile+".torrent"), torrentBytes, 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(domain, accountsFile), corrupt, 0o644))
			incomplete, err := test.downloader.AddTorrentsFromDisk(t.Context())
			require.NoError(t, err)
			require.Zero(t, incomplete)
			require.Contains(t, test.downloader.torrentsByName, accountsName)
			require.ErrorContains(t, test.downloader.VerifyData(t.Context(), nil, true), "hash mismatch at piece 0")
			require.ErrorContains(t, test.downloader.VerifyData(t.Context(), nil, false), "torrent not complete")
		})
	}
}

func TestAddTorrentsFromDiskStopsAtLinkCycles(t *testing.T) {
	test := newDownloaderTest(t)
	outside := symlinkSnapDomain(t, test.dirs)
	buildAccountsTorrent(t, test.dirs.Snap, bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1))
	require.NoError(t, os.Symlink(outside, filepath.Join(outside, "loop")))
	require.NoError(t, os.Symlink(test.dirs.Snap, filepath.Join(outside, "up")))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := test.downloader.AddTorrentsFromDisk(ctx)
	require.NoError(t, err)
	require.Equal(t, []snapshotName{accountsName}, slices.Collect(maps.Keys(test.downloader.torrentsByName)))
	require.Len(t, test.downloader.torrentClient.Torrents(), 1)
	tor := test.downloader.torrentsByName[accountsName]
	require.NotNil(t, tor.Info())
	require.True(t, tor.Complete().Bool())
}

func TestAddTorrentsFromDiskPrefersRealDirOverAlias(t *testing.T) {
	const historyName = "history/v1.1-accounts.0-32.v"
	data := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, test *downloaderTest)
		want  []snapshotName
	}{
		{"alias sorts before the real dir", func(t *testing.T, test *downloaderTest) {
			require.NoError(t, os.Symlink(test.dirs.SnapDomain, filepath.Join(test.dirs.Snap, "aaa")))
		}, []snapshotName{accountsName}},
		{"link in a linked dir to a later sibling", func(t *testing.T, test *downloaderTest) {
			outside := symlinkSnapDomain(t, test.dirs)
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, historyName), data, 0o644))
			_, err := BuildTorrentIfNeed(t.Context(), historyName, test.dirs.Snap, NewAtomicTorrentFS(test.dirs.Snap))
			require.NoError(t, err)
			require.NoError(t, os.Symlink(test.dirs.SnapHistory, filepath.Join(outside, "zz")))
		}, []snapshotName{accountsName, historyName}},
		{"two links to one dir, alias sorts first", func(t *testing.T, test *downloaderTest) {
			outside := symlinkSnapDomain(t, test.dirs)
			require.NoError(t, os.Symlink(outside, filepath.Join(test.dirs.Snap, "aaa")))
		}, []snapshotName{accountsName}},
		{"link to the parent of a linked dir", func(t *testing.T, test *downloaderTest) {
			parent := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(parent, "domain"), 0o755))
			require.NoError(t, dir.RemoveAll(test.dirs.SnapDomain))
			require.NoError(t, os.Symlink(filepath.Join(parent, "domain"), test.dirs.SnapDomain))
			require.NoError(t, os.Symlink(parent, filepath.Join(test.dirs.Snap, "backup")))
		}, []snapshotName{accountsName}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			tc.setup(t, test)
			buildAccountsTorrent(t, test.dirs.Snap, data)
			_, err := test.downloader.AddTorrentsFromDisk(t.Context())
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, slices.Collect(maps.Keys(test.downloader.torrentsByName)))
			require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), accountsName))
		})
	}
}

func TestAddTorrentsFromDiskReportsDanglingLinkedDir(t *testing.T) {
	for _, manual := range []bool{false, true} {
		t.Run(fmt.Sprintf("manual=%v", manual), func(t *testing.T) {
			test := newDownloaderTest(t, func(cfg *downloadercfg.Cfg) { cfg.ManualDataVerification = manual })
			require.NoError(t, dir.RemoveAll(test.dirs.SnapDomain))
			require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), test.dirs.SnapDomain))
			_, err := test.downloader.AddTorrentsFromDisk(t.Context())
			if !manual {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errRefusedSnapshotPath)
			require.ErrorContains(t, err, `snapshot path "domain"`)
		})
	}
}

func TestAddTorrentsFromDiskReportsUnlistableLinkedDir(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires directory permissions")
	}
	for _, manual := range []bool{false, true} {
		t.Run(fmt.Sprintf("manual=%v", manual), func(t *testing.T) {
			test := newDownloaderTest(t, func(cfg *downloadercfg.Cfg) { cfg.ManualDataVerification = manual })
			outside := symlinkSnapDomain(t, test.dirs)
			t.Cleanup(func() { _ = os.Chmod(outside, 0o755) })
			require.NoError(t, os.Chmod(outside, 0o311))
			_, err := test.downloader.AddTorrentsFromDisk(t.Context())
			if !manual {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, errRefusedSnapshotPath)
			require.ErrorContains(t, err, `snapshot path "domain"`)
		})
	}
}

func TestAddTorrentsFromDiskCleansMetainfoName(t *testing.T) {
	data := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	test := newDownloaderTest(t)
	torrentBytes := buildAccountsTorrent(t, test.dirs.Snap, data)
	mi, err := metainfo.Load(bytes.NewReader(torrentBytes))
	require.NoError(t, err)
	info, err := mi.UnmarshalInfo()
	require.NoError(t, err)
	info.Name = "./" + accountsName
	mi.InfoBytes, err = bencode.Marshal(&info)
	require.NoError(t, err)
	var updatedTorrent bytes.Buffer
	require.NoError(t, mi.Write(&updatedTorrent))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, accountsName+".torrent"), updatedTorrent.Bytes(), 0o644))
	_, err = test.downloader.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.Contains(t, test.downloader.torrentsByName, accountsName)
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), accountsName))
}

func TestAddTorrentsFromDiskKeepsBackupSidecarOffTheLiveName(t *testing.T) {
	const size = 3*downloadercfg.DefaultPieceSize + 1
	const backupName = "backup/domains/" + accountsFile
	test := newDownloaderTest(t)
	stale := bytes.Repeat([]byte{0xce}, size)
	staleTorrent := buildAccountsTorrent(t, t.TempDir(), stale)
	liveMi, err := metainfo.Load(bytes.NewReader(buildAccountsTorrent(t, test.dirs.Snap, bytes.Repeat([]byte{0xcd}, size))))
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(test.dirs.Snap, "backup", "domains"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, backupName), stale, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, backupName+".torrent"), staleTorrent, 0o644))
	_, err = test.downloader.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []snapshotName{accountsName, backupName}, slices.Collect(maps.Keys(test.downloader.torrentsByName)))
	require.Equal(t, liveMi.HashInfoBytes(), test.downloader.torrentsByName[accountsName].InfoHash())
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), accountsName))
}
