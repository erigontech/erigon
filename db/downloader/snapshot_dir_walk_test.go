package downloader

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

func TestManualVerificationThroughLinkedSnapshotDir(t *testing.T) {
	good := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	corrupt := bytes.Repeat([]byte{0xce}, len(good))
	torrentBytes := buildAccountsTorrent(t, t.TempDir(), good)
	for _, linked := range []bool{false, true} {
		for _, failFast := range []bool{false, true} {
			t.Run(fmt.Sprintf("linked=%v failFast=%v", linked, failFast), func(t *testing.T) {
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
				err = test.downloader.VerifyData(t.Context(), nil, failFast)
				if failFast {
					require.ErrorContains(t, err, "hash mismatch at piece 0")
				} else {
					require.ErrorContains(t, err, "torrent not complete")
				}
			})
		}
	}
}

func TestAddTorrentsFromDiskThroughLinkedSnapshotDir(t *testing.T) {
	test := newDownloaderTest(t)
	symlinkSnapDomain(t, test.dirs)
	buildAccountsTorrent(t, test.dirs.Snap, bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1))
	_, err := test.downloader.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.Equal(t, []snapshotName{accountsName}, slices.Collect(maps.Keys(test.downloader.torrentsByName)))
	tor := test.downloader.torrentsByName[accountsName]
	require.NotNil(t, tor.Info())
	require.True(t, tor.Complete().Bool())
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
}
