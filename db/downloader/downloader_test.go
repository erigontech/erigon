// Copyright 2024 The Erigon Authors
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

package downloader

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/snaptype2"
	"github.com/erigontech/erigon/db/state"
	storagesnapshot "github.com/erigontech/erigon/node/components/storage/snapshot"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/node/gointerfaces"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

func TestConcurrentDownload(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	const conc = 2
	waits := make(chan func(ctx context.Context) error, conc)
	g, ctx := errgroup.WithContext(t.Context())
	for range conc {
		g.Go(func() error {
			wait, err := test.downloader.testStartSingleDownload(ctx, snaptype.Hex2InfoHash("aa"), "a.seg")
			if err != nil {
				return err
			}
			waits <- wait
			return nil
		})
	}
	require.NoError(g.Wait())
	close(waits)
	test.downloader.Close()
	for w := range waits {
		// Make sure we don't get stuck. The torrents shouldn't exist, and the Downloader is closed.
		_ = w(t.Context())
	}
}

// TestAllActiveSnapshotsConcurrentWithWrites pins that allActiveSnapshots may run concurrently
// with torrentsByName mutations; it data-races under -race unless the map read holds d.lock.
func TestAllActiveSnapshotsConcurrentWithWrites(t *testing.T) {
	test := newDownloaderTest(t)
	d := test.downloader
	ctx := t.Context()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				d.allActiveSnapshots()
			}
		}
	})
	// Stop the reader on every exit path, including a require failure (Goexit).
	defer func() {
		close(stop)
		wg.Wait()
	}()

	for i := range 64 {
		name := fmt.Sprintf("v1-%06d-%06d-headers.seg", i, i+1)
		ih := snaptype.Hex2InfoHash(fmt.Sprintf("%040x", i+1))
		require.NoError(t, d.testStartSingleDownloadNoWait(ctx, ih, name))
	}
}

// TestAddNewSeedableFileConcurrentWithAllActiveSnapshots pins that AddNewSeedableFile's
// torrentsByName mutation holds d.lock, so it does not race allActiveSnapshots' iteration.
// Without the lock the map write and the RLock'd read report a data race under -race — an
// RLock cannot exclude a writer that holds no lock.
//
// Fail-fast deadline: without the fix that removed AddNewSeedableFile's outer d.lock.Lock,
// each AddNewSeedableFile call self-deadlocks because addCompleteTorrent tries to reacquire
// a non-reentrant sync.Mutex. Hanging tests are invisible to CI up to the package timeout;
// a per-test deadline surfaces the regression as a clear failure.
func TestAddNewSeedableFileConcurrentWithAllActiveSnapshots(t *testing.T) {
	deadline := time.AfterFunc(10*time.Second, func() {
		panic("TestAddNewSeedableFileConcurrentWithAllActiveSnapshots deadlocked — likely a recursive-lock regression in AddNewSeedableFile/addCompleteTorrent")
	})
	defer deadline.Stop()

	test := newDownloaderTest(t)
	d := test.downloader
	ctx := t.Context()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				d.allActiveSnapshots()
			}
		}
	})
	defer func() {
		close(stop)
		wg.Wait()
	}()

	for i := range 64 {
		name := fmt.Sprintf("v1-%06d-%06d-headers.seg", i, i+1)
		require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), nil, 0o644))
		require.NoError(t, d.AddNewSeedableFile(ctx, name))
	}
}

// AddNewSeedableFile must accept a registered Caplin state snapshot by name.
func TestAddNewSeedableFileCaplinStateType(t *testing.T) {
	test := newDownloaderTest(t)
	name := filepath.Join("caplin", "v1.1-000000-007150-NextSyncCommittee.seg")
	require.NoError(t, os.MkdirAll(filepath.Join(test.dirs.Snap, "caplin"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), nil, 0o644))
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), name))
}

func TestCaplinStateDumpReplacesARegisteredTorrentWithoutAnOpenSegment(t *testing.T) {
	for _, source := range []string{"empty segment on disk", "cancelled download"} {
		t.Run(source, func(t *testing.T) {
			ctx := t.Context()
			test := newDownloaderTest(t)
			d, dirs := test.downloader, test.dirs
			server, err := NewGrpcServer(d)
			require.NoError(t, err)
			client := NewRpcClient(DirectGrpcServerClient(server), dirs.Snap)
			f := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, 10_000)
			name := "caplin/" + f.Name()
			if source == "empty segment on disk" {
				require.NoError(t, os.WriteFile(f.Path, nil, 0o644))
				_, err := BuildTorrentIfNeed(ctx, name, dirs.Snap, d.torrentFS)
				require.NoError(t, err)
				_, err = d.AddTorrentsFromDisk(ctx)
				require.NoError(t, err)
			} else {
				require.NoError(t, d.testStartSingleDownloadNoWait(ctx, snaptype.Hex2InfoHash("aa"), name))
				require.NoFileExists(t, f.Path+".torrent")
			}
			require.Contains(t, d.torrentsByName, name)
			old := d.torrentsByName[name].InfoHash()
			types := snapshotsync.SnapshotTypes{KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
				kv.BlockRoot: func(uint64) ([]byte, []byte, error) { return nil, make([]byte, 32), nil },
			}}
			s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
			t.Cleanup(s.Close)
			require.NoError(t, s.OpenFolder())
			require.NoError(t, s.DumpCaplinStateWithDelete(ctx, 10_000, 10_000, 0, dirs, 1, log.LvlDebug, log.New(), client.Delete))
			require.NoError(t, s.OpenFolder())
			files := s.SegFileNames(0, 10_000)
			require.Equal(t, []string{f.Path}, files)
			require.NoError(t, client.Seed(ctx, files))
			require.NotEqual(t, old, d.torrentsByName[name].InfoHash())
		})
	}
}

func TestCaplinStateReplacesASeededSegmentThatDisappeared(t *testing.T) {
	for _, op := range []string{"dump", "merge"} {
		t.Run(op, func(t *testing.T) {
			ctx := t.Context()
			test := newDownloaderTest(t)
			d, dirs := test.downloader, test.dirs
			server, err := NewGrpcServer(d)
			require.NoError(t, err)
			client := NewRpcClient(DirectGrpcServerClient(server), dirs.Snap)
			root := make([]byte, 32)
			types := snapshotsync.SnapshotTypes{KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
				kv.BlockRoot: func(uint64) ([]byte, []byte, error) { return nil, root, nil },
			}}
			s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
			t.Cleanup(s.Close)
			dump := func(to, step uint64) {
				t.Helper()
				require.NoError(t, s.DumpCaplinStateWithDelete(ctx, to, step, 0, dirs, 1, log.LvlDebug, log.New(), client.Delete))
				require.NoError(t, s.OpenFolder())
			}
			width := uint64(10_000)
			if op == "merge" {
				width = 100_000
			}
			f := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 0, width)
			name := "caplin/" + f.Name()
			dump(width, width)
			require.NoError(t, client.Seed(ctx, []string{f.Path}))
			require.NoError(t, s.OpenList(nil, false))
			require.NoError(t, dir.RemoveFile(f.Path))
			require.FileExists(t, f.Path+".torrent")
			require.Contains(t, d.torrentsByName, name)
			old := d.torrentsByName[name].InfoHash()

			root[0] = 1
			if op == "merge" {
				dump(width, 50_000)
				require.NoError(t, s.MergeCaplinState(ctx, func(paths []string) error {
					return client.Seed(ctx, paths)
				}, client.Delete))
			} else {
				dump(20_000, 10_000)
				next := snaptype.BlockRoot.FileInfo(dirs.SnapCaplin, 10_000, 20_000)
				files := s.SegFileNames(0, 20_000)
				require.Equal(t, []string{f.Path, next.Path}, files)
				assert.NoError(t, client.Seed(ctx, files))
				require.Contains(t, d.torrentsByName, "caplin/"+next.Name())
			}
			require.Contains(t, d.torrentsByName, name)
			require.NotEqual(t, old, d.torrentsByName[name].InfoHash())
		})
	}
}

const (
	accountsFile = "v1.1-accounts.0-32.kv"
	accountsName = "domain/" + accountsFile
)

func symlinkSnapDomain(t *testing.T, dirs datadir.Dirs) (outside string) {
	outside = t.TempDir()
	require.NoError(t, dir.RemoveAll(dirs.SnapDomain))
	require.NoError(t, os.Symlink(outside, dirs.SnapDomain))
	return
}

func buildAccountsTorrent(t *testing.T, dir string, data []byte) []byte {
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "domain"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, accountsName), data, 0o644))
	_, err := BuildTorrentIfNeed(t.Context(), accountsName, dir, NewAtomicTorrentFS(dir))
	require.NoError(t, err)
	b, err := os.ReadFile(filepath.Join(dir, accountsName+".torrent"))
	require.NoError(t, err)
	return b
}

func TestAddNewSeedableFileThroughSymlinkedDir(t *testing.T) {
	test := newDownloaderTest(t)
	data := bytes.Repeat([]byte{0xab}, 3*downloadercfg.DefaultPieceSize+1)
	outside := symlinkSnapDomain(t, test.dirs)
	require.NoError(t, os.WriteFile(filepath.Join(outside, accountsFile), data, 0o644))

	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), accountsName))
	tt, ok := test.downloader.torrentsByName[accountsName]
	require.True(t, ok)
	require.True(t, tt.Complete().Bool())
	require.Equal(t, int64(len(data)), tt.BytesCompleted())
}

func TestAddNewSeedableFileRefusesNonRegularSnapshotPaths(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, domain string)
	}{
		{"file symlink", func(t *testing.T, domain string) {
			target := filepath.Join(t.TempDir(), accountsFile)
			require.NoError(t, os.WriteFile(target, []byte("data"), 0o644))
			require.NoError(t, os.Symlink(target, filepath.Join(domain, accountsFile)))
		}},
		{"directory at part path", func(t *testing.T, domain string) {
			require.NoError(t, os.WriteFile(filepath.Join(domain, accountsFile), []byte("data"), 0o644))
			require.NoError(t, os.Mkdir(filepath.Join(domain, accountsFile+".part"), 0o755))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			tc.setup(t, test.dirs.SnapDomain)
			err := test.downloader.AddNewSeedableFile(t.Context(), accountsName)
			require.ErrorContains(t, err, "not a regular file")
			require.NoFileExists(t, filepath.Join(test.dirs.SnapDomain, accountsFile+".torrent"))
			_, registered := test.downloader.torrentsByName[accountsName]
			require.False(t, registered)
		})
	}
}

func TestAddNewSeedableFileSeedsFileRefusedFromDisk(t *testing.T) {
	data := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	src := t.TempDir()
	mi := buildAccountsTorrent(t, src, data)

	test := newDownloaderTest(t)
	local := filepath.Join(test.dirs.SnapDomain, accountsFile)
	require.NoError(t, os.WriteFile(local+".torrent", mi, 0o644))
	require.NoError(t, os.Symlink(filepath.Join(src, accountsName), local))
	_, err := test.downloader.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.NoError(t, dir.RemoveFile(local))
	require.NoError(t, os.WriteFile(local, data, 0o644))
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), accountsName))
	tor := test.downloader.torrentsByName[accountsName]
	require.True(t, tor.Complete().Bool())
	require.NotEmpty(t, tor.Metainfo().AnnounceList)
}

func TestSnapshotStorageChecksTheStoragePath(t *testing.T) {
	inDomain := metainfo.FileInfo{Length: 1, Path: []string{"domain", accountsFile}}
	regularSnapshot := func(t *testing.T, dirs datadir.Dirs) {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapDomain, accountsFile), []byte("x"), 0o644))
	}
	for _, tc := range []struct {
		name    string
		info    metainfo.Info
		setup   func(t *testing.T, dirs datadir.Dirs)
		wantErr bool
	}{
		{"regular file at parent", metainfo.Info{Name: accountsName, Length: 1}, func(t *testing.T, dirs datadir.Dirs) {
			require.NoError(t, dir.RemoveAll(dirs.SnapDomain))
			require.NoError(t, os.WriteFile(dirs.SnapDomain, []byte("data"), 0o644))
		}, true},
		{"no name", metainfo.Info{Name: metainfo.NoName, Files: []metainfo.FileInfo{inDomain}}, func(t *testing.T, dirs datadir.Dirs) {
			require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "x"), filepath.Join(dirs.SnapDomain, accountsFile)))
		}, true},
		{"no name single file", metainfo.Info{Name: metainfo.NoName, Length: 1}, func(*testing.T, datadir.Dirs) {}, true},
		{"dangling dir symlink", metainfo.Info{Name: accountsName, Length: 1}, func(t *testing.T, dirs datadir.Dirs) {
			require.NoError(t, dir.RemoveAll(dirs.SnapDomain))
			require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "dangling"), dirs.SnapDomain))
		}, true},
		{"regular snapshot", metainfo.Info{Name: accountsName, Length: 1}, regularSnapshot, false},
		{"dot name", metainfo.Info{Name: ".", Files: []metainfo.FileInfo{inDomain}}, regularSnapshot, false},
		{"rooted name", metainfo.Info{Name: "/../" + accountsName, Length: 1}, func(t *testing.T, dirs datadir.Dirs) {
			regularSnapshot(t, dirs)
			require.NoError(t, os.WriteFile(filepath.Join(dirs.DataDir, "domain"), []byte("data"), 0o644))
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			tc.setup(t, test.dirs)
			info := tc.info
			info.PieceLength = downloadercfg.DefaultPieceSize
			info.Pieces = make([]byte, metainfo.HashSize)
			impl, err := test.downloader.torrentStorage.OpenTorrent(t.Context(), &info, metainfo.Hash{1})
			if err == nil && impl.Close != nil {
				require.NoError(t, impl.Close())
			}
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestCheckSnapshotFilePathRefusesRegularFileRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "snapshots")
	require.NoError(t, os.WriteFile(root, []byte("data"), 0o644))
	require.Error(t, checkSnapshotFilePath(root, filepath.Join(root, "v1.1-000000-000500-headers.seg")))
}

func TestDownloadSnapshotsResumesThroughSymlinkedDir(t *testing.T) {
	data := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	src := t.TempDir()
	mi, err := metainfo.Load(bytes.NewReader(buildAccountsTorrent(t, src, data)))
	require.NoError(t, err)
	webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
	t.Cleanup(webseed.Close)

	test := newDownloaderTest(t)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}
	outside := symlinkSnapDomain(t, test.dirs)
	require.NoError(t, os.WriteFile(filepath.Join(outside, accountsFile+".part"), data[:len(data)/2], 0o644))

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	require.NoError(t, test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: accountsName, InfoHash: mi.HashInfoBytes()}}, "test"))
	got, err := os.ReadFile(filepath.Join(outside, accountsFile))
	require.NoError(t, err)
	require.True(t, bytes.Equal(data, got))
	require.NoFileExists(t, filepath.Join(outside, accountsFile+".part"))
}

func TestDownloadSnapshotsRefusesNonRegularSnapshotPaths(t *testing.T) {
	const size = 3*downloadercfg.DefaultPieceSize + 1
	src := t.TempDir()
	torrentBytes := buildAccountsTorrent(t, src, bytes.Repeat([]byte{0xcd}, size))
	otherTorrentBytes := buildAccountsTorrent(t, t.TempDir(), bytes.Repeat([]byte{0xce}, size))
	mi, err := metainfo.Load(bytes.NewReader(torrentBytes))
	require.NoError(t, err)
	webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
	t.Cleanup(webseed.Close)
	fileSymlink := func(t *testing.T, domain string) {
		require.NoError(t, os.Symlink(filepath.Join(src, accountsName), filepath.Join(domain, accountsFile)))
	}
	for _, tc := range []struct {
		name     string
		setup    func(t *testing.T, domain string)
		torrent  []byte
		fromDisk bool
		retry    bool
	}{
		{"file symlink", fileSymlink, torrentBytes, false, true},
		{"file symlink added from disk", fileSymlink, torrentBytes, true, true},
		{"file symlink added from disk with another infohash", fileSymlink, otherTorrentBytes, true, false},
		{"directory at part path", func(t *testing.T, domain string) {
			require.NoError(t, os.Mkdir(filepath.Join(domain, accountsFile+".part"), 0o755))
		}, torrentBytes, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.SnapDomain, accountsFile+".torrent"), tc.torrent, 0o644))
			tc.setup(t, test.dirs.SnapDomain)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if tc.fromDisk {
				_, err := test.downloader.AddTorrentsFromDisk(ctx)
				require.NoError(t, err)
				_, registered := test.downloader.torrentsByName[accountsName]
				require.False(t, registered)
			}
			err := test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: accountsName, InfoHash: mi.HashInfoBytes()}}, "test")
			require.ErrorContains(t, err, "not a regular file")
			_, registered := test.downloader.torrentsByName[accountsName]
			require.False(t, registered)
			if tc.retry {
				data, err := os.ReadFile(filepath.Join(src, accountsName))
				require.NoError(t, err)
				require.NoError(t, dir.RemoveFile(filepath.Join(test.dirs.SnapDomain, accountsFile)))
				require.NoError(t, os.WriteFile(filepath.Join(test.dirs.SnapDomain, accountsFile), data, 0o644))
				require.NoError(t, test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: accountsName, InfoHash: mi.HashInfoBytes()}}, "test"))
			}
		})
	}
}

func TestAddPreverifiedSnapshotRefusesRegisteredTorrentWithoutInfo(t *testing.T) {
	for _, tc := range []struct {
		name     string
		infoHash metainfo.Hash
	}{
		{"same infohash", snaptype.Hex2InfoHash("aa")},
		{"another infohash", snaptype.Hex2InfoHash("bb")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			_, _, _, _, err := test.downloader.addPreverifiedSnapshotForDownload(snaptype.Hex2InfoHash("aa"), accountsName)
			require.NoError(t, err)
			target := filepath.Join(t.TempDir(), accountsFile)
			require.NoError(t, os.WriteFile(target, []byte("linked"), 0o644))
			require.NoError(t, os.Symlink(target, filepath.Join(test.dirs.SnapDomain, accountsFile)))
			snapshotTorrent, _, _, _, err := test.downloader.addPreverifiedSnapshotForDownload(tc.infoHash, accountsName)
			require.ErrorContains(t, err, "not a regular file")
			require.False(t, snapshotTorrent.Ok)
		})
	}
}

func TestDownloadSnapshotsRefusesBeforeInvalidatingData(t *testing.T) {
	target := filepath.Join(t.TempDir(), accountsFile)
	require.NoError(t, os.WriteFile(target, []byte("linked"), 0o644))
	for _, tc := range []struct {
		name         string
		link, linked string
	}{
		{"file symlink over partial data", accountsFile, accountsFile + ".part"},
		{"part symlink", accountsFile + ".part", accountsFile},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			regular := filepath.Join(test.dirs.SnapDomain, tc.linked)
			require.NoError(t, os.WriteFile(regular, []byte("partial"), 0o644))
			require.NoError(t, os.Symlink(target, filepath.Join(test.dirs.SnapDomain, tc.link)))
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			err := test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: accountsName, InfoHash: snaptype.Hex2InfoHash("aa")}}, "test")
			require.ErrorContains(t, err, "not a regular file")
			fi, err := os.Lstat(regular)
			require.NoError(t, err)
			require.True(t, fi.Mode().IsRegular())
			got, err := os.ReadFile(regular)
			require.NoError(t, err)
			require.Equal(t, "partial", string(got))
		})
	}
}

func TestManualVerificationReportsRefusedSnapshotPaths(t *testing.T) {
	data := bytes.Repeat([]byte{0xcd}, 3*downloadercfg.DefaultPieceSize+1)
	src := t.TempDir()
	torrentBytes := buildAccountsTorrent(t, src, data)
	fileSymlink := func(t *testing.T, test *downloaderTest) {
		require.NoError(t, os.Symlink(filepath.Join(src, accountsName), filepath.Join(test.dirs.SnapDomain, accountsFile)))
	}
	for _, tc := range []struct {
		name    string
		refused string
		setup   func(t *testing.T, test *downloaderTest)
	}{
		{"file symlink", accountsFile, fileSymlink},
		{"part symlink", accountsFile + ".part", func(t *testing.T, test *downloaderTest) {
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.SnapDomain, accountsFile), data, 0o644))
			require.NoError(t, os.Symlink(filepath.Join(src, accountsName), filepath.Join(test.dirs.SnapDomain, accountsFile+".part")))
		}},
		{"mixed batch", accountsFile, func(t *testing.T, test *downloaderTest) {
			const valid = "domain/v1.1-storage.0-32.kv"
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, valid), data, 0o644))
			_, err := BuildTorrentIfNeed(t.Context(), valid, test.dirs.Snap, test.downloader.torrentFS)
			require.NoError(t, err)
			fileSymlink(t, test)
		}},
	} {
		for _, failFast := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s failFast=%v", tc.name, failFast), func(t *testing.T) {
				test := newDownloaderTest(t, func(cfg *downloadercfg.Cfg) { cfg.ManualDataVerification = true })
				require.NoError(t, os.WriteFile(filepath.Join(test.dirs.SnapDomain, accountsFile+".torrent"), torrentBytes, 0o644))
				tc.setup(t, test)
				incomplete, err := test.downloader.AddTorrentsFromDisk(t.Context())
				if err == nil {
					require.Zero(t, incomplete)
					err = test.downloader.VerifyData(t.Context(), nil, failFast)
				}
				require.Error(t, err)
				require.ErrorContains(t, err, fmt.Sprintf("%q", filepath.Join(test.dirs.SnapDomain, tc.refused)))
			})
		}
	}
}

func TestChangeInfoHashOfSameFile(t *testing.T) {
	ctx := t.Context()
	require := require.New(t)
	test := newDownloaderTest(t)
	err := test.downloader.testStartSingleDownloadNoWait(ctx, snaptype.Hex2InfoHash("aa"), "a.seg")
	require.NoError(err)
	tt, ok := test.downloader.torrentClient.Torrent(snaptype.Hex2InfoHash("aa"))
	require.True(ok)
	require.Equal("a.seg", tt.Name())

	// adding same file twice is ok
	err = test.downloader.testStartSingleDownloadNoWait(ctx, snaptype.Hex2InfoHash("aa"), "a.seg")
	require.NoError(err)

	// adding same file with another infoHash - is ok, must be skipped
	// use-cases:
	//	- release of re-compressed version of same file,
	//	- ErigonV1.24 produced file X, then ErigonV1.25 released with new compression algorithm and produced X with anouther infoHash.
	//		ErigonV1.24 node must keep using existing file instead of downloading new one.
	err = test.downloader.testStartSingleDownloadNoWait(ctx, snaptype.Hex2InfoHash("bb"), "a.seg")
	// I'm not sure if this is a good idea.
	// require.Error(err)
	_ = err
	tt, ok = test.downloader.torrentClient.Torrent(snaptype.Hex2InfoHash("aa"))
	require.True(ok)
	require.Equal("a.seg", tt.Name())
}

func TestNoEscape(t *testing.T) {
	dirs := datadir.New(t.TempDir())
	ctx := t.Context()

	tf := NewAtomicTorrentFS(dirs.Snap)
	// allow adding files only if they are inside snapshots dir
	_, err := BuildTorrentIfNeed(ctx, "a.seg", dirs.Snap, tf)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	_, err = BuildTorrentIfNeed(ctx, "b/a.seg", dirs.Snap, tf)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	_, err = BuildTorrentIfNeed(ctx, filepath.Join(dirs.Snap, "a.seg"), dirs.Snap, tf)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	_, err = BuildTorrentIfNeed(ctx, filepath.Join(dirs.Snap, "b", "a.seg"), dirs.Snap, tf)
	assert.ErrorIs(t, err, fs.ErrNotExist)

	// reject escaping snapshots dir
	_, err = BuildTorrentIfNeed(ctx, filepath.Join(dirs.Chaindata, "b", "a.seg"), dirs.Snap, tf)
	assert.NotErrorIs(t, err, fs.ErrNotExist)
	_, err = BuildTorrentIfNeed(ctx, "./../a.seg", dirs.Snap, tf)
	assert.NotErrorIs(t, err, fs.ErrNotExist)
}

func TestVerifyDataNoTorrents(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	err := test.downloader.VerifyData(test.downloader.ctx, nil, false)
	require.NoError(err)
}

func TestVerifyData(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Skip on Windows due to file locking issues")
	}
	require := require.New(t)
	test := newDownloaderTest(t)
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, "a"), nil, 0o644))
	err := test.downloader.AddNewSeedableFile(t.Context(), "a")
	require.NoError(err)
	err = test.downloader.VerifyData(test.downloader.ctx, nil, false)
	require.NoError(err)
}

func TestVerifyDataDownloaderClosed(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	test.downloader.Close()
	err := test.downloader.VerifyData(test.downloader.ctx, nil, false)
	require.NoError(err)
}

func TestAddDel(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	ctx := t.Context()

	// In the following tests we use combinations of f1Abs, f1, f2, and f1BadAbs. Absolute file
	// paths are allowed to calls to RpcClient if they're local to the SnapDir, it does the required
	// conversion. This is the behaviour consumers will see.

	f1Abs := filepath.Join(test.dirs.Snap, "a.seg")      // block file
	f2Abs := filepath.Join(test.dirs.SnapDomain, "a.kv") // state file
	f, err := os.Create(f1Abs)
	require.NoError(err)
	assert.NoError(t, f.Close())
	require.NoError(os.WriteFile(f2Abs, []byte("a.kv"), 0o666))

	// Create a second datadir, not relative to the one the Downloader expects.
	invalidDirs := datadir.New(t.TempDir())
	// Mixed and matched with f1Abs, which is now allowed but heavily warned against.
	f1BadAbs := filepath.Join(invalidDirs.Snap, "a.seg")

	grpcServer, _ := NewGrpcServer(test.downloader)

	server := NewRpcClient(DirectGrpcServerClient(grpcServer), test.dirs.Snap)

	// So... errors.AsType is coming.
	var errRpcSnapName errRpcSnapName

	// Add: expect relative paths
	err = server.Seed(ctx, []string{f1BadAbs})
	require.ErrorAs(err, &errRpcSnapName)
	require.Equal(0, len(test.downloader.torrentClient.Torrents()))

	f1, _ := filepath.Rel(test.dirs.Snap, f1Abs)
	f2, _ := filepath.Rel(test.dirs.Snap, f2Abs)
	err = server.Seed(ctx, []string{f1Abs})
	require.NoError(err)
	err = server.Seed(ctx, []string{f2})
	require.NoError(err)
	require.Equal(2, len(test.downloader.torrentClient.Torrents()))

	// add idempotency
	err = server.Seed(ctx, []string{f1})
	require.NoError(err)
	err = server.Seed(ctx, []string{f2})
	require.NoError(err)
	require.Equal(2, len(test.downloader.torrentClient.Torrents()))

	// Del: expect relative paths
	err = server.Delete(ctx, []string{f1BadAbs})
	require.ErrorAs(err, &errRpcSnapName)
	require.Equal(2, len(test.downloader.torrentClient.Torrents()))

	// Del: idempotency
	err = server.Delete(ctx, []string{f1Abs})
	require.NoError(err)
	require.Equal(1, len(test.downloader.torrentClient.Torrents()))
	err = server.Delete(ctx, []string{f1})
	require.NoError(err)
	require.Equal(1, len(test.downloader.torrentClient.Torrents()))

	err = server.Delete(ctx, []string{f2})
	require.NoError(err)
	require.Equal(0, len(test.downloader.torrentClient.Torrents()))
	err = server.Delete(ctx, []string{f2})
	require.NoError(err)
	require.Equal(0, len(test.downloader.torrentClient.Torrents()))

	// Batch
	err = server.Seed(ctx, []string{f1, f2})
	require.NoError(err)
	require.Equal(2, len(test.downloader.torrentClient.Torrents()))
	err = server.Delete(ctx, []string{f1Abs, f2})
	require.NoError(err)
	require.Equal(0, len(test.downloader.torrentClient.Torrents()))
}

// downloaderTest holds test fixtures for Downloader tests.
type downloaderTest struct {
	dirs       datadir.Dirs
	cfg        *downloadercfg.Cfg
	downloader *Downloader
}

// newDownloaderTest creates a Downloader with proper cleanup handling.
// All resources (cfg.TorrentLogFile and downloader) are automatically cleaned up via t.Cleanup.
func newDownloaderTest(t *testing.T, configure ...func(*downloadercfg.Cfg)) *downloaderTest {
	require := require.New(t)

	dirs := datadir.New(t.TempDir())
	cfg, err := downloadercfg.New(
		t.Context(),
		dirs,
		"",
		log.LvlInfo,
		0, 0,
		nil,
		"testnet",
		false,
		// afterAdd attaches the public trackers. Stops the scrapers only, so the
		// announce list still fills.
		downloadercfg.NewCfgOpts{DisableTrackers: g.Some(true)},
	)
	require.NoError(err)
	cfg.ClientConfig.NoDefaultPortForwarding = true

	if runtime.GOOS == "windows" {
		// Disable UTP (UDP-based transport) to avoid Windows Server 2025 Hyper-V/WinNAT port
		// reservation conflicts where TCP and UDP port availability is asymmetric (WSAEACCES
		// on UDP bind).
		cfg.ClientConfig.DisableUTP = true
	}
	for _, f := range configure {
		f(cfg)
	}

	d, err := New(t.Context(), cfg, log.New())
	require.NoError(err)

	// Register cleanup in reverse order (downloader closes before config file)
	t.Cleanup(func() {
		d.Close()
		// This must be closed to cleanup test temp dir on Windows.
		if err := cfg.CloseTorrentLogFile(); err != nil {
			t.Logf("warning: failed to close torrent log file: %v", err)
		}
	})

	return &downloaderTest{
		dirs:       dirs,
		cfg:        cfg,
		downloader: d,
	}
}

// TestSweepOrphanTorrentSidecars pins the close-time cleanup that
// removes .torrent sidecars whose primary payload is missing. Every
// paired .torrent+primary must survive; every orphan .torrent must
// be gone; nested dirs must be walked. Distributable-datadir
// invariant: on shutdown the datadir handed to a downstream consumer
// carries no orphan sidecars.
func TestSweepOrphanTorrentSidecars(t *testing.T) {
	snapDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "domain"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(snapDir, "history"), 0o755))

	paired := filepath.Join(snapDir, "v1.1-000000-000500-bodies.seg")
	pairedTorrent := paired + ".torrent"
	require.NoError(t, os.WriteFile(paired, []byte("primary"), 0o644))
	require.NoError(t, os.WriteFile(pairedTorrent, []byte("metainfo"), 0o644))

	orphanTop := filepath.Join(snapDir, "v1.1-000500-001000-bodies.seg.torrent")
	orphanNested := filepath.Join(snapDir, "domain", "v3.0-receipt.288-296.kv.torrent")
	orphanAccessor := filepath.Join(snapDir, "domain", "v2.0-receipt.288-296.bt.torrent")
	require.NoError(t, os.WriteFile(orphanTop, []byte("metainfo"), 0o644))
	require.NoError(t, os.WriteFile(orphanNested, []byte("metainfo"), 0o644))
	require.NoError(t, os.WriteFile(orphanAccessor, []byte("metainfo"), 0o644))

	// A non-.torrent file with no matching anything — never touched.
	stray := filepath.Join(snapDir, "history", "stray-note.txt")
	require.NoError(t, os.WriteFile(stray, []byte("noise"), 0o644))

	removed, err := sweepOrphanTorrentSidecars(snapDir)
	require.NoError(t, err)
	require.Equal(t, 3, removed)

	// Paired kept.
	_, err = os.Stat(paired)
	require.NoError(t, err)
	_, err = os.Stat(pairedTorrent)
	require.NoError(t, err)

	// Orphans gone.
	for _, p := range []string{orphanTop, orphanNested, orphanAccessor} {
		_, err := os.Stat(p)
		require.ErrorIs(t, err, fs.ErrNotExist, "expected %s to be removed, got err=%v", p, err)
	}

	// Non-.torrent untouched.
	_, err = os.Stat(stray)
	require.NoError(t, err)
}

// TestCleanShutdownMarkerLifecycle pins the graceful-vs-crash boot
// detection: consume returns true and clears the marker iff Close()
// wrote it; a subsequent boot sees no marker (dirty) until the next
// Close() writes one again.
func TestCleanShutdownMarkerLifecycle(t *testing.T) {
	snapDir := t.TempDir()

	// First boot on a fresh datadir — no marker → dirty (or first-run).
	require.False(t, consumeCleanShutdownMarker(snapDir))

	// Graceful close writes marker.
	writeCleanShutdownMarker(snapDir)
	_, err := os.Stat(filepath.Join(snapDir, cleanShutdownMarkerName))
	require.NoError(t, err)

	// Next boot sees the marker → clean, and consumes it.
	require.True(t, consumeCleanShutdownMarker(snapDir))
	_, err = os.Stat(filepath.Join(snapDir, cleanShutdownMarkerName))
	require.ErrorIs(t, err, fs.ErrNotExist)

	// Immediately-following boot without an intervening Close → dirty
	// again. Same signal a crash produces.
	require.False(t, consumeCleanShutdownMarker(snapDir))
}

// TestSupersedeKeepsSeedingFromMergedDir pins the contract that lets a
// merged-over file stay deliverable: a peer that handshaked on an earlier
// manifest generation asks for it by info-hash, and that hash lives in the
// .torrent metadata rather than in the file's location. Superseding drops
// the canonical name so nothing advertises the file, but re-registers the
// same info-hash against the merged directory so the bytes still serve.
func TestSupersedeKeepsSeedingFromMergedDir(t *testing.T) {
	test := newDownloaderTest(t)
	d := test.downloader
	name := "v1-000000-000001-headers.seg"

	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), []byte("payload"), 0o644))
	require.NoError(t, d.AddNewSeedableFile(t.Context(), name))

	d.lock.Lock()
	before, ok := d.torrentsByName[name]
	d.lock.Unlock()
	require.True(t, ok, "file must be seeded under its canonical name to begin with")
	infoHash := before.InfoHash()

	// The merge has moved the bytes; the torrent must follow them.
	held := filepath.Join(test.dirs.Snap, snaptype.MergedDirName, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(held), 0o755))
	require.NoError(t, os.Rename(filepath.Join(test.dirs.Snap, name), held))

	require.NoError(t, d.Supersede(name))

	d.lock.Lock()
	_, stillNamed := d.torrentsByName[name]
	d.lock.Unlock()
	require.False(t, stillNamed, "a superseded file must not stay in the canonical name set")

	_, serving := d.torrentClient.Torrent(infoHash)
	require.True(t, serving,
		"the info-hash peers hold must still resolve, or a stale-manifest peer can never fetch it")
}

// TestDeleteSupersedesWhenMergedCopyPresent pins the seam the merge path
// relies on: the merge moves a superseded file's bytes into .merged and
// then reports it deleted. The seeder must recognise that and keep the
// info-hash resolvable, because peers holding the previous manifest
// generation are still asking for it. A genuine delete — no merged copy —
// must still drop the torrent.
func TestDeleteSupersedesWhenMergedCopyPresent(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mergedCopy  bool
		stillServes bool
	}{
		{name: "superseded by merge", mergedCopy: true, stillServes: true},
		{name: "genuine delete", mergedCopy: false, stillServes: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			d := test.downloader
			name := "v1-000000-000001-headers.seg"

			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), []byte("payload"), 0o644))
			require.NoError(t, d.AddNewSeedableFile(t.Context(), name))

			d.lock.Lock()
			before := d.torrentsByName[name]
			d.lock.Unlock()
			require.NotNil(t, before)
			infoHash := before.InfoHash()

			if tc.mergedCopy {
				held := filepath.Join(test.dirs.Snap, snaptype.MergedDirName, name)
				require.NoError(t, os.MkdirAll(filepath.Dir(held), 0o755))
				require.NoError(t, os.Rename(filepath.Join(test.dirs.Snap, name), held))
			} else {
				require.NoError(t, dir.RemoveFile(filepath.Join(test.dirs.Snap, name)))
			}

			require.NoError(t, d.Delete(name))

			_, serving := d.torrentClient.Torrent(infoHash)
			require.Equal(t, tc.stillServes, serving)
		})
	}
}

// TestOrphanSidecarsSweptWhileRunning pins that the orphan-free
// invariant holds for a running node, not only for a stopped one. A
// .torrent whose payload is gone advertises bytes the node cannot
// deliver; sweeping it only at Close left one live for most of an hour
// on hoodi, which is exactly the window a peer would ask in.
func TestOrphanSidecarsSweptWhileRunning(t *testing.T) {
	test := newDownloaderTest(t)
	d := test.downloader
	d.sweepOrphansEvery = 50 * time.Millisecond
	d.startOrphanSidecarSweeper()

	orphan := filepath.Join(test.dirs.Snap, "v1-000000-000001-headers.seg.torrent")
	require.NoError(t, os.WriteFile(orphan, []byte("meta"), 0o644))

	paired := filepath.Join(test.dirs.Snap, "v1-000001-000002-headers.seg")
	require.NoError(t, os.WriteFile(paired, []byte("payload"), 0o644))
	require.NoError(t, os.WriteFile(paired+".torrent", []byte("meta"), 0o644))

	require.Eventually(t, func() bool {
		_, err := os.Stat(orphan)
		return os.IsNotExist(err)
	}, 10*time.Second, 50*time.Millisecond,
		"a running node must not keep a sidecar whose payload is gone")

	_, err := os.Stat(paired + ".torrent")
	require.NoError(t, err, "a sidecar with its payload present must be left alone")
}

func TestNewWaitsForPublicIpBeforeTorrentClient(t *testing.T) {
	var waited bool
	newDownloaderTest(t, func(cfg *downloadercfg.Cfg) {
		cfg.WaitPublicIp = func() {
			require.Nil(t, cfg.ClientConfig.DefaultStorage, "torrent client created before the public IP is final")
			waited = true
		}
	})
	require.True(t, waited, "New did not wait for the public IP")
}

func TestDownloaderCompletedAndResetProgress(t *testing.T) {
	var d Downloader

	_, total := d.Completed()
	require.Zero(t, total, "no sample yet")

	d.lastStats.Store(&AggStats{BytesCompleted: 30, BytesTotal: 100, MetadataReady: 2, NumTorrents: 2})
	done, total := d.Completed()
	require.Equal(t, uint64(30), done)
	require.Equal(t, uint64(100), total)

	d.ResetProgress()
	_, total = d.Completed()
	require.Zero(t, total, "reset drops the sample")
}

// Torrents whose metainfo has not arrived are excluded from both byte counters,
// so an early sample counts the already-complete header files against a partial
// total and reports near-completion.
func TestDownloaderCompletedIgnoresIncompleteMetadata(t *testing.T) {
	var d Downloader

	d.storeStats(AggStats{BytesCompleted: 25_000, BytesTotal: 26_000, MetadataReady: 3, NumTorrents: 10})

	done, total := d.Completed()
	require.Zero(t, total)
	require.Zero(t, done)
}

func TestDownloaderCompletedReportsOnceMetadataArrives(t *testing.T) {
	var d Downloader

	d.storeStats(AggStats{BytesCompleted: 25_000, BytesTotal: 26_000, MetadataReady: 3, NumTorrents: 10})
	d.storeStats(AggStats{BytesCompleted: 26_000, BytesTotal: 900_000, MetadataReady: 10, NumTorrents: 10})

	done, total := d.Completed()
	require.Equal(t, uint64(26_000), done)
	require.Equal(t, uint64(900_000), total)
}

// BytesCompleted counts dirty bytes, which can go back down.
func TestDownloaderCompletedNeverRegressesWithinSession(t *testing.T) {
	var d Downloader

	d.storeStats(AggStats{BytesCompleted: 500, BytesTotal: 1000, MetadataReady: 2, NumTorrents: 2})
	d.storeStats(AggStats{BytesCompleted: 400, BytesTotal: 1000, MetadataReady: 2, NumTorrents: 2})

	done, _ := d.Completed()
	require.Equal(t, uint64(500), done)
}

// The high-water mark is per download session, or a retry after a failure would
// stick at the previous session's high.
func TestDownloaderResetProgressClearsHighWaterMark(t *testing.T) {
	var d Downloader

	d.storeStats(AggStats{BytesCompleted: 900, BytesTotal: 1000, MetadataReady: 2, NumTorrents: 2})
	d.ResetProgress()
	d.storeStats(AggStats{BytesCompleted: 100, BytesTotal: 1000, MetadataReady: 2, NumTorrents: 2})

	done, _ := d.Completed()
	require.Equal(t, uint64(100), done)
}

// A same-name torrent retained under a different infohash (an existing local
// file kept over the preverified one) must still count toward stats: resolving
// batch entries only by the requested hash would keep MetadataReady short for
// the whole session and gate Completed() at (0, 0).
func TestNewStatsCountsRetainedSameNameTorrent(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	ctx := t.Context()

	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, "a.seg"), []byte("local snapshot data"), 0o644))
	require.NoError(test.downloader.AddNewSeedableFile(ctx, "a.seg"))
	test.downloader.lock.RLock()
	localT := test.downloader.torrentsByName["a.seg"]
	test.downloader.lock.RUnlock()
	require.NotNil(localT)

	preverifiedHash := snaptype.Hex2InfoHash("bb")
	require.NotEqual(preverifiedHash, localT.InfoHash())
	require.NoError(test.downloader.testStartSingleDownloadNoWait(ctx, preverifiedHash, "a.seg"))

	stats := test.downloader.newStats(AggStats{}, []snapshot{{InfoHash: preverifiedHash, Name: "a.seg"}})
	require.Equal(1, stats.NumTorrents)
	require.Equal(1, stats.MetadataReady)
	require.Positive(stats.BytesTotal)

	test.downloader.storeStats(stats)
	_, total := test.downloader.Completed()
	require.Positive(total)
}

// The download's logging loop is the only production writer of the progress
// sample: drive a real batch and require the sample to reach Completed(), so
// a change gating that loop cannot silently kill the download progress.
func TestDownloaderCompletedFedByDownloadBatch(t *testing.T) {
	test := newDownloaderTest(t)
	ctx := t.Context()

	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, "a.seg"), []byte("local snapshot data"), 0o644))
	require.NoError(t, test.downloader.AddNewSeedableFile(ctx, "a.seg"))
	test.downloader.lock.RLock()
	localT := test.downloader.torrentsByName["a.seg"]
	test.downloader.lock.RUnlock()
	require.NotNil(t, localT)

	require.NoError(t, test.downloader.testStartSingleDownloadNoWait(ctx, localT.InfoHash(), "a.seg"))

	require.Eventually(t, func() bool {
		_, total := test.downloader.Completed()
		return total > 0
	}, 2*time.Second, 10*time.Millisecond, "the download's logging loop must feed Completed()")
}

// Progress samples carry no batch identity, so a batch must wait for the one in
// flight instead of blending two disjoint file sets into one sample.
func TestDownloadSnapshotsSerializesBatches(t *testing.T) {
	test := newDownloaderTest(t)

	test.downloader.downloadBatchLock.Lock()
	done := make(chan error, 1)
	go func() { done <- test.downloader.DownloadSnapshots(t.Context(), nil, "queued batch") }()

	select {
	case <-done:
		t.Fatal("a batch must not run while another one is in flight")
	case <-time.After(100 * time.Millisecond):
	}

	test.downloader.downloadBatchLock.Unlock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the queued batch must run once the one in flight is done")
	}
}

// noProgressDownloaderClient stands in for an external downloader reached over
// gRPC, which cannot report progress.
type noProgressDownloaderClient struct {
	downloaderproto.DownloaderClient
}

// The capability travels through two wrapping clients: each must unwrap to the
// in-process downloader itself, not report on its behalf.
func TestRpcClientProgressUnwrapsToInProcessDownloader(t *testing.T) {
	test := newDownloaderTest(t)
	grpcServer, err := NewGrpcServer(test.downloader)
	require.NoError(t, err)
	client := NewRpcClient(DirectGrpcServerClient(grpcServer), test.dirs.Snap)

	require.Equal(t, dbservices.DownloadProgressReport(test.downloader), client.DownloadProgress())
}

func TestRpcClientProgressNilWithoutCapability(t *testing.T) {
	client := NewRpcClient(noProgressDownloaderClient{}, t.TempDir())

	require.Nil(t, client.DownloadProgress())
}

// logBuffer is a log sink readable while the Downloader's goroutines write to it.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// requireLoggedForName asserts that msg and name appear on the same log line. Asserting them
// separately cannot fail once any earlier warn has put name in the buffer.
func requireLoggedForName(t *testing.T, logs *logBuffer, msg, name string) {
	t.Helper()
	for line := range strings.SplitSeq(logs.String(), "\n") {
		if strings.Contains(line, msg) && strings.Contains(line, name) {
			return
		}
	}
	require.Failf(t, "log line not found", "no line carries both %q and %q:\n%s", msg, name, logs.String())
}

func newLocalSnapshotTest(t *testing.T) (d *Downloader, logs *logBuffer, name, path string) {
	d = newDownloaderTest(t).downloader
	logs = &logBuffer{}
	d.logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(logs, log.LogfmtFormat())))

	name = "domain/v2.0-accounts.0-1024.kv"
	path = d.filePathForName(name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("locally rebuilt"), 0o644))
	return
}

// A sidecar derived from the bytes on disk cannot match a manifest hash the
// test picked, so it puts the name in the one state where invalidation is
// legitimate: a metainfo that contradicts the manifest. Absence alone does not,
// being indistinguishable from the seeder not having run yet.
func contradictManifestHash(t *testing.T, d *Downloader, name string) {
	t.Helper()
	_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
	require.NoError(t, err)
}

// Discarding data leaves a hole in the snapshot tier, so it must be logged at warn or louder.
func TestInvalidateDataDiscardsLocalFile(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)
	differentPreverifiedInfoHash := snaptype.Hex2InfoHash("aa")

	_, download := prepareLocalDataForDownload(t, d, differentPreverifiedInfoHash, name)
	require.True(download)

	require.NoFileExists(path)
	requireLoggedForName(t, logs, "invalidated local snapshot data", name)
}

// The torrent client downloads into "<name>.part" (UsePartFiles), so data left
// at that path becomes the client's scratch file and is rewritten in place. The
// aggregator may still hold that inode mmap'd with accessors built for the old
// layout, so the invalidated bytes must not be parked there.
func TestInvalidateDataLeavesNothingAtTheDownloadTarget(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path + ".part")
}

// A stale metainfo doesn't rescue the data while the initial download is incomplete.
func TestInvalidateDataWithStaleMetainfo(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
	require.NoError(err)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path)
	require.NoFileExists(path + ".part")
}

// Once preverified.toml exists, local data is kept whatever the manifest says.
func TestKeepsLocalSnapshotAfterInitialDownload(t *testing.T) {
	for _, withMetainfo := range []bool{false, true} {
		t.Run(fmt.Sprint("withMetainfo=", withMetainfo), func(t *testing.T) {
			require := require.New(t)
			d, logs, name, path := newLocalSnapshotTest(t)
			if withMetainfo {
				_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
				require.NoError(err)
			}
			markInitialDownloadComplete(t, d)

			_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
			require.False(download, "preverified download must be skipped")

			require.FileExists(path)
			require.NoFileExists(path + ".part")
			requireLoggedForName(t, logs, "keeping local snapshot", name)
		})
	}
}

// Nothing local to protect: the preverified file is still downloaded.
func TestDownloadsMissingSnapshotAfterInitialDownload(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	require.NoError(dir.RemoveFile(path))
	markInitialDownloadComplete(t, d)

	preverifiedInfoHash := snaptype.Hex2InfoHash("aa")
	_, download := prepareLocalDataForDownload(t, d, preverifiedInfoHash, name)
	require.True(download)
}

// Under d.lock, as production callers hold it.
func prepareLocalDataForDownload(t *testing.T, d *Downloader, preverifiedInfoHash metainfo.Hash, name string) (
	localMetainfo g.Option[*metainfo.MetaInfo],
	download bool,
) {
	t.Helper()
	d.lock.Lock()
	defer d.lock.Unlock()
	localMetainfo, download, err := d.prepareLocalDataForDownload(preverifiedInfoHash, name)
	require.NoError(t, err)
	return localMetainfo, download
}

func markInitialDownloadComplete(t *testing.T, d *Downloader) {
	require.NoError(t, os.WriteFile(d.cfg.Dirs.PreverifiedPath(), nil, 0o644))
}

// The metainfo on disk is the preverified one: the file is used as-is.
func TestKeepsSnapshotMatchingPreverifiedHash(t *testing.T) {
	for _, initialDownloadComplete := range []bool{false, true} {
		t.Run(fmt.Sprint("initialDownloadComplete=", initialDownloadComplete), func(t *testing.T) {
			require := require.New(t)
			d, _, name, path := newLocalSnapshotTest(t)
			mi, _ := buildAndLoadTorrent(t, d.snapDir(), name)
			if initialDownloadComplete {
				markInitialDownloadComplete(t, d)
			}

			localMetainfo, download := prepareLocalDataForDownload(t, d, mi.HashInfoBytes(), name)
			require.True(localMetainfo.Ok)
			require.True(download)

			require.FileExists(path)
			require.NoFileExists(path + ".part")
		})
	}
}

// A from-scratch sync has no data to invalidate, so it must stay quiet.
func TestInvalidateDataQuietWithoutLocalData(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	require.NoError(dir.RemoveFile(path))

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path + ".part")
	require.Empty(logs.String())
}

// An unreadable metainfo says no more about the data than a missing one, so it
// costs the file nothing either way. The kept-local seeding path removes it and
// derives a new one from the bytes that survived.
func TestUnreadableMetainfoKeepsTheData(t *testing.T) {
	for _, initialDownloadComplete := range []bool{false, true} {
		t.Run(fmt.Sprint("initialDownloadComplete=", initialDownloadComplete), func(t *testing.T) {
			require := require.New(t)
			d, _, name, path := newLocalSnapshotTest(t)
			require.NoError(os.WriteFile(d.metainfoFilePathForName(name), []byte("not bencode"), 0o644))
			if initialDownloadComplete {
				markInitialDownloadComplete(t, d)
			}

			_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)

			require.False(download)
			require.FileExists(path)
		})
	}
}

// The skip reaches the caller as None, so the batch has nothing to wait for.
func TestAddPreverifiedSnapshotSkipsAfterInitialDownload(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	markInitialDownloadComplete(t, d)

	snapshotTorrent, firstDownloader, _, _, err := d.addPreverifiedSnapshotForDownload(snaptype.Hex2InfoHash("aa"), name)
	require.NoError(err)
	require.False(snapshotTorrent.Ok)
	require.False(firstDownloader)
	require.FileExists(path)
}

type localSnapshotState struct {
	data     bool
	metainfo string // "none", "matching", "stale", "corrupt"
}

func (st localSnapshotState) name() string {
	return fmt.Sprintf("domain/v2.0-accounts.%d-%d.kv", boolToInt(st.data), len(st.metainfo))
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Writes one snapshot in the requested state and returns its name and the hash a caller should pass
// as the preverified one.
func writeLocalSnapshot(t *testing.T, d *Downloader, name string, st localSnapshotState) metainfo.Hash {
	t.Helper()
	path := d.filePathForName(name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("locally rebuilt "+name), 0o644))
	preverified := snaptype.Hex2InfoHash("aa")
	switch st.metainfo {
	case "matching":
		mi, _ := buildAndLoadTorrent(t, d.snapDir(), name)
		preverified = mi.HashInfoBytes()
	case "stale":
		_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
		require.NoError(t, err)
	case "corrupt":
		require.NoError(t, os.WriteFile(d.metainfoFilePathForName(name), []byte("not bencode"), 0o644))
	}
	if !st.data {
		require.NoError(t, dir.RemoveFile(path))
	}
	return preverified
}

func allLocalSnapshotStates() (all []localSnapshotState) {
	for _, data := range []bool{false, true} {
		for _, mi := range []string{"none", "matching", "stale", "corrupt"} {
			all = append(all, localSnapshotState{data: data, metainfo: mi})
		}
	}
	return
}

// Invariant: once preverified.toml exists, no state of the datadir may cost a data file. The
// download flag below is only the decision to add the torrent, not a decision to fetch bytes.
func TestNeverEvictsAfterInitialDownload(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	markInitialDownloadComplete(t, d)

	for _, st := range allLocalSnapshotStates() {
		name := st.name()
		preverified := writeLocalSnapshot(t, d, name, st)

		_, download := prepareLocalDataForDownload(t, d, preverified, name)

		require.NoFileExists(d.filePathForName(name)+".part", "%+v", st)
		require.Equal(st.data, fileExists(d.filePathForName(name)), "%+v", st)
		// The preverified file is the local file: adding it is free, the client sees it complete.
		wantDownload := !st.data || st.metainfo == "matching"
		require.Equal(wantDownload, download, "%+v", st)
	}
}

// The guard has to hold at the entry point that reaches it in production: cmd/downloader --seedbox
// issues a Download per preverified item whatever cfg.Local says, while erigon's own sync path is
// gated earlier. The bounded context is so a regression fails instead of waiting on a peer.
func TestGrpcDownloadKeepsLocalDataAfterInitialDownload(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	markInitialDownloadComplete(t, d)
	svr, err := NewGrpcServer(d)
	require.NoError(err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	_, err = svr.Download(ctx, &downloaderproto.DownloadRequest{
		Items: []*downloaderproto.DownloadItem{{
			Path:        name,
			TorrentHash: gointerfaces.ConvertAddressToH160(snaptype.Hex2InfoHash("aa")),
		}},
	})
	require.NoError(err)

	require.FileExists(path)
	require.NoFileExists(path + ".part")
}

// testStartSingleDownloadAndWait starts a snapshot download and waits for it with a live context,
// bounded so a hang fails this test instead of the whole package.
func (d *Downloader) testStartSingleDownloadAndWait(ctx context.Context, infoHash metainfo.Hash, name string) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	wait, err := d.startSnapshotsDownload(ctx, []preverifiedSnapshot{
		{infoHash, name},
	}, "testing")
	if err != nil {
		return err
	}
	return wait(ctx)
}

// A kept snapshot still has to be seeded. With no torrent registered the name is absent from
// torrentsByName, so allActiveSnapshots and PublishLocalChainToml never see it, and a seedbox
// silently stops serving a file it holds.
func TestKeptLocalSnapshotIsSeeded(t *testing.T) {
	for _, name := range []string{
		"domain/v2.0-accounts.0-1024.kv",
		"caplin/v1.1-000000-000100-BlockRoot.seg",
		"caplin/v1.1-000000-001000-BlockRoot.seg",
	} {
		t.Run(name, func(t *testing.T) { checkKeptLocalSnapshot(t, name) })
	}
}

func checkKeptLocalSnapshot(t *testing.T, name string) {
	t.Helper()
	require := require.New(t)
	d := newDownloaderTest(t, func(cfg *downloadercfg.Cfg) {
		require.NoError(os.WriteFile(filepath.Join(cfg.Dirs.Snap, name), []byte("locally rebuilt"), 0o644))
		require.NoError(os.WriteFile(cfg.Dirs.PreverifiedPath(), nil, 0o644))
	}).downloader
	path := d.filePathForName(name)

	require.NoError(d.testStartSingleDownloadAndWait(t.Context(), snaptype.Hex2InfoHash("aa"), name))

	require.FileExists(path)
	require.NoFileExists(path + ".part")
	d.lock.RLock()
	tor, registered := d.torrentsByName[name]
	d.lock.RUnlock()
	require.True(registered, "a kept snapshot must be registered, or it is never seeded")

	// Registration alone is not seeding: addTorrent starts every torrent with
	// DisallowDataUpload, and only afterAdd lifts it. The tracker list stands in
	// for that call — both come from it, and the upload flag has no getter.
	require.NotEmpty(tor.Metainfo().AnnounceList,
		"a kept snapshot must reach afterAdd, or it is registered and still cannot upload")
}

// goSeed must never exceed the seed semaphore's capacity.
func TestGoSeedBoundsConcurrency(t *testing.T) {
	require := require.New(t)
	const limit = 3
	batch := &downloadBatch{d: &Downloader{seedSem: semaphore.NewWeighted(limit)}}
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(context.Background())
	defer batch.seedCancel(nil)

	const n = 10
	var current, peak atomic.Int64
	release := make(chan struct{})
	closeRelease := sync.OnceFunc(func() { close(release) })
	defer closeRelease()
	for range n {
		batch.goSeed(func() error {
			c := current.Add(1)
			for {
				p := peak.Load()
				if c <= p || peak.CompareAndSwap(p, c) {
					break
				}
			}
			<-release
			current.Add(-1)
			return nil
		})
	}

	require.Eventually(func() bool { return current.Load() == limit }, time.Second, time.Millisecond,
		"only %d of %d tasks should be able to run concurrently", limit, n)
	closeRelease()
	batch.all.Wait()
	require.EqualValues(limit, peak.Load())
}

// Cancelling seedCtx is genuine abandonment: it must drop queued goSeed tasks instead of running
// them, independently of the batch's own cancellation.
func TestGoSeedAbandonsQueuedOnCancel(t *testing.T) {
	require := require.New(t)
	const limit = 2
	batch := &downloadBatch{d: &Downloader{seedSem: semaphore.NewWeighted(limit)}}
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(context.Background())
	// Guaranteed even if the require.Eventually below fails and testify unwinds this goroutine
	// with FailNow, which would otherwise strand every goroutine dispatched below.
	defer batch.seedCancel(nil)

	const n = 50
	var started atomic.Int64
	release := make(chan struct{})
	closeRelease := sync.OnceFunc(func() { close(release) })
	defer closeRelease()
	for range n {
		batch.goSeed(func() error {
			started.Add(1)
			<-release
			return nil
		})
	}

	require.Eventually(func() bool { return started.Load() == limit }, time.Second, time.Millisecond,
		"the first %d tasks should have started", limit)
	batch.seedCancel(nil)
	require.EqualValues(limit, started.Load(), "queued tasks must abandon rather than wait for a slot")
	closeRelease()

	done := make(chan struct{})
	go func() {
		batch.all.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelling seedCtx did not release goSeed tasks still waiting for a slot")
	}
	require.EqualValues(n-limit, batch.seedDropped.Load(),
		"every task that never seeded must be counted, or the warn under-reports")
}

// A cancel landing after a task has started seeds nothing either, and only the task's own outcome
// shows it: a ctx check taken before the call races the cancel and misses the drop.
func TestGoSeedCountsCancelAfterStart(t *testing.T) {
	require := require.New(t)
	batch := &downloadBatch{d: &Downloader{seedSem: semaphore.NewWeighted(1)}}
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(context.Background())
	defer batch.seedCancel(nil)

	started, release := make(chan struct{}), make(chan struct{})
	batch.goSeed(func() error {
		close(started)
		<-release
		// The wrapped cause the real seed path returns when it bails after the cancel.
		return fmt.Errorf("building metainfo: %w", context.Cause(batch.seedCtx))
	})

	<-started
	batch.seedCancel(errors.New("caller went away"))
	close(release)
	batch.all.Wait()

	require.EqualValues(1, batch.seedDropped.Load(),
		"a cancel arriving after the task started must still count as a drop")
}

// A batch that succeeds drops nothing: seed work queued behind a full semaphore must all still run
// once the bound frees up. That goSeed waits on seedCtx rather than the batch's own cancellation is
// pinned by TestKeptLocalSeedingSurvivesTorrentClosed, which drives the real end/wait path.
func TestGoSeedRunsAllOnSuccess(t *testing.T) {
	require := require.New(t)
	const limit = 2
	batch := &downloadBatch{d: &Downloader{seedSem: semaphore.NewWeighted(limit)}}
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(context.Background())
	defer batch.seedCancel(nil)

	const n = 50
	var started, ran atomic.Int64
	release := make(chan struct{})
	closeRelease := sync.OnceFunc(func() { close(release) })
	defer closeRelease()
	for range n {
		batch.goSeed(func() error {
			started.Add(1)
			<-release
			ran.Add(1)
			return nil
		})
	}

	require.Eventually(func() bool { return started.Load() == limit }, time.Second, time.Millisecond,
		"only %d of %d tasks should be able to run concurrently", limit, n)

	closeRelease()

	done := make(chan struct{})
	go func() {
		batch.all.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("batch.all.Wait() did not return once the release gate opened")
	}
	require.EqualValues(n, ran.Load(), "all queued seed work must run when the batch succeeds")
}

// writeKeptLocalSnapshots writes n snapshot files that keep-local under startSnapshotsDownload (no
// metainfo backs their preverified hash). Content embeds the name so distinct items hash to
// distinct infohashes; identical content would collide and one would appear to lose the race for a
// reason unrelated to the seed bound.
func writeKeptLocalSnapshots(t *testing.T, d *Downloader, n, size int) (items []preverifiedSnapshot, names []string) {
	t.Helper()
	for i := range n {
		name := fmt.Sprintf("domain/v2.0-accounts.%d-%d.kv", i, i+1)
		path := d.filePathForName(name)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		buf := make([]byte, size)
		copy(buf, name)
		require.NoError(t, os.WriteFile(path, buf, 0o644))
		names = append(names, name)
		items = append(items, preverifiedSnapshot{snaptype.Hex2InfoHash("aa"), name})
	}
	return
}

// startSnapshotsDownload wires d.seedSem into the real seeding path: at most that many kept-local
// snapshots seed concurrently, and abandoning the batch (a cancelled wait ctx) drops whatever is
// still queued behind the bound instead of leaking it past the batch's own lifetime.
func TestKeptLocalSeedingRespectsBoundAndAbandonCause(t *testing.T) {
	const bound = 2
	const n = bound + 4

	t.Run("success", func(t *testing.T) {
		require := require.New(t)
		d := newDownloaderTest(t).downloader
		d.seedSem = semaphore.NewWeighted(bound)
		markInitialDownloadComplete(t, d)

		items, names := writeKeptLocalSnapshots(t, d, n, 64)

		wait, err := d.startSnapshotsDownload(t.Context(), items, "testing")
		require.NoError(err)
		require.NoError(wait(t.Context()))

		d.lock.RLock()
		defer d.lock.RUnlock()
		for _, name := range names {
			_, registered := d.torrentsByName[name]
			require.True(registered, name)
		}
	})

	t.Run("abandoned", func(t *testing.T) {
		require := require.New(t)
		d := newDownloaderTest(t).downloader
		d.seedSem = semaphore.NewWeighted(bound)
		markInitialDownloadComplete(t, d)

		// Hold every seed slot so each goSeed task deterministically queues behind the bound,
		// whatever the scheduler does, instead of racing file hashing against the cancel below.
		require.NoError(d.seedSem.Acquire(context.Background(), bound))
		defer d.seedSem.Release(bound)

		items, names := writeKeptLocalSnapshots(t, d, n, 64)

		wait, err := d.startSnapshotsDownload(t.Context(), items, "testing")
		require.NoError(err)

		ctx, cancel := context.WithCancelCause(t.Context())
		dropped := errors.New("abandon queued kept-local seeding")
		cancel(dropped)

		done := make(chan error, 1)
		go func() { done <- wait(ctx) }()
		select {
		case err := <-done:
			require.ErrorIs(err, dropped,
				"dropping queued seeding must not report success, or the caller publishes chain.toml for it")
		case <-time.After(30 * time.Second):
			t.Fatal("wait did not return after the caller cancelled")
		}

		d.lock.RLock()
		defer d.lock.RUnlock()
		for _, name := range names {
			_, registered := d.torrentsByName[name]
			require.False(registered, "abandonment must drop seeding still queued behind the held bound: %s", name)
		}
	})
}

// A batch that fails for its own reasons — here, one of its torrents closing — must still seed
// kept-local items it already queued: only the caller's own ctx may drop queued seeding.
func TestKeptLocalSeedingSurvivesTorrentClosed(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	markInitialDownloadComplete(t, d)
	d.seedSem = semaphore.NewWeighted(1)
	d.incDownloadRequests()

	_, names := writeKeptLocalSnapshots(t, d, 2, 64)

	pendingName := "a.seg"
	snapshotTorrent, _, _, keptLocal, err := d.addPreverifiedSnapshotForDownload(snaptype.Hex2InfoHash("bb"), pendingName)
	require.NoError(err)
	require.False(keptLocal)
	require.True(snapshotTorrent.Ok)

	batch := &downloadBatch{d: d}
	batch.torrents = append(batch.torrents, snapshotTorrent.Value)
	_, batch.cancel = context.WithCancelCause(d.ctx)
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(d.ctx)

	// Only one of the two can hold the seed semaphore's single slot; the other queues behind it,
	// gated the same way so it stays queued until end()'s cancel-or-not decision has been made.
	gate := make(chan struct{})
	for _, name := range names {
		batch.goSeed(func() error {
			<-gate
			return d.seedKeptSnapshot(batch.seedCtx, name)
		})
	}

	require.NoError(d.Delete(pendingName))

	done := make(chan error, 1)
	go func() { done <- batch.wait(t.Context()) }()

	require.Never(func() bool { return batch.seedCtx.Err() != nil }, 100*time.Millisecond, time.Millisecond,
		"a torrent closing for its own reasons must not cancel queued kept-local seeding")
	close(gate)

	select {
	case err := <-done:
		require.ErrorContains(err, "unexpectedly closed")
	case <-time.After(30 * time.Second):
		t.Fatal("wait did not return after the gate opened")
	}

	d.lock.RLock()
	defer d.lock.RUnlock()
	for _, name := range names {
		_, registered := d.torrentsByName[name]
		require.True(registered, "kept-local seeding must survive an unrelated torrent closing: %s", name)
	}
}

// A second end() call must be a no-op: activeDownloadRequests tracks one increment per
// startSnapshotsDownload call and must not go negative from a duplicate decrement.
func TestEndIsIdempotent(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	d.incDownloadRequests()

	batch := &downloadBatch{d: d}
	_, batch.cancel = context.WithCancelCause(d.ctx)
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(d.ctx)

	_ = batch.end(t.Context(), errors.New("first end"))
	_ = batch.end(t.Context(), errors.New("second end"))

	d.activeDownloadRequestsLock.Lock()
	defer d.activeDownloadRequestsLock.Unlock()
	require.Zero(d.activeDownloadRequests, "a second end call must not decrement activeDownloadRequests again")
}

// The snapshot stage writes preverified.toml mid-run, so the rule must be re-read, not cached from
// an earlier call.
func TestInitialDownloadCompletingMidRunKeepsLocalData(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader

	beforeName := "domain/v2.0-accounts.0-1024.kv"
	writeLocalSnapshot(t, d, beforeName, localSnapshotState{data: true, metainfo: "stale"})
	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), beforeName)
	require.True(download)
	require.NoFileExists(d.filePathForName(beforeName))

	markInitialDownloadComplete(t, d)

	afterName := "domain/v2.0-accounts.1024-2048.kv"
	writeLocalSnapshot(t, d, afterName, localSnapshotState{data: true, metainfo: "stale"})
	_, download = prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), afterName)
	require.False(download)
	require.FileExists(d.filePathForName(afterName))
	require.NoFileExists(d.filePathForName(afterName) + ".part")
}

// The rename itself refuses to run after the initial download, whatever the caller decided.
func TestInvalidateDataRefusesAfterInitialDownload(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	markInitialDownloadComplete(t, d)

	d.lock.Lock()
	err := d.invalidateData(name, snaptype.Hex2InfoHash("aa"))
	d.lock.Unlock()

	require.Error(err)
	require.FileExists(path)
	require.NoFileExists(path + ".part")
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// end() joins the seed tasks, and a caller that goes away during that join has its queued seeding
// dropped by the AfterFunc. wait must report that, or DownloadSnapshots publishes chain.toml for
// snapshots it never seeded.
func TestKeptLocalSeedingReportsCancelDuringJoin(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	markInitialDownloadComplete(t, d)
	d.seedSem = semaphore.NewWeighted(1)
	d.incDownloadRequests()

	// Hold the only slot so every goSeed task is parked in Acquire for the whole join.
	require.NoError(d.seedSem.Acquire(context.Background(), 1))
	defer d.seedSem.Release(1)

	_, names := writeKeptLocalSnapshots(t, d, 2, 64)

	// No torrents: wait's loop returns at once, so the cancel below lands inside end()'s join.
	batch := &downloadBatch{d: d}
	_, batch.cancel = context.WithCancelCause(d.ctx)
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(d.ctx)
	for _, name := range names {
		batch.goSeed(func() error { return d.seedKeptSnapshot(batch.seedCtx, name) })
	}

	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := make(chan error, 1)
	go func() { done <- batch.wait(ctx) }()

	require.Never(func() bool { return len(done) > 0 }, 100*time.Millisecond, time.Millisecond,
		"wait must still be joining the parked seed tasks")

	dropped := errors.New("caller went away during the join")
	cancel(dropped)

	select {
	case err := <-done:
		require.ErrorIs(err, dropped,
			"seeding dropped mid-join must not report success, or the caller publishes chain.toml for it")
	case <-time.After(30 * time.Second):
		t.Fatal("wait did not return after the caller cancelled")
	}
}

// Seeding hangs off d.ctx, so Downloader.Close drops it while the caller's context is still live.
// wait reads only the caller's context, so that drop must reach the result some other way.
func TestKeptLocalSeedingReportsDownloaderShutdown(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	markInitialDownloadComplete(t, d)
	d.seedSem = semaphore.NewWeighted(1)
	d.incDownloadRequests()

	// Hold the only slot so every goSeed task is parked in Acquire for the whole join.
	require.NoError(d.seedSem.Acquire(context.Background(), 1))
	defer d.seedSem.Release(1)

	_, names := writeKeptLocalSnapshots(t, d, 2, 64)

	// No torrents: wait's loop returns at once, so the shutdown below lands inside end()'s join.
	batch := &downloadBatch{d: d}
	_, batch.cancel = context.WithCancelCause(d.ctx)
	batch.seedCtx, batch.seedCancel = context.WithCancelCause(d.ctx)
	for _, name := range names {
		batch.goSeed(func() error { return d.seedKeptSnapshot(batch.seedCtx, name) })
	}

	done := make(chan error, 1)
	go func() { done <- batch.wait(t.Context()) }()

	require.Never(func() bool { return len(done) > 0 }, 100*time.Millisecond, time.Millisecond,
		"wait must still be joining the parked seed tasks")

	d.stop()

	select {
	case err := <-done:
		require.ErrorIs(err, context.Canceled,
			"seeding dropped by shutdown must not report success to a caller whose context is still live")
	case <-time.After(30 * time.Second):
		t.Fatal("wait did not return after the downloader stopped")
	}
}

// A kept snapshot whose local .torrent cannot be parsed must still be seeded. BuildTorrentIfNeed
// only checks that the path exists, so a corrupt file suppresses the derivation that the kept data
// would otherwise supply, and the name never reaches torrentsByName.
func TestKeptLocalSnapshotWithMalformedMetainfoIsSeeded(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	require.NoError(os.WriteFile(d.metainfoFilePathForName(name), []byte("not bencode"), 0o644))
	markInitialDownloadComplete(t, d)

	require.NoError(d.testStartSingleDownloadAndWait(t.Context(), snaptype.Hex2InfoHash("aa"), name))

	require.FileExists(path)
	d.lock.RLock()
	_, registered := d.torrentsByName[name]
	d.lock.RUnlock()
	require.True(registered, "a corrupt .torrent left the kept snapshot unseedable")
	requireLoggedForName(t, logs, "removed malformed metainfo", name)
}

// A bencode dict without an "info" key parses cleanly, so only SetInfoBytes rejects it --
// by then the kept snapshot is registered against an info-less torrent.
func TestKeptLocalSnapshotWithInfolessMetainfoIsSeeded(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	require.NoError(os.WriteFile(d.metainfoFilePathForName(name), []byte("d8:announce3:abce"), 0o644))
	markInitialDownloadComplete(t, d)

	require.NoError(d.testStartSingleDownloadAndWait(t.Context(), snaptype.Hex2InfoHash("aa"), name))

	require.FileExists(path)
	d.lock.RLock()
	tor, registered := d.torrentsByName[name]
	d.lock.RUnlock()
	require.True(registered, "an info-less .torrent left the kept snapshot unseedable")
	require.NotNil(tor.Info(), "the kept snapshot is registered against an info-less torrent")
	requireLoggedForName(t, logs, "removed malformed metainfo", name)
}

// A kept snapshot without a .torrent gets metainfo built with the configured layout and piece
// length, whatever its preverified infohash was built with.
func TestKeptLocalSnapshotWithoutMetainfoUsesConfiguredMetainfo(t *testing.T) {
	for _, hybrid := range []bool{false, true} {
		t.Run(fmt.Sprintf("hybrid=%v", hybrid), func(t *testing.T) {
			require := require.New(t)
			setHybridTorrents(t, hybrid)
			setPieceSize(t, 16<<20)
			d, _, name, path := newLocalSnapshotTest(t)
			markInitialDownloadComplete(t, d)
			published, err := newMetaInfoFromFile(path, name, false, 2<<20)
			require.NoError(err)

			require.NoError(d.testStartSingleDownloadAndWait(t.Context(), published.HashInfoBytes(), name))

			mi, err := metainfo.LoadFromFile(d.metainfoFilePathForName(name))
			require.NoError(err)
			info, err := mi.UnmarshalInfo()
			require.NoError(err)
			require.EqualValues(16<<20, info.PieceLength)
			require.Equal(hybrid, info.HasV2())
			d.lock.RLock()
			tor, registered := d.torrentsByName[name]
			d.lock.RUnlock()
			require.True(registered)
			require.Equal(mi.HashInfoBytes(), tor.InfoHash())
		})
	}
}

// metainfoFilePathForName appends .torrent unconditionally, AtomicTorrentFS.Delete only when it is
// missing. A snapshot whose own name ends in .torrent made the two resolve to different files, so
// the repair read the metainfo and deleted the data.
func TestRemoveMalformedMetainfoKeepsDataForTorrentSuffixedName(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader
	name := "domain/v2.0-accounts.0-1024.kv.torrent"
	path := d.filePathForName(name)
	miPath := d.metainfoFilePathForName(name)
	require.NoError(os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(os.WriteFile(path, []byte("locally rebuilt"), 0o644))
	require.NoError(os.WriteFile(miPath, []byte("not bencode"), 0o644))

	require.NoError(d.removeMalformedMetainfo(name))

	require.FileExists(path, "the snapshot data must survive the metainfo repair")
	require.NoFileExists(miPath, "the malformed metainfo must be the file that goes")
}

func openFdCount(t *testing.T) int {
	t.Helper()
	// Readdirnames, not ReadDir: ReadDir lstats every entry, and an fd closed by a
	// background goroutine meanwhile fails the whole listing with EBADF, which is not
	// IsNotExist and so is not skipped.
	d, err := os.Open("/dev/fd")
	require.NoError(t, err)
	defer d.Close()
	names, err := d.Readdirnames(-1)
	require.NoError(t, err)
	return len(names)
}

func TestVerifyDataFailFastClosesFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no /dev/fd on windows")
	}
	require := require.New(t)
	test := newDownloaderTest(t)
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, "a"), bytes.Repeat([]byte{1}, 4096), 0o644))
	require.NoError(test.downloader.AddNewSeedableFile(t.Context(), "a"))

	const runs = 20
	require.NoError(test.downloader.VerifyData(test.downloader.ctx, nil, true))
	before := openFdCount(t)
	for range runs {
		require.NoError(test.downloader.VerifyData(test.downloader.ctx, nil, true))
	}
	require.Less(openFdCount(t)-before, runs/2, "VerifyFileFailFast leaks a file descriptor per verified file")
}

func TestAddTorrentsFromDiskSkipsMalformedTorrent(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	d := test.downloader

	corruptName := "0-corrupt.seg.torrent"
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, corruptName), []byte("not a torrent"), 0o644))

	segName := "v1-000000-001000-headers.seg"
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, segName), []byte("headers data"), 0o644))
	ok, err := BuildTorrentIfNeed(t.Context(), segName, test.dirs.Snap, d.torrentFS)
	require.NoError(err)
	require.True(ok)

	incomplete, err := d.AddTorrentsFromDisk(t.Context())
	require.NoError(err)
	require.Zero(incomplete)

	torrents := d.torrentClient.Torrents()
	require.Len(torrents, 1)
	require.Equal(segName, torrents[0].Name())
}

// A file whose bytes changed under a live registration keeps being served
// against the old piece layout, and a peer request past the new end reads out
// of bounds and kills the process. Re-seeding must replace the registration,
// not refuse and leave the stale one answering.
func TestAddNewSeedableFile_ReplacesARegistrationWhoseContentChanged(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader

	name := "domain/v2.0-accounts.0-1024.kv"
	path := d.filePathForName(name)
	require.NoError(os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(os.WriteFile(path, []byte("the original content, which is long"), 0o644))
	require.NoError(d.AddNewSeedableFile(t.Context(), name))

	d.lock.Lock()
	before := d.torrentsByName[snapshotNameKey(name)].InfoHash()
	d.lock.Unlock()

	// Rewrite the file shorter and refresh its sidecar, as a rebuild does.
	require.NoError(os.WriteFile(path, []byte("shorter"), 0o644))
	require.NoError(dir.RemoveFile(path + ".torrent"))
	_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
	require.NoError(err)

	require.NoError(d.AddNewSeedableFile(t.Context(), name))

	d.lock.Lock()
	after := d.torrentsByName[snapshotNameKey(name)].InfoHash()
	d.lock.Unlock()
	require.NotEqual(before, after,
		"the registration must follow the file's new content, not keep serving the old layout")
}

// Data that backs no metainfo must not be handed to the torrent client. The
// client completes a file in place, truncating an inode the aggregator may
// still have mapped, so the replacement is requested instead and lands by
// rename once it has been fetched and verified elsewhere.
func TestLocalSnapshotNotMatchingItsMetainfoIsReplacedNotRewritten(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
	require.NoError(err)
	require.NoError(os.WriteFile(path, []byte("truncated"), 0o644))
	markInitialDownloadComplete(t, d)

	type request struct {
		name string
		want metainfo.Hash
	}
	asked := make(chan request, 1)
	d.SetReplacementHandler(func(n string, want metainfo.Hash) {
		asked <- request{n, want}
	})

	want := snaptype.Hex2InfoHash("aa")
	_, download := prepareLocalDataForDownload(t, d, want, name)
	require.False(download, "the live file must not be opened for writing")
	require.FileExists(path, "the old bytes stay until a verified replacement lands")
	require.NoFileExists(path + ".part")

	select {
	case got := <-asked:
		require.Equal(name, got.name)
		require.Equal(want, got.want)
	case <-time.After(2 * time.Second):
		require.Fail("no replacement was requested")
	}
	requireLoggedForName(t, logs, "local snapshot does not match its own metainfo", name)
}

// With nothing wired to carry out the replacement the file is still never
// rewritten in place — it is kept and the need is logged.
func TestLocalSnapshotNotMatchingItsMetainfoKeptWithoutAHandler(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	_, err := BuildTorrentIfNeed(t.Context(), name, d.snapDir(), d.torrentFS)
	require.NoError(err)
	require.NoError(os.WriteFile(path, []byte("truncated"), 0o644))
	markInitialDownloadComplete(t, d)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.False(download)
	require.FileExists(path)
}

func TestGrpcServerRejectsNonLocalNames(t *testing.T) {
	test := newDownloaderTest(t)
	grpcServer, err := NewGrpcServer(test.downloader)
	require.NoError(t, err)

	for _, name := range []string{"v1.0-000000-000500-headers.seg", "domain/v1.0-accounts.0-32.kv"} {
		require.NoError(t, grpcServer.checkNamesAndLogCall([]string{name}, "Test"), name)
	}
	for _, name := range []string{"", "/abs/a.seg", "../a.seg", "domain/v1.0-a/../../../../x"} {
		require.Error(t, grpcServer.checkNamesAndLogCall([]string{name}, "Test"), name)
	}
}

func TestGrpcServerDeleteKeepsFilesOutsideSnapDir(t *testing.T) {
	test := newDownloaderTest(t)
	grpcServer, err := NewGrpcServer(test.downloader)
	require.NoError(t, err)
	victim := filepath.Join(filepath.Dir(test.dirs.Snap), "victim.seg.torrent")
	require.NoError(t, os.WriteFile(victim, []byte("x"), 0o644))

	_, err = grpcServer.Delete(t.Context(), &downloaderproto.DeleteRequest{Paths: []string{"../victim.seg"}})
	require.Error(t, err)
	require.FileExists(t, victim)
}

func TestVerifyDataFailFastDetectsTrailingBytes(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	path := filepath.Join(test.dirs.Snap, "a")
	require.NoError(os.WriteFile(path, bytes.Repeat([]byte{1}, 4096), 0o644))
	require.NoError(test.downloader.AddNewSeedableFile(t.Context(), "a"))

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(err)
	_, err = f.Write([]byte{2})
	require.NoError(err)
	require.NoError(f.Close())

	require.ErrorContains(test.downloader.VerifyData(test.downloader.ctx, nil, true), "size mismatch")
}

func TestDownloadRequestsCountIsReadUnderLock(t *testing.T) {
	d := &Downloader{}
	d.zeroActiveDownloadRequests.L = &d.activeDownloadRequestsLock
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			d.incDownloadRequests()
			d.decDownloadRequests()
		})
	}
	wg.Wait()
	require.Zero(t, d.activeDownloadRequests)
}

func TestSeedableFilesPreserveSnapshotKeys(t *testing.T) {
	dirs := datadir.New(t.TempDir())

	rootNames := []string{
		snaptype.BeaconBlocks.FileName(snaptype.Version{}, 0, 50_000),
		snaptype.BlobSidecars.FileName(snaptype.Version{}, 0, 50_000),
		snaptype.BlobSidecars.IdxFileNames(0, 50_000)[0],
		"salt-blocks.txt",
		state.ERIGONDB_SETTINGS_FILE,
	}
	for _, name := range rootNames {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), nil, 0o644))
	}

	stateName := snaptype.PendingDepositsDump.FileName(snaptype.Version{}, 0, 50_000)
	require.NoError(t, os.WriteFile(filepath.Join(dirs.SnapCaplin, stateName), nil, 0o644))

	got, err := SeedableFiles(dirs, "", true)
	require.NoError(t, err)
	require.ElementsMatch(t, append(rootNames, filepath.ToSlash(filepath.Join("caplin", stateName))), got)
}

func TestSeedableFilesSkipsUnknownRootFileInCaplinDatadir(t *testing.T) {
	dirs := datadir.New(filepath.Join(t.TempDir(), "caplin-node"))
	const name = "v1.1-000000-000100-BlockProposers.seg"
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), nil, 0o644))

	var got []string
	var err error
	require.NotPanics(t, func() { got, err = SeedableFiles(dirs, "mainnet", false) })
	require.NoError(t, err)
	require.NotContains(t, got, name)
}

func TestAddNewSeedableFileKeepsUnknownFileBehavior(t *testing.T) {
	for _, name := range []string{
		filepath.Join("caplin", snaptype.PendingDepositsDump.FileName(snaptype.Version{}, 0, 50_000)),
		"salt-blocks.txt",
		filepath.Join("caplin", "v1.1-000000-000050-BlockProposers.seg"),
	} {
		t.Run(name, func(t *testing.T) {
			test := newDownloaderTest(t)
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), []byte("data"), 0o644))
			key := filepath.ToSlash(name)
			require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), key))
			require.Contains(t, test.downloader.torrentsByName, key)
		})
	}
}

func checkSeedableFile(t *testing.T, dir, name string, all bool, want []string) {
	t.Helper()
	dirs := datadir.New(filepath.Join(t.TempDir(), dir))
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name), []byte(name), 0o644))
	keys, err := SeedableFiles(dirs, "mainnet", all)
	require.NoError(t, err)
	if !slices.Equal(keys, want) {
		t.Errorf("SeedableFiles(all=%t) = %q, want %q", all, keys, want)
	}
}

func TestSeedableNestedFileKeys(t *testing.T) {
	names := []string{"salt-blocks.txt", "salt-state.txt", "erigondb.toml"}
	for _, typ := range slices.Concat(snaptype2.BlockSnapshotTypes, snaptype.CaplinSnapshotTypes) {
		names = append(names, typ.FileName(snaptype.Version{}, 0, 50_000))
		names = append(names, typ.IdxFileNames(0, 50_000)...)
	}
	for _, name := range names {
		key := "caplin/" + name
		t.Run(name, func(t *testing.T) {
			checkSeedableFile(t, "caplin-node", key, true, []string{key})
			if filepath.Ext(name) == ".seg" {
				checkSeedableFile(t, "caplin-node", key, false, []string{key})
			}
		})
	}
}

func TestSeedableBareCaplinStateRange(t *testing.T) {
	for _, typ := range snaptype.CaplinStateSnapshotTypes {
		name := typ.FileName(snaptype.Version{}, 0, 50_000)
		t.Run(name, func(t *testing.T) { checkSeedableFile(t, "caplin-node", name, false, nil) })
	}
	for _, width := range []uint64{100_000, 1_000_000} {
		name := snaptype.BlockRoot.FileName(snaptype.Version{}, 0, width)
		checkSeedableFile(t, "caplin-node", name, false, []string{name})
	}
	name := snaptype.BlockRoot.FileName(snaptype.Version{}, 0, 10_500_000)
	checkSeedableFile(t, "caplin-node", name, false, nil)
}

func TestSeedableAllRootFiles(t *testing.T) {
	for _, name := range []string{"v1.0-accounts.0-32.seg", "oops-000000-000100-headers.seg", "v1.0-000000-000100-nosuchtype.seg"} {
		t.Run(name, func(t *testing.T) { checkSeedableFile(t, "el", name, true, []string{name}) })
	}
}

func TestSeedRPCUnknownELFile(t *testing.T) {
	const name = "v1.0-000000-000100-nosuchtype.seg"
	d := newDownloaderTest(t)
	require.NoError(t, os.WriteFile(filepath.Join(d.dirs.Snap, name), []byte(name), 0o644))
	server, err := NewGrpcServer(d.downloader)
	require.NoError(t, err)
	_, err = server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{name}})
	if err != nil {
		t.Fatalf("Seed(%q) = %v, want success", name, err)
	}
	require.Contains(t, d.downloader.torrentsByName, name)
}

// The seeder mints metainfo asynchronously, so a file that has landed may not
// have one yet. OnValidation reads that absence as "retry on the next sweep";
// the download path must not read the same absence as a verdict on the bytes.
func TestMissingMetainfoDefersRatherThanDiscards(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)

	require.False(download, "a file whose metainfo is merely absent must not be downloaded over")
	require.FileExists(path)
	require.NoFileExists(path + ".part")
}

// The orchestrator's record, not a process-wide marker, says whether this node
// established a name. A file it advertises is not the manifest's to replace,
// however the fleet's phase marker reads.
func TestAdvertisedFileIsKeptWithoutThePhaseMarker(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)

	inv := storagesnapshot.NewInventory()
	require.NoError(inv.AddFile(&storagesnapshot.FileEntry{
		Name:         filepath.Base(name),
		Local:        true,
		Advertisable: true,
	}))
	d.SetInventory(inv)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)

	require.False(download, "an advertised file must not be downloaded over")
	require.FileExists(path)
	requireLoggedForName(t, logs, "keeping local snapshot", name)
}

// A name the record does not vouch for is still the manifest's to replace:
// the inventory being wired must not protect everything under it.
func TestInventoryDoesNotProtectAnUnvouchedName(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)

	inv := storagesnapshot.NewInventory()
	require.NoError(inv.AddFile(&storagesnapshot.FileEntry{
		Name:  filepath.Base(name),
		Local: true,
	}))
	d.SetInventory(inv)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)

	require.True(download)
	require.NoFileExists(path)
}

// Bootstrap enters files the node already holds at LifecycleIndexed: visible in
// AllSnapshots or the Aggregator means bytes on disk with accessors built, from
// a run that served them. Validation has not re-run yet, so they are not
// advertised, but they are not the manifest's to destroy either — a divergence
// there is for the replacement path, which stages and renames, not for a
// discard that leaves a hole.
func TestHeldAndIndexedFileSurvivesADivergentManifest(t *testing.T) {
	require := require.New(t)
	d, logs, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)

	inv := storagesnapshot.NewInventory()
	require.NoError(inv.AddFile(&storagesnapshot.FileEntry{
		Name:  filepath.Base(name),
		Local: true,
	}))
	inv.AdvanceTo(filepath.Base(name), storagesnapshot.LifecycleIndexed)
	d.SetInventory(inv)

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)

	require.False(download, "a file the node holds indexed must not be downloaded over")
	require.FileExists(path)
	requireLoggedForName(t, logs, "keeping local snapshot", name)
}

func TestDiskScanOmitsPrivateBeaconTorrent(t *testing.T) {
	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, privateSegmentName), []byte("local data"), 0o600))
	built, err := BuildTorrentIfNeed(t.Context(), privateSegmentName, source, NewAtomicTorrentFS(source))
	require.NoError(t, err)
	require.True(t, built)
	metainfo, err := os.ReadFile(filepath.Join(source, privateSegmentName+".torrent"))
	require.NoError(t, err)

	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, marked)
			require.NoError(t, os.WriteFile(segment+".torrent", metainfo, 0o600))
			_, err := test.downloader.AddTorrentsFromDisk(t.Context())
			require.NoError(t, err)
			if marked {
				require.Empty(t, registeredNames(test.downloader), "disk scan registered a private torrent")
			} else {
				require.Equal(t, []string{privateSegmentName}, registeredNames(test.downloader))
			}
		})
	}
}

func TestDiskScanRefusesBadPrivateMarker(t *testing.T) {
	test := newDownloaderTest(t)
	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	require.NoError(t, os.Mkdir(marker, 0o700))
	_, err := test.downloader.AddTorrentsFromDisk(t.Context())
	require.ErrorContains(t, err, marker)
}

const (
	privateSegmentName = "v1.1-000020-000030-beaconblocks.seg"
	privateIndexName   = "v1.1-000020-000030-beaconblocks.idx"
)

func registeredNames(d *Downloader) (names []string) {
	for _, tor := range d.torrentClient.Torrents() {
		names = append(names, tor.Name())
	}
	return names
}

func writeSegment(t *testing.T, test *downloaderTest, marked bool) string {
	t.Helper()
	if marked {
		writeMarker(t, test.dirs.Snap)
	}
	segment := filepath.Join(test.dirs.Snap, privateSegmentName)
	require.NoError(t, os.WriteFile(segment, []byte("local data"), 0o600))
	return segment
}

func writeMarker(t *testing.T, snapDir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, snaptype.PrivateMarkerName), []byte("private\n"), 0o600))
}

func requireSeeded(t *testing.T, test *downloaderTest, segment string, marked bool) {
	t.Helper()
	if marked {
		require.NoFileExists(t, segment+".torrent", "metainfo made for a private segment")
		require.Empty(t, registeredNames(test.downloader), "private segment registered")
		return
	}
	require.FileExists(t, segment+".torrent")
	require.Equal(t, []string{privateSegmentName}, registeredNames(test.downloader))
}

func TestDownloadDoesNotSeedKeptPrivateSegment(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, marked)
			markInitialDownloadComplete(t, test.downloader)
			items := []preverifiedSnapshot{{snaptype.Hex2InfoHash("aa"), privateSegmentName}}
			if marked {
				items = append(items, preverifiedSnapshot{snaptype.Hex2InfoHash("bb"), snaptype.PrivateMarkerName})
			}
			require.NoError(t, test.downloader.DownloadSnapshots(t.Context(), items, "testing"))
			requireSeeded(t, test, segment, marked)
		})
	}
}

func TestDownloadDoesNotRegisterPublishedMetainfoOverPrivateSegment(t *testing.T) {
	source := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(source, privateSegmentName), []byte("published!"), 0o600))
	mi, _ := buildAndLoadTorrent(t, source, privateSegmentName)
	published, err := os.ReadFile(filepath.Join(source, privateSegmentName+".torrent"))
	require.NoError(t, err)

	for _, tc := range []struct{ metainfoOnDisk, complete bool }{{true, false}, {true, true}, {false, false}} {
		t.Run(fmt.Sprintf("metainfoOnDisk=%t,initialDownloadComplete=%t", tc.metainfoOnDisk, tc.complete), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			if tc.metainfoOnDisk {
				require.NoError(t, os.WriteFile(segment+".torrent", published, 0o600))
			}
			if tc.complete {
				markInitialDownloadComplete(t, test.downloader)
			}
			require.NoError(t, test.downloader.testStartSingleDownloadNoWait(t.Context(), mi.HashInfoBytes(), privateSegmentName))
			require.FileExists(t, segment, "private segment moved aside")
			require.Empty(t, registeredNames(test.downloader), "private segment registered")
		})
	}
}

func TestDownloadFetchesNoIndexForHeldPrivateSegment(t *testing.T) {
	for _, tc := range []struct{ held, complete bool }{{true, false}, {true, true}, {false, false}, {false, true}} {
		t.Run(fmt.Sprintf("segmentHeld=%t,initialDownloadComplete=%t", tc.held, tc.complete), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			want := []string(nil)
			if !tc.held {
				require.NoError(t, dir.RemoveFile(segment))
				want = []string{privateIndexName, privateSegmentName}
			}
			if tc.complete {
				markInitialDownloadComplete(t, test.downloader)
			}
			require.NoError(t, test.downloader.testStartSingleDownloadNoWait(t.Context(), snaptype.Hex2InfoHash("aa"), privateIndexName))
			require.NoError(t, test.downloader.testStartSingleDownloadNoWait(t.Context(), snaptype.Hex2InfoHash("bb"), privateSegmentName))
			require.ElementsMatch(t, want, registeredNames(test.downloader))
		})
	}
}

func TestDownloadKeepsIncompleteTorrent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		marked bool
	}{
		{privateSegmentName, true},
		{privateIndexName, true},
		{privateSegmentName, false},
		{privateIndexName, false},
		{"v1.1-000020-000030-headers.seg", true},
	} {
		src := t.TempDir()
		mi := publishedSnapshot(t, src, tc.name)
		item := preverifiedSnapshot{Name: tc.name, InfoHash: mi.HashInfoBytes()}
		for _, trigger := range []string{"duplicate", "scan", "seed"} {
			t.Run(fmt.Sprintf("%s/%s/marked=%t", trigger, tc.name, tc.marked), func(t *testing.T) {
				test := newDownloaderTest(t)
				if tc.marked {
					writeMarker(t, test.dirs.Snap)
				}
				server, err := NewGrpcServer(test.downloader)
				require.NoError(t, err)
				items := []preverifiedSnapshot{item}
				if trigger == "duplicate" {
					items = append(items, item)
				}
				files := http.FileServer(http.Dir(src))
				webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/"+tc.name {
						switch trigger {
						case "scan":
							_, err := test.downloader.AddTorrentsFromDisk(t.Context())
							assert.NoError(t, err)
						case "seed":
							_, err := server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{tc.name}})
							assert.NoError(t, err)
						}
					}
					files.ServeHTTP(w, r)
				}))
				t.Cleanup(webseed.Close)
				test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				require.NoError(t, test.downloader.DownloadSnapshots(ctx, items, "test"))
				data, err := os.ReadFile(filepath.Join(test.dirs.Snap, tc.name))
				require.NoError(t, err)
				require.Equal(t, "published", string(data))
			})
		}
	}
}

func TestDownloadSkipsCoveredPrivateRange(t *testing.T) {
	for _, name := range []string{privateSegmentName, privateIndexName} {
		src := t.TempDir()
		mi := publishedSnapshot(t, src, name)
		for _, tc := range []struct {
			segment string
			held    bool
		}{
			{"v1.1-000000-000100-beaconblocks.seg", true},
			{"v1.1-000000-000025-beaconblocks.seg", false},
			{"v1.1-000025-000100-beaconblocks.seg", false},
			{"v1.1-000000-000100-headers.seg", false},
		} {
			t.Run(name+"/"+tc.segment, func(t *testing.T) {
				test := newDownloaderTest(t)
				writeMarker(t, test.dirs.Snap)
				require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, tc.segment), []byte("local"), 0o600))
				webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
				t.Cleanup(webseed.Close)
				test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				items := []preverifiedSnapshot{{Name: name, InfoHash: mi.HashInfoBytes()}}
				require.NoError(t, test.downloader.DownloadSnapshots(ctx, items, "test"))
				path := filepath.Join(test.dirs.Snap, name)
				if tc.held {
					assert.NoFileExists(t, path)
					assert.NoFileExists(t, path+".torrent")
					assert.Empty(t, registeredNames(test.downloader))
				} else {
					require.FileExists(t, path)
				}
			})
		}
	}
}

func TestCrMarkerAfterRegisteredTorrent(t *testing.T) {
	for _, path := range []string{"seed", "disk scan", "download"} {
		t.Run(path, func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, false)
			server, err := NewGrpcServer(test.downloader)
			require.NoError(t, err)
			seed := func() {
				_, err := server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{privateSegmentName}})
				require.NoError(t, err)
			}
			seed()
			require.Equal(t, []string{privateSegmentName}, registeredNames(test.downloader))
			infoHash := test.downloader.torrentClient.Torrents()[0].InfoHash()
			writeMarker(t, test.dirs.Snap)

			switch path {
			case "seed":
				seed()
				require.Empty(t, registeredNames(test.downloader))
				_, err = test.downloader.AddTorrentsFromDisk(t.Context())
			case "disk scan":
				_, err = test.downloader.AddTorrentsFromDisk(t.Context())
			case "download":
				err = test.downloader.testStartSingleDownloadNoWait(t.Context(), infoHash, privateSegmentName)
			}
			require.NoError(t, err)

			require.Empty(t, registeredNames(test.downloader))
			require.FileExists(t, segment)
		})
	}
}

func TestRenamedTorrentDoesNotPublishPrivateSegment(t *testing.T) {
	for _, path := range []string{"disk scan", "seed", "download"} {
		for _, marked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s,marked=%t", path, marked), func(t *testing.T) {
				test := newDownloaderTest(t)
				segment := writeSegment(t, test, marked)
				_, err := BuildTorrentIfNeed(t.Context(), privateSegmentName, test.dirs.Snap, test.downloader.torrentFS)
				require.NoError(t, err)
				renamed := filepath.Join(test.dirs.Snap, "backup.torrent")
				require.NoError(t, os.Rename(segment+".torrent", renamed))
				mi, err := metainfo.LoadFromFile(renamed)
				require.NoError(t, err)

				var published []string
				switch path {
				case "disk scan":
					_, err = test.downloader.AddTorrentsFromDisk(t.Context())
					published = registeredNames(test.downloader)
				case "seed":
					err = test.downloader.AddNewSeedableFile(t.Context(), "backup")
					published = registeredNames(test.downloader)
				case "download":
					err = test.downloader.testStartSingleDownloadNoWait(t.Context(), mi.HashInfoBytes(), "backup")
					published = registeredNames(test.downloader)
				}
				if marked && path == "download" {
					require.ErrorContains(t, err, "private Caplin data")
				} else {
					require.NoError(t, err)
				}

				if marked {
					require.Empty(t, published)
				} else {
					require.NotEmpty(t, published)
				}
				require.FileExists(t, segment)
			})
		}
	}
}

func TestDownloadRefusesLocalTorrentThatNamesPrivateData(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, true)
	mi := renamedSegmentTorrent(t, test, segment, test.dirs.Snap)

	err := test.downloader.DownloadSnapshots(t.Context(), []preverifiedSnapshot{{Name: "backup", InfoHash: mi.HashInfoBytes()}}, "test")

	require.ErrorContains(t, err, "private Caplin data")
	require.Empty(t, registeredNames(test.downloader))
	require.FileExists(t, segment)
}

func TestDownloadBatchEndsWhenStorageRefusesToOpen(t *testing.T) {
	const name = "v1.1-000000-000100-headers.seg"
	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published!"), 0o600))
	mi, _ := buildAndLoadTorrent(t, src, name)

	for _, blocker := range []string{snaptype.PrivateMarkerName, name + ".part"} {
		t.Run(blocker, func(t *testing.T) {
			test := newDownloaderTest(t)
			files := http.FileServer(http.Dir(src))
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = os.Mkdir(filepath.Join(test.dirs.Snap, blocker), 0o700)
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err := test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: name, InfoHash: mi.HashInfoBytes()}}, "test")

			require.ErrorContains(t, err, "not a regular file")
			require.Empty(t, test.downloader.torrentClient.Torrents())
		})
	}
}

func TestDownloadBatchAfterStorageRefusalStartsFresh(t *testing.T) {
	names := []string{"v1.1-000000-000100-headers.seg", "v1.1-000000-000100-bodies.seg"}
	src := t.TempDir()
	items := make([]preverifiedSnapshot, 0, len(names))
	for _, name := range names {
		require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published!"), 0o600))
		mi, _ := buildAndLoadTorrent(t, src, name)
		items = append(items, preverifiedSnapshot{Name: name, InfoHash: mi.HashInfoBytes()})
	}

	test := newDownloaderTest(t)
	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	var requests atomic.Int32
	allRequested := make(chan struct{})
	files := http.FileServer(http.Dir(src))
	webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == int32(len(names)) {
			_ = os.Mkdir(marker, 0o700)
			close(allRequested)
		}
		select {
		case <-allRequested:
		case <-time.After(10 * time.Second):
		}
		files.ServeHTTP(w, r)
	}))
	t.Cleanup(webseed.Close)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}
	download := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		return test.downloader.DownloadSnapshots(ctx, items, "test")
	}

	require.ErrorContains(t, download(), marker)
	require.Eventually(t, func() bool {
		test.downloader.lock.RLock()
		defer test.downloader.lock.RUnlock()
		for _, rejected := range test.downloader.rejections {
			if len(rejected) > 0 {
				return true
			}
		}
		return false
	}, 10*time.Second, 10*time.Millisecond, "the second file was not refused")
	require.NoError(t, dir.RemoveAll(marker))

	require.NoError(t, download())
}

func TestDownloadKeepsLocalDataAfterRefusedOpenSucceedsLater(t *testing.T) {
	const name = "v1.1-000000-000100-headers.seg"
	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published!"), 0o600))
	published, _ := buildAndLoadTorrent(t, src, name)
	webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
	t.Cleanup(webseed.Close)

	test := newDownloaderTest(t)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}
	local := filepath.Join(test.dirs.Snap, name)
	require.NoError(t, os.WriteFile(local, []byte("good local file"), 0o600))
	mi, _ := buildAndLoadTorrent(t, test.dirs.Snap, name)

	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	refused := func() error {
		test.downloader.lock.Lock()
		defer test.downloader.lock.Unlock()
		tor, _, err := test.downloader.addTorrent(name, mi.HashInfoBytes())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(marker, nil, 0o600))
		return test.downloader.applyMetainfo(mi, tor)
	}()
	require.ErrorContains(t, refused, marker)
	require.NoError(t, dir.RemoveFile(marker))
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), name))

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: name, InfoHash: published.HashInfoBytes()}}, "test"))

	got, err := os.ReadFile(local)
	require.NoError(t, err)
	require.Equal(t, "good local file", string(got))
}

type onLogWrite func()

func (f onLogWrite) Write(p []byte) (int, error) {
	f()
	return len(p), nil
}

func TestDiskScanDropsRegisteredTorrentWhenMarkerAppearsDuringScan(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, false)
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), privateSegmentName))
	require.Equal(t, []string{privateSegmentName}, registeredNames(test.downloader))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, "0.torrent"), []byte("malformed"), 0o600))
	test.downloader.logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(onLogWrite(func() { writeMarker(t, test.dirs.Snap) }), log.LogfmtFormat())))
	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	require.NoFileExists(t, marker)

	_, err := test.downloader.AddTorrentsFromDisk(t.Context())

	require.NoError(t, err)
	require.FileExists(t, marker, "the scan did not warn about the malformed torrent")
	require.Empty(t, registeredNames(test.downloader))
	require.FileExists(t, segment)
}

func renamedSegmentTorrent(t *testing.T, test *downloaderTest, segment, dir string) *metainfo.MetaInfo {
	t.Helper()
	_, err := BuildTorrentIfNeed(t.Context(), privateSegmentName, test.dirs.Snap, test.downloader.torrentFS)
	require.NoError(t, err)
	renamed := filepath.Join(dir, "backup.torrent")
	require.NoError(t, os.Rename(segment+".torrent", renamed))
	mi, err := metainfo.LoadFromFile(renamed)
	require.NoError(t, err)
	return mi
}

func TestDownloadDropsRenamedTorrentRegisteredBeforeMarker(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, false)
	mi := renamedSegmentTorrent(t, test, segment, test.dirs.Snap)
	_, err := test.downloader.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.Len(t, registeredNames(test.downloader), 1)
	writeMarker(t, test.dirs.Snap)

	require.ErrorContains(t, test.downloader.testStartSingleDownloadNoWait(t.Context(), mi.HashInfoBytes(), "backup"), "private Caplin data")

	require.Empty(t, registeredNames(test.downloader))
	require.FileExists(t, segment)
}

func TestDiskScanDropsRenamedPrivateTorrentWithChangedSize(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, false)
			renamedSegmentTorrent(t, test, segment, test.dirs.Snap)
			_, err := test.downloader.AddTorrentsFromDisk(t.Context())
			require.NoError(t, err)
			require.Len(t, registeredNames(test.downloader), 1)
			registered := test.downloader.torrentClient.Torrents()[0]
			require.Eventually(t, registered.Seeding, 10*time.Second, 10*time.Millisecond)

			if marked {
				writeMarker(t, test.dirs.Snap)
			}
			require.NoError(t, os.WriteFile(segment, []byte("private data of another size"), 0o600))
			_, err = test.downloader.AddTorrentsFromDisk(t.Context())
			require.NoError(t, err)

			if marked {
				require.False(t, registered.Seeding(), "the torrent still seeds the private segment")
				require.Empty(t, registeredNames(test.downloader))
			} else {
				require.Len(t, registeredNames(test.downloader), 1)
			}
			require.FileExists(t, segment)
		})
	}
}

func requireOneSeeding(t *testing.T, d *Downloader) *torrent.Torrent {
	t.Helper()
	require.Len(t, d.torrentClient.Torrents(), 1)
	tor := d.torrentClient.Torrents()[0]
	require.Eventually(t, tor.Seeding, 10*time.Second, 10*time.Millisecond)
	return tor
}

func TestDiskScanDropsPrivateTorrentWithoutMetainfoFile(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, false)
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), privateSegmentName))
	registered := requireOneSeeding(t, test.downloader)
	writeMarker(t, test.dirs.Snap)
	require.NoError(t, dir.RemoveFile(segment+".torrent"))

	_, err := test.downloader.AddTorrentsFromDisk(t.Context())

	require.NoError(t, err)
	require.False(t, registered.Seeding(), "the torrent still seeds the private segment")
	require.Empty(t, registeredNames(test.downloader))
	require.FileExists(t, segment)
}

func TestDiskScanKeepsPublicTorrentWhoseMetainfoFileNamesPrivateData(t *testing.T) {
	const name = "v1.1-000000-000100-headers.seg"
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, false)
	renamedSegmentTorrent(t, test, segment, test.dirs.Snap)
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), []byte("published!"), 0o600))
	require.NoError(t, test.downloader.AddNewSeedableFile(t.Context(), name))
	registered := requireOneSeeding(t, test.downloader)
	require.NoError(t, os.Rename(filepath.Join(test.dirs.Snap, "backup.torrent"), filepath.Join(test.dirs.Snap, name+".torrent")))
	writeMarker(t, test.dirs.Snap)
	require.NoError(t, os.WriteFile(segment, []byte("private data of another size"), 0o600))

	_, err := test.downloader.AddTorrentsFromDisk(t.Context())

	require.NoError(t, err)
	require.True(t, registered.Seeding(), "the healthy public torrent stopped seeding")
	require.Equal(t, []string{name}, registeredNames(test.downloader))
}

func TestDiskScanCountsIncompleteTorrentWhenMarkerTurnsBad(t *testing.T) {
	const name = "v1.1-000000-000100-headers.seg"
	test := newDownloaderTest(t)
	data := filepath.Join(test.dirs.Snap, name)
	require.NoError(t, os.WriteFile(data, []byte("published!"), 0o600))
	_, err := BuildTorrentIfNeed(t.Context(), name, test.dirs.Snap, test.downloader.torrentFS)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(data, []byte("short"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, "0.torrent"), []byte("malformed"), 0o600))
	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	test.downloader.logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.StreamHandler(onLogWrite(func() {
		require.NoError(t, os.WriteFile(marker, nil, 0o600))
	}), log.LogfmtFormat())))

	incomplete, err := test.downloader.AddTorrentsFromDisk(t.Context())

	require.Equal(t, 1, incomplete)
	require.ErrorContains(t, err, marker)
}

func TestWebseedMetainfoDoesNotOpenPrivateData(t *testing.T) {
	for _, misses := range []int32{0, 1} {
		t.Run(fmt.Sprintf("misses=%d", misses), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			src := t.TempDir()
			mi := renamedSegmentTorrent(t, test, segment, src)
			var requests atomic.Int32
			files := http.FileServer(http.Dir(src))
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) <= misses {
					http.NotFound(w, r)
					return
				}
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err := test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: "backup", InfoHash: mi.HashInfoBytes()}}, "test")

			require.ErrorContains(t, err, "refusing to open private Caplin file")
			require.Empty(t, registeredNames(test.downloader))
			require.Empty(t, test.downloader.torrentClient.Torrents())
		})
	}
}

func TestDownloadCompletesInterruptedPrivatePair(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			require.NoError(t, dir.RemoveFile(segment))
			src := t.TempDir()
			var items []preverifiedSnapshot
			for _, name := range []string{privateIndexName, privateSegmentName} {
				require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published "+name), 0o600))
				mi, _ := buildAndLoadTorrent(t, src, name)
				items = append(items, preverifiedSnapshot{Name: name, InfoHash: mi.HashInfoBytes()})
			}
			webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			d := test.downloader
			require.NoError(t, d.DownloadSnapshots(ctx, items[:1], "test"))
			if restart {
				d.Close()
				var err error
				d, err = New(t.Context(), test.cfg, log.New())
				require.NoError(t, err)
				t.Cleanup(d.Close)
				_, err = d.AddTorrentsFromDisk(ctx)
				require.NoError(t, err)
			}

			require.NoError(t, d.DownloadSnapshots(ctx, items, "test"))
			require.FileExists(t, filepath.Join(test.dirs.Snap, privateIndexName))
			require.FileExists(t, segment)
		})
	}
}

func TestDownloadHashesOrphanPrivateIndex(t *testing.T) {
	for _, onDisk := range []string{"published", "stale", "none"} {
		t.Run("metainfo="+onDisk, func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			src := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(src, privateIndexName), []byte("published index"), 0o600))
			mi, _ := buildAndLoadTorrent(t, src, privateIndexName)
			local := filepath.Join(test.dirs.Snap, privateIndexName)
			switch onDisk {
			case "published":
				published, err := os.ReadFile(filepath.Join(src, privateIndexName+".torrent"))
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(local+".torrent", published, 0o600))
			case "stale":
				require.NoError(t, os.WriteFile(local, []byte("old"), 0o600))
				_, err := BuildTorrentIfNeed(t.Context(), privateIndexName, test.dirs.Snap, test.downloader.torrentFS)
				require.NoError(t, err)
				markInitialDownloadComplete(t, test.downloader)
			case "none":
				markInitialDownloadComplete(t, test.downloader)
			}
			require.NoError(t, os.WriteFile(local, []byte("PRIVATE INDEX!!"), 0o600))
			webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			require.NoError(t, test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: privateIndexName, InfoHash: mi.HashInfoBytes()}}, "test"))

			data, err := os.ReadFile(local)
			require.NoError(t, err)
			require.Equal(t, "published index", string(data), "registered torrents: %v", registeredNames(test.downloader))
		})
	}
}

func TestDownloadKeepsPrivateIndexByRange(t *testing.T) {
	for _, tc := range []struct {
		name, index, segment string
		complete             bool
	}{
		{"majorOnly", "v1-000020-000030-beaconblocks.idx", privateSegmentName, true},
		{"incomplete", "v1-000020-000030-beaconblocks.idx", privateSegmentName, false},
		{"nineDigits", privateIndexName, "v1.1-000020000-000030000-beaconblocks.seg", false},
		{"mixedCase", privateIndexName, "v1.1-000020-000030-BeaconBlocks.seg", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, tc.segment), []byte("private segment"), 0o600))
			local := filepath.Join(test.dirs.Snap, tc.index)
			require.NoError(t, os.WriteFile(local, []byte("PRIVATE INDEX!!"), 0o600))
			if tc.complete {
				markInitialDownloadComplete(t, test.downloader)
			}
			src := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(src, tc.index), []byte("published index"), 0o600))
			mi, _ := buildAndLoadTorrent(t, src, tc.index)
			var requests atomic.Int32
			files := http.FileServer(http.Dir(src))
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			items := []preverifiedSnapshot{{Name: tc.index, InfoHash: mi.HashInfoBytes()}}
			require.NoError(t, test.downloader.DownloadSnapshots(ctx, items, "test"))

			data, err := os.ReadFile(local)
			require.NoError(t, err)
			assert.Equal(t, "PRIVATE INDEX!!", string(data))
			assert.Zero(t, requests.Load())
			assert.Empty(t, registeredNames(test.downloader))
		})
	}
}

func TestDownloadRejectsPrivateSegmentDirectory(t *testing.T) {
	test := newDownloaderTest(t)
	writeMarker(t, test.dirs.Snap)
	require.NoError(t, os.Mkdir(filepath.Join(test.dirs.Snap, privateSegmentName), 0o700))
	items := []preverifiedSnapshot{{Name: privateSegmentName, InfoHash: snaptype.Hex2InfoHash("aa")}}
	err := test.downloader.DownloadSnapshots(t.Context(), items, "test")
	require.ErrorContains(t, err, "not a regular file")
	require.Empty(t, registeredNames(test.downloader))
}

func TestPrivateSegmentListingError(t *testing.T) {
	const index = "missing/" + privateIndexName
	t.Run("download", func(t *testing.T) {
		test := newDownloaderTest(t)
		writeMarker(t, test.dirs.Snap)
		_, _, _, _, err := test.downloader.addPreverifiedSnapshotForDownload(snaptype.Hex2InfoHash("aa"), index)
		assert.ErrorIs(t, err, fs.ErrNotExist)
		assert.Empty(t, registeredNames(test.downloader))
	})
	t.Run("open", func(t *testing.T) {
		test := newDownloaderTest(t)
		writeMarker(t, test.dirs.Snap)
		info := metainfo.Info{Name: index, Length: 1, PieceLength: downloadercfg.DefaultPieceSize, Pieces: make([]byte, metainfo.HashSize)}
		impl, err := test.downloader.torrentStorage.OpenTorrent(t.Context(), &info, metainfo.Hash{1})
		if err == nil && impl.Close != nil {
			require.NoError(t, impl.Close())
		}
		require.ErrorIs(t, err, fs.ErrNotExist)
	})
}

func TestDownloadKeepsOlderPrivatePair(t *testing.T) {
	older := strings.Replace(privateSegmentName, "v1.1-", "v1.0-", 1)
	for _, complete := range []bool{false, true} {
		t.Run(fmt.Sprintf("initialDownloadComplete=%t", complete), func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			src := t.TempDir()
			var items []preverifiedSnapshot
			for _, name := range []string{privateIndexName, privateSegmentName} {
				require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published "+name), 0o600))
				mi, _ := buildAndLoadTorrent(t, src, name)
				items = append(items, preverifiedSnapshot{Name: name, InfoHash: mi.HashInfoBytes()})
			}
			private := map[string]string{older: "PRIVATE SEGMENT", privateIndexName: "PRIVATE INDEX!!"}
			for name, data := range private {
				require.NoError(t, os.WriteFile(filepath.Join(test.dirs.Snap, name), []byte(data), 0o600))
			}
			if complete {
				markInitialDownloadComplete(t, test.downloader)
			}
			webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			assert.NoError(t, test.downloader.DownloadSnapshots(ctx, items, "test"))

			paths, err := filepath.Glob(filepath.Join(test.dirs.Snap, "*-000020-000030-*"))
			require.NoError(t, err)
			onDisk := map[string]string{}
			for _, path := range paths {
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				onDisk[filepath.Base(path)] = string(data)
				if strings.HasSuffix(path, ".torrent") {
					onDisk[filepath.Base(path)] = "metainfo"
				}
			}
			assert.Equal(t, private, onDisk)
			assert.Empty(t, registeredNames(test.downloader))
		})
	}
}

func TestWebseedMetainfoAddsNoIndexToHeldPrivateSegment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		held  bool
		older bool
	}{
		{name: "backup", held: true},
		{name: "backup", held: true, older: true},
		{name: "v1.1-000100-000110-beaconblocks.seg", held: true},
		{name: privateIndexName},
	} {
		t.Run(fmt.Sprintf("name=%s,segmentHeld=%t,older=%t", tc.name, tc.held, tc.older), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			if !tc.held {
				require.NoError(t, dir.RemoveFile(segment))
			}
			if tc.older {
				require.NoError(t, os.Rename(segment, strings.Replace(segment, "v1.1-", "v1.0-", 1)))
			}
			src := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(src, privateIndexName), []byte("published index"), 0o600))
			_, err := BuildTorrentIfNeed(t.Context(), privateIndexName, src, NewAtomicTorrentFS(src))
			require.NoError(t, err)
			published := filepath.Join(src, tc.name+".torrent")
			require.NoError(t, os.Rename(filepath.Join(src, privateIndexName+".torrent"), published))
			mi, err := metainfo.LoadFromFile(published)
			require.NoError(t, err)
			webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err = test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: tc.name, InfoHash: mi.HashInfoBytes()}}, "test")

			if !tc.held {
				require.NoError(t, err)
				require.FileExists(t, filepath.Join(test.dirs.Snap, privateIndexName))
				return
			}
			assert.NoFileExists(t, filepath.Join(test.dirs.Snap, privateIndexName))
			assert.NoFileExists(t, filepath.Join(test.dirs.Snap, privateIndexName+".part"))
			require.ErrorContains(t, err, "refusing to open private Caplin file")
			require.Empty(t, test.downloader.torrentClient.Torrents())
		})
	}
}

func TestDownloadKeepsPublishedPairWithLateIndexMetainfo(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, true)
	require.NoError(t, dir.RemoveFile(segment))
	src := t.TempDir()
	var items []preverifiedSnapshot
	for _, name := range []string{privateIndexName, privateSegmentName} {
		require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published "+name), 0o600))
		mi, _ := buildAndLoadTorrent(t, src, name)
		items = append(items, preverifiedSnapshot{Name: name, InfoHash: mi.HashInfoBytes()})
	}
	var fetches atomic.Int32
	files := http.FileServer(http.Dir(src))
	webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/"+privateIndexName+".torrent" {
			if fetches.Add(1) == 1 {
				http.NotFound(w, r)
				return
			}
			assert.Eventually(t, func() bool {
				exists, err := dir.FileExist(segment)
				return err == nil && exists
			}, 10*time.Second, 10*time.Millisecond)
		}
		files.ServeHTTP(w, r)
	}))
	t.Cleanup(webseed.Close)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, test.downloader.DownloadSnapshots(ctx, items, "test"))

	require.FileExists(t, filepath.Join(test.dirs.Snap, privateIndexName))
	require.FileExists(t, segment)
}

func TestWebseedMetainfoKeepsPrivateIndexWrittenAfterRequest(t *testing.T) {
	for _, withSegment := range []bool{true, false} {
		t.Run(fmt.Sprintf("withSegment=%t", withSegment), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, true)
			require.NoError(t, dir.RemoveFile(segment))
			written := []string{filepath.Join(test.dirs.Snap, privateIndexName)}
			if withSegment {
				written = append(written, segment)
			}
			src := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(src, privateIndexName), []byte("published index"), 0o600))
			mi, _ := buildAndLoadTorrent(t, src, privateIndexName)
			files := http.FileServer(http.Dir(src))
			var writePrivate sync.Once
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/"+privateIndexName+".torrent" {
					writePrivate.Do(func() {
						for _, p := range written {
							assert.NoError(t, os.WriteFile(p, []byte("PRIVATE INDEX!!"), 0o600))
						}
					})
				}
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			err := test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: privateIndexName, InfoHash: mi.HashInfoBytes()}}, "test")

			require.ErrorContains(t, err, "refusing to open private Caplin file")
			data, err := os.ReadFile(filepath.Join(test.dirs.Snap, privateIndexName))
			require.NoError(t, err)
			require.Equal(t, "PRIVATE INDEX!!", string(data))
		})
	}
}

func TestDownloadFetchesMissingPublishedSegmentOfMarkedFolder(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, true)
	require.NoError(t, dir.RemoveFile(segment))
	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, privateSegmentName), []byte("published!"), 0o600))
	mi, _ := buildAndLoadTorrent(t, src, privateSegmentName)
	webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
	t.Cleanup(webseed.Close)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	require.NoError(t, test.downloader.DownloadSnapshots(ctx, []preverifiedSnapshot{{Name: privateSegmentName, InfoHash: mi.HashInfoBytes()}}, "test"))

	require.FileExists(t, segment)
}

func TestSeedRequestSkipsPrivateSegment(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run(fmt.Sprintf("marked=%t", marked), func(t *testing.T) {
			test := newDownloaderTest(t)
			segment := writeSegment(t, test, marked)
			server, err := NewGrpcServer(test.downloader)
			require.NoError(t, err)
			_, err = server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{privateSegmentName}})
			require.NoError(t, err)
			requireSeeded(t, test, segment, marked)
		})
	}
}

func TestSeedRequestRefusesBadPrivateMarker(t *testing.T) {
	test := newDownloaderTest(t)
	segment := writeSegment(t, test, false)
	marker := filepath.Join(test.dirs.Snap, snaptype.PrivateMarkerName)
	require.NoError(t, os.Mkdir(marker, 0o700))
	server, err := NewGrpcServer(test.downloader)
	require.NoError(t, err)
	_, err = server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{privateSegmentName}})
	require.ErrorContains(t, err, marker)
	require.NoFileExists(t, segment+".torrent")
}

func publishedSnapshot(t *testing.T, src, name string) *metainfo.MetaInfo {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte("published"), 0o600))
	mi, _ := buildAndLoadTorrent(t, src, name)
	return mi
}

func requestPrivateSegment(t *testing.T, d *Downloader, trigger string, hash metainfo.Hash) {
	t.Helper()
	switch trigger {
	case "seed":
		server, err := NewGrpcServer(d)
		require.NoError(t, err)
		_, err = server.Seed(t.Context(), &downloaderproto.SeedRequest{Paths: []string{privateSegmentName}})
		require.NoError(t, err)
	case "scan":
		_, err := d.AddTorrentsFromDisk(t.Context())
		require.NoError(t, err)
	case "download":
		require.NoError(t, d.testStartSingleDownloadNoWait(t.Context(), hash, privateSegmentName))
	default:
		t.Fatal(trigger)
	}
}

func TestDownloadBatchAcceptsDroppedCompleteTorrent(t *testing.T) {
	const other = "v1.1-000020-000030-headers.seg"
	src := t.TempDir()
	var items []preverifiedSnapshot
	for _, name := range []string{privateSegmentName, other} {
		mi := publishedSnapshot(t, src, name)
		items = append(items, preverifiedSnapshot{Name: name, InfoHash: mi.HashInfoBytes()})
	}
	for _, trigger := range []string{"seed", "scan"} {
		t.Run(trigger, func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			release := make(chan struct{})
			files := http.FileServer(http.Dir(src))
			webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/"+other {
					select {
					case <-release:
					case <-ctx.Done():
						return
					}
				}
				files.ServeHTTP(w, r)
			}))
			t.Cleanup(webseed.Close)
			test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

			d := test.downloader
			wait, err := d.startSnapshotsDownload(ctx, items, "test")
			require.NoError(t, err)
			first, ok := d.torrentClient.Torrent(items[0].InfoHash)
			require.True(t, ok)
			select {
			case <-first.Complete().On():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requestPrivateSegment(t, d, trigger, items[0].InfoHash)
			require.Equal(t, []string{other}, registeredNames(d))
			close(release)

			failures := 0
			for range 64 {
				if err := wait(ctx); err != nil {
					require.EqualError(t, err, fmt.Sprintf("torrent unexpectedly closed: %q", privateSegmentName))
					failures++
				}
			}
			require.Zero(t, failures)
		})
	}
}

func holdSnapshotData(t *testing.T, test *downloaderTest, src, name string) <-chan struct{} {
	t.Helper()
	started := make(chan struct{})
	signal := sync.OnceFunc(func() { close(started) })
	files := http.FileServer(http.Dir(src))
	webseed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/"+name {
			signal()
			select {
			case <-r.Context().Done():
			case <-t.Context().Done():
			}
			return
		}
		files.ServeHTTP(w, r)
	}))
	t.Cleanup(webseed.Close)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}
	return started
}

func TestPrivateSegmentDropsCancelledDownload(t *testing.T) {
	src := t.TempDir()
	mi := publishedSnapshot(t, src, privateSegmentName)
	for _, trigger := range []string{"seed", "scan", "download"} {
		t.Run(trigger, func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			started := holdSnapshotData(t, test, src, privateSegmentName)

			d := test.downloader
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			wait, err := d.testStartSingleDownload(ctx, mi.HashInfoBytes(), privateSegmentName)
			require.NoError(t, err)
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			cancel()
			require.ErrorIs(t, wait(ctx), context.Canceled)
			require.Equal(t, []string{privateSegmentName}, registeredNames(d))
			path := writeSegment(t, test, false)
			requestPrivateSegment(t, d, trigger, mi.HashInfoBytes())
			require.Empty(t, registeredNames(d))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "local data", string(data))
		})
	}
}

func TestDiskScanDropsDownloadForHeldPrivateRange(t *testing.T) {
	for _, tc := range []struct{ name, download, local string }{
		{"index", privateIndexName, privateSegmentName},
		{"otherVersion", privateSegmentName, "v1.0-000020-000030-beaconblocks.seg"},
		{"widerRange", privateSegmentName, "v1.1-000000-000100-beaconblocks.seg"},
		{"sameSegment", privateSegmentName, privateSegmentName},
		{"sameIndex", privateIndexName, privateIndexName},
	} {
		t.Run(tc.name, func(t *testing.T) {
			test := newDownloaderTest(t)
			writeMarker(t, test.dirs.Snap)
			src := t.TempDir()
			mi := publishedSnapshot(t, src, tc.download)
			started := holdSnapshotData(t, test, src, tc.download)
			d := test.downloader
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			wait, err := d.testStartSingleDownload(ctx, mi.HashInfoBytes(), tc.download)
			require.NoError(t, err)
			defer func() {
				cancel()
				require.ErrorIs(t, wait(ctx), context.Canceled)
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, []string{tc.download}, registeredNames(d))
			require.NoError(t, os.WriteFile(d.filePathForName(tc.local), []byte("local data"), 0o600))
			_, err = d.AddTorrentsFromDisk(ctx)
			require.NoError(t, err)
			require.Empty(t, registeredNames(d))
		})
	}
}

func TestDiskScanDropsCompleteDownloadAfterSegmentRemoval(t *testing.T) {
	test := newDownloaderTest(t)
	writeMarker(t, test.dirs.Snap)
	src := t.TempDir()
	mi := publishedSnapshot(t, src, privateSegmentName)
	webseed := httptest.NewServer(http.FileServer(http.Dir(src)))
	t.Cleanup(webseed.Close)
	test.cfg.WebSeedUrls = []string{webseed.URL + "/"}

	d := test.downloader
	require.NoError(t, d.testStartSingleDownloadAndWait(t.Context(), mi.HashInfoBytes(), privateSegmentName))
	require.NoError(t, dir.RemoveFile(d.filePathForName(privateSegmentName)))
	_, err := d.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.Empty(t, registeredNames(d))
}

func TestDiskScanDropsRejectedPrivateDownload(t *testing.T) {
	test := newDownloaderTest(t)
	writeMarker(t, test.dirs.Snap)
	mi := publishedSnapshot(t, t.TempDir(), privateSegmentName)
	d := test.downloader
	tor, _, _, _, err := d.addPreverifiedSnapshotForDownload(mi.HashInfoBytes(), privateSegmentName)
	require.NoError(t, err)
	require.True(t, tor.Ok)
	part := d.filePathForName(privateSegmentName) + ".part"
	require.NoError(t, os.Mkdir(part, 0o700))
	require.ErrorContains(t, d.applyMetainfo(mi, tor.Value), "not a regular file")
	require.NoError(t, dir.RemoveFile(part))

	_, err = d.AddTorrentsFromDisk(t.Context())
	require.NoError(t, err)
	require.Empty(t, registeredNames(d))
	d.lock.RLock()
	defer d.lock.RUnlock()
	require.Zero(t, len(d.rejections))
}
