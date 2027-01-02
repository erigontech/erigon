package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/pelletier/go-toml/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
)

func hybridInfo(t *testing.T, name string, data []byte) metainfo.Info {
	t.Helper()
	info := metainfo.Info{Name: name, Length: int64(len(data)), PieceLength: 1 << 14}
	_, err := info.GenerateHybrid(func(metainfo.FileInfo) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	})
	require.NoError(t, err)
	return info
}

func TestSnapshotTorrentKey(t *testing.T) {
	data := []byte("snapshot")
	for _, name := range []string{"v1.0-000000-000500-headers.seg", "idx/v1.0-accounts.0-64.ef"} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			v1 := metainfo.Info{Name: name, Length: int64(len(data)), PieceLength: 1 << 14}
			var err error
			v1.Pieces, err = metainfo.GeneratePieces(bytes.NewReader(data), v1.PieceLength, nil)
			require.NoError(err)

			hybrid := hybridInfo(t, name, data)
			v2 := hybrid
			v2.Pieces, v2.Length = nil, 0
			v2.Name = hybrid.BestName()

			for _, info := range []metainfo.Info{v1, hybrid, v2} {
				infoBytes, err := bencode.Marshal(&info)
				require.NoError(err)
				key, err := snapshotTorrentKey(infoBytes)
				require.NoError(err)
				require.Equal(name, key)
			}
			require.False(v2.HasV1())
		})
	}
}

func TestSnapshotTorrentKeyRejectsMultiFile(t *testing.T) {
	info := metainfo.Info{Name: "d", PieceLength: 1 << 14, Files: []metainfo.FileInfo{
		{Path: []string{"a"}, Length: 1},
		{Path: []string{"b"}, Length: 1},
	}}
	infoBytes, err := bencode.Marshal(&info)
	require.NoError(t, err)
	_, err = snapshotTorrentKey(infoBytes)
	require.ErrorContains(t, err, "expected exactly one file, got 2")
}

func TestSnapshotTorrentKeyRejectsInvalidPiecesRoot(t *testing.T) {
	for _, size := range []int{31, 33} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			info := hybridInfo(t, "a.seg", []byte("snapshot"))
			leaf := info.FileTree.Dir[info.Name]
			leaf.File.PiecesRoot = strings.Repeat("x", size)
			info.FileTree.Dir[info.Name] = leaf
			infoBytes, err := bencode.Marshal(&info)
			require.NoError(t, err)
			var key string
			require.NotPanics(t, func() {
				key, err = snapshotTorrentKey(infoBytes)
			})
			require.Error(t, err, "accepted key %q", key)
		})
	}
}

func includeAllTorrentPaths(t *testing.T) {
	t.Helper()
	prev := dbg.DownloaderOnlyBlocks
	dbg.DownloaderOnlyBlocks = false
	t.Cleanup(func() { dbg.DownloaderOnlyBlocks = prev })
}

func torrentHashesDir(t *testing.T) string {
	t.Helper()
	includeAllTorrentPaths(t)
	oldDir, oldTarget := cobraFlagValues.datadir, targetFile
	t.Cleanup(func() { cobraFlagValues.datadir, targetFile = oldDir, oldTarget })
	cobraFlagValues.datadir = t.TempDir()
	targetFile = filepath.Join(cobraFlagValues.datadir, "chain.toml")
	require.NoError(t, os.WriteFile(targetFile, nil, 0o600))
	return datadir.New(cobraFlagValues.datadir).Snap
}

func writeTargetFile(t *testing.T, hashes map[string]string) {
	t.Helper()
	content, err := toml.Marshal(hashes)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(targetFile, content, 0o600))
}

func writeTestTorrent(t *testing.T, dir, name string, info metainfo.Info) string {
	t.Helper()
	infoBytes, err := bencode.Marshal(&info)
	require.NoError(t, err)
	mi := metainfo.MetaInfo{InfoBytes: infoBytes}
	data, err := bencode.Marshal(&mi)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, name+".torrent"), data, 0o600))
	return mi.HashInfoBytes().String()
}

func runTorrentHashes(t *testing.T) (map[string]string, error) {
	t.Helper()
	var runErr error
	require.NotPanics(t, func() {
		runErr = doPrintTorrentHashes(t.Context(), log.New())
	})
	data, err := os.ReadFile(targetFile)
	require.NoError(t, err)
	var hashes map[string]string
	require.NoError(t, toml.Unmarshal(data, &hashes))
	return hashes, runErr
}

func TestTorrentHashesHybridPaths(t *testing.T) {
	dir := torrentHashesDir(t)
	want := map[string]string{}
	for _, name := range []string{"idx/v1.0-accounts.0-64.ef", "idx/v1.0-storage.0-64.ef"} {
		want[name] = writeTestTorrent(t, dir, name, hybridInfo(t, name, []byte("snapshot")))
	}
	got, err := runTorrentHashes(t)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestTorrentHashesTargetFile(t *testing.T) {
	const merged, tail = "domain/v2.0-accounts.0-64.kv", "domain/v2.0-accounts.64-96.kv"
	oldHash := strings.Repeat("a", 40)
	for _, tc := range []struct {
		name string
		old  func(current map[string]string) map[string]string
	}{
		{"merge made the list shorter", func(current map[string]string) map[string]string {
			return map[string]string{"domain/v1.1-accounts.0-32.kv": oldHash, "domain/v1.1-accounts.32-64.kv": oldHash, tail: current[tail]}
		}},
		{"same length, changed hash", func(current map[string]string) map[string]string {
			return map[string]string{merged: oldHash, tail: current[tail]}
		}},
		{"longer list", func(current map[string]string) map[string]string {
			return map[string]string{tail: current[tail]}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := torrentHashesDir(t)
			want := map[string]string{}
			for _, name := range []string{merged, tail} {
				want[name] = writeTestTorrent(t, dir, name, hybridInfo(t, name, []byte(name)))
			}
			writeTargetFile(t, tc.old(want))
			got, err := runTorrentHashes(t)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestTorrentHashesCoversShortenedRange(t *testing.T) {
	// An old entry whose range several new files cover together is not reported lost, so the shorter
	// list is written. Without the SortFunc in uncoveredEntries the result depends on map order; with
	// covered = files[i].To instead of the running max a new file that ends before an earlier one stops
	// the coverage short.
	for _, tc := range []struct {
		old      string
		torrents []string
	}{
		{"domain/v2.0-accounts.0-256.kv", []string{
			"domain/v2.0-accounts.0-32.kv", "domain/v2.0-accounts.32-64.kv",
			"domain/v2.0-accounts.64-128.kv", "domain/v2.0-accounts.128-256.kv"}},
		{"domain/v2.0-accounts.0-128.kv", []string{
			"domain/v2.0-accounts.0-64.kv", "domain/v2.0-accounts.32-48.kv",
			"domain/v2.0-accounts.64-128.kv"}},
	} {
		t.Run(tc.old, func(t *testing.T) {
			dir := torrentHashesDir(t)
			want := map[string]string{}
			for _, name := range tc.torrents {
				want[name] = writeTestTorrent(t, dir, name, hybridInfo(t, name, []byte(name)))
			}
			writeTargetFile(t, map[string]string{tc.old: strings.Repeat("a", 40)})
			got, err := runTorrentHashes(t)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestTorrentHashesKeepsTargetFile(t *testing.T) {
	const accounts0, accounts32, accounts64 = "domain/v2.0-accounts.0-32.kv", "domain/v2.0-accounts.32-64.kv", "domain/v2.0-accounts.64-96.kv"
	const merged = "domain/v2.0-accounts.0-64.kv"
	for _, tc := range []struct {
		name     string
		torrents []string
		target   []string
		lost     string // an entry the error names, "" when the list is the same
	}{
		{"same list", []string{"a.seg"}, []string{"a.seg"}, ""},
		{"empty snapshot dir", nil, []string{accounts0}, accounts0},
		{"merged state file has no torrent yet", []string{accounts64}, []string{accounts0, accounts32, accounts64}, accounts0},
		{"range covered in part", []string{accounts0, accounts64}, []string{merged, accounts64}, merged},
		{"range covered by another type", []string{"domain/v2.0-storage.0-64.kv"}, []string{accounts0}, accounts0},
		{"range covered by another extension", []string{"domain/v2.0-accounts.0-64.kvi"}, []string{accounts0}, accounts0},
		{"caplin state range not covered", []string{"caplin/v1.0-000050-000100-RandaoMixes.seg"}, []string{"caplin/v1.0-000000-000050-RandaoMixes.seg"}, "caplin/v1.0-000000-000050-RandaoMixes.seg"},
		{"salt file missing", []string{"salt-state.txt"}, []string{"salt-blocks.txt", "salt-state.txt"}, "salt-blocks.txt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := torrentHashesDir(t)
			hashes := map[string]string{}
			for _, name := range tc.target {
				hashes[name] = strings.Repeat("a", 40)
			}
			for _, name := range tc.torrents {
				hash := writeTestTorrent(t, dir, name, hybridInfo(t, name, []byte(name)))
				if _, ok := hashes[name]; ok {
					hashes[name] = hash
				}
			}
			writeTargetFile(t, hashes)
			past := time.Unix(1, 0)
			require.NoError(t, os.Chtimes(targetFile, past, past))
			_, err := runTorrentHashes(t)
			if tc.lost == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.lost)
			}
			stat, err := os.Stat(targetFile)
			require.NoError(t, err)
			require.True(t, stat.ModTime().Equal(past), "target file was written")
		})
	}
}

func TestTorrentHashesDuplicate(t *testing.T) {
	dir := torrentHashesDir(t)
	info := hybridInfo(t, "a.seg", []byte("snapshot"))
	hash := writeTestTorrent(t, dir, "a.seg", info)
	writeTestTorrent(t, dir, "copy.seg", info)
	got, err := runTorrentHashes(t)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a.seg": hash}, got)
}

func TestTorrentHashesConflict(t *testing.T) {
	dir := torrentHashesDir(t)
	first := writeTestTorrent(t, dir, "a.seg", hybridInfo(t, "a.seg", []byte("first")))
	second := writeTestTorrent(t, dir, "copy.seg", hybridInfo(t, "a.seg", []byte("second")))
	require.NotEqual(t, first, second)
	_, err := runTorrentHashes(t)
	require.ErrorContains(t, err, "a.seg")
	require.ErrorContains(t, err, first)
	require.ErrorContains(t, err, second)
}

func TestTorrentHashesRejectsV2Only(t *testing.T) {
	dir := torrentHashesDir(t)
	const name = "idx/v1.0-accounts.0-64.ef"
	info := hybridInfo(t, name, []byte("snapshot"))
	info.Pieces, info.Length = nil, 0
	info.Name = info.BestName()
	require.False(t, info.HasV1())
	writeTestTorrent(t, dir, name, info)
	got, err := runTorrentHashes(t)
	require.ErrorContains(t, err, name, "wrote %v", got)
}

func TestTorrentHashesNamesInvalidTorrent(t *testing.T) {
	for _, v2Only := range []bool{false, true} {
		t.Run(strconv.FormatBool(v2Only), func(t *testing.T) {
			dir := torrentHashesDir(t)
			info := metainfo.Info{Name: "d.seg", PieceLength: 1 << 14, Files: []metainfo.FileInfo{
				{Path: []string{"a"}, Length: 1},
				{Path: []string{"b"}, Length: 1},
			}}
			_, err := info.GenerateHybrid(func(metainfo.FileInfo) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader([]byte("x"))), nil
			})
			require.NoError(t, err)
			if v2Only {
				info.Pieces, info.Files = nil, nil
				require.False(t, info.HasV1())
			}
			writeTestTorrent(t, dir, "d.seg", info)
			_, err = runTorrentHashes(t)
			require.ErrorContains(t, err, `"d.seg"`)
		})
	}
}
