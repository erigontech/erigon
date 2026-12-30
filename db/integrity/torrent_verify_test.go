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

package integrity

import (
	"bytes"
	"context"
	"crypto/sha1"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	dir2 "github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
)

func writeTorrentPair(t *testing.T, dir, name string, corrupt bool) {
	t.Helper()
	dataPath := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(dataPath), 0o755))
	require.NoError(t, os.WriteFile(dataPath, bytes.Repeat([]byte{0xAA}, 1024), 0o644))
	writeTorrentFile(t, dataPath)
	if corrupt {
		require.NoError(t, os.WriteFile(dataPath, bytes.Repeat([]byte{0xBB}, 1024), 0o644))
	}
}

func writeTorrentFile(t *testing.T, dataPath string) {
	t.Helper()
	info := metainfo.Info{PieceLength: 16 * 1024}
	require.NoError(t, info.BuildFromFilePath(dataPath))
	writeTorrentInfo(t, dataPath, info)
}

func writeTorrentInfo(t *testing.T, dataPath string, info metainfo.Info) {
	t.Helper()
	infoBytes, err := bencode.Marshal(info)
	require.NoError(t, err)
	writeTorrentInfoBytes(t, dataPath, infoBytes)
}

func writeTorrentInfoBytes(t *testing.T, dataPath string, infoBytes []byte) {
	t.Helper()

	f, err := os.Create(dataPath + ".torrent")
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, (&metainfo.MetaInfo{InfoBytes: infoBytes}).Write(f))
}

// A corrupt pair in a subdir must fail verification — proving the scan
// descends below the top level rather than globbing it flat.
func TestVerifyTorrentFilesVisitsSubdirs(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, filepath.Join("caplin", "test.seg"), true)

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
}

func TestVerifyTorrentFilesVisitsTopLevel(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", true)

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
}

func TestVerifyTorrentFilesValidPairs(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", false)
	writeTorrentPair(t, dir, filepath.Join("caplin", "test.seg"), false)

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.NoError(t, err)
}

func TestVerifyTorrentFilesRejectsV2OnlyTorrent(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	require.NoError(t, os.WriteFile(dataPath, bytes.Repeat([]byte{0xaa}, 1024), 0o644))
	infoBytes := []byte(fmt.Sprintf("d9:file treed8:test.segd0:d6:lengthi1024e11:pieces root32:%seee12:meta versioni2e4:name8:test.seg12:piece lengthi16384ee", make([]byte, 32)))
	f, err := os.Create(dataPath + ".torrent")
	require.NoError(t, err)
	require.NoError(t, (&metainfo.MetaInfo{InfoBytes: infoBytes}).Write(f))
	require.NoError(t, f.Close())

	var verifyErr error
	require.NotPanics(t, func() {
		verifyErr = VerifyTorrentFiles(t.Context(), dir, true, log.New())
	})
	require.Error(t, verifyErr)
}

func TestVerifyTorrentFilesRejectsOverflowingPieceCount(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	const totalLength = int64(1 << 20)
	const pieceLength = int64(1<<63 - 1)
	require.NoError(t, os.WriteFile(dataPath, nil, 0o644))
	require.NoError(t, os.Truncate(dataPath, totalLength))
	writeTorrentInfo(t, dataPath, metainfo.Info{Name: filepath.Base(dataPath), Length: totalLength, PieceLength: pieceLength})

	var verified bool
	var verifyErr error
	require.NotPanics(t, func() {
		verifyErr = verifyTorrentFiles(t.Context(), dir, true, log.New(), func(verifiedFile, os.FileInfo) { verified = true })
	})
	require.Error(t, verifyErr)
	require.False(t, verified)
}

func TestVerifyTorrentFilesAcceptsEmptyV1Torrent(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	require.NoError(t, os.WriteFile(dataPath, nil, 0o644))
	writeTorrentInfo(t, dataPath, metainfo.Info{Name: filepath.Base(dataPath)})

	var verified bool
	err := verifyTorrentFiles(t.Context(), dir, true, log.New(), func(verifiedFile, os.FileInfo) { verified = true })
	require.NoError(t, err)
	require.True(t, verified)
}

func TestVerifyTorrentFilesRejectsHybridPieceLayout(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	data := []byte{0xaa, 0xbb}
	require.NoError(t, os.WriteFile(dataPath, data, 0o644))
	pieceHash := sha1.Sum(data)
	infoBytes := []byte(fmt.Sprintf("d9:file treed1:ad0:d6:lengthi1eee1:bd0:d6:lengthi1eeee6:lengthi2e12:meta versioni2e4:name8:test.seg12:piece lengthi16e6:pieces20:%se", pieceHash[:]))
	writeTorrentInfoBytes(t, dataPath, infoBytes)

	var verified bool
	var verifyErr error
	require.NotPanics(t, func() {
		verifyErr = verifyTorrentFiles(t.Context(), dir, true, log.New(), func(verifiedFile, os.FileInfo) { verified = true })
	})
	require.Error(t, verifyErr)
	require.False(t, verified)
}

func TestVerifyTorrentFilesRejectsV2TreeWithZeroPieceLength(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	require.NoError(t, os.WriteFile(dataPath, []byte{0xaa}, 0o644))
	writeTorrentInfo(t, dataPath, metainfo.Info{
		Name:        filepath.Base(dataPath),
		PieceLength: 0,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{Dir: map[string]metainfo.FileTree{
			"test.seg": {File: metainfo.FileTreeFile{Length: 1}},
		}},
	})

	var verified bool
	var verifyErr error
	require.NotPanics(t, func() {
		verifyErr = verifyTorrentFiles(t.Context(), dir, true, log.New(), func(verifiedFile, os.FileInfo) { verified = true })
	})
	require.Error(t, verifyErr)
	require.False(t, verified)
}

func TestVerifyTorrentFilesRejectsMissingPieceHashes(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "test.seg")
	require.NoError(t, os.WriteFile(dataPath, bytes.Repeat([]byte{0xaa}, 1024), 0o644))
	info := metainfo.Info{Name: filepath.Base(dataPath), Length: 1024, PieceLength: 16 * 1024}
	infoBytes, err := bencode.Marshal(info)
	require.NoError(t, err)
	f, err := os.Create(dataPath + ".torrent")
	require.NoError(t, err)
	require.NoError(t, (&metainfo.MetaInfo{InfoBytes: infoBytes}).Write(f))
	require.NoError(t, f.Close())

	var verified bool
	err = verifyTorrentFiles(t.Context(), dir, true, log.New(), func(verifiedFile, os.FileInfo) { verified = true })
	require.Error(t, err)
	require.False(t, verified)
}

func TestVerifyTorrentFilesRecordsResolvedReadPath(t *testing.T) {
	dir := t.TempDir()
	targetOne := filepath.Join(dir, "one.data")
	targetTwo := filepath.Join(dir, "two.data")
	alias := filepath.Join(dir, "alias.seg")
	require.NoError(t, os.WriteFile(targetOne, bytes.Repeat([]byte{0xaa}, 1024), 0o644))
	require.NoError(t, os.WriteFile(targetTwo, bytes.Repeat([]byte{0xbb}, 1024), 0o644))
	require.NoError(t, os.Symlink(targetOne, alias))
	writeTorrentFile(t, alias)

	var callbackPath string
	var callbackErr error
	err := verifyTorrentFiles(t.Context(), dir, true, log.New(), func(file verifiedFile, _ os.FileInfo) {
		callbackPath = file.path
		callbackErr = dir2.RemoveFile(alias)
		if callbackErr == nil {
			callbackErr = os.Symlink(targetTwo, alias)
		}
	})
	require.NoError(t, err)
	require.NoError(t, callbackErr)
	require.Equal(t, cachePath(targetOne), callbackPath)
}

func TestVerifyTorrentFilesRejectsTrailingBytes(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", false)
	f, err := os.OpenFile(filepath.Join(dir, "test.seg"), os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.Write([]byte{0xCC})
	require.NoError(t, err)
	require.NoError(t, f.Close())

	err = VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
}

// Without failFast every file is still verified, but the run must report the
// failures it collected instead of exiting as a clean verification.
func TestVerifyTorrentFilesWithoutFailFast(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "corrupt.seg", true)
	writeTorrentPair(t, dir, "alsoCorrupt.seg", true)
	writeTorrentPair(t, dir, filepath.Join("caplin", "valid.seg"), false)

	err := VerifyTorrentFiles(context.Background(), dir, false, log.New())
	require.Error(t, err)
	// Both corrupt files counted: the run went past the first failure.
	require.ErrorContains(t, err, "2 file(s) failed verification")
}

// An interrupted run must not be reported as a successful verification. This pins the
// outcome, not the mechanism: here the workers themselves observe the cancellation,
// while the post-Wait re-check covers a cancellation that lands after they all finish.
func TestVerifyTorrentFilesCancelled(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", false)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := VerifyTorrentFiles(ctx, dir, false, log.New())
	require.ErrorIs(t, err, context.Canceled)
}

// An unreadable root must not be reported as a successful verification.
func TestVerifyTorrentFilesUnreadableRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")

	err := VerifyTorrentFiles(context.Background(), dir, false, log.New())
	require.Error(t, err)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Putting the snapshots dir on another disk via a symlink is a supported
// layout, so the scan must resolve it instead of reporting an empty run.
func TestVerifyTorrentFilesSymlinkedRoot(t *testing.T) {
	tmp := t.TempDir()
	target := filepath.Join(tmp, "target")
	writeTorrentPair(t, target, "test.seg", true)

	link := filepath.Join(tmp, "snapshots")
	require.NoError(t, os.Symlink(target, link))

	err := VerifyTorrentFiles(context.Background(), link, true, log.New())
	require.Error(t, err)
}

// Same for an individual subtree: a symlinked caplin/ must still be descended into.
func TestVerifyTorrentFilesSymlinkedSubdir(t *testing.T) {
	tmp := t.TempDir()
	target := filepath.Join(tmp, "target")
	writeTorrentPair(t, target, "test.seg", true)

	dir := filepath.Join(tmp, "snapshots")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	require.NoError(t, os.Symlink(target, filepath.Join(dir, "caplin")))

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
}

// A path the scan cannot resolve may hide any number of torrents, so the run
// must fail rather than report a complete verification over what it did reach —
// while still verifying the files it could reach.
func TestVerifyTorrentFilesUnresolvableSubdir(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "corrupt.seg", true)
	require.NoError(t, os.Symlink(filepath.Join(dir, "gone"), filepath.Join(dir, "caplin")))

	err := VerifyTorrentFiles(context.Background(), dir, false, log.New())
	require.Error(t, err)
	require.ErrorContains(t, err, "1 unreadable path(s)")
	require.ErrorContains(t, err, "1 file(s) failed verification")
}

// failFast governs the mismatch behaviour only, so an unresolvable path must
// still leave everything the scan did reach verified.
func TestVerifyTorrentFilesUnresolvableSubdirFailFast(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "corrupt.seg", true)
	require.NoError(t, os.Symlink(filepath.Join(dir, "gone"), filepath.Join(dir, "caplin")))

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
	require.ErrorContains(t, err, "hash mismatch")
}

// A data file that exists but cannot be stat'ed must be skipped and reported
// instead of aborting the run before a single piece hash is checked. It hides no
// torrents, so it counts once, as a data file — never also as an unreadable path.
func TestVerifyTorrentFilesUnreadableDataFile(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "corrupt.seg", true)

	// Self-referential data file: its .torrent is intact, but stat fails with
	// ELOOP rather than NotExist.
	writeTorrentPair(t, dir, "loop.seg", false)
	loop := filepath.Join(dir, "loop.seg")
	require.NoError(t, dir2.RemoveFile(loop))
	require.NoError(t, os.Symlink(loop, loop))

	err := VerifyTorrentFiles(context.Background(), dir, false, log.New())
	require.Error(t, err)
	require.ErrorContains(t, err, "1 unreadable data file(s)")
	require.NotContains(t, err.Error(), "unreadable path(s)")
	// The reachable file was still verified rather than skipped by the abort.
	require.ErrorContains(t, err, "1 file(s) failed verification")
}

// An interrupted run must report what the scan and the workers already found,
// not collapse to the bare cancellation.
func TestVerifyTorrentFilesCancelledKeepsScanError(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", false)
	require.NoError(t, os.Symlink(filepath.Join(dir, "gone"), filepath.Join(dir, "caplin")))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := VerifyTorrentFiles(ctx, dir, false, log.New())
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "1 unreadable path(s)")
}

// Cancellation must be observed while iterating a directory's own entries, not
// only when descending into a subdirectory: the flat dirs are the largest ones.
func TestCollectTorrentFilesCancelledFlatDir(t *testing.T) {
	dir := t.TempDir()
	const total = 64
	for i := range total {
		name := filepath.Join(dir, fmt.Sprintf("f%02d.seg.torrent", i))
		require.NoError(t, os.WriteFile(name, nil, 0o644))
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	files, err := collectTorrentFiles(ctx, dir, log.New())
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, len(files), total)
}

// A symlink pointing back at an ancestor must not send the scan into unbounded
// recursion; the resolved-path guard stops it and the reachable files still verify.
func TestVerifyTorrentFilesSymlinkCycle(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", true)
	require.NoError(t, os.Symlink(dir, filepath.Join(dir, "loop")))

	err := VerifyTorrentFiles(context.Background(), dir, true, log.New())
	require.Error(t, err)
	require.ErrorContains(t, err, "hash mismatch")
}

// An empty directory still has to honour cancellation: the early returns must not
// report a cancelled run as a clean one.
func TestVerifyTorrentFilesCancelledEmptyDir(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := VerifyTorrentFiles(ctx, t.TempDir(), false, log.New())
	require.ErrorIs(t, err, context.Canceled)
}

// A directory holding torrents but no data files takes the second early return,
// which must preserve cancellation too.
func TestVerifyTorrentFilesCancelledNoDataFiles(t *testing.T) {
	dir := t.TempDir()
	writeTorrentPair(t, dir, "test.seg", false)
	require.NoError(t, dir2.RemoveFile(filepath.Join(dir, "test.seg")))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := VerifyTorrentFiles(ctx, dir, false, log.New())
	require.ErrorIs(t, err, context.Canceled)
}

// Cancelling a non-fail-fast run must read as a shutdown, not as corruption:
// the operator gets the cancellation, never "N file(s) failed verification".
func TestVerifyTorrentFilesCancelledIsNotCorruption(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.seg", "b.seg", "c.seg"} {
		writeTorrentPair(t, dir, name, false)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := VerifyTorrentFiles(ctx, dir, false, log.New())
	require.ErrorIs(t, err, context.Canceled)
	require.NotContains(t, err.Error(), "failed verification")
}
