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

package downloader

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/snaptype"
)

func writeSnapFile(t *testing.T, d *Downloader, name string) string {
	t.Helper()
	path := d.filePathForName(snapshotName(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
	return path
}

// An accessor's offsets only mean anything against the bytes it was built from.
// Discarding a primary for re-download while its accessors stay leaves them
// indexing a generation that is gone, and the replacement is then read through
// them. Their own version prefix is independent of the primary's, so the set is
// matched on coordinate and extension rather than named.
func TestInvalidateDataDiscardsThePrimarysAccessors(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)
	accessor := writeSnapFile(t, d, "domain/v1.2-accounts.0-1024.kvei")
	bt := writeSnapFile(t, d, "domain/v2.0-accounts.0-1024.bt")

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path)
	require.NoFileExists(accessor, "the .kvei indexes bytes that are gone")
	require.NoFileExists(bt, "the .bt indexes bytes that are gone")
}

// A coordinate groups more than one set: a domain's .kv, its history .v and its
// index .ef all carry the same (type, from, to). Only the accessors built from
// the discarded primary's own bytes go with it — the others are independent
// primaries that nothing has invalidated.
func TestInvalidateDataKeepsIndependentPrimariesOfTheSameCoordinate(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	contradictManifestHash(t, d, name)
	history := writeSnapFile(t, d, "history/v2.1-accounts.0-1024.v")
	idx := writeSnapFile(t, d, "idx/v3.1-accounts.0-1024.ef")
	historyAccessor := writeSnapFile(t, d, "accessor/v1.2-accounts.0-1024.vi")
	for _, n := range []string{"history/v2.1-accounts.0-1024.v", "idx/v3.1-accounts.0-1024.ef", "accessor/v1.2-accounts.0-1024.vi"} {
		_, err := BuildTorrentIfNeed(t.Context(), n, d.snapDir(), d.torrentFS)
		require.NoError(err)
	}

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path)
	require.FileExists(history, "the history .v is its own primary")
	require.FileExists(idx, "the index .ef is its own primary")
	require.FileExists(historyAccessor, "the .vi was built from the .v, not the .kv")
	for _, p := range []string{history, idx, historyAccessor} {
		require.FileExists(p+".torrent", "a surviving file keeps the hash of its own bytes")
	}
}

// A .torrent describes the bytes it was built from. Invalidation throws those
// bytes away, so the sidecar outliving them measures the replacement against a
// generation that was deliberately discarded — and because a present .torrent
// is what stops the seeder minting a new one, the mismatch never heals. The
// retire path already pairs every removal with its sidecar; invalidation must
// too.
func TestInvalidateDataDiscardsTheMetainfoOfWhatItRemoved(t *testing.T) {
	require := require.New(t)
	d, _, name, path := newLocalSnapshotTest(t)
	accessor := writeSnapFile(t, d, "domain/v1.2-accounts.0-1024.kvei")

	for _, n := range []string{string(name), "domain/v1.2-accounts.0-1024.kvei"} {
		_, err := BuildTorrentIfNeed(t.Context(), n, d.snapDir(), d.torrentFS)
		require.NoError(err)
		require.FileExists(d.metainfoFilePathForName(snapshotName(n)))
	}

	_, download := prepareLocalDataForDownload(t, d, snaptype.Hex2InfoHash("aa"), name)
	require.True(download)

	require.NoFileExists(path)
	require.NoFileExists(accessor)
	require.NoFileExists(path+".torrent",
		"the primary's hash describes discarded bytes")
	require.NoFileExists(accessor+".torrent",
		"the accessor's hash describes discarded bytes")
}

// The accessor sweep is justified by the primary's bytes being replaced. On a
// first download there are none, and accessors already on disk arrived by
// download of their own — sweeping them destroys canonical data to make way
// for a file that was never there.
func TestInvalidateDataLeavesAccessorsWhenThePrimaryHasNoData(t *testing.T) {
	require := require.New(t)
	d := newDownloaderTest(t).downloader

	primary := "domain/v2.0-accounts.0-1024.kv"
	accessor := writeSnapFile(t, d, "domain/v2.0-accounts.0-1024.bt")
	require.NoFileExists(d.filePathForName(snapshotName(primary)))

	d.lock.Lock()
	err := d.invalidateData(snapshotName(primary), snaptype.Hex2InfoHash("aa"))
	d.lock.Unlock()
	require.NoError(err)

	require.FileExists(accessor,
		"a downloaded accessor must survive a primary that had nothing to invalidate")
}

// Deleting an accessor's bytes behind its own completed torrent leaves that
// torrent reporting complete with nothing on disk, so nothing fetches it again
// and only a local rebuild fills the hole — with bytes that are not canonical.
// The sweep has to hand the name back to the downloader.
func TestInvalidateDataDropsTheTorrentOfEachAccessorItDeletes(t *testing.T) {
	require := require.New(t)
	d, _, name, _ := newLocalSnapshotTest(t)
	const accessor = "domain/v2.0-accounts.0-1024.bt"
	writeSnapFile(t, d, accessor)

	d.lock.Lock()
	_, _, err := d.addTorrent(accessor, snaptype.Hex2InfoHash("bb"))
	require.NoError(err)
	_, registered := d.torrentsByName[snapshotNameKey(accessor)]
	d.lock.Unlock()
	require.True(registered, "precondition: the accessor has a torrent of its own")

	d.lock.Lock()
	err = d.invalidateData(name, snaptype.Hex2InfoHash("aa"))
	d.lock.Unlock()
	require.NoError(err)

	d.lock.RLock()
	_, stillRegistered := d.torrentsByName[snapshotNameKey(accessor)]
	d.lock.RUnlock()
	require.False(stillRegistered,
		"a deleted accessor must stop being a complete torrent, or nothing re-downloads it")
}
