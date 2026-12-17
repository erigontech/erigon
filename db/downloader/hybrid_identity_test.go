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
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/merkle"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

// The v2 fields live in the same info dict the v1 infohash is taken over, so
// one file has two different v1 infohashes depending on whether its torrent
// was built hybrid. A hybrid peer and a v1-only peer therefore sit in
// disjoint v1 swarms for identical bytes, and no v2 root can be derived from
// a v1 infohash — reaching one means hashing the content again. Anything that
// treats the flag as additive, or a manifest as translatable, is wrong.
func TestHybridRenamesTheSameBytesInTheV1Swarm(t *testing.T) {
	setPieceSize(t, 32<<10)
	const name = "v1.0-000000-000500-headers.seg"
	size := int(downloadercfg.PieceSize)*2 + 123

	setHybridTorrents(t, false)
	rootV1 := t.TempDir()
	plainBytes := writeSnapshot(t, rootV1, name, size)
	miV1, infoV1 := buildAndLoadTorrent(t, rootV1, name)

	setHybridTorrents(t, true)
	rootHybrid := t.TempDir()
	hybridBytes := writeSnapshot(t, rootHybrid, name, size)
	miHybrid, infoHybrid := buildAndLoadTorrent(t, rootHybrid, name)

	require.Equal(t, plainBytes, hybridBytes, "the two roots must hold the same file")
	require.False(t, infoV1.HasV2())
	require.True(t, infoHybrid.HasV2())

	require.NotEqual(t, miV1.HashInfoBytes(), miHybrid.HashInfoBytes(),
		"same bytes, and the v1 infohash still moves when v2 fields join the info dict")

	spec, err := torrent.TorrentSpecFromMetaInfoErr(miHybrid)
	require.NoError(t, err)
	require.True(t, spec.InfoHashV2.Ok, "the v2 root comes from the content, not from the v1 infohash")
}

// A hybrid torrent carries two hashes that are easy to mistake for each
// other. The v2 infohash is taken over the info dict, so it moves with the
// piece length and resolves a torrent; the per-file pieces root is the merkle
// root of the content alone, so it names the bytes and resolves nothing. A
// manifest that has to locate a torrent needs the first; one that has to say
// what a name's bytes are wants the second.
func TestTheV2InfohashNamesTheTorrentAndThePiecesRootNamesTheBytes(t *testing.T) {
	const name = "v1.0-000000-000500-headers.seg"
	setHybridTorrents(t, true)

	roots := map[string]struct{}{}
	infohashes := map[string]struct{}{}
	for _, pieceSize := range []int64{32 << 10, 64 << 10, 16 << 20} {
		setPieceSize(t, pieceSize)
		root := t.TempDir()
		data := writeSnapshot(t, root, name, 3*(32<<10)+77)
		mi, info := buildAndLoadTorrent(t, root, name)

		files := info.UpvertedFiles()
		require.Len(t, files, 1)
		require.True(t, files[0].PiecesRoot.Ok)

		whole := merkle.NewHash()
		_, _ = whole.Write(data)
		require.Equal(t, whole.Sum(nil), files[0].PiecesRoot.Value[:],
			"the pieces root is the merkle root of the file and needs no torrent to compute")

		spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
		require.NoError(t, err)
		require.True(t, spec.InfoHashV2.Ok)

		roots[string(files[0].PiecesRoot.Value[:])] = struct{}{}
		infohashes[spec.InfoHashV2.Value.HexString()] = struct{}{}
	}

	require.Len(t, roots, 1, "one pieces root across every piece length")
	require.Len(t, infohashes, 3, "a v2 infohash per piece length, so piece length is part of it")
}
