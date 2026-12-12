package downloader

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

func setHybridTorrents(t *testing.T, on bool) {
	prev := dbg.DownloaderHybridTorrents
	dbg.DownloaderHybridTorrents = on
	t.Cleanup(func() { dbg.DownloaderHybridTorrents = prev })
}

func setPieceSize(t *testing.T, size int64) {
	prev := downloadercfg.PieceSize
	downloadercfg.PieceSize = size
	t.Cleanup(func() { downloadercfg.PieceSize = prev })
}

func writeSnapshot(t *testing.T, root, name string, size int) []byte {
	data := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{byte(size)}).Read(data)
	path := filepath.Join(root, filepath.FromSlash(name))
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, data, 0o644))
	return data
}

func buildAndLoadTorrent(t *testing.T, root, name string) (*metainfo.MetaInfo, metainfo.Info) {
	created, err := BuildTorrentIfNeed(t.Context(), name, root, NewAtomicTorrentFS(root))
	require.NoError(t, err)
	require.True(t, created)
	mi, err := metainfo.LoadFromFile(filepath.Join(root, filepath.FromSlash(name)+".torrent"))
	require.NoError(t, err)
	info, err := mi.UnmarshalInfo()
	require.NoError(t, err)
	return mi, info
}

func TestBuildTorrentIfNeedMakesHybridMetainfo(t *testing.T) {
	setHybridTorrents(t, true)
	setPieceSize(t, 32<<10)
	pieceLength := int(downloadercfg.PieceSize)
	for _, size := range []int{1, merkle.BlockSize + 1, pieceLength, 2*pieceLength + 123} {
		require := require.New(t)
		root := t.TempDir()
		const name = "v1.0-000000-000500-headers.seg"
		data := writeSnapshot(t, root, name, size)
		mi, info := buildAndLoadTorrent(t, root, name)

		require.True(info.HasV1())
		require.True(info.HasV2())
		require.False(info.IsDir())
		require.Equal(name, info.Name)
		require.EqualValues(size, info.Length)
		require.EqualValues(pieceLength, info.PieceLength)
		v1Pieces, err := metainfo.GeneratePieces(bytes.NewReader(data), downloadercfg.PieceSize, nil)
		require.NoError(err)
		require.Equal(v1Pieces, info.Pieces)

		files := info.UpvertedFiles()
		require.Len(files, 1)
		require.Empty(files[0].BestPath())
		require.True(files[0].PiecesRoot.Ok)
		wholeFile := merkle.NewHash()
		_, _ = wholeFile.Write(data)
		require.Equal(wholeFile.Sum(nil), files[0].PiecesRoot.Value[:])
		require.NoError(metainfo.ValidatePieceLayers(mi.PieceLayers, &info.FileTree, info.PieceLength))

		spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
		require.NoError(err)
		require.True(spec.InfoHashV2.Ok)
	}
}

func TestBuildTorrentIfNeedV1WhenHybridOff(t *testing.T) {
	setHybridTorrents(t, false)
	setPieceSize(t, 32<<10)
	root := t.TempDir()
	const name = "v1.0-000000-000500-headers.seg"
	writeSnapshot(t, root, name, 3)
	mi, info := buildAndLoadTorrent(t, root, name)
	require.False(t, info.HasV2())
	require.EqualValues(t, 32<<10, info.PieceLength)
	require.Equal(t, name, info.Name)
	require.Equal(t, metainfo.AnnounceList(Trackers), mi.AnnounceList)
}

// A nested name is a nested v2 file tree, laid out at the same path as the v1 name.
func TestBuildTorrentIfNeedNestedNameIsHybrid(t *testing.T) {
	setHybridTorrents(t, true)
	require := require.New(t)
	root := t.TempDir()
	const name = "idx/v1.0-accounts.0-64.ef"
	writeSnapshot(t, root, name, 3)
	_, info := buildAndLoadTorrent(t, root, name)
	require.True(info.HasV2())
	require.Equal(name, info.Name)
	files := info.UpvertedFiles()
	require.Len(files, 1)
	require.Equal(name, path.Join(append([]string{info.BestName()}, files[0].BestPath()...)...))
}

func TestBuildChainTomlTorrentStaysV1(t *testing.T) {
	setHybridTorrents(t, true)
	require := require.New(t)
	snapDir := t.TempDir()
	require.NoError(os.WriteFile(ChainTomlPath(snapDir), []byte("[a]\n"), 0o644))
	_, err := BuildChainTomlTorrent(snapDir, NewAtomicTorrentFS(snapDir))
	require.NoError(err)
	mi, err := metainfo.LoadFromFile(ChainTomlPath(snapDir) + ".torrent")
	require.NoError(err)
	info, err := mi.UnmarshalInfo()
	require.NoError(err)
	require.NoError(validateChainTomlInfo(&info))
}

func TestHybridSnapshotVerifiesComplete(t *testing.T) {
	setHybridTorrents(t, true)
	setPieceSize(t, 32<<10)
	for _, name := range []string{"v1.0-000000-000500-headers.seg", "idx/v1.0-accounts.0-64.ef"} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			test := newDownloaderTest(t)
			writeSnapshot(t, test.dirs.Snap, name, 2*int(downloadercfg.PieceSize)+123)
			require.NoError(test.downloader.AddNewSeedableFile(t.Context(), name))
			require.NoError(test.downloader.VerifyData(test.downloader.ctx, nil, false))
			require.NoError(test.downloader.VerifyData(test.downloader.ctx, nil, true))
			tt, ok := test.downloader.torrentsByName[name]
			require.True(ok)
			require.True(tt.Info().HasV2())
			require.True(tt.Complete().Bool())
		})
	}
}

func TestHybridSnapshotVerifyFindsCorruption(t *testing.T) {
	setHybridTorrents(t, true)
	setPieceSize(t, 32<<10)
	for _, name := range []string{"v1.0-000000-000500-headers.seg", "idx/v1.0-accounts.0-64.ef"} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			test := newDownloaderTest(t)
			data := writeSnapshot(t, test.dirs.Snap, name, 2*int(downloadercfg.PieceSize)+123)
			require.NoError(test.downloader.AddNewSeedableFile(t.Context(), name))

			data[downloadercfg.PieceSize] ^= 1
			require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, filepath.FromSlash(name)), data, 0o644))
			err := test.downloader.VerifyData(test.downloader.ctx, []string{name}, true)
			require.ErrorContains(err, "hash mismatch at piece 1, file: "+name)
			err = test.downloader.VerifyData(test.downloader.ctx, []string{name}, false)
			require.ErrorContains(err, "verifying "+name+": torrent not complete")
		})
	}
}

func TestWithoutV2MatchesV1Metainfo(t *testing.T) {
	const pieceLength = 2 << 20
	for _, size := range []int{0, 1, pieceLength, 5<<20 + 7} {
		require := require.New(t)
		root := t.TempDir()
		const name = "domain/v1.0-accounts.0-1.kv"
		writeSnapshot(t, root, name, size)
		path := filepath.Join(root, filepath.FromSlash(name))
		hybrid, err := newMetaInfoFromFile(path, name, true, pieceLength)
		require.NoError(err)
		v1, err := newMetaInfoFromFile(path, name, false, pieceLength)
		require.NoError(err)

		stripped, err := withoutV2(hybrid)
		require.NoError(err)
		require.Equal(v1.HashInfoBytes(), stripped.HashInfoBytes(), "size %d", size)
		require.Nil(stripped.PieceLayers)
	}
}
