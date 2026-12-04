package downloader

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/downloader/downloadercfg"
)

func TestBuildTorrentIfNeedMakesHybridMetainfo(t *testing.T) {
	const pieceLength = downloadercfg.DefaultPieceSize
	for _, tc := range []struct {
		name string
		size int
	}{
		{"v1.0-000000-000500-headers.seg", 1},
		{"v1.0-000000-000500-bodies.seg", merkle.BlockSize + 1},
		{"idx/v1.0-accounts.0-64.ef", pieceLength},
		{"domain/v2.0-accounts.0-1024.kv", 2*pieceLength + 123},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require := require.New(t)
			root := t.TempDir()
			data := make([]byte, tc.size)
			rng := rand.NewChaCha8([32]byte{byte(tc.size)})
			_, _ = rng.Read(data)
			path := filepath.Join(root, filepath.FromSlash(tc.name))
			require.NoError(os.MkdirAll(filepath.Dir(path), 0o755))
			require.NoError(os.WriteFile(path, data, 0o644))

			tf := NewAtomicTorrentFS(root)
			created, err := BuildTorrentIfNeed(t.Context(), tc.name, root, tf)
			require.NoError(err)
			require.True(created)

			mi, err := metainfo.LoadFromFile(filepath.Join(root, filepath.FromSlash(tc.name)+".torrent"))
			require.NoError(err)
			info, err := mi.UnmarshalInfo()
			require.NoError(err)

			require.True(info.HasV1())
			require.True(info.HasV2())
			require.False(info.IsDir())
			require.Equal(tc.name, info.Name)
			require.EqualValues(tc.size, info.Length)
			v1Pieces, err := metainfo.GeneratePieces(bytes.NewReader(data), pieceLength, nil)
			require.NoError(err)
			require.Equal(v1Pieces, info.Pieces)

			files := info.UpvertedFiles()
			require.Len(files, 1)
			require.Empty(files[0].BestPath())
			require.EqualValues(tc.size, files[0].Length)
			require.True(files[0].PiecesRoot.Ok)
			wholeFile := merkle.NewHash()
			_, _ = wholeFile.Write(data)
			require.Equal(wholeFile.Sum(nil), files[0].PiecesRoot.Value[:])

			require.NoError(metainfo.ValidatePieceLayers(mi.PieceLayers, &info.FileTree, info.PieceLength))
			require.Equal(tc.size > pieceLength, len(mi.PieceLayers) == 1)

			spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
			require.NoError(err)
			require.True(spec.InfoHashV2.Ok)
		})
	}
}

// chain.toml consumers on older nodes reject v2 metadata, so its torrent stays v1.
func TestBuildChainTomlTorrentStaysV1(t *testing.T) {
	require := require.New(t)
	snapDir := t.TempDir()
	require.NoError(os.WriteFile(ChainTomlPath(snapDir), []byte("[a]\n"), 0o644))
	tf := NewAtomicTorrentFS(snapDir)
	_, err := BuildChainTomlTorrent(snapDir, tf)
	require.NoError(err)
	mi, err := metainfo.LoadFromFile(ChainTomlPath(snapDir) + ".torrent")
	require.NoError(err)
	info, err := mi.UnmarshalInfo()
	require.NoError(err)
	require.NoError(validateChainTomlInfo(&info))
}

func TestHybridSnapshotVerifiesComplete(t *testing.T) {
	require := require.New(t)
	test := newDownloaderTest(t)
	name := "v1.0-000000-000500-headers.seg"
	data := make([]byte, 2*downloadercfg.DefaultPieceSize+123)
	_, _ = rand.NewChaCha8([32]byte{}).Read(data)
	require.NoError(os.WriteFile(filepath.Join(test.dirs.Snap, name), data, 0o644))
	require.NoError(test.downloader.AddNewSeedableFile(t.Context(), name))
	require.NoError(test.downloader.VerifyData(test.downloader.ctx, nil, false))
	tt, ok := test.downloader.torrentsByName[name]
	require.True(ok)
	require.True(tt.Info().HasV2())
	require.True(tt.Complete().Bool())
}
