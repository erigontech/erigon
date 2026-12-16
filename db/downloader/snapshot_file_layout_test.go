package downloader

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	g "github.com/anacrolix/generics"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"github.com/stretchr/testify/require"
)

// hybridSingleFileInfo is the shape a BEP-52 hybrid torrent gives a single file:
// the name appears both as the torrent name and as the file tree's only entry.
func hybridSingleFileInfo(name string, length int64) *metainfo.Info {
	return &metainfo.Info{
		Name:        name,
		Length:      length,
		PieceLength: 16 << 20,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{
			Dir: map[string]metainfo.FileTree{
				name: {File: metainfo.FileTreeFile{
					Length:     length,
					PiecesRoot: string(make([]byte, 32)),
				}},
			},
		},
	}
}

func writeWholeTorrent(t *testing.T, dir string, info *metainfo.Info, content []byte) {
	t.Helper()
	st := newSnapshotFileStorage(storage.NewFileClientOpts{
		ClientBaseDir: dir,
		UsePartFiles:  g.Some(true),
	})
	t.Cleanup(func() { require.NoError(t, st.Close()) })

	impl, err := st.OpenTorrent(context.Background(), info, metainfo.Hash{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, impl.Close()) })

	piece := impl.Piece(info.Piece(0))
	_, err = piece.WriteAt(content, 0)
	require.NoError(t, err)
	require.NoError(t, piece.MarkComplete())
}

func TestAHybridTorrentStoresItsFileInTheSnapshotDirectory(t *testing.T) {
	dir := t.TempDir()
	const name = "v1.1-000300-000400-headers.seg"
	content := []byte("snapshot bytes")

	writeWholeTorrent(t, dir, hybridSingleFileInfo(name, int64(len(content))), content)

	got, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	require.Equal(t, content, got)
}

func TestAV1TorrentStillStoresItsFileInTheSnapshotDirectory(t *testing.T) {
	dir := t.TempDir()
	const name = "v1.1-000300-000400-bodies.seg"
	content := []byte("snapshot bytes")

	info := &metainfo.Info{Name: name, Length: int64(len(content)), PieceLength: 16 << 20, Pieces: make([]byte, 20)}
	writeWholeTorrent(t, dir, info, content)

	got, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	require.Equal(t, content, got)
}

func TestAHybridTorrentInASubdirectoryStoresItsFileThere(t *testing.T) {
	dir := t.TempDir()
	const name = "domain/v2.0-code.406-407.bt"
	content := []byte("snapshot bytes")
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "domain"), 0o755))

	info := &metainfo.Info{
		Name:        name,
		Length:      int64(len(content)),
		PieceLength: 16 << 20,
		MetaVersion: 2,
		FileTree: metainfo.FileTree{Dir: map[string]metainfo.FileTree{
			"domain": {Dir: map[string]metainfo.FileTree{
				"v2.0-code.406-407.bt": {File: metainfo.FileTreeFile{
					Length:     int64(len(content)),
					PiecesRoot: string(make([]byte, 32)),
				}},
			}},
		}},
	}
	writeWholeTorrent(t, dir, info, content)

	got, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	require.Equal(t, content, got)
}
