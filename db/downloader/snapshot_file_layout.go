package downloader

import (
	"path/filepath"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
)

// newSnapshotFileStorage opens torrent storage that lays every snapshot file out
// directly in the snapshot directory.
func newSnapshotFileStorage(opts storage.NewFileClientOpts) storage.ClientImplCloser {
	opts.FilePathMaker = snapshotFilePath
	return storage.NewFileOpts(opts)
}

// snapshotFilePath places one file of a torrent under the snapshot directory. A
// BEP-52 file tree is already rooted at the torrent name, so prefixing the name
// a second time would store the file a directory deep and leave a directory
// where the snapshot itself belongs.
func snapshotFilePath(opts storage.FilePathMakerOpts) string {
	path := opts.File.BestPath()
	if opts.Info.HasV2() && len(path) > 0 {
		return filepath.Join(path...)
	}
	name := opts.Info.BestName()
	if name == metainfo.NoName {
		return filepath.Join(path...)
	}
	return filepath.Join(append([]string{name}, path...)...)
}
