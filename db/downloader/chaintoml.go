package downloader

import (
	"os"

	"github.com/erigontech/erigon/common/dir"
)

// ChainTomlFileName is the flat V1 manifest. Nothing produces or reads one any
// more; the name survives so a copy left in an older datadir is not mistaken
// for a snapshot when the seeding client walks the directory.
const ChainTomlFileName = "chain.toml"

// chainTomlScanSubdirs lists the snap-dir subdirectories whose .torrent files
// belong in a manifest alongside top-level (block) torrents. Mirrors the
// snapshot.SubdirForName layout — see node/components/storage/snapshot/
// metadata.go. Kept as a local list to avoid a downloader->snapshot import
// (db/downloader is below node/components in the layering).
var chainTomlScanSubdirs = []string{"domain", "history", "idx", "accessor"}

// saveChainTomlFile writes a manifest generation. The chmod avoids a write
// failure if the torrent client previously created the file read-only during a
// peer download.
func saveChainTomlFile(path string, tomlBytes []byte) error {
	_ = os.Chmod(path, 0o644)
	return dir.WriteFileWithFsync(path, tomlBytes, 0o644)
}
