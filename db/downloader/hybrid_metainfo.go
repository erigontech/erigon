package downloader

import (
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/anacrolix/torrent/merkle"
	"github.com/anacrolix/torrent/metainfo"
)

// buildHybridInfo hashes the file at path once, for both the v1 piece hashes and the BEP 52 merkle
// tree, and returns a single-file hybrid info with the piece layers that go beside it in the
// metainfo.
//
// The v2 file tree holds one file keyed by name, which is how a single-file v2 torrent is expressed.
// Names of nested snapshots contain slashes, like the v1 name does.
func buildHybridInfo(path, name string, pieceLength int64) (info *metainfo.Info, pieceLayers map[string]string, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s is not a regular file", path)
	}
	info = &metainfo.Info{PieceLength: pieceLength, Name: name, Length: fi.Size()}
	if info.Length == 0 {
		// BEP 52 has no pieces root for an empty file, which leaves nothing for v2 to add.
		return info, nil, nil
	}

	buf := make([]byte, pieceLength)
	merkleHash := merkle.NewHash()
	var v2Pieces [][32]byte
	var length int64
	for {
		n, readErr := io.ReadFull(f, buf)
		if n > 0 {
			length += int64(n)
			v1 := sha1.Sum(buf[:n])
			info.Pieces = append(info.Pieces, v1[:]...)
			merkleHash.Reset()
			_, _ = merkleHash.Write(buf[:n])
			v2Pieces = append(v2Pieces, [32]byte(merkleHash.SumMinLength(nil, int(pieceLength))))
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			break
		}
		if readErr != nil {
			return nil, nil, readErr
		}
	}
	if length != info.Length {
		return nil, nil, fmt.Errorf("%s changed size while hashing: %d, then %d", path, info.Length, length)
	}

	var piecesRoot [32]byte
	if len(v2Pieces) == 1 {
		// A file within one piece has no piece layer: its root covers only its own blocks.
		piecesRoot = [32]byte(merkleHash.Sum(nil))
	} else {
		piecesRoot = merkle.RootWithPadHash(v2Pieces, metainfo.HashForPiecePad(pieceLength))
		layer := make([]byte, 0, len(v2Pieces)*32)
		for _, h := range v2Pieces {
			layer = append(layer, h[:]...)
		}
		pieceLayers = map[string]string{string(piecesRoot[:]): string(layer)}
	}
	info.MetaVersion = 2
	info.FileTree = metainfo.FileTree{Dir: map[string]metainfo.FileTree{
		name: {File: metainfo.FileTreeFile{Length: info.Length, PiecesRoot: string(piecesRoot[:])}},
	}}
	return info, pieceLayers, nil
}
