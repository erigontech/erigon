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
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/anacrolix/torrent/merkle"
)

// ContentRoot computes a file's content root: SHA-256 over 16 KiB blocks, the
// last block hashed at its real length, and the leaf layer padded to a power of
// two with zero hashes. It depends only on the bytes - no name, no piece
// length - which is what makes it an identity rather than a locator, and what
// lets two producers agree on it.
//
// A zero-length file is refused. It has no content to identify and the format
// does not define a root for one, and an undefined state is a specification
// fault rather than something to resolve here.
func ContentRoot(r io.Reader) (rootHex string, size int64, err error) {
	h := merkle.NewHash()
	size, err = io.Copy(h, r)
	if err != nil {
		return "", 0, fmt.Errorf("content root: %w", err)
	}
	if size == 0 {
		return "", 0, fmt.Errorf("content root: empty input has no root")
	}
	return hex.EncodeToString(h.Sum(nil)), size, nil
}

// ContentRootFile is ContentRoot for a file on disk.
func ContentRootFile(path string) (rootHex string, size int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	return ContentRoot(f)
}
