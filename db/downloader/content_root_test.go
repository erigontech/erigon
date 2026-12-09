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
	"bytes"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/anacrolix/torrent/merkle"
	"github.com/stretchr/testify/require"
)

func contentOf(n int, seed int64) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

// §4: a file's identity is its content root - "depends only on the bytes: no
// name, no piece length". Two producers must therefore agree on it, which is
// the property that lets a consumer check a file it did not download from the
// node that built it.
func TestContentRootDependsOnlyOnTheBytes(t *testing.T) {
	t.Parallel()

	data := contentOf(merkle.BlockSize*3+117, 1)

	a, sizeA, err := ContentRoot(bytes.NewReader(data))
	require.NoError(t, err)
	b, sizeB, err := ContentRoot(bytes.NewReader(data))
	require.NoError(t, err)

	require.Equal(t, a, b, "two producers must record the same root for the same file")
	require.Equal(t, sizeA, sizeB)
	require.EqualValues(t, len(data), sizeA)
	require.Len(t, a, 64, "§4: 64 hex characters")
}

func TestContentRootChangesWithOneByte(t *testing.T) {
	t.Parallel()

	data := contentOf(merkle.BlockSize*2, 2)
	before, _, err := ContentRoot(bytes.NewReader(data))
	require.NoError(t, err)

	data[len(data)/2] ^= 0x01
	after, _, err := ContentRoot(bytes.NewReader(data))
	require.NoError(t, err)
	require.NotEqual(t, before, after)
}

// §4: "The last block is hashed at its real length (not zero-filled)." So a
// file and the same file zero-extended to a block boundary are different
// artefacts - if the tail were padded before hashing they would collide.
func TestContentRootDoesNotZeroFillTheLastBlock(t *testing.T) {
	t.Parallel()

	short := contentOf(merkle.BlockSize+100, 3)
	padded := make([]byte, merkle.BlockSize*2)
	copy(padded, short)

	a, _, err := ContentRoot(bytes.NewReader(short))
	require.NoError(t, err)
	b, _, err := ContentRoot(bytes.NewReader(padded))
	require.NoError(t, err)
	require.NotEqual(t, a, b, "a zero-extended file must not share its root")
}

// Walking the sizes the construction has to cope with, including the ones that
// land on its boundaries.
func TestContentRootAcrossBlockBoundaries(t *testing.T) {
	t.Parallel()

	seen := map[string]int{}
	for _, n := range []int{
		1,
		merkle.BlockSize - 1,
		merkle.BlockSize,
		merkle.BlockSize + 1,
		merkle.BlockSize * 2,
		merkle.BlockSize * 3, // leaf count not a power of two: padded with zero hashes
		merkle.BlockSize * 4,
	} {
		root, size, err := ContentRoot(bytes.NewReader(contentOf(n, int64(n))))
		require.NoError(t, err, "size %d", n)
		require.EqualValues(t, n, size)
		require.NotContains(t, seen, root, "distinct content must not share a root")
		seen[root] = n
	}
}

// A zero-length file has no content to identify, and the spec does not say what
// its root is. Rather than invent one, it is refused: an undefined state is a
// specification fault, not a reader's choice.
func TestContentRootRefusesEmpty(t *testing.T) {
	t.Parallel()

	_, _, err := ContentRoot(bytes.NewReader(nil))
	require.Error(t, err)
	require.Contains(t, err.Error(), "empty")
}

func TestContentRootFileMatchesReader(t *testing.T) {
	t.Parallel()

	data := contentOf(merkle.BlockSize+7, 9)
	path := filepath.Join(t.TempDir(), "a.seg")
	require.NoError(t, os.WriteFile(path, data, 0o644))

	fromFile, sizeFile, err := ContentRootFile(path)
	require.NoError(t, err)
	fromReader, sizeReader, err := ContentRoot(bytes.NewReader(data))
	require.NoError(t, err)

	require.Equal(t, fromReader, fromFile)
	require.Equal(t, sizeReader, sizeFile)
}
