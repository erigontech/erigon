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

package seg

import (
	"crypto/sha256"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func encodingTestWords(t *testing.T) [][]byte {
	t.Helper()
	r := rand.New(rand.NewSource(7))
	frags := make([][]byte, 24)
	for i := range frags {
		f := make([]byte, 24)
		r.Read(f)
		frags[i] = f
	}
	out := make([][]byte, 0, 8000)
	for range 8000 {
		w := make([]byte, 0, 240)
		for range 10 {
			w = append(w, frags[r.Intn(len(frags))]...)
		}
		out = append(out, w)
	}
	return out
}

func writeThrough(t *testing.T, enc Encoding, words [][]byte, workers int) (int64, string) {
	t.Helper()
	d := t.TempDir()
	p := filepath.Join(d, "f.seg")
	cfg := enc.Cfg
	cfg.Workers = workers
	c, err := NewCompressor(t.Context(), "enc", p, d, cfg, log.LvlError, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for _, w := range words {
		require.NoError(t, enc.Add(c, w))
	}
	require.NoError(t, c.Compress())
	st, err := os.Stat(p)
	require.NoError(t, err)
	b, err := os.ReadFile(p)
	require.NoError(t, err)
	sum := sha256.Sum256(b)
	return st.Size(), string(sum[:])
}

// A file can only be reproduced from its content if the parameters that
// determined its bytes are known, so an encoding must fix those bytes on its
// own: same content and same encoding, same file. Worker count is not one of
// those parameters.
func TestEncodingDeterminesTheBytes(t *testing.T) {
	t.Parallel()
	words := encodingTestWords(t)

	compressed := Encoding{Compressed: true, Cfg: DefaultCfg}
	raw := Encoding{Compressed: false, Cfg: DefaultCfg}

	sizeA, hashA := writeThrough(t, compressed, words, 1)
	sizeB, hashB := writeThrough(t, compressed, words, 1)
	require.Equal(t, hashA, hashB, "one encoding over one content must give one file")
	require.Equal(t, sizeA, sizeB)

	_, hashWorkers := writeThrough(t, compressed, words, 4)
	require.Equal(t, hashA, hashWorkers, "worker count must not reach the bytes")

	sizeRaw, hashRaw := writeThrough(t, raw, words, 1)
	require.NotEqual(t, hashA, hashRaw, "an encoding that does not compress must be a different file")
	require.Less(t, sizeA, sizeRaw, "this content is compressible, so the compressed encoding must be smaller")
}
