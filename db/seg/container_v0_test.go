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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func v0TestWords() [][]byte {
	out := make([][]byte, 0, 256)
	for i := range 256 {
		out = append(out, []byte(fmt.Sprintf("word-%04d-aaaaaaaaaaaaaaaaaaaaaaaa", i)))
	}
	return out
}

func writeContainer(t *testing.T, cfg Cfg) *Decompressor {
	t.Helper()
	d := t.TempDir()
	p := filepath.Join(d, "c.seg")
	c, err := NewCompressor(t.Context(), "v0", p, d, cfg, log.LvlError, log.New())
	require.NoError(t, err)
	defer c.Close()
	c.DisableFsync()
	for _, w := range v0TestWords() {
		require.NoError(t, c.AddWord(w))
	}
	require.NoError(t, c.Compress())
	dec, err := NewDecompressor(p)
	require.NoError(t, err)
	t.Cleanup(dec.Close)
	return dec
}

func readAll(t *testing.T, d *Decompressor) [][]byte {
	t.Helper()
	out := make([][]byte, 0, d.Count())
	g := d.MakeGetter()
	for g.HasNext() {
		w, _ := g.Next(nil)
		out = append(out, w)
	}
	return out
}

// A producer that cannot write the era a name was published in cannot
// reproduce that name's bytes at all, so the era has to be selectable rather
// than fixed at whatever the current build emits.
func TestWriteLegacyContainerV0(t *testing.T) {
	t.Parallel()

	v0 := writeContainer(t, DefaultCfg.WithContainerV0())
	require.Equal(t, FileCompressionFormatV0, v0.CompressionFormatVersion())
	require.Equal(t, v0TestWords(), readAll(t, v0), "a V0 file must read back as what was written")

	v1 := writeContainer(t, DefaultCfg)
	require.Equal(t, FileCompressionFormatV1, v1.CompressionFormatVersion(),
		"the default era must stay V1")
	require.Equal(t, v0TestWords(), readAll(t, v1))

	require.Equal(t, v1.Size()-2, v0.Size(),
		"V0 is V1 without the version and feature-flag prefix")
}

// Page-level compression records its page size in the meta-header, which the
// V0 container does not have, so the combination cannot be written rather than
// silently losing the page size.
func TestLegacyContainerRejectsPageCompression(t *testing.T) {
	t.Parallel()
	d := t.TempDir()
	_, err := NewCompressor(t.Context(), "v0", filepath.Join(d, "c.seg"), d,
		DefaultCfg.WithContainerV0().WithValuesOnCompressedPage(4), log.LvlError, log.New())
	require.Error(t, err)
	require.Contains(t, err.Error(), "V0 container")
}
