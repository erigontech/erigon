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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

const containerVersionChangeCost = `the container format a producer writes is a swarm-level property, not a local one.
A file published in an era this build cannot write is unregenerable: the only
source of its bytes is a surviving copy, since holding the chain is not enough
to rebuild it. Before changing this: a writer for every era still published has
to exist, or those names have to be marked not locally reproducible in the
manifest and excluded from any root comparison. Both are agreements, not code
changes.`

// Nothing else pins which container format a producer emits, so losing or
// changing a writer is silent. Readers accept more eras than writers produce,
// and that asymmetry decides whether published history can be rebuilt or only
// copied.
func TestWrittenContainerVersionIsPinned(t *testing.T) {
	t.Parallel()

	write := func(enc Encoding) *Decompressor {
		d := t.TempDir()
		p := filepath.Join(d, "c.seg")
		c, err := NewCompressor(t.Context(), "container", p, d, enc.Cfg, log.LvlError, log.New())
		require.NoError(t, err)
		defer c.Close()
		c.DisableFsync()
		for i := range 32 {
			require.NoError(t, enc.Add(c, []byte{byte(i), byte(i), byte(i), byte(i), byte(i), byte(i)}))
		}
		require.NoError(t, c.Compress())

		raw, err := os.ReadFile(p)
		require.NoError(t, err)
		require.NotEmpty(t, raw)
		if !enc.Cfg.LegacyContainerV0 {
			require.Equal(t, FileCompressionFormatV1, raw[0],
				"a produced file must open with the written container version\n%s", containerVersionChangeCost)
		}

		dec, err := NewDecompressor(p)
		require.NoError(t, err)
		t.Cleanup(dec.Close)
		return dec
	}

	for _, enc := range []Encoding{
		{Compressed: true, Cfg: DefaultCfg},
		{Compressed: false, Cfg: DefaultCfg},
	} {
		dec := write(enc)
		require.Equal(t, FileCompressionFormatV1, dec.CompressionFormatVersion(),
			"every encoding must write one era, whether or not it compresses\n%s", containerVersionChangeCost)
	}

	legacy := write(Encoding{Compressed: true, Cfg: DefaultCfg.WithContainerV0()})
	require.Equal(t, FileCompressionFormatV0, legacy.CompressionFormatVersion(),
		"every era still published must stay writable, or names in it can only be copied, "+
			"never rebuilt\n%s", containerVersionChangeCost)
}
