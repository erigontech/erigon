// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.

package btindex

import (
	"bytes"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
)

func Test_BtreeIndex_NodeOfft_V0_V2(t *testing.T) {
	t.Parallel()
	logger := log.New()
	compress := seg.CompressKeys | seg.CompressVals
	t.Run("fixed", func(t *testing.T) {
		checkLookups(t, generateKV(t, t.TempDir(), 52, 180, 500, logger, compress), compress)
	})
	t.Run("skewed", func(t *testing.T) {
		checkLookups(t, generateSkewedKV(t, t.TempDir(), 4099, logger, compress), compress)
	})
	t.Run("mixed", func(t *testing.T) {
		checkLookups(t, generateVarLenKV(t, t.TempDir(), 1031, logger, seg.CompressKeys), seg.CompressKeys)
	})
	t.Run("small", func(t *testing.T) {
		checkLookups(t, generateSkewedKV(t, t.TempDir(), 9, logger, 0), 0)
	})
	t.Run("single", func(t *testing.T) {
		checkLookups(t, generateSkewedKV(t, t.TempDir(), 1, logger, 0), 0)
	})
}

func checkLookups(t *testing.T, dataPath string, compress seg.FileCompression) {
	d, err := seg.NewDecompressor(dataPath)
	require.NoError(t, err)
	defer d.Close()
	g := seg.NewReader(d.MakeGetter(), compress)
	var keys, values [][]byte
	var offsets []uint64
	var pos uint64
	probes := [][]byte{nil, {0}, {0x80}, {0xff, 0xff, 0xff}}
	for g.HasNext() {
		offsets = append(offsets, pos)
		key, _ := g.Next(nil)
		value, next := g.Next(nil)
		keys = append(keys, key)
		values = append(values, value)
		probes = append(probes, key, append(bytes.Clone(key), 0))
		pos = next
	}
	require.True(t, slices.IsSortedFunc(keys, bytes.Compare))
	for _, m := range []uint64{1, 2, 32, 64, 100, 256} {
		fixed := true
		for i := int(m); i < len(keys); i += int(m) {
			if len(keys[i]) != len(keys[0]) {
				fixed = false
				break
			}
		}
		for _, layout := range []string{"v0", "v2"} {
			t.Run(fmt.Sprintf("%s/M%d", layout, m), func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "index.bt")
				if layout == "v0" {
					writeV0Index(t, dataPath, path, compress, m)
				} else {
					buildBtreeIndexWithM(t, dataPath, path, compress, m, log.New())
				}
				bt, err := OpenBtreeIndexWithDecompressor(path, g)
				require.NoError(t, err)
				defer bt.Close()
				require.Equal(t, (len(keys)-1)/int(m)+1, bt.bplus.numNodes())
				require.Equal(t, fixed, bt.bplus.nodeOfft == nil, "only mixed pivots need offsets")
				require.Equal(t, BtPrefixSeed, bt.bplus.prefixLo != nil)

				for _, x := range probes {
					i, hit := slices.BinarySearchFunc(keys, x, bytes.Compare)
					var want []byte
					var offset uint64
					if hit {
						want, offset = values[i], offsets[i]
					}
					k, v, off, found, err := bt.Get(x, nil, g)
					require.NoError(t, err)
					require.Equal(t, x, k)
					require.Equalf(t, hit, found, "Get %x", x)
					require.Equal(t, want, v)
					require.Equalf(t, offset, off, "offset at %d", i)
					size, found, err := bt.GetValSize(x, g)
					require.NoError(t, err)
					require.Equal(t, hit, found)
					require.Equal(t, len(want), size)
					c, err := bt.Seek(g, x)
					require.NoError(t, err)
					if i == len(keys) {
						require.Nil(t, c)
						continue
					}
					require.NotNil(t, c)
					require.Equalf(t, uint64(i), c.Di(), "Seek %x", x)
					require.Equal(t, keys[i], c.Key())
					require.Equal(t, values[i], c.Value())
					c.Close()
				}
			})
		}
	}
}
