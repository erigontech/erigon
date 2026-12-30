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

package existence

import (
	"path/filepath"
	"slices"
	"testing"

	bloomfilter "github.com/holiman/bloomfilter/v2"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/datastruct/fusefilter"
)

func walkFilters(filters []*Filter, hash uint64) int {
	lookup := fusefilter.NewLookup(hash)
	for i, f := range slices.Backward(filters) {
		if f.ContainsLookup(lookup) {
			return i
		}
	}
	return -1
}

func TestFilterWalk(t *testing.T) {
	var filters []*Filter
	for i := range 2 {
		path := filepath.Join(t.TempDir(), "test.kvei")
		w, err := NewFilter(2, path)
		require.NoError(t, err)
		require.NoError(t, w.AddHash(uint64(i)<<56))
		require.NoError(t, w.AddHash(2<<56))
		require.NoError(t, w.Build())
		f, err := OpenFilter(path)
		require.NoError(t, err)
		t.Cleanup(f.Close)
		filters = append(filters, f)
	}
	for _, heap := range []bool{false, true} {
		if heap {
			for _, f := range filters {
				f.ForceInMem()
			}
		}
		for shard, want := range []int{0, 1, 1, -1} {
			require.Equal(t, want, walkFilters(filters, uint64(shard)<<56), "heap=%t shard=%d", heap, shard)
		}
	}
}

func TestContainsLookupFormats(t *testing.T) {
	bloom, err := bloomfilter.NewOptimal(1000, 0.01)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "test.kvei")
	w, err := fusefilter.NewWriter(path)
	require.NoError(t, err)
	defer w.Close()
	keys := make([]uint64, 1000)
	for i := range keys {
		keys[i] = uint64(i+1) * 0x9e3779b97f4a7c15
		bloom.AddHash(keys[i])
		require.NoError(t, w.AddHash(keys[i]))
	}
	require.NoError(t, w.Build())
	fuse, err := fusefilter.NewReader(path)
	require.NoError(t, err)
	defer fuse.Close()

	for name, f := range map[string]*Filter{"bloom": {filter: bloom}, "fuse": {fuseReader: fuse}, "empty": {empty: true}} {
		t.Run(name, func(t *testing.T) {
			absent := 0
			for _, key := range keys {
				require.True(t, f.ContainsLookup(fusefilter.NewLookup(key)))
				got := f.ContainsLookup(fusefilter.NewLookup(key ^ 1))
				require.Equal(t, f.ContainsHash(key^1), got)
				if !got {
					absent++
				}
			}
			require.Equal(t, f.empty, absent == 0)
		})
	}
}
