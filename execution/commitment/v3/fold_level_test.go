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

package v3

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

type failingBrancher struct {
	brancher
	left int
}

func (f *failingBrancher) Branch(key []byte) ([]byte, kv.Step, error) {
	if f.left--; f.left < 0 {
		return nil, 0, errNoWorker
	}
	return f.brancher.Branch(key)
}

func TestMaterializeResumesAfterReadError(t *testing.T) {
	build := func() *node {
		root := newNode(PlaneStorage)
		_, paths := distinctKeysAndPaths(1000, 7)
		for i, path := range paths {
			require.NoError(t, insert(root, path, foldValue(PlaneStorage, i+1)))
		}
		return root
	}
	records := func(parts deltaParts) map[string][]byte {
		out := map[string][]byte{}
		for _, part := range parts {
			for _, d := range part {
				require.NotContains(t, out, string(d.Key))
				out[string(d.Key)] = d.Data
			}
		}
		return out
	}
	g := graph{plane: PlaneStorage, addrHash: make([]byte, 32)}
	n := build()
	var acc deltaParts
	want, err := g.materialize(t.Context(), newMockContext(), n, n, &acc)
	require.NoError(t, err)
	wantRecords := records(acc)

	for _, reads := range []int{0, 1, 17, len(wantRecords) - 1} {
		n, acc := build(), deltaParts(nil)
		_, err := g.materialize(t.Context(), &failingBrancher{newMockContext(), reads}, n, n, &acc)
		require.ErrorIs(t, err, errNoWorker)
		got, err := g.materialize(t.Context(), newMockContext(), n, n, &acc)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, wantRecords, records(acc))
	}
}
