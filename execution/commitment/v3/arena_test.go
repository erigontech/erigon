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
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/internal/commitmenttest"
)

type ownedRecords struct {
	*shardedContext
	reads *int
}

func (c ownedRecords) BranchOwned(key []byte) ([]byte, kv.Step, error) {
	*c.reads++
	return c.shard(key).branches[string(key)], 0, nil
}

func TestGraphBuildReusesArena(t *testing.T) {
	const accounts = 2000
	var seed []commitmenttest.Op
	var keys [][]byte
	for i := range accounts {
		addr := benchAddr(i)
		seed = append(seed, parityAccount(addr, i))
		if i%7 == 0 {
			keys = append(keys, commitment.KeyToHexNibbleHash(addr))
		}
	}
	store := newShardedContext()
	runV3(t, store, v3Config{workers: 1}, seed)

	var reads int
	var ctx commitment.PatriciaContext = ownedRecords{store, &reads}
	g := graph{plane: PlaneAccount, arena: &graphArena{}}
	value := bytes.Repeat([]byte{7}, 40)
	build := func() {
		root, err := g.loadRoot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range keys {
			if err := g.ensurePath(ctx, root, key); err != nil {
				t.Fatal(err)
			}
			if err := insertRoot(root, key, value); err != nil {
				t.Fatal(err)
			}
		}
		g.arena.reset()
	}
	build()
	unfolds := float64(reads)
	allocs := testing.AllocsPerRun(5, build)
	t.Logf("unfolds %.0f, allocs per build %.0f", unfolds, allocs)
	require.Less(t, allocs, unfolds/10)
}

func TestFoldArenasOutliveTheTrie(t *testing.T) {
	f := takeArenas()
	f.release()
	require.Same(t, f, takeArenas())
}

func TestSlabResetKeepsBoundedClearedChunks(t *testing.T) {
	var s slab[*int]
	v := new(int)
	for len(s.chunks) <= slabKeptChunks {
		s.take(1)[0] = v
	}
	s.reset()
	require.Len(t, s.chunks, slabKeptChunks)
	for _, dropped := range s.chunks[slabKeptChunks:cap(s.chunks)] {
		require.Nil(t, dropped)
	}
	for _, chunk := range s.chunks {
		for _, p := range chunk {
			require.Nil(t, p)
		}
	}
	got := s.take(1)
	require.Same(t, &s.chunks[0][0], &got[0])
}
