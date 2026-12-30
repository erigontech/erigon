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

package fork_graph

import (
	"bytes"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

// shortEpochGraph returns a graph over a small state, with 8 slots per epoch.
func shortEpochGraph(t *testing.T, fs afero.Fs) (*forkGraphDisk, *state.CachingBeaconState) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 8
	anchor := streamCorruptionState(t, &cfg, 64)
	return newStreamGraph(t, anchor, fs), anchor
}

// longChain returns one state for each slot from 1 and its root.
func longChain(t *testing.T, from *state.CachingBeaconState, slots int) (roots []common.Hash, states []*state.CachingBeaconState) {
	t.Helper()
	for slot := 1; slot <= slots; slot++ {
		st := headState(t, from, uint64(slot), byte(slot%64))
		roots, states = append(roots, common.Hash{0x88, byte(slot)}), append(states, st)
	}
	return roots, states
}

func sameSSZ(want, got *state.CachingBeaconState) (bool, error) {
	wantSSZ, err := want.EncodeSSZ(nil)
	if err != nil {
		return false, err
	}
	gotSSZ, err := got.EncodeSSZ(nil)
	return bytes.Equal(wantSSZ, gotSSZ), err
}

func TestDumpsOverManyEpochsWithoutPrune(t *testing.T) {
	const slots = 8 * 12
	fs := afero.NewMemMapFs()
	graph, anchor := shortEpochGraph(t, fs)
	roots, states := longChain(t, anchor, slots)
	for i, st := range states {
		addBlock(graph, roots[i], st)
		require.NoError(t, graph.DumpBeaconStateOnDisk(roots[i], st, false))
	}

	fullPerEpoch := map[int]int{}
	for i, root := range roots {
		exists, err := afero.Exists(fs, getBeaconStateFilename(root))
		require.NoError(t, err)
		if exists {
			fullPerEpoch[(i+1)/8]++
		}
		got, err := graph.readBeaconStateFromDisk(root)
		require.NoError(t, err)
		same, err := sameSSZ(states[i], got)
		require.NoError(t, err)
		require.True(t, same, "slot %d", i+1)
	}
	require.Equal(t, map[int]int{0: 1, 1: 1, 2: 1, 3: 1, 4: 1, 5: 1, 6: 1, 7: 1, 8: 1, 9: 1, 10: 1, 11: 1, 12: 1}, fullPerEpoch)

	require.NoError(t, graph.Prune(slots-1))
	require.ElementsMatch(t, []string{
		getBeaconStateFilename(graph.anchorRoot),
		getBeaconStateFilename(roots[87]), // slot 88, the base of the kept patch
		getBeaconStatePatchFilename(roots[94]),
		getBeaconStateFilename(roots[95]),
	}, dirNames(t, fs))
}

func TestConcurrentDumpReadAndPrune(t *testing.T) {
	const slots = 8 * 8
	graph, anchor := shortEpochGraph(t, afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()))
	roots, states := longChain(t, anchor, slots)

	var dumped, reads, prunes atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		defer dumped.Store(slots)
		for i, st := range states {
			addBlock(graph, roots[i], st)
			if err := graph.DumpBeaconStateOnDisk(roots[i], st, false); err != nil {
				t.Error(err)
				return
			}
			dumped.Store(int64(i + 1))
			// Wait here for a read and a Prune, so that both run while there are dumps left. After the last dump the
			// readers and the pruner stop.
			if i%16 == 15 && i+1 < slots {
				for r, p := reads.Load(), prunes.Load(); (reads.Load() == r || prunes.Load() == p) && !t.Failed(); {
					runtime.Gosched()
				}
			}
		}
	})
	for reader := range 2 {
		wg.Go(func() {
			for n := 0; ; n++ {
				last := int(dumped.Load())
				if last == 0 {
					runtime.Gosched()
					continue
				}
				// Stay close to the last dump, where the reads race with Prune.
				i := max(0, last-1-(n+reader)%12)
				got, err := graph.readBeaconStateFromDisk(roots[i])
				if err != nil {
					if _, retained := graph.GetHeader(roots[i]); retained {
						t.Errorf("slot %d: %v", i+1, err)
						return
					}
				} else {
					if same, err := sameSSZ(states[i], got); err != nil || !same {
						t.Errorf("slot %d: wrong state, err: %v", i+1, err)
						return
					}
					reads.Add(1)
				}
				if last == slots {
					return
				}
			}
		})
	}
	wg.Go(func() {
		for {
			last := dumped.Load()
			if last > 10 {
				if err := graph.Prune(uint64(last - 6)); err != nil {
					t.Error(err)
					return
				}
				prunes.Add(1)
			}
			if last == slots {
				return
			}
			runtime.Gosched()
		}
	})
	wg.Wait()
	require.Positive(t, reads.Load())
}
