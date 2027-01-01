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
	"errors"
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

func TestDumpOfManyEpochsWithoutPrune(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 8
	anchor := streamCorruptionState(t, &cfg, 64)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	want := map[common.Hash]*state.CachingBeaconState{}
	for slot := uint64(1); slot <= 103; slot++ {
		root, st := common.Hash{0x88, byte(slot)}, headState(t, anchor, slot, byte(slot%64))
		addBlock(graph, root, st)
		require.NoError(t, graph.DumpBeaconStateOnDisk(root, st, false))
		want[root] = st
		full := slot == 1 || slot%8 == 0
		requireStored(t, graph, root, full, !full)
	}
	for root, st := range want {
		requireReadsBack(t, graph, root, st)
	}

	require.NoError(t, graph.Prune(100))

	left := []string{getBeaconStateFilename(graph.anchorRoot), getBeaconStateFilename(common.Hash{0x88, 96})}
	for slot := byte(100); slot <= 103; slot++ {
		left = append(left, getBeaconStatePatchFilename(common.Hash{0x88, slot}))
		requireReadsBack(t, graph, common.Hash{0x88, slot}, want[common.Hash{0x88, slot}])
	}
	files, err := afero.Glob(graph.fs, "*")
	require.NoError(t, err)
	require.ElementsMatch(t, left, files)
}

func TestConcurrentDumpReadAndPrune(t *testing.T) {
	const slots = 8 * 8
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 8
	anchor := streamCorruptionState(t, &cfg, 64)
	graph := newStreamGraph(t, anchor, afero.NewBasePathFs(afero.NewOsFs(), t.TempDir()))
	roots, states := make([]common.Hash, slots), make([]*state.CachingBeaconState, slots)
	for i := range states {
		roots[i], states[i] = common.Hash{0x88, byte(i + 1)}, headState(t, anchor, uint64(i+1), byte((i+1)%64))
	}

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
					want, errWant := states[i].EncodeSSZ(nil)
					ssz, errGot := got.EncodeSSZ(nil)
					if err := errors.Join(errWant, errGot); err != nil || !bytes.Equal(want, ssz) {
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
