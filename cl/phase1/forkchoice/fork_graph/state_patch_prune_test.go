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
	"sync"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
)

// blockState returns the state after a block at slot, with that block known to graph.
func blockState(t testing.TB, graph *forkGraphDisk, from *state.CachingBeaconState, slot uint64, id byte) *state.CachingBeaconState {
	t.Helper()
	st := headState(t, from, slot, id)
	addBlock(graph, common.Hash{0x77, id}, st)
	return st
}

// addBlock makes root known to graph as the block that st follows.
func addBlock(graph *forkGraphDisk, root common.Hash, st *state.CachingBeaconState) {
	st.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: st.Slot()})
	block := cltypes.NewSignedBeaconBlock(graph.beaconCfg, clparams.FuluVersion)
	block.Block.Slot = st.Slot()
	graph.blocks.Store(root, block)
	graph.headers.Store(root, &cltypes.BeaconBlockHeader{Slot: st.Slot(), Root: st.PeekPreviousStateRoot()})
}

func dirNames(t testing.TB, fs afero.Fs) []string {
	t.Helper()
	files, err := afero.ReadDir(fs, ".")
	require.NoError(t, err)
	var names []string
	for _, file := range files {
		names = append(names, file.Name())
	}
	return names
}

// lockProbeFs records a removal that happens while a lock of the graph is held.
type lockProbeFs struct {
	afero.Fs
	graph *forkGraphDisk
	held  []string
}

func (f *lockProbeFs) Remove(name string) error {
	if !f.graph.stateDumpLock.TryLock() {
		f.held = append(f.held, name)
	} else {
		f.graph.stateDumpLock.Unlock()
		if !f.graph.lifecycleMu.TryLock() {
			f.held = append(f.held, name)
		} else {
			f.graph.lifecycleMu.Unlock()
		}
	}
	return f.Fs.Remove(name)
}

func TestPruneKeepsTheBaseOfAKeptPatch(t *testing.T) {
	anchor := shareTestState(t)
	fs := &lockProbeFs{Fs: afero.NewMemMapFs()}
	graph := newStreamGraph(t, anchor, fs)
	fs.graph = graph

	base := blockState(t, graph, anchor, 40, 1)
	baseRoot := dumpHead(t, graph, 1, base)
	prunedPatch := dumpHead(t, graph, 2, blockState(t, graph, base, 41, 2))
	kept := blockState(t, graph, base, 43, 3)
	keptRoot := dumpHead(t, graph, 3, kept)

	require.NoError(t, graph.Prune(42))

	requireStored(t, graph, baseRoot, true, false)
	requireStored(t, graph, prunedPatch, false, false)
	requireReadsBack(t, graph, keptRoot, kept)

	// The pruned base still serves the current epoch.
	later := blockState(t, graph, base, 44, 4)
	laterRoot := dumpHead(t, graph, 4, later)
	requireStored(t, graph, laterRoot, false, true)
	requireReadsBack(t, graph, laterRoot, later)

	next := blockState(t, graph, anchor, 70, 5)
	nextRoot := dumpHead(t, graph, 5, next)
	require.NoError(t, graph.Prune(69))

	require.ElementsMatch(t, []string{getBeaconStateFilename(graph.anchorRoot), getBeaconStateFilename(nextRoot)}, dirNames(t, fs))
	require.Empty(t, graph.patchBases)
	require.Empty(t, graph.retiredBases)
	require.Empty(t, fs.held, "removed while a lock was held")
}

func TestDumpWhilePruneRemovesTheCurrentBase(t *testing.T) {
	anchor := shareTestState(t)
	fs := &blockingPathRemoveFs{Fs: afero.NewMemMapFs(), entered: make(chan struct{}), release: make(chan struct{})}
	graph := newStreamGraph(t, anchor, fs)
	base := blockState(t, graph, anchor, 40, 1)
	baseRoot := dumpHead(t, graph, 1, base)
	require.NoError(t, graph.DumpBeaconStateOnDisk(common.Hash{0x77, 2}, blockState(t, graph, anchor, 50, 2), true))

	fs.target = getBeaconStateFilename(baseRoot)
	release := sync.OnceFunc(func() { close(fs.release) })
	t.Cleanup(release)
	pruned := make(chan error, 1)
	go func() { pruned <- graph.Prune(45) }()
	select {
	case <-fs.entered: // the base file is still there
	case err := <-pruned:
		t.Fatalf("Prune returned without removing the base file: %v", err)
	}
	next := blockState(t, graph, base, 51, 3)
	nextRoot := dumpHead(t, graph, 3, next)
	release()
	require.NoError(t, <-pruned)

	requireStored(t, graph, baseRoot, false, false)
	requireReadsBack(t, graph, nextRoot, next)
	requireStored(t, graph, nextRoot, true, false)
}
