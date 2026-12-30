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
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

// headState returns a copy of from at the given slot. id selects the validator that changes and the previous state root.
func headState(t testing.TB, from *state.CachingBeaconState, slot uint64, id byte) *state.CachingBeaconState {
	t.Helper()
	st, err := from.Copy()
	require.NoError(t, err)
	require.NoError(t, st.SetSlot(slot))
	require.NoError(t, st.SetValidatorBalance(int(id), 1000+uint64(id)))
	require.NoError(t, st.SetEffectiveBalanceForValidatorAtIndex(int(id), 1000+uint64(id)))
	st.SetPreviousStateRoot(common.Hash{0x55, id})
	return st
}

func dumpHead(t testing.TB, graph *forkGraphDisk, id byte, st *state.CachingBeaconState) common.Hash {
	t.Helper()
	root := common.Hash{0x77, id}
	require.NoError(t, graph.DumpBeaconStateOnDisk(root, st, false))
	return root
}

func requireStored(t testing.TB, graph *forkGraphDisk, root common.Hash, full, patch bool) {
	t.Helper()
	for name, want := range map[string]bool{getBeaconStateFilename(root): full, getBeaconStatePatchFilename(root): patch} {
		exists, err := afero.Exists(graph.fs, name)
		require.NoError(t, err)
		require.Equal(t, want, exists, name)
	}
}

func requireReadsBack(t *testing.T, graph *forkGraphDisk, root common.Hash, want *state.CachingBeaconState) {
	t.Helper()
	got, err := graph.readBeaconStateFromDisk(root)
	require.NoError(t, err)
	requireSameState(t, want, got)
	require.Equal(t, want.PeekPreviousStateRoot(), got.PeekPreviousStateRoot())
}

func TestDumpOneFullStatePerEpoch(t *testing.T) {
	anchor := shareTestState(t)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	gloas := copyState(t, anchor)
	require.NoError(t, gloas.UpgradeToGloas())

	want := map[common.Hash]*state.CachingBeaconState{}
	for i, step := range []struct {
		slot uint64
		from *state.CachingBeaconState
		full bool
	}{
		{slot: 1, from: anchor, full: true},
		{slot: 2, from: anchor},
		{slot: 3, from: anchor},
		{slot: 32, from: anchor, full: true},
		{slot: 33, from: anchor},
		{slot: 31, from: anchor}, // a reorg back over the epoch boundary
		{slot: 34, from: anchor},
		{slot: 35, from: gloas, full: true},
		{slot: 36, from: gloas},
	} {
		st := headState(t, step.from, step.slot, byte(i+1))
		root := dumpHead(t, graph, byte(i+1), st)
		want[root] = st

		requireStored(t, graph, root, step.full, !step.full)
		require.True(t, graph.HasBeaconStateOnDisk(root))
	}
	// Old patches are read after the base has changed.
	for root, st := range want {
		requireReadsBack(t, graph, root, st)
	}
}

func TestDumpOfAStateChangedInPlace(t *testing.T) {
	graph := newStreamGraph(t, shareTestState(t), afero.NewMemMapFs())
	// A copy would share the validator chunks before the first dump does.
	st := shareTestState(t)
	require.NoError(t, st.SetSlot(1))
	dumpHead(t, graph, 1, st)

	require.NoError(t, st.SetSlot(2))
	require.NoError(t, st.SetEffectiveBalanceForValidatorAtIndex(1, 7))
	root := dumpHead(t, graph, 2, st)

	requireStored(t, graph, root, false, true)
	requireReadsBack(t, graph, root, st)
}

func TestDumpOfTwoForksInOneEpoch(t *testing.T) {
	anchor := shareTestState(t)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	base := headState(t, anchor, 1, 1)
	dumpHead(t, graph, 1, base)
	a2 := headState(t, base, 2, 2)
	require.NoError(t, a2.AddValidator(shareTestValidator(1<<40), 32_000_000_000))
	a2.AddPreviousEpochParticipationFlags(0)
	a2.AddCurrentEpochParticipationFlags(0)
	a2.AddInactivityScore(0)
	b2 := headState(t, base, 2, 3)
	a3 := headState(t, a2, 3, 4)
	b3 := headState(t, b2, 3, 5)

	want := map[common.Hash]*state.CachingBeaconState{}
	for i, st := range []*state.CachingBeaconState{a2, b2, a3, b3} {
		want[dumpHead(t, graph, byte(i+2), st)] = st
	}
	for root, st := range want {
		requireStored(t, graph, root, false, true)
		requireReadsBack(t, graph, root, st)
	}
}

func TestDumpOfAStoredRootDoesNotWrite(t *testing.T) {
	anchor := shareTestState(t)
	fs := &faultFs{Fs: afero.NewMemMapFs()}
	graph := newStreamGraph(t, anchor, fs)
	full, patch := headState(t, anchor, 1, 1), headState(t, anchor, 2, 2)
	dumpHead(t, graph, 1, full)
	dumpHead(t, graph, 2, patch)
	fs.renameErr = errInjected // any further write fails

	dumpHead(t, graph, 1, full)
	dumpHead(t, graph, 2, patch)
	require.NoError(t, graph.DumpBeaconStateOnDisk(graph.anchorRoot, anchor, false))
}

func TestPatchDumpFailureLeavesNothing(t *testing.T) {
	anchor := shareTestState(t)
	base, next := headState(t, anchor, 1, 1), headState(t, anchor, 2, 2)
	root := common.Hash{0x77, 2}

	countWrites := &faultFs{Fs: afero.NewMemMapFs()}
	graph := newStreamGraph(t, anchor, countWrites)
	dumpHead(t, graph, 1, base)
	countWrites.writes = 0
	dumpHead(t, graph, 2, next)
	requireStored(t, graph, root, false, true)

	faults := map[string]func(*faultFs){
		"close error":  func(f *faultFs) { f.closeErr = errInjected },
		"rename error": func(f *faultFs) { f.renameErr = errInjected },
	}
	for k := 1; k <= countWrites.writes; k++ {
		faults[fmt.Sprintf("write %d error", k)] = func(f *faultFs) { f.failWrite = k }
	}
	for name, set := range faults {
		t.Run(name, func(t *testing.T) {
			fs := &faultFs{Fs: afero.NewMemMapFs()}
			graph := newStreamGraph(t, anchor, fs)
			dumpHead(t, graph, 1, base)
			fs.writes = 0
			set(fs)

			require.ErrorIs(t, graph.DumpBeaconStateOnDisk(root, next, false), errInjected)

			requireStored(t, graph, root, false, false)
			exists, err := afero.Exists(fs, getBeaconStatePatchFilename(root)+".tmp")
			require.NoError(t, err)
			require.False(t, exists, "temp file left behind")
			require.Empty(t, graph.patchBases)

			*fs = faultFs{Fs: fs.Fs}
			dumpHead(t, graph, 2, next)
			requireReadsBack(t, graph, root, next)
		})
	}
	t.Run("encoder error", func(t *testing.T) {
		graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
		dumpHead(t, graph, 1, base)
		graph.stateBase.spans.fields = graph.stateBase.spans.fields[:3]

		require.ErrorContains(t, graph.DumpBeaconStateOnDisk(root, next, false), "more fields than its base")

		files, err := afero.Glob(graph.fs, "*")
		require.NoError(t, err)
		require.Len(t, files, 2, "only the two full files")
		require.Empty(t, graph.patchBases)
	})
}

func TestUnwrittenFullStateDoesNotBecomeTheBase(t *testing.T) {
	anchor := shareTestState(t)

	t.Run("failed write", func(t *testing.T) {
		fs := &faultFs{Fs: afero.NewMemMapFs()}
		graph := newStreamGraph(t, anchor, fs)
		dumpHead(t, graph, 1, headState(t, anchor, 1, 1))
		next := headState(t, anchor, 32, 2)
		fs.renameErr = errInjected
		require.ErrorIs(t, graph.DumpBeaconStateOnDisk(common.Hash{0x77, 2}, next, false), errInjected)
		fs.renameErr = nil

		require.Equal(t, common.Hash{0x77, 1}, graph.stateBase.root)
		root := dumpHead(t, graph, 3, headState(t, next, 33, 3))
		requireStored(t, graph, root, true, false)
	})
	t.Run("pruned root", func(t *testing.T) {
		graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
		dumpHead(t, graph, 1, headState(t, anchor, 1, 1))
		graph.lowestAvailableBlock.Store(100)
		pruned := headState(t, anchor, 64, 2)
		pruned.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: 64})

		root := dumpHead(t, graph, 2, pruned)

		requireStored(t, graph, root, false, false)
		require.Equal(t, common.Hash{0x77, 1}, graph.stateBase.root)
	})
}

// storedPatch dumps the states after two real blocks. It returns the graph, the root of the second state, which is
// stored in full, the root of the first state, which is stored as a patch of the second one, and the first state.
func storedPatch(t *testing.T) (graph *forkGraphDisk, baseRoot, patchRoot common.Hash, want *state.CachingBeaconState) {
	t.Helper()
	genesis := state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, utils.DecodeSSZSnappy(genesis, anchor, int(clparams.Phase0Version)))
	fg, err := NewForkGraphDisk(genesis, nil, afero.NewMemMapFs(), beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	graph = fg.(*forkGraphDisk)
	var roots []common.Hash
	var posts []*state.CachingBeaconState
	for _, encoded := range [][]byte{block1, block2} {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
		require.NoError(t, utils.DecodeSSZSnappy(block, encoded, int(clparams.Phase0Version)))
		post, status, err := graph.AddChainSegment(block, true)
		require.NoError(t, err)
		require.Equal(t, Success, status)
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		roots = append(roots, root)
		posts = append(posts, copyState(t, post))
	}
	for _, i := range []int{1, 0} {
		require.NoError(t, graph.DumpBeaconStateOnDisk(roots[i], posts[i], false))
	}
	requireStored(t, graph, roots[1], true, false)
	requireStored(t, graph, roots[0], false, true)
	return graph, roots[1], roots[0], posts[0]
}

func readFile(t testing.TB, fs afero.Fs, name string) []byte {
	t.Helper()
	raw, err := afero.ReadFile(fs, name)
	require.NoError(t, err)
	return raw
}

// rewrite changes the content of a file and keeps its snappy frames valid.
func rewrite(t testing.TB, fs afero.Fs, name string, change func([]byte) []byte) {
	t.Helper()
	writeStateFile(t, fs, name, change(readStateFile(t, fs, name)))
}

// The last operation ends at the end of the state, so the decoder does not read the end of the patch.
func TestPatchWithoutOneOperationIsRejected(t *testing.T) {
	anchor := shareTestState(t)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	base := headState(t, anchor, 1, 1)
	require.NoError(t, base.AddEth1DataVote(cltypes.NewEth1Data()))
	dumpHead(t, graph, 1, base)
	next := headState(t, base, 2, 2)
	next.ResetEth1DataVotes() // an operation that only drops base bytes
	next.AppendPendingConsolidation(&solid.PendingConsolidation{SourceIndex: 1, TargetIndex: 2})
	root := dumpHead(t, graph, 2, next)
	requireReadsBack(t, graph, root, next)

	name := getBeaconStatePatchFilename(root)
	content := readStateFile(t, graph.fs, name)
	var ops [][2]int
	for at, end := 9+32, false; !end; { // the first operation follows the header and the base root
		skip, insert := binary.LittleEndian.Uint32(content[at+4:]), binary.LittleEndian.Uint32(content[at+8:])
		next := at + 12 + int(insert)
		ops = append(ops, [2]int{at, next})
		at, end = next, skip == 0 && insert == 0
	}
	require.Greater(t, len(ops), 3)
	require.Len(t, content, ops[len(ops)-1][1]+32, "the previous state root follows the end operation")
	for i, op := range ops {
		writeStateFile(t, graph.fs, name, slices.Delete(bytes.Clone(content), op[0], op[1]))

		_, err := graph.readBeaconStateFromDisk(root)
		require.Error(t, err, "without operation %d of %d", i+1, len(ops))
	}
}

// Snappy skips a frame whose type byte says that it can be skipped, without a checksum error.
func TestPatchWithoutOneFrameIsRejected(t *testing.T) {
	anchor := streamCorruptionState(t, &clparams.MainnetBeaconConfig, 20_000)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	dumpHead(t, graph, 1, headState(t, anchor, 1, 1))
	next := headState(t, anchor, 2, 2)
	for i := range 20_000 {
		require.NoError(t, next.SetValidatorBalance(i, uint64(i)))
	}
	root := dumpHead(t, graph, 2, next)
	requireReadsBack(t, graph, root, next)

	name := getBeaconStatePatchFilename(root)
	raw := readFile(t, graph.fs, name)
	frames := 0
	// Each frame is a type byte, a 3-byte length and the payload. The first one identifies the stream.
	for at := 10; at < len(raw); frames++ {
		end := at + 4 + int(raw[at+1]) + int(raw[at+2])<<8 + int(raw[at+3])<<16
		require.NoError(t, afero.WriteFile(graph.fs, name, slices.Delete(bytes.Clone(raw), at, end), 0o644))

		_, err := graph.readBeaconStateFromDisk(root)
		require.Error(t, err, "without frame %d", frames+1)
		at = end
	}
	require.Greater(t, frames, 2)
}

func TestDamagedPatchOrBaseIsRejected(t *testing.T) {
	flip := func(t *testing.T, fs afero.Fs, name string) {
		raw := readFile(t, fs, name)
		raw[len(raw)-1] ^= 1
		require.NoError(t, afero.WriteFile(fs, name, raw, 0o644))
	}
	cut := func(t *testing.T, fs afero.Fs, name string, n int) {
		raw := readFile(t, fs, name)
		require.NoError(t, afero.WriteFile(fs, name, raw[:len(raw)-n], 0o644))
	}
	for name, damage := range map[string]func(t *testing.T, fs afero.Fs, base, patch string){
		"flipped byte in the patch": func(t *testing.T, fs afero.Fs, _, patch string) {
			flip(t, fs, patch)
		},
		"truncated patch": func(t *testing.T, fs afero.Fs, _, patch string) { cut(t, fs, patch, 5) },
		"patch without its previous state root": func(t *testing.T, fs afero.Fs, _, patch string) {
			rewrite(t, fs, patch, func(b []byte) []byte { return b[:len(b)-32] })
		},
		"patch length above max": func(t *testing.T, fs afero.Fs, _, patch string) {
			rewrite(t, fs, patch, func(b []byte) []byte {
				binary.BigEndian.PutUint64(b[1:9], maxSSZObjectSize+1)
				return b
			})
		},
		"bytes after the patch": func(t *testing.T, fs afero.Fs, _, patch string) {
			rewrite(t, fs, patch, func(b []byte) []byte { return append(b, 0) })
		},
		"bytes after the base": func(t *testing.T, fs afero.Fs, base, _ string) {
			rewrite(t, fs, base, func(b []byte) []byte { return append(b, 0) })
		},
		"missing base":   func(t *testing.T, fs afero.Fs, base, _ string) { require.NoError(t, fs.Remove(base)) },
		"truncated base": func(t *testing.T, fs afero.Fs, base, _ string) { cut(t, fs, base, 100) },
		"base without its end": func(t *testing.T, fs afero.Fs, base, _ string) {
			rewrite(t, fs, base, func(b []byte) []byte { return b[:len(b)-1] })
		},
		"base of another version": func(t *testing.T, fs afero.Fs, base, _ string) {
			rewrite(t, fs, base, func(b []byte) []byte {
				b[0] = byte(clparams.CapellaVersion)
				return b
			})
		},
		"base without its previous state root": func(t *testing.T, fs afero.Fs, base, _ string) {
			rewrite(t, fs, base, func(b []byte) []byte { return b[:len(b)-32] })
		},
		"flipped byte in the base": func(t *testing.T, fs afero.Fs, base, _ string) {
			flip(t, fs, base)
		},
	} {
		t.Run(name, func(t *testing.T) {
			graph, baseRoot, patchRoot, want := storedPatch(t)
			damage(t, graph.fs, getBeaconStateFilename(baseRoot), getBeaconStatePatchFilename(patchRoot))

			_, err := graph.readBeaconStateFromDisk(patchRoot)
			require.Error(t, err)
			if name == "patch length above max" {
				require.ErrorContains(t, err, "exceeds max")
			}
			replayed, err := graph.ReplayState(patchRoot)
			require.NoError(t, err)
			require.NotNil(t, replayed)
			requireSameState(t, want, replayed)
		})
	}
}

func TestReplayStateReadsAStateOfAnySlot(t *testing.T) {
	for name, keepOnlyTheStoredState := range map[string]func(*testing.T, *forkGraphDisk, common.Hash){
		"known block": func(t *testing.T, graph *forkGraphDisk, _ common.Hash) {
			require.NoError(t, graph.fs.Remove(getBeaconStateFilename(graph.anchorRoot)))
		},
		"header without its block": func(_ *testing.T, graph *forkGraphDisk, root common.Hash) {
			graph.blocks.Delete(root)
		},
	} {
		t.Run(name, func(t *testing.T) {
			graph, _, patchRoot, want := storedPatch(t)
			keepOnlyTheStoredState(t, graph, patchRoot)

			for _, forImport := range []bool{false, true} {
				got, err := graph.replayState(patchRoot, forImport)

				require.NoError(t, err)
				require.NotNil(t, got)
				requireSameState(t, want, got)
			}
		})
	}
}

func TestDumpAfterTheBaseFileIsLost(t *testing.T) {
	anchor := shareTestState(t)
	graph := newStreamGraph(t, anchor, afero.NewMemMapFs())
	base, next := headState(t, anchor, 1, 1), headState(t, anchor, 2, 2)
	baseRoot := dumpHead(t, graph, 1, base)
	require.NoError(t, graph.fs.Remove(getBeaconStateFilename(baseRoot)))

	dumpHead(t, graph, 1, base)
	nextRoot := dumpHead(t, graph, 2, next)

	requireReadsBack(t, graph, baseRoot, base)
	requireReadsBack(t, graph, nextRoot, next)
}
