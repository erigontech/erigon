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
	"errors"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/golang/snappy"
	dto "github.com/prometheus/client_model/go"
	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/beacon/beacon_router_configuration"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/diagnostics/metrics"
)

var streamTestRoot = common.Hash{0xab}

type namedState struct {
	name  string
	state *state.CachingBeaconState
}

func copyState(t *testing.T, st *state.CachingBeaconState) *state.CachingBeaconState {
	t.Helper()
	out, err := st.Copy()
	require.NoError(t, err)
	return out
}

// streamTestStates returns one state per fork and the Gloas fixture.
func streamTestStates(t *testing.T) []namedState {
	t.Helper()
	var states []namedState
	for version, st := range tests.StatesPerFork(t) {
		states = append(states, namedState{version.String(), st})
	}
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0)
	return append(states, namedState{"gloas fixture", fixture.PreState})
}

func newStreamGraph(t testing.TB, anchor *state.CachingBeaconState, fs afero.Fs) *forkGraphDisk {
	t.Helper()
	graph, err := NewForkGraphDisk(anchor, nil, fs, beacon_router_configuration.RouterConfiguration{})
	require.NoError(t, err)
	return graph.(*forkGraphDisk)
}

// readStateFile returns the snappy-decoded file: version, big-endian length, ssz body and the optional state root.
func readStateFile(t testing.TB, fs afero.Fs, root common.Hash) []byte {
	t.Helper()
	file, err := fs.Open(getBeaconStateFilename(root))
	require.NoError(t, err)
	defer file.Close()
	raw, err := io.ReadAll(snappy.NewReader(file))
	require.NoError(t, err)
	return raw
}

func writeStateFile(t testing.TB, fs afero.Fs, root common.Hash, raw []byte) {
	t.Helper()
	file, err := fs.Create(getBeaconStateFilename(root))
	require.NoError(t, err)
	sw := snappy.NewBufferedWriter(file)
	_, err = sw.Write(raw)
	require.NoError(t, err)
	require.NoError(t, sw.Close())
	require.NoError(t, file.Close())
}

func requireSameState(t *testing.T, want, got *state.CachingBeaconState) {
	t.Helper()
	wantRoot, err := want.HashSSZ()
	require.NoError(t, err)
	gotRoot, err := got.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, wantRoot, gotRoot)
	wantSSZ, err := want.EncodeSSZ(nil)
	require.NoError(t, err)
	gotSSZ, err := got.EncodeSSZ(nil)
	require.NoError(t, err)
	require.True(t, bytes.Equal(wantSSZ, gotSSZ), "re-encoded state differs")
}

func TestDumpedStateFileIsByteIdenticalToEncodeSSZ(t *testing.T) {
	for _, tc := range streamTestStates(t) {
		t.Run(tc.name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			graph := newStreamGraph(t, tc.state, fs)

			raw := readStateFile(t, fs, graph.anchorRoot)
			body, err := tc.state.EncodeSSZ(nil)
			require.NoError(t, err)
			require.Equal(t, byte(tc.state.Version()), raw[0])
			require.Equal(t, uint64(len(body)), binary.BigEndian.Uint64(raw[1:9]))
			require.True(t, bytes.Equal(body, raw[9:9+len(body)]), "ssz body differs from EncodeSSZ")
			require.Len(t, raw, 9+len(body)+32)

			got, err := graph.readBeaconStateFromDisk(graph.anchorRoot)
			require.NoError(t, err)
			requireSameState(t, tc.state, got)
		})
	}
}

func TestDumpedStateRootBranches(t *testing.T) {
	prevRoot, headerRoot := common.Hash{0x01}, common.Hash{0x02}
	fixture := tests.GetGloasFixture("empty_epoch_transition", false, 0).PreState
	for name, forced := range map[string]bool{"full": true, "patch": false} {
		// dump dumps st and returns the previous state root that the file holds.
		dump := func(t *testing.T, graph *forkGraphDisk, st *state.CachingBeaconState) common.Hash {
			t.Helper()
			if !forced {
				require.NoError(t, graph.DumpBeaconStateOnDisk(common.Hash{0xba}, st, false))
			}
			require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, st, forced))
			requireStored(t, graph, streamTestRoot, forced, !forced)
			_, prev, err := graph.decodeBeaconStateFile(streamTestRoot)
			require.NoError(t, err)
			require.NotNil(t, prev)
			return *prev
		}
		t.Run(name, func(t *testing.T) {
			t.Run("header known", func(t *testing.T) {
				st := copyState(t, fixture)
				graph := newStreamGraph(t, st, afero.NewMemMapFs())
				st.SetPreviousStateRoot(prevRoot)
				graph.headers.Store(streamTestRoot, &cltypes.BeaconBlockHeader{Slot: st.Slot(), Root: headerRoot})
				require.Equal(t, headerRoot, dump(t, graph, st))
			})
			t.Run("header unknown", func(t *testing.T) {
				st := copyState(t, fixture)
				graph := newStreamGraph(t, st, afero.NewMemMapFs())
				st.SetPreviousStateRoot(prevRoot)
				require.Equal(t, prevRoot, dump(t, graph, st))
			})
			t.Run("gloas skipped slot", func(t *testing.T) {
				st := copyState(t, fixture)
				graph := newStreamGraph(t, st, afero.NewMemMapFs())
				st.SetPreviousStateRoot(prevRoot)
				require.NoError(t, st.SetSlot(st.LatestBlockHeader().Slot+1))
				graph.headers.Store(streamTestRoot, &cltypes.BeaconBlockHeader{Slot: st.Slot(), Root: headerRoot})
				require.Equal(t, prevRoot, dump(t, graph, st))
			})
		})
	}
}

func TestDumpedStateFileReplacesPreviousFile(t *testing.T) {
	fs := afero.NewMemMapFs()
	first := shareTestState(t)
	graph := newStreamGraph(t, first, fs)
	require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, first, true))
	second := aheadOf(t, first)
	require.NoError(t, second.SetSlot(first.Slot()+1))
	require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, second, true))

	got, err := graph.readBeaconStateFromDisk(streamTestRoot)
	require.NoError(t, err)
	requireSameState(t, second, got)
	exists, err := afero.Exists(fs, getBeaconStateFilename(streamTestRoot)+".tmp")
	require.NoError(t, err)
	require.False(t, exists)
}

var errInjected = errors.New("injected fault")

// faultFs fails the k-th write to a temporary state file, or its close or rename.
type faultFs struct {
	afero.Fs
	failWrite int
	closeErr  error
	renameErr error
	writes    int
}

func (f *faultFs) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	file, err := f.Fs.OpenFile(name, flag, perm)
	if err != nil || !strings.HasSuffix(name, ".tmp") {
		return file, err
	}
	return &faultFile{File: file, fs: f}, nil
}

func (f *faultFs) Rename(oldName, newName string) error {
	if f.renameErr != nil {
		return f.renameErr
	}
	return f.Fs.Rename(oldName, newName)
}

type faultFile struct {
	afero.File
	fs *faultFs
}

func (f *faultFile) Write(p []byte) (int, error) {
	f.fs.writes++
	if f.fs.writes != f.fs.failWrite {
		return f.File.Write(p)
	}
	return 0, errInjected
}

func (f *faultFile) Close() error {
	err := f.File.Close()
	if f.fs.closeErr != nil {
		return f.fs.closeErr
	}
	return err
}

func TestDumpFailureKeepsPreviousFile(t *testing.T) {
	first := shareTestState(t)
	second := aheadOf(t, first)
	require.NoError(t, second.SetSlot(first.Slot()+1))

	countWrites := &faultFs{Fs: afero.NewMemMapFs()}
	graph := newStreamGraph(t, first, countWrites)
	countWrites.writes = 0
	require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, second, true))
	totalWrites := countWrites.writes
	require.Greater(t, totalWrites, 3)

	type fault struct {
		name string
		set  func(*faultFs)
		want error
	}
	var faults []fault
	for _, k := range []int{1, 2, 3, totalWrites / 2, totalWrites - 1, totalWrites} {
		faults = append(faults,
			fault{"write error", func(f *faultFs) { f.failWrite = k }, errInjected},
		)
	}
	faults = append(faults,
		fault{"close error", func(f *faultFs) { f.closeErr = errInjected }, errInjected},
		fault{"rename error", func(f *faultFs) { f.renameErr = errInjected }, errInjected},
	)

	for _, tc := range faults {
		t.Run(tc.name, func(t *testing.T) {
			fs := &faultFs{Fs: afero.NewMemMapFs()}
			graph := newStreamGraph(t, first, fs)
			require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, first, true))
			fs.writes = 0
			tc.set(fs)

			err := graph.DumpBeaconStateOnDisk(streamTestRoot, second, true)

			require.ErrorIs(t, err, tc.want)
			exists, existsErr := afero.Exists(fs, getBeaconStateFilename(streamTestRoot)+".tmp")
			require.NoError(t, existsErr)
			require.False(t, exists, "temp file left behind")
			got, readErr := graph.readBeaconStateFromDisk(streamTestRoot)
			require.NoError(t, readErr)
			requireSameState(t, first, got)

			*fs = faultFs{Fs: fs.Fs}
			require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, second, true))
			got, readErr = graph.readBeaconStateFromDisk(streamTestRoot)
			require.NoError(t, readErr)
			requireSameState(t, second, got)
		})
	}
}

// streamCorruptionState builds a Fulu state with n validators under cfg.
func streamCorruptionState(t testing.TB, cfg *clparams.BeaconChainConfig, n int) *state.CachingBeaconState {
	t.Helper()
	st := state.New(cfg)
	st.SetVersion(clparams.FuluVersion)
	st.SetLatestExecutionPayloadHeader(cltypes.NewEth1Header(clparams.FuluVersion))
	limit := int(cfg.ValidatorRegistryLimit)
	validators := solid.NewValidatorSet(limit)
	balances := make([]uint64, n)
	for i := range n {
		validators.Append(shareTestValidator(uint64(i)))
		balances[i] = 32_000_000_000
	}
	st.SetValidators(validators)
	st.SetBalances(solid.NewUint64ListSSZFromSlice(limit, balances))
	st.SetInactivityScores(make([]uint64, n))
	st.SetPreviousEpochParticipation(solid.NewParticipationBitList(n, limit))
	st.SetCurrentEpochParticipation(solid.NewParticipationBitList(n, limit))
	require.NoError(t, st.InitBeaconState())
	return st
}

func TestCorruptStateFileIsRejected(t *testing.T) {
	anchor := shareTestState(t)
	validFs := afero.NewMemMapFs()
	validGraph := newStreamGraph(t, anchor, validFs)
	valid := readStateFile(t, validFs, validGraph.anchorRoot)
	bodyLen := len(valid) - 9 - 32
	firstOffsetPos := 9 + 8 + 32 + 8 + 16 + 112 + 2*8192*32

	withLength := func(raw []byte, length uint64) []byte {
		out := append([]byte(nil), raw...)
		binary.BigEndian.PutUint64(out[1:9], length)
		return out
	}
	withFirstOffset := func(delta uint32) []byte {
		out := append([]byte(nil), valid...)
		binary.LittleEndian.PutUint32(out[firstOffsetPos:], binary.LittleEndian.Uint32(out[firstOffsetPos:])+delta)
		return out
	}
	trailing := append(withLength(valid[:9+bodyLen], uint64(bodyLen+3)), 1, 2, 3)

	cases := map[string][]byte{
		"truncated body":              valid[:9+bodyLen-10],
		"missing header":              valid[:1],
		"truncated length":            valid[:5],
		"empty file":                  nil,
		"length above max":            withLength(valid[:9+100], maxSSZObjectSize+1),
		"length below fixed part":     withLength(valid[:9+100], 100),
		"first offset past fixed":     withFirstOffset(1),
		"trailing bytes in length":    trailing,
		"length shorter than content": withLength(valid, uint64(bodyLen-1)),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			graph := newStreamGraph(t, anchor, fs)
			writeStateFile(t, fs, graph.anchorRoot, raw)

			_, err := graph.readBeaconStateFromDisk(graph.anchorRoot)
			require.Error(t, err)
			if name == "length above max" {
				require.ErrorContains(t, err, "exceeds max")
			}
			replayed, err := graph.ReplayState(graph.anchorRoot)
			require.NoError(t, err)
			require.Nil(t, replayed)
		})
	}
}

func TestStateFileWithTooManyValidatorsIsRejected(t *testing.T) {
	big := streamCorruptionState(t, &clparams.MainnetBeaconConfig, 1100)
	bigFs := afero.NewMemMapFs()
	bigGraph := newStreamGraph(t, big, bigFs)
	raw := readStateFile(t, bigFs, bigGraph.anchorRoot)

	cfg := clparams.MainnetBeaconConfig
	cfg.ValidatorRegistryLimit = 1000
	small := streamCorruptionState(t, &cfg, 10)
	fs := afero.NewMemMapFs()
	graph := newStreamGraph(t, small, fs)
	writeStateFile(t, fs, graph.anchorRoot, raw)

	_, err := graph.readBeaconStateFromDisk(graph.anchorRoot)
	require.ErrorContains(t, err, "exceeds limit")
	replayed, err := graph.ReplayState(graph.anchorRoot)
	require.NoError(t, err)
	require.Nil(t, replayed)
}

func TestForkGraphDoesNotRetainAStateSizedBuffer(t *testing.T) {
	st := streamCorruptionState(t, &clparams.MainnetBeaconConfig, 300_000)
	fs := afero.NewBasePathFs(afero.NewOsFs(), t.TempDir())
	size := st.EncodingSizeSSZ()

	_, err := st.HashSSZ()
	require.NoError(t, err)

	var before, beforeDump, afterDump, afterRead runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	graph := newStreamGraph(t, st, fs)
	runtime.ReadMemStats(&beforeDump)
	require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, st, true))
	runtime.ReadMemStats(&afterDump)
	require.Less(t, int(afterDump.TotalAlloc-beforeDump.TotalAlloc), size/4, "allocated by the dump")
	runtime.GC()
	runtime.ReadMemStats(&afterDump)
	require.Less(t, int(afterDump.HeapAlloc)-int(before.HeapAlloc), size/4, "retained after construction and dump")

	_, err = graph.readBeaconStateFromDisk(streamTestRoot)
	require.NoError(t, err)
	runtime.GC()
	runtime.ReadMemStats(&afterRead)
	require.Less(t, int(afterRead.HeapAlloc)-int(afterDump.HeapAlloc), size/4, "retained after a read")

	// An unforced dump keeps a base to compare later states with.
	require.NoError(t, graph.DumpBeaconStateOnDisk(common.Hash{0xac}, st, false))
	require.NotNil(t, graph.stateBase)
	runtime.GC()
	runtime.ReadMemStats(&afterDump)
	require.Less(t, int(afterDump.HeapAlloc)-int(afterRead.HeapAlloc), size/4, "retained by the base")
	runtime.KeepAlive(graph)
}

func TestDumpBeaconStateWriterPanicLeavesNoTempFile(t *testing.T) {
	anchor := shareTestState(t)
	baseFs := afero.NewMemMapFs()
	f := &forkGraphDisk{
		fs:        envelopeWriteFailureFs{Fs: baseFs, stage: "panic"},
		beaconCfg: &clparams.MainnetBeaconConfig,
	}

	require.PanicsWithValue(t, errTestEnvelopeIO, func() {
		_ = f.DumpBeaconStateOnDisk(streamTestRoot, anchor, true)
	})

	exists, err := afero.Exists(baseFs, getBeaconStateFilename(streamTestRoot)+".tmp")
	require.NoError(t, err)
	require.False(t, exists, "temp file left behind after a writer panic")
}

func TestDumpBeaconStateObservesTheEncodedSize(t *testing.T) {
	anchor := shareTestState(t)
	graph := shareTestGraph(t, anchor, nil)
	size := metrics.GetOrCreateHistogram("encode_ssz_beacon_state_size")
	read := func() (count uint64, sum float64) {
		metric := &dto.Metric{}
		require.NoError(t, size.Write(metric))
		return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
	}
	countBefore, sumBefore := read()

	require.NoError(t, graph.DumpBeaconStateOnDisk(streamTestRoot, anchor, true))

	countAfter, sumAfter := read()
	require.Equal(t, uint64(1), countAfter-countBefore)
	require.Equal(t, float64(anchor.EncodingSizeSSZ()), sumAfter-sumBefore)
}

// pruneOnRenameFs runs prune just before the state file of root is published and fails its removal with removeErr.
type pruneOnRenameFs struct {
	afero.Fs
	root      common.Hash
	prune     func()
	removeErr error
}

func (p *pruneOnRenameFs) Rename(oldname, newname string) error {
	if newname == getBeaconStateFilename(p.root) || newname == getBeaconStatePatchFilename(p.root) {
		p.prune()
	}
	return p.Fs.Rename(oldname, newname)
}

func (p *pruneOnRenameFs) Remove(name string) error {
	if p.removeErr != nil && name == getBeaconStateFilename(p.root) {
		return p.removeErr
	}
	return p.Fs.Remove(name)
}

func newPruneTestGraph(fs afero.Fs, roots map[common.Hash]uint64) *forkGraphDisk {
	f := &forkGraphDisk{fs: fs, beaconCfg: &clparams.MainnetBeaconConfig, children: make(map[common.Hash]*validatedChildren)}
	for root, slot := range roots {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.FuluVersion)
		block.Block.Slot = slot
		f.blocks.Store(root, block)
		f.headers.Store(root, &cltypes.BeaconBlockHeader{Slot: slot})
	}
	return f
}

func prunableState(t *testing.T, slot uint64) *state.CachingBeaconState {
	return prunableStateAt(t, slot, slot)
}

func prunableStateAt(t *testing.T, blockSlot, stateSlot uint64) *state.CachingBeaconState {
	t.Helper()
	st := shareTestState(t)
	require.NoError(t, st.SetSlot(stateSlot))
	st.SetLatestBlockHeader(&cltypes.BeaconBlockHeader{Slot: blockSlot})
	return st
}

// startPrune runs Prune up to its raised boundary, for a caller that holds the state dump lock. Prune stays there, so it
// removes no file, until finish is called or the test ends.
func startPrune(t *testing.T, f *forkGraphDisk, pruneSlot uint64) (finish func()) {
	t.Helper()
	raised, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	f.pruneBoundaryHook = func() {
		close(raised)
		<-release
	}
	go func() { done <- f.Prune(pruneSlot) }()
	select {
	case <-raised:
	case err := <-done:
		require.NoError(t, err)
		require.FailNow(t, "Prune returned before it raised its boundary")
	}
	finish = sync.OnceFunc(func() {
		close(release)
		require.NoError(t, <-done)
	})
	t.Cleanup(finish)
	return finish
}

func TestPruneDuringStateDumpLeavesNoStateFile(t *testing.T) {
	cases := []struct {
		name                 string
		blockSlot, stateSlot uint64
		pruneSlot            uint64
		forced, patch        bool
		wantFile             bool
	}{
		{name: "block below prune slot", blockSlot: 100, stateSlot: 100, pruneSlot: 150, forced: true},
		{name: "skipped slot state of a pruned block", blockSlot: 99, stateSlot: 100, pruneSlot: 100, forced: true},
		{name: "block at prune slot", blockSlot: 100, stateSlot: 100, pruneSlot: 100, forced: true, wantFile: true},
		{name: "unforced full state", blockSlot: 100, stateSlot: 100, pruneSlot: 150},
		{name: "patch", blockSlot: 100, stateSlot: 100, pruneSlot: 150, patch: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldRoot, newRoot := common.Hash{1}, common.Hash{2}
			fs := &pruneOnRenameFs{Fs: afero.NewMemMapFs(), root: oldRoot}
			f := newPruneTestGraph(fs, map[common.Hash]uint64{oldRoot: tc.blockSlot, newRoot: 200})
			if tc.patch {
				require.NoError(t, f.DumpBeaconStateOnDisk(newRoot, prunableState(t, 200), false))
			} else {
				require.NoError(t, afero.WriteFile(fs.Fs, getBeaconStateFilename(newRoot), []byte{1}, 0o644))
			}
			var finishPrune func()
			fs.prune = func() { finishPrune = startPrune(t, f, tc.pruneSlot) }

			require.NoError(t, f.DumpBeaconStateOnDisk(oldRoot, prunableStateAt(t, tc.blockSlot, tc.stateSlot), tc.forced))

			requireStored(t, f, oldRoot, tc.wantFile, false)
			require.NotContains(t, f.patchBases, oldRoot)
			if f.stateBase != nil {
				require.NotEqual(t, oldRoot, f.stateBase.root)
			}
			finishPrune()
		})
	}
}

func TestPrunedStateFileRemoveFailureDoesNotFailTheDump(t *testing.T) {
	oldRoot, newRoot := common.Hash{1}, common.Hash{2}
	fs := &pruneOnRenameFs{Fs: afero.NewMemMapFs(), root: oldRoot, removeErr: errInjected}
	f := newPruneTestGraph(fs, map[common.Hash]uint64{oldRoot: 100, newRoot: 200})
	require.NoError(t, afero.WriteFile(fs.Fs, getBeaconStateFilename(newRoot), []byte{1}, 0o644))
	var finishPrune func()
	fs.prune = func() { finishPrune = startPrune(t, f, 150) }

	require.NoError(t, f.DumpBeaconStateOnDisk(oldRoot, prunableState(t, 100), true))
	finishPrune()
}

func TestDumpBeaconStateOnDiskAfterPruneLeavesNoStateFile(t *testing.T) {
	fs := afero.NewMemMapFs()
	oldRoot, newRoot := common.Hash{1}, common.Hash{2}
	f := newPruneTestGraph(fs, map[common.Hash]uint64{oldRoot: 100, newRoot: 200})
	require.NoError(t, afero.WriteFile(fs, getBeaconStateFilename(newRoot), []byte{1}, 0o644))
	require.NoError(t, f.Prune(150))

	require.NoError(t, f.DumpBeaconStateOnDisk(oldRoot, prunableState(t, 100), true))

	exists, err := afero.Exists(fs, getBeaconStateFilename(oldRoot))
	require.NoError(t, err)
	require.False(t, exists, "a dump published the state file of a pruned root")
}

func TestStateFileWithUnknownForkVersionIsRejected(t *testing.T) {
	gloas, err := shareTestState(t).Copy()
	require.NoError(t, err)
	require.NoError(t, gloas.UpgradeToGloas())
	fs := afero.NewMemMapFs()
	graph := newStreamGraph(t, gloas, fs)
	raw := readStateFile(t, fs, graph.anchorRoot)
	_, err = graph.readBeaconStateFromDisk(graph.anchorRoot)
	require.NoError(t, err)

	raw[0] = 255
	writeStateFile(t, fs, graph.anchorRoot, raw)

	_, _, err = graph.decodeBeaconStateFile(graph.anchorRoot)
	require.Error(t, err)
}

func TestStateFilePreviousRootEnvelope(t *testing.T) {
	anchor := shareTestState(t)
	validFs := afero.NewMemMapFs()
	validGraph := newStreamGraph(t, anchor, validFs)
	valid := readStateFile(t, validFs, validGraph.anchorRoot)
	body := valid[:len(valid)-32]

	cases := map[string]struct {
		raw     []byte
		wantErr bool
		hasRoot bool
	}{
		"no root":            {raw: body},
		"complete root":      {raw: valid, hasRoot: true},
		"partial root":       {raw: valid[:len(valid)-10], wantErr: true},
		"bytes after a root": {raw: append(bytes.Clone(valid), 1), wantErr: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			fs := afero.NewMemMapFs()
			graph := newStreamGraph(t, anchor, fs)
			writeStateFile(t, fs, graph.anchorRoot, c.raw)

			_, prevRoot, err := graph.decodeBeaconStateFile(graph.anchorRoot)
			if c.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, c.hasRoot, prevRoot != nil)
		})
	}
}

type failTempOpenFs struct{ afero.Fs }

func (f failTempOpenFs) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	if strings.HasSuffix(name, ".tmp") {
		return nil, errInjected
	}
	return f.Fs.OpenFile(name, flag, perm)
}

func TestDumpOfAPrunedRootSkipsFileWrites(t *testing.T) {
	oldRoot, newRoot := common.Hash{1}, common.Hash{2}
	fs := failTempOpenFs{afero.NewMemMapFs()}
	f := newPruneTestGraph(fs, map[common.Hash]uint64{oldRoot: 100, newRoot: 200})
	require.NoError(t, afero.WriteFile(fs, getBeaconStateFilename(newRoot), []byte{1}, 0o644))
	require.NoError(t, f.Prune(150))

	require.NoError(t, f.DumpBeaconStateOnDisk(oldRoot, prunableState(t, 100), true))
}
