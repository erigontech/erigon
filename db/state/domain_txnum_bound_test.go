// Copyright 2027 The Erigon Authors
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

package state

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/state/statecfg"
)

// openV4DomainFile writes a readable v4-shaped .kv holding one key, builds its
// btree accessor and returns the domain view that sees it.
func openV4DomainFile(t *testing.T, d *Domain, fromTxN, endTxN uint64, key, val []byte) {
	t.Helper()
	path := d.kvNewFilePathV4(fromTxN, endTxN)
	comp, err := seg.NewCompressor(t.Context(), "v4-bound-fixture", path, t.TempDir(), seg.DefaultCfg, log.LvlDebug, log.New())
	require.NoError(t, err)
	w := seg.NewWriter(comp, d.Compression)
	_, err = w.Write(key)
	require.NoError(t, err)
	_, err = w.Write(val)
	require.NoError(t, err)
	require.NoError(t, comp.Compress())
	comp.Close()

	names := dirNames(t, d)
	d.scanDirtyFiles(names)
	require.NoError(t, d.openDirtyFiles(t.Context(), names))

	var item *FilesItem
	d.dirtyFiles.Scan(func(it *FilesItem) bool { item = it; return true })
	require.NotNil(t, item, "the v4 file must open as a live dirty item")
	require.True(t, item.IsRawTxN(d.stepSize), "test premise: the fixture must classify as v4")

	runMissedAccessorBuild(t, d, missedBtreeOnly(item))
	names = dirNames(t, d)
	require.NoError(t, d.openDirtyFiles(t.Context(), names))
	require.NotNil(t, item.bindex, "the v4 file's btree accessor must be attached")
}

func dirNames(t *testing.T, d *Domain) []string {
	t.Helper()
	entries, err := os.ReadDir(d.dirs.SnapDomain)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A v4 file covers part of a step and exists for that reason, so its endTxNum
// is never a step boundary. Bounding the read by step could therefore only
// admit files ending on one: every v4 file below an unwind target was skipped,
// and the commitment recompute folded parents over a pre-v4 view of their own
// subtrees.
func TestDomainRoTx_GetLatestFromFilesUpToTxNum_AdmitsV4FileEndingInsideTheBoundStep(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	_, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, stepSize)

	const fromTxN, endTxN = uint64(48), uint64(51)
	const maxTxNum = uint64(55)
	require.NotZero(t, endTxN%stepSize, "test premise: a v4 file ends mid-step")
	require.Less(t, endTxN, maxTxNum, "test premise: the file lies wholly below the bound")
	require.Less(t, maxTxNum/stepSize*stepSize, endTxN,
		"test premise: the step floor under the bound sits below the file's end, so a step bound excludes it")

	key, val := []byte("k"), []byte("v")
	openV4DomainFile(t, d, fromTxN, endTxN, key, val)

	dt := d.beginForTests()
	defer dt.Close()

	v, found, gotStart, gotEnd, err := dt.getLatestFromFilesUpToTxNum(key, maxTxNum)
	require.NoError(t, err)
	require.True(t, found, "a v4 file wholly below the bound must answer the read")
	require.Equal(t, val, v)
	require.Equal(t, fromTxN, gotStart, "the range must be read off the file that answered")
	require.Equal(t, endTxN, gotEnd)
}

// The bound still excludes a file reaching past it — the unwind must not see
// state it is about to discard.
func TestDomainRoTx_GetLatestFromFilesUpToTxNum_SkipsFileReachingPastTheBound(t *testing.T) {
	t.Parallel()
	const stepSize = uint64(16)
	_, d := testDbAndDomainOfStep(t, statecfg.Schema.AccountsDomain, stepSize)

	const fromTxN, endTxN = uint64(48), uint64(51)
	const maxTxNum = uint64(50)
	require.Greater(t, endTxN, maxTxNum, "test premise: the file reaches past the bound")

	key := []byte("k")
	openV4DomainFile(t, d, fromTxN, endTxN, key, []byte("v"))

	dt := d.beginForTests()
	defer dt.Close()

	_, found, _, _, err := dt.getLatestFromFilesUpToTxNum(key, maxTxNum)
	require.NoError(t, err)
	require.False(t, found, "a file reaching past the bound must stay invisible")
}
