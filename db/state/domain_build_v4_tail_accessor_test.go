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

package state

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/db/kv"
)

// accessorNamesOnDisk lists the accessor file names a domain build left in
// the snapshot directory.
func accessorNamesOnDisk(t *testing.T, d *Domain) []string {
	t.Helper()
	entries, err := os.ReadDir(d.dirs.SnapDomain)
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		switch filepath.Ext(e.Name()) {
		case ".bt", ".kvei", ".kvi":
			out = append(out, e.Name())
		}
	}
	return out
}

// A v4 tail's accessors belong at the tail's own raw-txN names. Anything the
// build also writes at the step name indexes a .kv that does not exist under
// that name, so it is an orphan — and it overwrites the accessor of whatever
// step-named file used to be there, which on a seeded node is a file peers
// hold open.
func TestDomainBuildFiles_V4TailWritesNoStepNamedAccessor(t *testing.T) {
	t.Parallel()

	db, d := testDbAndDomain(t) // stepSize=16, accounts domain
	ctx := t.Context()

	const step = kv.Step(3)
	stepStart := uint64(step) * d.stepSize
	stepEnd := uint64(step+1) * d.stepSize
	cut := stepStart + 3

	tx, err := db.BeginRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()

	dt := d.beginForTests()
	defer dt.Close()
	writer := dt.NewWriter(db)
	defer writer.Close()
	require.NoError(t, writer.PutWithPrev([]byte("key1"), []byte("value1"), cut+1, nil))
	require.NoError(t, writer.PutWithPrev([]byte("key2"), []byte("value2"), cut+2, nil))
	require.NoError(t, writer.Flush(ctx, tx))

	// A v4 #1 covering [stepStart, cut) is what makes this step's build a
	// v4 tail rather than a step-aligned file.
	d.dirtyFiles.Set(&FilesItem{startTxNum: stepStart, endTxNum: cut})

	c, err := d.collate(ctx, step, stepStart, stepEnd, tx)
	require.NoError(t, err)
	defer c.Close()
	require.True(t, c.valuesIsV4Tail, "v4 #1 present at the step — collate must target the tail")

	sf, err := d.buildFiles(ctx, step, c, background.NewProgressSet())
	require.NoError(t, err)
	defer sf.CleanupOnError()

	names := accessorNamesOnDisk(t, d)
	tailRange := fmt.Sprintf(".%d-%d.", cut, stepEnd)
	stepRange := fmt.Sprintf(".%d-%d.", step, step+1)

	var tailNamed, stepNamed []string
	for _, n := range names {
		switch {
		case strings.Contains(n, tailRange):
			tailNamed = append(tailNamed, n)
		case strings.Contains(n, stepRange):
			stepNamed = append(stepNamed, n)
		}
	}
	require.NotEmpty(t, tailNamed, "the tail's own accessors must exist; got %v", names)
	require.Empty(t, stepNamed, "a v4 tail must not write accessors at the step name")
}
