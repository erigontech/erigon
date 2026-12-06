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

package snapread

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/snapshotsync/snapread/snapreadtest"
)

// withheld moves the block files of the second archive out of dirs and returns a func that puts
// them back, as a download completing would.
func withheld(t *testing.T, dirs datadir.Dirs) (arrive func()) {
	t.Helper()
	late, err := filepath.Glob(filepath.Join(dirs.Snap, "*-000008-000016-*"))
	require.NoError(t, err)
	require.NotEmpty(t, late)
	held := t.TempDir()
	for _, f := range late {
		require.NoError(t, os.Rename(f, filepath.Join(held, filepath.Base(f))))
	}
	return func() {
		for _, f := range late {
			require.NoError(t, os.Rename(filepath.Join(held, filepath.Base(f)), f))
		}
	}
}

func TestReopenServesFilesThatArrivedAfterOpen(t *testing.T) {
	ctx := t.Context()
	dirs := snapreadtest.EraImport(t, true)
	arrive := withheld(t, dirs)

	r, err := Open(ctx, Options{Dirs: dirs, DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	before := BlockNum(r.Served().Head.Number.Uint64())

	arrive()
	require.NoError(t, r.Reopen(ctx))

	after := BlockNum(r.Served().Head.Number.Uint64())
	require.Greater(t, uint64(after), uint64(before)+1)
	for b, err := range r.Bundles(ctx, before+1, before+3) {
		require.NoError(t, err)
		require.Len(t, b.Receipts, 2, "block %d", b.Block.NumberU64())
	}
}

func TestReopenLeavesAReadInFlightOnItsOwnView(t *testing.T) {
	ctx := t.Context()
	dirs := snapreadtest.EraImport(t, true)
	arrive := withheld(t, dirs)

	r, err := Open(ctx, Options{Dirs: dirs, DBReadConcurrency: 4}, log.New())
	require.NoError(t, err)
	defer r.Close()
	head := r.Served().Head.Number.Uint64()

	var got []uint64
	for b, err := range r.Bundles(ctx, 1, BlockNum(head)+1) {
		require.NoError(t, err)
		got = append(got, b.Block.NumberU64())
		if len(got) == 1 {
			arrive()
			require.NoError(t, r.Reopen(ctx))
		}
	}
	require.Len(t, got, int(head), "the read ends at the head it started under")
}
