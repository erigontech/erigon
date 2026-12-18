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

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/integrity"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

const repairEndpoint = "http://127.0.0.1"

func newBloblessRepair(t *testing.T, span uint64) *repairFixture {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "salt-blocks.txt"), []byte{0, 0, 0, 1}, 0o644))
	f := &repairFixture{fillFixture: newFillFixture(t), dirs: dirs, from: fillTestSlot, to: fillTestSlot + span, roots: make(map[uint64]common.Hash)}
	db, err := openCaplinDB(t.Context(), dirs.CaplinIndexing, false)
	require.NoError(t, err)
	defer db.Close()
	f.db = db
	for start := f.from; start < f.to; start += repairSpan {
		f.roots[start] = f.addBlock(start, 0)
		f.roots[start+repairSpan-1] = f.addBlock(start+repairSpan-1, 0)
		f.writeBeaconSegment(start)
	}
	writeCapcliSnapshotSegment(t, dirs, snaptype.BlobSidecars, f.from, f.to, func(slot uint64) []byte {
		if slot == f.from+1 {
			return []byte{1}
		}
		return nil
	})
	for _, name := range []string{snaptype.BlobSidecars.FileInfo("", f.from, f.to).Name(), snaptype.BlobSidecars.IdxFileNames(f.from, f.to)[0]} {
		require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, name+".torrent"), []byte(name), 0o644))
	}
	return f
}

func TestBlobSnapshotsRepairInterrupted(t *testing.T) {
	f := newBloblessRepair(t, repairSpan)
	backup := filepath.Join(f.dirs.DataDir, "blob-repair")
	require.NoError(t, os.Mkdir(backup, 0o700))
	originals := f.originals(f.from)
	for name := range originals {
		require.NoError(t, os.Rename(filepath.Join(f.dirs.Snap, name), filepath.Join(backup, name)))
	}
	if err := f.run(t, f.from, f.to, repairEndpoint); err != nil {
		for name, want := range originals {
			got, readErr := os.ReadFile(filepath.Join(backup, name))
			require.NoError(t, readErr)
			require.Equal(t, want, got)
			require.NoFileExists(t, filepath.Join(f.dirs.Snap, name))
		}
		t.Fatalf("rerun with originals in backup: %v", err)
	}
	f.checkRepaired(f.to)
}

func TestBlobSnapshotsRepairMergedSegment(t *testing.T) {
	f := newBloblessRepair(t, 2*repairSpan)
	check := func() error {
		db, err := openCaplinDB(t.Context(), f.dirs.CaplinIndexing, true)
		require.NoError(t, err)
		defer db.Close()
		cfg := &clparams.MainnetBeaconConfig
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, f.dirs, log.New())
		defer sn.Close()
		require.NoError(t, sn.OpenFolder())
		return integrity.CheckCaplinBlobSidecars(t.Context(), db, sn, cfg, f.from, true, nil, log.New())
	}
	require.ErrorContains(t, check(), "invalid sidecar list length")
	before := repairTree(t, f.dirs.Snap)
	if err := f.run(t, f.from, f.to, repairEndpoint); err != nil {
		require.Equal(t, before, repairTree(t, f.dirs.Snap))
		return
	}
	if err := check(); err != nil {
		files, listErr := filepath.Glob(filepath.Join(f.dirs.Snap, "*-blobsidecars.seg"))
		require.NoError(t, listErr)
		for _, file := range files {
			t.Log(filepath.Base(file))
		}
		t.Fatalf("visible segment after successful repair: %v", err)
	}
}
