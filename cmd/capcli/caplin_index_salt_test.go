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
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cmd/caplin/caplin1"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

type capcliIndexBuild struct {
	dirs           datadir.Dirs
	idxs           string
	run            func() error
	rebuild        func() error
	requireRecords func()
}

func openCapcliCaplinSnapshots(t *testing.T, dirs datadir.Dirs) *freezeblocks.CaplinSnapshots {
	t.Helper()
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
	require.NoError(t, sn.OpenFolder())
	return sn
}

func rebuildCapcliBlockAndBlobIndexes(t *testing.T, dirs datadir.Dirs) func() error {
	return func() error {
		sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, log.New())
		defer sn.Close()
		return sn.BuildMissingIndices(t.Context(), log.New())
	}
}

func encodeSidecars(t *testing.T, sidecars []*cltypes.BlobSidecar) []byte {
	t.Helper()
	var out []byte
	var err error
	for _, sidecar := range sidecars {
		out, err = sidecar.EncodeSSZ(out)
		require.NoError(t, err)
	}
	return out
}

func dumpSnapshotsBuild(t *testing.T) capcliIndexBuild {
	dirs := datadir.New(t.TempDir())
	bodies := map[uint64][]byte{}
	db, err := openCaplinDB(t.Context(), dirs.CaplinIndexing, false)
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var parent common.Hash
		for slot := uint64(0); slot < snaptype.CaplinMergeLimit; slot += 1000 {
			root := common.Hash{byte(slot/1000 + 1)}
			bodies[slot] = binary.BigEndian.AppendUint64(nil, slot+1)
			require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
			require.NoError(t, beacon_indicies.WriteParentBlockRoot(tx, root, parent))
			require.NoError(t, tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), bodies[slot]))
			parent = root
		}
		return nil
	}))
	db.Close()
	return capcliIndexBuild{
		dirs: dirs,
		idxs: filepath.Join(dirs.Snap, "*-beaconblocks.idx"),
		run: func() error {
			cmd := &DumpSnapshots{
				chainCfg:     chainCfg{Chain: networkname.Mainnet},
				outputFolder: outputFolder{Datadir: dirs.DataDir},
				To:           snaptype.CaplinMergeLimit,
			}
			return cmd.Run(t.Context())
		},
		rebuild: rebuildCapcliBlockAndBlobIndexes(t, dirs),
		requireRecords: func() {
			sn := openCapcliCaplinSnapshots(t, dirs)
			defer sn.Close()
			view := sn.View()
			defer view.Close()
			for slot := range uint64(snaptype.CaplinMergeLimit) {
				segment, ok := view.BeaconBlocksSegment(slot)
				require.True(t, ok, "slot %d", slot)
				got, err := segment.Get(slot)
				require.NoError(t, err)
				require.Equal(t, bodies[slot], got, "slot %d", slot)
			}
		},
	}
}

func dumpBlobsSnapshotsBuild(t *testing.T) capcliIndexBuild {
	const from, to = fillTestSlot, fillTestSlot + snaptype.CaplinMergeLimit
	dirs := datadir.New(t.TempDir())
	fill := newFillFixture(t)
	root := fill.addBlock(from, 2)
	writeCapcliSnapshotSegment(t, dirs, snaptype.BeaconBlocks, from, to, func(slot uint64) []byte {
		if block := fill.blocks.blocks[slot]; block != nil {
			return capcliBlockSnapshotWord(t, block)
		}
		return nil
	})
	db, blobs, closeDBs, err := caplin1.OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, from, root)
	}))
	require.NoError(t, blobs.WriteBlobSidecars(t.Context(), root, fill.sidecars[root]))
	closeDBs()
	return capcliIndexBuild{
		dirs: dirs,
		idxs: filepath.Join(dirs.Snap, "*-blocksidecars.idx"),
		run: func() error {
			cmd := &DumpBlobsSnapshots{
				chainCfg:     chainCfg{Chain: networkname.Mainnet},
				outputFolder: outputFolder{Datadir: dirs.DataDir},
				From:         from,
				To:           to,
			}
			return cmd.Run(t.Context())
		},
		rebuild: rebuildCapcliBlockAndBlobIndexes(t, dirs),
		requireRecords: func() {
			sn := openCapcliCaplinSnapshots(t, dirs)
			defer sn.Close()
			want := encodeSidecars(t, fill.sidecars[root])
			require.NotEmpty(t, want)
			for slot := uint64(from); slot < to; slot++ {
				got, err := sn.ReadBlobSidecars(slot)
				require.NoError(t, err, "slot %d", slot)
				if slot != from {
					require.Empty(t, got, "slot %d", slot)
					continue
				}
				require.Equal(t, want, encodeSidecars(t, got))
			}
		},
	}
}

func dumpStateSnapshotsBuild(t *testing.T) capcliIndexBuild {
	const to = 1000
	dirs := datadir.New(t.TempDir())
	blockRoot := func(slot uint64) []byte {
		var root common.Hash
		binary.BigEndian.PutUint64(root[:], slot+1)
		return root[:]
	}
	db, _, closeDBs, err := caplin1.OpenCaplinDatabase(t.Context(), dirs.CaplinIndexing, dirs.CaplinBlobs, false)
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot := range uint64(to) {
			require.NoError(t, tx.Put(kv.BlockRoot, base_encoding.Encode64ToBytes4(slot), blockRoot(slot)))
		}
		return nil
	}))
	closeDBs()
	open := func() *snapshotsync.CaplinStateSnapshots {
		types := snapshotsync.MakeCaplinStateSnapshotsTypes(nil, &clparams.MainnetBeaconConfig)
		sn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, log.New())
		require.NoError(t, sn.OpenFolder())
		return sn
	}
	return capcliIndexBuild{
		dirs: dirs,
		idxs: filepath.Join(dirs.SnapCaplin, "*.idx"),
		run: func() error {
			cmd := &DumpStateSnapshots{
				chainCfg:     chainCfg{Chain: networkname.Mainnet},
				outputFolder: outputFolder{Datadir: dirs.DataDir},
				To:           to,
				StepSize:     to,
			}
			return cmd.Run(t.Context())
		},
		rebuild: func() error {
			sn := open()
			defer sn.Close()
			return sn.BuildMissingIndices(t.Context(), log.New())
		},
		requireRecords: func() {
			sn := open()
			defer sn.Close()
			for slot := range uint64(to) {
				got, err := sn.Get(kv.BlockRoot, slot)
				require.NoError(t, err, "slot %d", slot)
				require.Equal(t, blockRoot(slot), got, "slot %d", slot)
			}
		},
	}
}

func blobSnapshotsRepairBuild(t *testing.T) capcliIndexBuild {
	f := newRepairFixture(t, fillTestSlot, fillTestSlot)
	url, _ := f.endpoint(false)
	return capcliIndexBuild{
		dirs:           f.dirs,
		idxs:           filepath.Join(f.dirs.Snap, repairFiles(f.from)[1]),
		run:            func() error { return f.run(t, f.from, f.to, url) },
		rebuild:        rebuildCapcliBlockAndBlobIndexes(t, f.dirs),
		requireRecords: func() { f.checkRepaired(f.to) },
	}
}

func readZeroSaltIndexes(t *testing.T, pattern string) map[string][]byte {
	t.Helper()
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.NotEmpty(t, files, pattern)
	indexes := make(map[string][]byte, len(files))
	for _, file := range files {
		idx, err := recsplit.OpenIndex(file)
		require.NoError(t, err)
		salt := idx.Salt()
		idx.Close()
		require.Zero(t, salt, filepath.Base(file))
		indexes[filepath.Base(file)], err = os.ReadFile(file)
		require.NoError(t, err)
	}
	return indexes
}

func TestCapcliCaplinIndexesUseSaltZeroAndEqualTheNodeBuild(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) capcliIndexBuild
	}{
		{"DumpSnapshots", dumpSnapshotsBuild},
		{"DumpBlobsSnapshots", dumpBlobsSnapshotsBuild},
		{"DumpStateSnapshots", dumpStateSnapshotsBuild},
		{"BlobSnapshotsRepair", blobSnapshotsRepairBuild},
	} {
		t.Run(tc.name, func(t *testing.T) {
			built := map[bool]map[string][]byte{}
			for _, saltFile := range []bool{true, false} {
				t.Run(fmt.Sprintf("salt file %t", saltFile), func(t *testing.T) {
					b := tc.setup(t)
					if saltFile {
						require.NoError(t, os.WriteFile(filepath.Join(b.dirs.Snap, "salt-blocks.txt"), []byte{0, 0, 0, 1}, 0o644))
					}
					require.NoError(t, b.run())
					built[saltFile] = readZeroSaltIndexes(t, b.idxs)
					b.requireRecords()

					for name := range built[saltFile] {
						require.NoError(t, dir.RemoveFile(filepath.Join(filepath.Dir(b.idxs), name)))
					}
					require.NoError(t, b.rebuild())
					rebuilt := readZeroSaltIndexes(t, b.idxs)
					require.Len(t, rebuilt, len(built[saltFile]))
					for name, data := range built[saltFile] {
						require.True(t, bytes.Equal(data, rebuilt[name]), "%s: the node build differs from capcli", name)
					}
					b.requireRecords()
				})
			}
			require.Len(t, built[true], len(built[false]))
			for name, data := range built[false] {
				require.True(t, bytes.Equal(data, built[true][name]), "%s: salt-blocks.txt changed the index bytes", name)
			}
		})
	}
}
