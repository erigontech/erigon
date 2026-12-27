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

package antiquary

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/afero"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/antiquary/tests"
	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/background"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/recsplit"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/db/version"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

const nonZeroSalt uint32 = 0xfa3083c6

type caplinIndexBuild struct {
	idxs           string
	build          func() error
	rebuild        func() error
	requireRecords func(t *testing.T)
}

func newTestCaplinSnapshots(cfg *clparams.BeaconChainConfig, dirs datadir.Dirs) *freezeblocks.CaplinSnapshots {
	return freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, cfg, dirs, log.New())
}

func openTestCaplinSnapshots(t *testing.T, cfg *clparams.BeaconChainConfig, dirs datadir.Dirs) *freezeblocks.CaplinSnapshots {
	t.Helper()
	sn := newTestCaplinSnapshots(cfg, dirs)
	require.NoError(t, sn.OpenFolder())
	return sn
}

func rebuildBlockAndBlobIndexes(t *testing.T, cfg *clparams.BeaconChainConfig, dirs datadir.Dirs) func() error {
	return func() error {
		sn := newTestCaplinSnapshots(cfg, dirs)
		defer sn.Close()
		return sn.BuildMissingIndices(t.Context(), log.New())
	}
}

func blockIndexBuild(t *testing.T, dirs datadir.Dirs, to uint64, merge bool) caplinIndexBuild {
	t.Helper()
	cfg := &clparams.MainnetBeaconConfig
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	bodies := map[uint64][]byte{}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		var prevRoot common.Hash
		for slot := uint64(0); slot <= to; slot += 500 {
			var root common.Hash
			binary.BigEndian.PutUint64(root[:], slot+1)
			if err := beacon_indicies.MarkRootCanonical(tx, slot, root); err != nil {
				return err
			}
			if err := beacon_indicies.WriteParentBlockRoot(tx, root, prevRoot); err != nil {
				return err
			}
			bodies[slot] = bytes.Clone(root[:])
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), bodies[slot]); err != nil {
				return err
			}
			prevRoot = root
		}
		return beacon_indicies.WriteHighestFinalized(tx, to+safetyMargin)
	}))
	sn := openTestCaplinSnapshots(t, cfg, dirs)
	a := NewAntiquary(t.Context(), nil, nil, nil, cfg, dirs, nil, db, nil, sn, nil, nil, log.New(), false, true, false, true, 0, nil, nil)
	return caplinIndexBuild{
		idxs: filepath.Join(dirs.Snap, "*-beaconblocks.idx"),
		build: func() error {
			defer sn.Close()
			if err := a.antiquate(); err != nil || !merge {
				return err
			}
			return a.mergeBlocks()
		},
		rebuild: rebuildBlockAndBlobIndexes(t, cfg, dirs),
		requireRecords: func(t *testing.T) {
			sn := openTestCaplinSnapshots(t, cfg, dirs)
			defer sn.Close()
			view := sn.View()
			defer view.Close()
			for slot := range to {
				segment, ok := view.BeaconBlocksSegment(slot)
				require.True(t, ok, "slot %d", slot)
				got, err := segment.Get(slot)
				require.NoError(t, err, "slot %d", slot)
				require.True(t, bytes.Equal(bodies[slot], got), "slot %d: got %x, want %x", slot, got, bodies[slot])
			}
		},
	}
}

func blobIndexBuild(t *testing.T, dirs datadir.Dirs) caplinIndexBuild {
	t.Helper()
	const slot = uint64(7)
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, snaptype.CaplinMergeLimit, log.New())
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	sn := openTestCaplinSnapshots(t, &cfg, dirs)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	root := common.Hash{byte(slot)}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
		return beacon_indicies.WriteHighestFinalized(tx, snaptype.CaplinMergeLimit)
	}))
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := tests.NewMockBlockReader()
	reader.U[slot] = block

	sidecar := &cltypes.BlobSidecar{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	storage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{sidecar}))

	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, log.New(), false, false, true, true, 0, nil, nil)
	return caplinIndexBuild{
		idxs: filepath.Join(dirs.Snap, "*-blocksidecars.idx"),
		build: func() error {
			defer sn.Close()
			return a.antiquateBlobs()
		},
		rebuild: rebuildBlockAndBlobIndexes(t, &cfg, dirs),
		requireRecords: func(t *testing.T) {
			sn := openTestCaplinSnapshots(t, &cfg, dirs)
			defer sn.Close()
			want, err := sidecar.EncodeSSZ(nil)
			require.NoError(t, err)
			for i := range uint64(snaptype.CaplinMergeLimit) {
				got, err := sn.ReadBlobSidecars(i)
				require.NoError(t, err, "slot %d", i)
				if i != slot {
					require.Empty(t, got, "slot %d", i)
					continue
				}
				require.Len(t, got, 1)
				encoded, err := got[0].EncodeSSZ(nil)
				require.NoError(t, err)
				require.Equal(t, want, encoded)
			}
		},
	}
}

func stateIndexBuild(t *testing.T, dirs datadir.Dirs, to uint64, merge bool) caplinIndexBuild {
	t.Helper()
	value := func(slot uint64) []byte { return binary.BigEndian.AppendUint64(nil, slot) }
	types := snapshotsync.SnapshotTypes{
		KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
			kv.PendingDepositsDump: func(slot uint64) ([]byte, []byte, error) { return nil, value(slot), nil },
		},
		Compression: map[string]bool{},
	}
	open := func() *snapshotsync.CaplinStateSnapshots {
		s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, types, log.New())
		require.NoError(t, s.OpenFolder())
		return s
	}
	cfg := &clparams.MainnetBeaconConfig
	stateSn := open()
	sn := newTestCaplinSnapshots(cfg, dirs)
	t.Cleanup(sn.Close)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	a := NewAntiquary(t.Context(), nil, nil, nil, cfg, dirs, nil, db, stateSn, sn, nil, nil, log.New(), true, true, false, true, 0, nil, nil)
	a.currentState = state.New(cfg)
	return caplinIndexBuild{
		idxs: filepath.Join(dirs.SnapCaplin, "*.idx"),
		build: func() error {
			defer stateSn.Close()
			for end := uint64(snaptype.CaplinMergeLimit); end <= to; end += snaptype.CaplinMergeLimit {
				if err := a.currentState.SetSlot(safetyMargin + snaptype.CaplinMergeLimit + end); err != nil {
					return err
				}
				if _, err := a.dumpCaplinStateIfDue(t.Context()); err != nil {
					return err
				}
			}
			if !merge {
				return nil
			}
			return a.mergeStates()
		},
		rebuild: func() error {
			s := open()
			defer s.Close()
			return s.BuildMissingIndices(t.Context(), log.New())
		},
		requireRecords: func(t *testing.T) {
			s := open()
			defer s.Close()
			segs, err := filepath.Glob(filepath.Join(dirs.SnapCaplin, "*.seg"))
			require.NoError(t, err)
			require.Len(t, segs, 1)
			for slot := range to {
				got, err := s.Get(kv.PendingDepositsDump, slot)
				require.NoError(t, err, "slot %d", slot)
				require.True(t, bytes.Equal(value(slot), got), "slot %d: got %x", slot, got)
			}
		},
	}
}

var caplinIndexBuilds = []struct {
	name  string
	setup func(t *testing.T, dirs datadir.Dirs) caplinIndexBuild
}{
	{"block dump", func(t *testing.T, dirs datadir.Dirs) caplinIndexBuild {
		return blockIndexBuild(t, dirs, snaptype.CaplinMergeLimit, false)
	}},
	{"blob sidecar dump", blobIndexBuild},
	{"state dump", func(t *testing.T, dirs datadir.Dirs) caplinIndexBuild {
		return stateIndexBuild(t, dirs, snaptype.CaplinMergeLimit, false)
	}},
	{"block merge", func(t *testing.T, dirs datadir.Dirs) caplinIndexBuild {
		return blockIndexBuild(t, dirs, snaptype.Erigon2MergeLimit, true)
	}},
	{"state merge", func(t *testing.T, dirs datadir.Dirs) caplinIndexBuild {
		return stateIndexBuild(t, dirs, snaptype.Erigon2MergeLimit, true)
	}},
}

func soleIndex(t *testing.T, pattern string) (string, []byte) {
	t.Helper()
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.Len(t, files, 1, pattern)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	return files[0], data
}

func requireStoredSalt(t *testing.T, path string, want uint32) {
	t.Helper()
	idx, err := recsplit.OpenIndex(path)
	require.NoError(t, err)
	defer idx.Close()
	require.Equal(t, want, idx.Salt(), filepath.Base(path))
}

func requireKeyLookups(t *testing.T, path string) {
	t.Helper()
	idx, err := recsplit.OpenIndex(path)
	require.NoError(t, err)
	defer idx.Close()
	reader := recsplit.NewIndexReader(idx)
	for i := range idx.KeyCount() {
		got, ok := reader.Lookup(binary.AppendUvarint(nil, i))
		require.True(t, ok, "key %d", i)
		require.Equal(t, i, got, "key %d", i)
	}
}

func writeCaplinIndex(t *testing.T, dirs datadir.Dirs, idxPath string, salt uint32) {
	t.Helper()
	name := strings.TrimSuffix(filepath.Base(idxPath), ".idx")
	segName := strings.Replace(name, "blocksidecars", "blobsidecars", 1) + ".seg"
	info, _, ok := snaptype.ParseFileName(filepath.Dir(idxPath), segName)
	require.True(t, ok, segName)
	cfg := recsplit.RecSplitArgs{
		Enums:      true,
		BucketSize: recsplit.DefaultBucketSize,
		LeafSize:   recsplit.DefaultLeafSize,
		TmpDir:     dirs.Tmp,
		Salt:       &salt,
		BaseDataID: info.From,
	}
	add := func(idx *recsplit.RecSplit, i, offset uint64, _ []byte) error {
		return idx.AddKey(binary.AppendUvarint(nil, i), offset)
	}
	if filepath.Dir(idxPath) == dirs.SnapCaplin {
		require.NoError(t, snaptype.BuildIndexWithSnapName(t.Context(), info, cfg, log.LvlDebug, &background.Progress{}, add, log.New()))
		return
	}
	versions := version.Versions{Current: info.Version, MinSupported: info.Version}
	require.NoError(t, snaptype.BuildIndex(t.Context(), info, versions, cfg, log.LvlDebug, &background.Progress{}, add, log.New()))
}

func writeBlockSalt(t *testing.T, snapDir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "salt-blocks.txt"), binary.BigEndian.AppendUint32(nil, nonZeroSalt), 0o644))
}

func TestNodeCaplinIndexBuildsUseSaltZero(t *testing.T) {
	for _, tc := range caplinIndexBuilds {
		t.Run(tc.name, func(t *testing.T) {
			var withoutSaltFile []byte
			for _, saltFile := range []bool{false, true} {
				dirs := datadir.New(t.TempDir())
				if saltFile {
					writeBlockSalt(t, dirs.Snap)
				}
				b := tc.setup(t, dirs)
				require.NoError(t, b.build())
				path, built := soleIndex(t, b.idxs)
				requireStoredSalt(t, path, 0)
				b.requireRecords(t)

				require.NoError(t, dir.RemoveFile(path))
				require.NoError(t, b.rebuild())
				_, rebuilt := soleIndex(t, b.idxs)
				require.True(t, bytes.Equal(built, rebuilt), "%s: BuildMissingIndices wrote other bytes", filepath.Base(path))
				b.requireRecords(t)

				if saltFile {
					require.True(t, bytes.Equal(withoutSaltFile, built), "%s: salt-blocks.txt changed the index bytes", filepath.Base(path))
				}
				withoutSaltFile = built
			}
		})
	}
}

func TestCaplinIndexWithAnotherSaltStaysReadable(t *testing.T) {
	for _, tc := range caplinIndexBuilds {
		t.Run(tc.name, func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			b := tc.setup(t, dirs)
			require.NoError(t, b.build())
			path, built := soleIndex(t, b.idxs)

			writeCaplinIndex(t, dirs, path, 0)
			_, copied := soleIndex(t, b.idxs)
			require.True(t, bytes.Equal(built, copied), "%s: the test writer differs from the node build", filepath.Base(path))

			writeCaplinIndex(t, dirs, path, nonZeroSalt)
			require.NoError(t, b.rebuild())
			requireStoredSalt(t, path, nonZeroSalt)
			b.requireRecords(t)
			requireKeyLookups(t, path)
		})
	}
}
