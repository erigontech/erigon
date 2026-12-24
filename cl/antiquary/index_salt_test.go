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
	"testing"
	"time"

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
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/estimate"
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
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/node/ethconfig"
)

const testBlockSalt uint32 = 1

func writeBlockSalt(t *testing.T, snapDir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "salt-blocks.txt"), binary.BigEndian.AppendUint32(nil, testBlockSalt), 0o644))
}

func saltedDirs(t *testing.T) datadir.Dirs {
	t.Helper()
	dirs := datadir.New(t.TempDir())
	writeBlockSalt(t, dirs.Snap)
	return dirs
}

func requireIndexSalt(t *testing.T, pattern string) {
	t.Helper()
	files, err := filepath.Glob(pattern)
	require.NoError(t, err)
	require.NotEmpty(t, files, pattern)
	for _, file := range files {
		idx, err := recsplit.OpenIndex(file)
		require.NoError(t, err)
		salt := idx.Salt()
		idx.Close()
		require.Equal(t, testBlockSalt, salt, filepath.Base(file))
	}
}

func blocksDB(t *testing.T, to uint64) kv.RwDB {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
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
			if err := tx.Put(kv.BeaconBlocks, dbutils.BlockBodyKey(slot, root), root[:]); err != nil {
				return err
			}
			prevRoot = root
		}
		return beacon_indicies.WriteHighestFinalized(tx, to+safetyMargin)
	}))
	return db
}

type freezeStep struct {
	snapDir    string
	run        func() error
	segs, idxs string
}

func blockFreezeStep(t *testing.T, db kv.RwDB) freezeStep {
	t.Helper()
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())
	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, nil, sn, nil, nil, logger, false, true, false, true, nil)
	return freezeStep{
		snapDir: dirs.Snap,
		run:     a.antiquate,
		segs:    filepath.Join(dirs.Snap, "*-beaconblocks.seg"),
		idxs:    filepath.Join(dirs.Snap, "*-beaconblocks.idx"),
	}
}

func blobFreezeStep(t *testing.T) freezeStep {
	t.Helper()
	const slot = uint64(7)
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	writeStateFixture(t, dirs.Snap, "beaconblocks", 0, snaptype.CaplinMergeLimit, logger)
	cfg := clparams.MainnetBeaconConfig
	cfg.DenebForkEpoch = 0
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &cfg, dirs, logger)
	t.Cleanup(sn.Close)
	require.NoError(t, sn.OpenFolder())

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	root := common.Hash{byte(slot)}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, root)
	}))
	block := cltypes.NewSignedBeaconBlock(&cfg, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := tests.NewMockBlockReader()
	reader.U[slot] = block

	storage := blob_storage.NewBlobStore(db, afero.NewMemMapFs())
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), root, []*cltypes.BlobSidecar{{
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}}))

	a := NewAntiquary(t.Context(), storage, nil, nil, &cfg, dirs, nil, db, nil, sn, reader, nil, logger, false, false, true, true, nil)
	return freezeStep{
		snapDir: dirs.Snap,
		run:     a.antiquateBlobs,
		segs:    filepath.Join(dirs.Snap, "*-blobsidecars.seg"),
		idxs:    filepath.Join(dirs.Snap, "*-blocksidecars.idx"),
	}
}

func stateFreezeStep(t *testing.T) freezeStep {
	t.Helper()
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	stateSn := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, dirs, snapshotsync.SnapshotTypes{
		KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
			kv.PendingDepositsDump: func(uint64) ([]byte, []byte, error) { return nil, []byte{1}, nil },
		},
		Compression: map[string]bool{},
	}, logger)
	t.Cleanup(stateSn.Close)
	require.NoError(t, stateSn.OpenFolder())
	sn := freezeblocks.NewCaplinSnapshots(ethconfig.BlocksFreezing{ChainName: networkname.Mainnet}, &clparams.MainnetBeaconConfig, dirs, logger)
	t.Cleanup(sn.Close)

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	a := NewAntiquary(t.Context(), nil, nil, nil, &clparams.MainnetBeaconConfig, dirs, nil, db, stateSn, sn, nil, nil, logger, true, true, false, true, nil)
	a.currentState = state.New(&clparams.MainnetBeaconConfig)
	require.NoError(t, a.currentState.SetSlot(safetyMargin+10*snaptype.CaplinMergeLimit))
	return freezeStep{
		snapDir: dirs.Snap,
		run: func() error {
			_, err := a.dumpCaplinStateIfDue(t.Context())
			return err
		},
		segs: filepath.Join(dirs.SnapCaplin, "*.seg"),
		idxs: filepath.Join(dirs.SnapCaplin, "*.idx"),
	}
}

var freezeSteps = []struct {
	name  string
	setup func(t *testing.T) freezeStep
}{
	{"blocks", func(t *testing.T) freezeStep { return blockFreezeStep(t, blocksDB(t, snaptype.CaplinMergeLimit)) }},
	{"blobs", blobFreezeStep},
	{"state", stateFreezeStep},
}

func TestFreezeIndexesWithTheBlockSalt(t *testing.T) {
	for _, tc := range freezeSteps {
		t.Run(tc.name, func(t *testing.T) {
			step := tc.setup(t)
			writeBlockSalt(t, step.snapDir)
			require.NoError(t, step.run())
			requireIndexSalt(t, step.idxs)
		})
	}
}

func TestFreezeWaitsForTheBlockSaltFile(t *testing.T) {
	for _, tc := range freezeSteps {
		t.Run(tc.name, func(t *testing.T) {
			step := tc.setup(t)
			require.ErrorContains(t, step.run(), "salt not found")
			segs, err := filepath.Glob(step.segs)
			require.NoError(t, err)
			require.Empty(t, segs)

			writeBlockSalt(t, step.snapDir)
			require.NoError(t, step.run())
			requireIndexSalt(t, step.idxs)
		})
	}
}

func TestMergeBlocksIndexesWithTheBlockSalt(t *testing.T) {
	a, _ := antiquaryWithBlockSegments(t, 0, snaptype.Erigon2MergeLimit)
	require.NoError(t, a.mergeBlocks())
	requireIndexSalt(t, filepath.Join(a.dirs.Snap, "*-beaconblocks.idx"))
}

func TestMergeBlocksWaitsForTheBlockSaltFile(t *testing.T) {
	a, _ := antiquaryWithBlockSegments(t, 0, snaptype.Erigon2MergeLimit)
	require.NoError(t, dir.RemoveFile(filepath.Join(a.dirs.Snap, "salt-blocks.txt")))
	names := func(path string) (out []string) {
		entries, err := os.ReadDir(path)
		require.NoError(t, err)
		for _, entry := range entries {
			out = append(out, entry.Name())
		}
		return out
	}
	outputs := []string{a.dirs.Snap, a.dirs.Tmp}
	untouched := time.Unix(1, 0)
	before := make([][]string, len(outputs))
	for i, path := range outputs {
		require.NoError(t, os.Chtimes(path, untouched, untouched))
		before[i] = names(path)
	}

	require.ErrorContains(t, a.mergeBlocks(), "salt not found")

	for i, path := range outputs {
		require.Equal(t, before[i], names(path), "files in %s", path)
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, untouched.UnixNano(), info.ModTime().UnixNano(), "the merge wrote into %s", path)
	}

	writeBlockSalt(t, a.dirs.Snap)
	require.NoError(t, a.mergeBlocks())
	requireIndexSalt(t, filepath.Join(a.dirs.Snap, "*-beaconblocks.idx"))
}

func TestBlockFreezeAndBlockDumpWriteEqualIndexes(t *testing.T) {
	db := blocksDB(t, snaptype.CaplinMergeLimit)

	dumped := datadir.New(t.TempDir())
	writeBlockSalt(t, dumped.Snap)
	salt, err := snaptype.GetIndexSalt(dumped.Snap, log.New())
	require.NoError(t, err)
	require.NoError(t, freezeblocks.DumpBeaconBlocks(t.Context(), db, 0, snaptype.CaplinMergeLimit, salt, dumped, estimate.CompressSnapshot.Workers(), log.LvlDebug, log.New()))

	frozen := blockFreezeStep(t, db)
	writeBlockSalt(t, frozen.snapDir)
	require.NoError(t, frozen.run())

	name := snaptype.IdxFileName(snaptype.CaplinIndexes.BeaconBlockSlot.Version.Current, 0, snaptype.CaplinMergeLimit, snaptype.CaplinIndexes.BeaconBlockSlot.Name)
	want, err := os.ReadFile(filepath.Join(dumped.Snap, name))
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(frozen.snapDir, name))
	require.NoError(t, err)
	require.True(t, bytes.Equal(want, got), "%s: the node freeze differs from the dump", name)
}
