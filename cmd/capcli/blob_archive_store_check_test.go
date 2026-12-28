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
	"context"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v3"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage"
	blob_mock_services "github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/spf13/afero"
)

type storeCheckReader struct {
	freezeblocks.BeaconSnapshotReader
	blocks     map[uint64]*cltypes.SignedBeaconBlock
	blindedErr error
}

func (r *storeCheckReader) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	return r.blocks[slot], nil
}

func (r *storeCheckReader) ReadBlindedBlockBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBlindedBeaconBlock, error) {
	if r.blindedErr != nil {
		return nil, r.blindedErr
	}
	if r.blocks[slot] == nil {
		return nil, nil
	}
	return r.blocks[slot].Blinded()
}

// storeCheckFixture builds a slot whose sidecars are stored under its canonical root, with the
// indexed root deliberately different from the block's own hash — which is what a payload-stripped
// read produces.
func storeCheckFixture(t *testing.T, slot uint64, commitments int) (kv.RwDB, *storeCheckReader, common.Hash) {
	t.Helper()
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = slot
	for range commitments {
		block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	}
	strippedRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	canonical := common.HexToHash("0xc0ffee")
	require.NotEqual(t, common.Hash(strippedRoot), canonical, "fixture must keep the two roots distinct")
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, canonical)
	}))

	return db, &storeCheckReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: block}}, canonical
}

// The audit resolved each block's root by hashing a payload-stripped block, so the store lookup
// always missed and every blob-bearing slot was reported as holding nothing.
func TestBlobArchiveStoreCheckReadsTheCountUnderTheCanonicalRoot(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)
	db, reader, canonical := storeCheckFixture(t, slot, 2)

	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), canonical).Return(uint32(2), nil).AnyTimes()
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Not(canonical)).Return(uint32(0), nil).AnyTimes()
	// A count-equal slot is only complete if its files are still there.
	storage.EXPECT().BlobSidecarExists(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, _, err := checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, false)
	require.NoError(t, err)
	require.Zero(t, mismatched, "a slot complete under its canonical root must not be reported as a gap")
}

// A check that deletes is unusable on a datadir about to be published from, so discarding a
// mismatched slot has to be opt-in.
func TestBlobArchiveStoreCheckDoesNotDeleteUnlessAsked(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)
	db, reader, _ := storeCheckFixture(t, slot, 2)

	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
	storage.EXPECT().RemoveBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, _, err := checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, false)
	require.NoError(t, err)
	require.Equal(t, uint64(1), mismatched, "the short slot must still be reported")
}

// An audit that cannot resolve a slot's root has not checked it, so finishing with
// mismatchedSlots=0 would be false confidence before publication. The snapshot reader serves block
// bodies independently of the canonical index, so a missing or partial index is exactly the state
// this has to surface rather than skip.
func TestBlobArchiveStoreCheckFailsWhenASlotHasNoCanonicalRoot(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)

	// A readable blob-bearing block with no canonical row for its slot.
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := &storeCheckReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: block}}

	// Probing the store under a zero root would be meaningless.
	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Times(0)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, unresolved, err := checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, false)
	require.Error(t, err, "an unresolvable slot must not let the audit report success")
	require.Equal(t, uint64(1), unresolved, "the slot must be counted as unchecked")
	require.Zero(t, mismatched, "an unchecked slot is not a mismatch")
}

func TestBlobArchiveStoreCheckFailsWhenAGloasPayloadIsUnresolved(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.GloasVersion)
	block.Block.Slot = slot
	block.Block.Body.GetBlobKzgCommitments().Append(&cltypes.KZGCommitment{})
	canonical := common.HexToHash("0xc0ffee")
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, canonical)
	}))
	reader := &storeCheckReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: block}}
	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), canonical).Return(uint32(0), nil)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, unresolved, err := checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, false)
	require.Error(t, err)
	require.Zero(t, mismatched)
	require.Equal(t, uint64(1), unresolved)
}

// The opt-in delete flag has to exist on the command the CLI actually builds, and be assigned when
// parsed: a struct tag alone leaves --remove-mismatched undefined at the command line.
func TestBlobArchiveStoreCheckExposesTheRemoveFlag(t *testing.T) {
	b := &BlobArchiveStoreCheck{}
	cmd := b.command()

	names := map[string]bool{}
	for _, f := range cmd.Flags {
		for _, n := range f.Names() {
			names[n] = true
		}
	}
	require.True(t, names["remove-mismatched"], "the command must define --remove-mismatched")

	parsed := &cli.Command{
		Flags: cmd.Flags,
		Action: func(_ context.Context, c *cli.Command) error {
			return b.fromCmd(c)
		},
	}
	require.NoError(t, parsed.Run(t.Context(), []string{"capcli", "--datadir", t.TempDir(), "--remove-mismatched"}))
	require.True(t, b.RemoveMismatched, "parsing --remove-mismatched must set the field")
}

// A BlockRootToKzgCommitments row does not prove its sidecar files are on disk, so a count can
// match for a slot whose files are gone. Accepting metadata equality as completeness makes the audit
// report a clean datadir right before it is published from. The old wrong-root lookup missed every
// count and flagged these by accident; reading the canonical root removes that accident.
func TestBlobArchiveStoreCheckFlagsCountEqualSlotsWithNoFiles(t *testing.T) {
	const slot = uint64(1_000)
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	fs := afero.NewMemMapFs()

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.DenebVersion)
	block.Block.Slot = slot
	block.Block.Body.BlobKzgCommitments.Append(&cltypes.KZGCommitment{})
	reader := &storeCheckReader{blocks: map[uint64]*cltypes.SignedBeaconBlock{slot: block}}

	canonical := common.HexToHash("0xc0ffee")
	require.NoError(t, db.Update(context.Background(), func(tx kv.RwTx) error {
		return beacon_indicies.MarkRootCanonical(tx, slot, canonical)
	}))

	sidecar := &cltypes.BlobSidecar{
		Index:                    0,
		SignedBlockHeader:        &cltypes.SignedBeaconBlockHeader{Header: &cltypes.BeaconBlockHeader{Slot: slot}},
		CommitmentInclusionProof: solid.NewHashVector(cltypes.CommitmentBranchSize),
	}
	storage := blob_storage.NewBlobStore(db, fs)
	require.NoError(t, storage.WriteBlobSidecars(t.Context(), canonical, []*cltypes.BlobSidecar{sidecar}))
	require.NoError(t, fs.RemoveAll("0"))

	// The state: the count row survives, the file does not.
	count, err := storage.KzgCommitmentsCount(t.Context(), canonical)
	require.NoError(t, err)
	require.Equal(t, uint32(1), count)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, unresolved, err := checkBlobStore(t.Context(), tx, reader,
		blob_storage.NewBlobStore(db, fs), blobSlotRanges{{slot, slot}}, false)
	require.NoError(t, err)
	require.Zero(t, unresolved)
	require.Equal(t, uint64(1), mismatched, "a count-equal slot with no files must not pass the audit")
}

// --remove-mismatched has to actually delete, not just be parseable.
func TestBlobArchiveStoreCheckDeletesWhenAsked(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)
	db, reader, canonical := storeCheckFixture(t, slot, 2)

	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
	storage.EXPECT().RemoveBlobSidecars(gomock.Any(), slot, canonical).Return(nil).Times(1)

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	mismatched, _, err := checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, true)
	require.NoError(t, err)
	require.Equal(t, uint64(1), mismatched)
}

// A failed delete must stop the run rather than be counted as a successful audit.
func TestBlobArchiveStoreCheckPropagatesDeleteFailure(t *testing.T) {
	const slot = uint64(1_000)
	ctrl := gomock.NewController(t)
	db, reader, _ := storeCheckFixture(t, slot, 2)
	wantErr := errors.New("remove failed")

	storage := blob_mock_services.NewMockBlobStorage(ctrl)
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(1), nil).AnyTimes()
	storage.EXPECT().RemoveBlobSidecars(gomock.Any(), gomock.Any(), gomock.Any()).Return(wantErr).AnyTimes()

	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	_, _, err = checkBlobStore(t.Context(), tx, reader, storage, blobSlotRanges{{slot, slot}}, true)
	require.ErrorIs(t, err, wantErr, "a failed delete must not be swallowed")
}

// slotRecorder records which slots the check reads; every slot is empty.
type slotRecorder struct {
	freezeblocks.BeaconSnapshotReader
	read []uint64
}

func (r *slotRecorder) ReadBeaconBlockBodyBySlot(_ context.Context, _ kv.Tx, slot uint64) (*cltypes.SignedBeaconBlock, error) {
	r.read = append(r.read, slot)
	return nil, nil
}

// The scan counts down on unsigned slots. It must stop after a floor of 0 (hoodi has Deneb at
// genesis), check every slot when it starts at the largest slot, and check nothing for an empty range.
func TestBlobArchiveStoreCheckScansEverySlotOfTheRange(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	for name, tc := range map[string]struct {
		from, floor uint64
		read        []uint64
	}{
		"floor of zero":   {3, 0, []uint64{3, 2, 1, 0}},
		"largest slot":    {math.MaxUint64, math.MaxUint64 - 2, []uint64{math.MaxUint64, math.MaxUint64 - 1, math.MaxUint64 - 2}},
		"one slot":        {7, 7, []uint64{7}},
		"below the floor": {6, 7, nil},
	} {
		t.Run(name, func(t *testing.T) {
			reader := &slotRecorder{}
			_, _, err := checkBlobStore(t.Context(), tx, reader, nil, blobSlotRanges{{tc.floor, tc.from}}, false)
			require.NoError(t, err)
			require.Equal(t, tc.read, reader.read)
		})
	}
}

func TestBlobArchiveStoreCheckRemovesOnlyTheMismatchBeforeTheFirstSegment(t *testing.T) {
	f, hot, frozen := newStoreBoundary(t)
	db, err := openCaplinDB(t.Context(), f.dirs.CaplinIndexing, false)
	require.NoError(t, err)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return beacon_indicies.TruncateCanonicalChain(tx, f.to)
	}))
	db.Close()
	fill := BlobArchiveStoreFill{}
	store, closeStore, err := fill.openBlobStore(t.Context(), f.dirs)
	require.NoError(t, err)
	for _, root := range []common.Hash{hot, frozen} {
		require.NoError(t, store.WriteBlobSidecars(t.Context(), root, f.sidecars[root][:1]))
	}
	closeStore()

	cmd := BlobArchiveStoreCheck{
		chainCfg:         chainCfg{Chain: networkname.Mainnet},
		outputFolder:     outputFolder{Datadir: f.dirs.DataDir},
		FromSlot:         f.to,
		RemoveMismatched: true,
	}
	require.ErrorContains(t, cmd.Run(t.Context()), "1 slots could not be checked")
	store, closeStore, err = fill.openBlobStore(t.Context(), f.dirs)
	require.NoError(t, err)
	defer closeStore()
	count, err := store.KzgCommitmentsCount(t.Context(), hot)
	require.NoError(t, err)
	require.Zero(t, count)
	count, err = store.KzgCommitmentsCount(t.Context(), frozen)
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func TestBlobArchiveStoreCheckSkipsPrunedSlotsBelowTheMinimum(t *testing.T) {
	const minSlot = 8_649_998
	f := newFillFixture(t)
	f.addBlock(8_630_100, 1)
	f.storeValid(f.addBlock(minSlot, 1))
	f.addBlock(minSlot+1, 1)
	f.addBlock(8_650_000, 1)

	b := &BlobArchiveStoreCheck{}
	cmd := b.command()
	cmd.Action = func(_ context.Context, c *cli.Command) error { return b.fromCmd(c) }
	require.NoError(t, cmd.Run(t.Context(), []string{"capcli", "--datadir", t.TempDir(), "--from-slot", "8650000", "--min-slot", "8649998"}))
	segments := []*snapshotsync.VisibleSegment{{Range: snapshotsync.NewRange(8_650_000, 8_660_000)}}
	ranges := b.storeCheckRanges(&clparams.MainnetBeaconConfig, segments)

	tx, err := f.db.BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	mismatched, unresolved, err := checkBlobStore(t.Context(), tx, f.blocks, f.store, ranges, false)
	require.NoError(t, err)
	require.Zero(t, unresolved)
	require.EqualValues(t, 1, mismatched)
	require.Equal(t, blobSlotRanges{{minSlot, minSlot + 1}}, ranges)
}

func TestStoreCheckFloorIsTheFrozenBlobFrontier(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	deneb := cfg.DenebForkEpoch * cfg.SlotsPerEpoch
	segments := []*snapshotsync.VisibleSegment{{Range: snapshotsync.NewRange(deneb, deneb+1000)}}
	b := BlobArchiveStoreCheck{FromSlot: deneb + 1000}
	require.Equal(t, deneb, b.storeCheckRanges(cfg, nil)[0].first)
	require.Equal(t, deneb+1000, b.storeCheckRanges(cfg, segments)[0].first)
	b.MinSlot = deneb - 1
	require.Equal(t, deneb, b.storeCheckRanges(cfg, nil)[0].first)
}
