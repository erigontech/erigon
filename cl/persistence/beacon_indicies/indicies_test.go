// Copyright 2024 The Erigon Authors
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

package beacon_indicies

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/format/snapshot_format"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
)

type errorCursor struct {
	kv.Cursor
	seekErr error
	nextErr error
}

func (c errorCursor) Seek(key []byte) ([]byte, []byte, error) {
	if c.seekErr != nil {
		return []byte{}, nil, c.seekErr
	}
	return c.Cursor.Seek(key)
}

func (c errorCursor) Next() ([]byte, []byte, error) {
	if c.nextErr != nil {
		return []byte{}, nil, c.nextErr
	}
	return nil, nil, nil
}
func (c errorCursor) Close() {}

type cursorTx struct {
	kv.Tx
	cursor kv.Cursor
}

func (tx cursorTx) Cursor(string) (kv.Cursor, error) { return tx.cursor, nil }

func setupTestDB(t *testing.T) kv.RwDB {
	// Create an in-memory SQLite DB for testing purposes
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	return db
}

func TestRangeBlockRootsReturnsCursorError(t *testing.T) {
	_, tx := mdbxtest.NewTestTx(t)

	const slot = uint64(12)
	root := common.Hash{1}
	require.NoError(t, MarkRootCanonical(tx, slot, root))

	wantErr := errors.New("cursor failed")
	for _, test := range []struct {
		name      string
		cursor    errorCursor
		stop      bool
		wantSlots []uint64
		wantErr   error
	}{
		{name: "Seek", cursor: errorCursor{seekErr: wantErr}, wantErr: wantErr},
		{name: "Next", cursor: errorCursor{nextErr: wantErr}, wantSlots: []uint64{slot}, wantErr: wantErr},
		{name: "Next after the callback stops", cursor: errorCursor{nextErr: wantErr}, stop: true, wantSlots: []uint64{slot}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cursor, err := tx.Cursor(kv.CanonicalBlockRoots)
			require.NoError(t, err)
			defer cursor.Close()
			test.cursor.Cursor = cursor
			var slots []uint64
			err = RangeBlockRoots(cursorTx{Tx: tx, cursor: test.cursor}, slot, slot+1, func(gotSlot uint64, gotRoot common.Hash) bool {
				require.Equal(t, root, gotRoot)
				slots = append(slots, gotSlot)
				return !test.stop
			})
			require.Equal(t, test.wantSlots, slots)
			if test.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, test.wantErr)
		})
	}
}

func TestCustodyRaiseSlotNeverDecreases(t *testing.T) {
	db := setupTestDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := WriteCustodyRaiseSlot(tx, 1000); err != nil {
			return err
		}
		return WriteCustodyRaiseSlot(tx, 0)
	}))

	var got uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		got, err = ReadCustodyRaiseSlot(tx)
		return err
	}))
	require.Equal(t, uint64(1000), got)
}

func TestHighestCustodyGroupCountNeverDecreases(t *testing.T) {
	db := setupTestDB(t)
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		if err := WriteHighestCustodyGroupCount(tx, 96); err != nil {
			return err
		}
		return WriteHighestCustodyGroupCount(tx, 8)
	}))

	var got uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		got, err = ReadHighestCustodyGroupCount(tx)
		return err
	}))
	require.Equal(t, uint64(96), got)
}

func TestHighestCustodyGroupCountDefaultsToZero(t *testing.T) {
	db := setupTestDB(t)
	var got uint64
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var err error
		got, err = ReadHighestCustodyGroupCount(tx)
		return err
	}))
	require.Zero(t, got)
}

func TestReadExecutionPayloadEnvelopeSignatureNotFound(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		signature, found, err := ReadExecutionPayloadEnvelopeSignature(tx, 12, common.Hash{1})
		require.NoError(t, err)
		require.False(t, found)
		require.Zero(t, signature)
		return nil
	}))
}

func TestExecutionPayloadEnvelopeSignatureRoundTrip(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	const slot = uint64(12)
	root := common.Hash{1}
	signature := common.Bytes96{2, 3, 4}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		return WriteExecutionPayloadEnvelopeSignature(tx, slot, root, signature)
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		got, found, err := ReadExecutionPayloadEnvelopeSignature(tx, slot, root)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, signature, got)
		return nil
	}))
}

func TestReadExecutionPayloadEnvelopeSignatureTreatsWrongLengthAsAbsent(t *testing.T) {
	for _, length := range []int{0, 95, 97} {
		t.Run(fmt.Sprintf("length=%d", length), func(t *testing.T) {
			db := setupTestDB(t)
			defer db.Close()

			const slot = uint64(12)
			root := common.Hash{1}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				return tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(slot, root), make([]byte, length))
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				signature, found, err := ReadExecutionPayloadEnvelopeSignature(tx, slot, root)
				require.NoError(t, err)
				require.False(t, found)
				require.Zero(t, signature)
				return nil
			}))
		})
	}
}

func TestWriteExecutionPayloadEnvelopeSignatureIfAbsent(t *testing.T) {
	validSignature := common.Bytes96{1}
	for _, test := range []struct {
		name     string
		stored   []byte
		expected common.Bytes96
	}{
		{name: "malformed row is replaced", stored: make([]byte, 95), expected: common.Bytes96{2}},
		{name: "valid row is kept", stored: validSignature[:], expected: validSignature},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := setupTestDB(t)
			defer db.Close()

			const slot = uint64(12)
			root := common.Hash{1}
			replacement := common.Bytes96{2}
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				if err := tx.Put(kv.ExecutionPayloadEnvelopeSignatures, dbutils.BlockBodyKey(slot, root), test.stored); err != nil {
					return err
				}
				return WriteExecutionPayloadEnvelopeSignatureIfAbsent(tx, slot, root, replacement)
			}))
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				signature, found, err := ReadExecutionPayloadEnvelopeSignature(tx, slot, root)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, test.expected, signature)
				return nil
			}))
		})
	}
}

func TestWriteBlockRoot(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	// Mock a block
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 56
	block.EncodingSizeSSZ()

	require.NoError(t, WriteBeaconBlockHeaderAndIndicies(tx, block.SignedBeaconBlockHeader(), false))

	// Try to retrieve the block's slot by its blockRoot and verify
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	retrievedSlot, err := ReadBlockSlotByBlockRoot(tx, blockRoot)
	require.NoError(t, err)
	require.Equal(t, block.Block.Slot, *retrievedSlot)

	canonicalRoot, err := ReadCanonicalBlockRoot(tx, *retrievedSlot)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, canonicalRoot)

	err = MarkRootCanonical(tx, *retrievedSlot, blockRoot)
	require.NoError(t, err)

	canonicalRoot, err = ReadCanonicalBlockRoot(tx, *retrievedSlot)
	require.NoError(t, err)
	require.Equal(t, common.Hash(blockRoot), canonicalRoot)
}

func TestWriteBeaconBlockStoresCompleteZstdFrame(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 42
	block.EncodingSizeSSZ()

	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, WriteBeaconBlock(tx, block))

	stored, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
	require.NoError(t, err)
	require.NotEmpty(t, stored)

	dec, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer dec.Close()
	// DecodeAll reads the whole frame to EOF, so it fails on the unterminated frame
	// a Flush()-only encoder leaves behind — pinning that WriteBeaconBlock closes it.
	_, err = dec.DecodeAll(stored, nil)
	require.NoError(t, err)
}

func TestReadParentBlockRoot(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	mockParentRoot := common.Hash{1}
	// Mock a block
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 56
	block.Block.ParentRoot = mockParentRoot
	block.EncodingSizeSSZ()

	require.NoError(t, WriteBeaconBlockHeaderAndIndicies(tx, block.SignedBeaconBlockHeader(), false))

	// Try to retrieve the block's slot by its blockRoot and verify
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	retrieveParentRoot, err := ReadParentBlockRoot(tx, blockRoot)
	require.NoError(t, err)
	require.Equal(t, mockParentRoot, retrieveParentRoot)
}

func TestTruncateCanonicalChain(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	mockParentRoot := common.Hash{1}
	// Mock a block
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 56
	block.Block.ParentRoot = mockParentRoot
	block.EncodingSizeSSZ()

	require.NoError(t, WriteBeaconBlockHeaderAndIndicies(tx, block.SignedBeaconBlockHeader(), true))

	// Try to retrieve the block's slot by its blockRoot and verify
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	canonicalRoot, err := ReadCanonicalBlockRoot(tx, block.Block.Slot)
	require.NoError(t, err)
	require.Equal(t, common.Hash(blockRoot), canonicalRoot)

	require.NoError(t, TruncateCanonicalChain(tx, 0))

	canonicalRoot, err = ReadCanonicalBlockRoot(tx, block.Block.Slot)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, canonicalRoot)
}

func TestReadCanonicalHead(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	slot, root, err := ReadCanonicalHead(tx)
	require.NoError(t, err)
	require.Zero(t, slot)
	require.Equal(t, common.Hash{}, root)

	root10 := common.Hash{0x10}
	root12 := common.Hash{0x12}
	root11 := common.Hash{0x11}
	require.NoError(t, MarkRootCanonical(tx, 10, root10))
	require.NoError(t, MarkRootCanonical(tx, 12, root12))
	require.NoError(t, MarkRootCanonical(tx, 11, root11))

	slot, root, err = ReadCanonicalHead(tx)
	require.NoError(t, err)
	require.Equal(t, uint64(12), slot)
	require.Equal(t, root12, root)
}

func TestReadBeaconBlockHeader(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	mockParentRoot := common.Hash{1}
	mockSignature := [96]byte{23}

	// Mock a block
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 56
	block.Block.ParentRoot = mockParentRoot
	block.Signature = mockSignature

	canonical := true
	block.EncodingSizeSSZ()

	require.NoError(t, WriteBeaconBlockHeaderAndIndicies(tx, block.SignedBeaconBlockHeader(), canonical))

	// Try to retrieve the block's slot by its blockRoot and verify
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	header, isCanonical, err := ReadSignedHeaderByBlockRoot(tx, blockRoot)
	require.NoError(t, err)
	require.Equal(t, isCanonical, canonical)
	require.NotNil(t, header)

	headerRoot, err := header.Header.HashSSZ()
	require.NoError(t, err)

	require.Equal(t, headerRoot, blockRoot)
}

func TestWriteExecutionBlockNumber(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	tHash := common.HexToHash("0x2")
	require.NoError(t, WriteExecutionBlockNumber(tx, tHash, 1))
	require.NoError(t, WriteExecutionBlockNumber(tx, tHash, 2))
	require.NoError(t, WriteExecutionBlockNumber(tx, tHash, 3))

	// Try to retrieve the block's slot by its blockRoot and verify
	blockNumber, err := ReadExecutionBlockNumber(tx, tHash)
	require.NoError(t, err)
	require.Equal(t, uint64(3), *blockNumber)
}

func TestWriteExecutionBlockHash(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	tHash := common.HexToHash("0x2")
	tHash2 := common.HexToHash("0x3")
	require.NoError(t, WriteExecutionBlockHash(tx, tHash, tHash2))
	// Try to retrieve the block's slot by its blockRoot and verify
	tHash3, err := ReadExecutionBlockHash(tx, tHash)
	require.NoError(t, err)
	require.Equal(t, tHash2, tHash3)
}

func TestPruneBlocksRemovesAllBlocksBeforeSlot(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	type storedBlock struct {
		slot uint64
		root common.Hash
	}

	var blocks []storedBlock
	for _, slot := range []uint64{1, 2, 3, 4} {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
		block.Block.Slot = slot
		block.EncodingSizeSSZ()

		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, WriteBeaconBlockAndIndicies(tx, block, false))

		blocks = append(blocks, storedBlock{slot: slot, root: root})
	}

	require.NoError(t, PruneBlocks(tx, 3))

	for _, block := range blocks {
		body, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.slot, block.root))
		require.NoError(t, err)
		if block.slot < 3 {
			require.Empty(t, body)
			continue
		}
		require.NotEmpty(t, body)
	}
}

func TestReadBlockRootsAtSlotListsEveryStoredBlockOfTheSlot(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	store := func(slot, proposer uint64) common.Hash {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
		block.Block.Slot = slot
		block.Block.ProposerIndex = proposer
		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, WriteBeaconBlock(tx, block))
		return root
	}
	store(3, 0)
	first, second := store(4, 0), store(4, 1)
	store(5, 0)

	roots, err := ReadBlockRootsAtSlot(tx, 4)
	require.NoError(t, err)
	require.ElementsMatch(t, []common.Hash{first, second}, roots)

	roots, err = ReadBlockRootsAtSlot(tx, 6)
	require.NoError(t, err)
	require.Empty(t, roots)
}

func TestPruneBlocksPrunesExecutionPayloadEnvelopeSignaturesBeforeSlot(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	rootBefore := common.Hash{1}
	rootAt := common.Hash{2}
	require.NoError(t, WriteExecutionPayloadEnvelopeSignature(tx, 11, rootBefore, common.Bytes96{1}))
	require.NoError(t, WriteExecutionPayloadEnvelopeSignature(tx, 12, rootAt, common.Bytes96{2}))

	require.NoError(t, PruneBlocks(tx, 12))

	_, found, err := ReadExecutionPayloadEnvelopeSignature(tx, 11, rootBefore)
	require.NoError(t, err)
	require.False(t, found)
	signature, found, err := ReadExecutionPayloadEnvelopeSignature(tx, 12, rootAt)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, common.Bytes96{2}, signature)
}

func TestPruneBlocksLimitRemovesBoundedNumberOfBlocks(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	type storedBlock struct {
		slot uint64
		root common.Hash
	}

	var blocks []storedBlock
	for _, slot := range []uint64{1, 2, 3, 4} {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
		block.Block.Slot = slot
		block.EncodingSizeSSZ()

		root, err := block.Block.HashSSZ()
		require.NoError(t, err)
		require.NoError(t, WriteBeaconBlockAndIndicies(tx, block, false))

		blocks = append(blocks, storedBlock{slot: slot, root: root})
	}

	deleted, hasMore, err := PruneBlocksLimit(tx, 4, 2)
	require.NoError(t, err)
	require.Equal(t, 2, deleted)
	require.True(t, hasMore)

	for _, block := range blocks {
		body, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.slot, block.root))
		require.NoError(t, err)
		if block.slot < 3 {
			require.Empty(t, body)
			continue
		}
		require.NotEmpty(t, body)
	}

	deleted, hasMore, err = PruneBlocksLimit(tx, 4, 2)
	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.False(t, hasMore)
}

func TestPruneBlocksLimitExactLimitHasNoMore(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()

	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	for _, slot := range []uint64{1, 2} {
		block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
		block.Block.Slot = slot
		block.EncodingSizeSSZ()
		require.NoError(t, WriteBeaconBlockAndIndicies(tx, block, false))
	}

	deleted, hasMore, err := PruneBlocksLimit(tx, 3, 2)
	require.NoError(t, err)
	require.Equal(t, 2, deleted)
	require.False(t, hasMore)
}

func TestHasMorePrunableBeaconBlocksReturnsCursorError(t *testing.T) {
	wantErr := errors.New("cursor failed")

	hasMore, err := hasMorePrunableBeaconBlocks(errorCursor{nextErr: wantErr}, 10)

	require.False(t, hasMore)
	require.ErrorIs(t, err, wantErr)
}

// See zstdWriter for why the output has to stay byte-identical.
func TestWriteBeaconBlockMatchesReferenceEncoderOptions(t *testing.T) {
	db := setupTestDB(t)
	defer db.Close()
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 42
	block.EncodingSizeSSZ()
	blockRoot, err := block.Block.HashSSZ()
	require.NoError(t, err)

	require.NoError(t, WriteBeaconBlock(tx, block))
	stored, err := tx.GetOne(kv.BeaconBlocks, dbutils.BlockBodyKey(block.Block.Slot, blockRoot))
	require.NoError(t, err)

	var want bytes.Buffer
	enc := newReferenceZstdWriter(t, &want)
	_, err = snapshot_format.WriteBlockForSnapshot(enc, block, nil)
	require.NoError(t, err)
	require.NoError(t, enc.Close())

	require.Equal(t, want.Bytes(), stored)
}

// Window and history options only start to change the output once a payload crosses
// the 128KiB block size, which a single beacon block stays well below.
func TestZstdWriterMatchesReferenceEncoderOptionsOnLargePayload(t *testing.T) {
	payload := compressiblePayload(4<<20, 1)

	var want bytes.Buffer
	ref := newReferenceZstdWriter(t, &want)
	_, err := ref.Write(payload)
	require.NoError(t, err)
	require.NoError(t, ref.Close())

	// Twice, so the shared encoder also has to match after reuse.
	for range 2 {
		got, err := encodeWithZstdWriter(payload)
		require.NoError(t, err)
		require.Equal(t, want.Bytes(), got)
	}
}

// Slot keys are 4 bytes: a slot beyond them has no canonical block, it is not read as the truncated slot.
func TestReadCanonicalBlockRootIgnoresASlotBeyondTheKeyRange(t *testing.T) {
	db := setupTestDB(t)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()

	root := common.Hash{1}
	require.NoError(t, MarkRootCanonical(tx, 5, root))

	got, err := ReadCanonicalBlockRoot(tx, 5)
	require.NoError(t, err)
	require.Equal(t, root, got)
	got, err = ReadCanonicalBlockRoot(tx, 1<<32+5)
	require.NoError(t, err)
	require.Equal(t, common.Hash{}, got)
}

func releasedZstdWriter() *zstd.Encoder {
	enc := getZstdWriter(io.Discard)
	defer putZstdWriter(enc)
	return enc
}

func encodeWithZstdWriter(payload []byte) ([]byte, error) {
	var buf bytes.Buffer
	enc := getZstdWriter(&buf)
	defer putZstdWriter(enc)
	if _, err := enc.Write(payload); err != nil {
		return nil, err
	}
	if err := enc.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func TestGetZstdWriterReusesEncoderAcrossGC(t *testing.T) {
	first := releasedZstdWriter()
	runtime.GC()
	runtime.GC()
	second := releasedZstdWriter()
	require.Same(t, first, second)
}

func newReferenceZstdWriter(t *testing.T, w io.Writer) *zstd.Encoder {
	enc, err := zstd.NewWriter(w,
		zstd.WithEncoderLevel(zstd.SpeedBetterCompression))
	require.NoError(t, err)
	return enc
}

func compressiblePayload(size int, seed int64) []byte {
	payload := make([]byte, size)
	r := rand.New(rand.NewSource(seed))
	for i := range payload {
		if i%23 == 0 {
			payload[i] = byte(r.Intn(256))
		} else {
			payload[i] = byte(i % 251)
		}
	}
	return payload
}

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func referenceBlockEncoding(t *testing.T, block *cltypes.SignedBeaconBlock) []byte {
	var want bytes.Buffer
	enc := newReferenceZstdWriter(t, &want)
	_, err := snapshot_format.WriteBlockForSnapshot(enc, block, nil)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	return want.Bytes()
}

func TestGetZstdWriterHoldsLockUntilPut(t *testing.T) {
	enc := getZstdWriter(io.Discard)
	defer putZstdWriter(enc)
	if zstdWriterMu.TryLock() {
		zstdWriterMu.Unlock()
		t.Fatal("shared zstd writer not locked while in use")
	}
}

func TestCompressBlockReleasesWriterOnError(t *testing.T) {
	block := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	block.Block.Slot = 42
	block.EncodingSizeSSZ()

	require.Error(t, compressBlock(errWriter{}, block))
	if !zstdWriterMu.TryLock() {
		t.Fatal("shared zstd writer still locked after an encode error")
	}
	zstdWriterMu.Unlock()

	var got bytes.Buffer
	require.NoError(t, compressBlock(&got, block))
	require.Equal(t, referenceBlockEncoding(t, block), got.Bytes())
}

func TestCompressBlockConcurrentMatchesReference(t *testing.T) {
	small := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.Phase0Version)
	small.Block.Slot = 42
	small.EncodingSizeSSZ()

	large := cltypes.NewSignedBeaconBlock(&clparams.MainnetBeaconConfig, clparams.BellatrixVersion)
	large.Block.Slot = 43
	large.Block.Body.ExecutionPayload.Transactions = solid.NewTransactionsSSZFromTransactions(
		[][]byte{compressiblePayload(300<<10, 7)})
	large.EncodingSizeSSZ()

	blocks := []*cltypes.SignedBeaconBlock{small, large}
	want := [][]byte{referenceBlockEncoding(t, small), referenceBlockEncoding(t, large)}

	const goroutines, rounds = 8, 50
	start := make(chan struct{})
	results := make(chan struct {
		idx int
		out []byte
		err error
	}, goroutines*rounds)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			<-start
			var buf bytes.Buffer
			for i := range rounds {
				buf.Reset()
				err := compressBlock(&buf, blocks[i%2])
				results <- struct {
					idx int
					out []byte
					err error
				}{i % 2, bytes.Clone(buf.Bytes()), err}
			}
		})
	}
	close(start)
	wg.Wait()
	close(results)
	for r := range results {
		require.NoError(t, r.err)
		require.Equal(t, want[r.idx], r.out)
	}
}

func TestZstdWriterMatchesFreshEncoderAcrossPayloadSequence(t *testing.T) {
	sizes := []int{1, 4 << 10, 128<<10 - 1, 128 << 10, 128<<10 + 1, 1<<20 + 17, 9 << 20}
	descending := slices.Clone(sizes)
	slices.Reverse(descending)
	sequence := slices.Concat(sizes, descending)
	for _, size := range sequence {
		payload := compressiblePayload(size, int64(size))
		var want bytes.Buffer
		ref := newReferenceZstdWriter(t, &want)
		_, err := ref.Write(payload)
		require.NoError(t, err)
		require.NoError(t, ref.Close())

		got, err := encodeWithZstdWriter(payload)
		require.NoError(t, err)
		require.Equal(t, want.Bytes(), got, "size %d", size)
	}
}
