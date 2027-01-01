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

package antiquary

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/cl/persistence/blob_storage/mock_services"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/gointerfaces/downloaderproto"
)

func newTestCollector(t *testing.T) *etl.Collector {
	t.Helper()
	return etl.NewCollector("test", t.TempDir(), etl.NewSortableBuffer(etl.BufferOptimalSize), log.New())
}

func newTestCompressor(buf *bytes.Buffer) *zstd.Encoder {
	c, err := zstd.NewWriter(buf)
	if err != nil {
		panic(err)
	}
	return c
}

// collectAll drains the collector into a map of key→value by loading into an
// in-memory callback.
func collectAll(t *testing.T, c *etl.Collector) map[string][]byte {
	t.Helper()
	result := make(map[string][]byte)
	require.NoError(t, c.Load(nil, "", func(k, v []byte, _ etl.CurrentTableReader, next etl.LoadNextFunc) error { //nolint:gocritic
		result[string(k)] = bytes.Clone(v)
		return next(nil, nil, nil)
	}, etl.TransformArgs{}))
	return result
}

func TestClampBeaconSnapshotProgress(t *testing.T) {
	require.Equal(t, uint64(10), clampBeaconSnapshotProgress(10, 12))
	require.Equal(t, uint64(12), clampBeaconSnapshotProgress(12, 12))
	require.Equal(t, uint64(8), clampBeaconSnapshotProgress(12, 8))
}

type countingRwDB struct {
	kv.RwDB
	commits int
}

func (db *countingRwDB) Update(ctx context.Context, f func(tx kv.RwTx) error) error {
	if err := db.RwDB.Update(ctx, f); err != nil {
		return err
	}
	db.commits++
	return nil
}

func TestIndexBeaconSnapshotsCommitsPerBatchAndPersistsProgress(t *testing.T) {
	baseDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &countingRwDB{RwDB: baseDB}
	ctx := context.Background()
	to := uint64(snaptype.CaplinMergeLimit + 2)

	readHeader := func(slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
		stateRoot := common.Hash{byte(slot % 251)}
		parentRoot := common.Hash{byte((slot + 1) % 251)}
		return &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:       slot,
				Root:       stateRoot,
				ParentRoot: parentRoot,
			},
		}, slot + 1, common.Hash{byte((slot + 2) % 251)}, nil
	}

	require.NoError(t, indexBeaconSnapshots(ctx, db, 0, to, antiquaryIndexBatchSlots, readHeader, nil))
	require.Equal(t, 3, db.commits)

	require.NoError(t, baseDB.View(ctx, func(tx kv.Tx) error {
		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Equal(t, to, progress)

		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, to-1)
		require.NoError(t, err)
		slot, err := beacon_indicies.ReadBlockSlotByBlockRoot(tx, root)
		require.NoError(t, err)
		require.NotNil(t, slot)
		require.Equal(t, to-1, *slot)
		number, err := beacon_indicies.ReadExecutionBlockNumber(tx, root)
		require.NoError(t, err)
		require.NotNil(t, number)
		require.Equal(t, to, *number)
		return nil
	}))
}

func TestIndexBeaconSnapshotsDoesNotAdvanceProgressOnFailedBatch(t *testing.T) {
	baseDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	db := &countingRwDB{RwDB: baseDB}
	ctx := context.Background()
	to := uint64(snaptype.CaplinMergeLimit + 2)
	failingSlot := uint64(antiquaryIndexBatchSlots)
	wantErr := errors.New("read header failed")

	readHeader := func(slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
		if slot == failingSlot {
			return nil, 0, common.Hash{}, wantErr
		}
		return &cltypes.SignedBeaconBlockHeader{
			Header: &cltypes.BeaconBlockHeader{
				Slot:       slot,
				Root:       common.Hash{byte(slot % 251)},
				ParentRoot: common.Hash{byte((slot + 1) % 251)},
			},
		}, slot + 1, common.Hash{byte((slot + 2) % 251)}, nil
	}

	require.ErrorIs(t, indexBeaconSnapshots(ctx, db, 0, to, antiquaryIndexBatchSlots, readHeader, nil), wantErr)
	require.Equal(t, 1, db.commits)

	require.NoError(t, baseDB.View(ctx, func(tx kv.Tx) error {
		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Equal(t, failingSlot, progress)

		rootBytes, err := tx.GetOne(kv.CanonicalBlockRoots, base_encoding.Encode64ToBytes4(failingSlot))
		require.NoError(t, err)
		require.Empty(t, rootBytes)
		return nil
	}))
}

func TestIndexBeaconSnapshotsClearsCanonicalRootsOfEmptySlots(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	const batchSize = 4
	// The segments start at slot 5. Slots 7 and 11 to 13 are empty, and 12 starts a batch.
	const firstSlot, to = 5, 16
	headers := make(map[uint64]*cltypes.SignedBeaconBlockHeader)
	parentRoot := common.Hash{0xaa}
	for _, slot := range []uint64{5, 6, 8, 9, 10, 14, 15} {
		header := &cltypes.BeaconBlockHeader{Slot: slot, ParentRoot: parentRoot}
		headers[slot] = &cltypes.SignedBeaconBlockHeader{Header: header}
		var err error
		parentRoot, err = header.HashSSZ()
		require.NoError(t, err)
	}
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for slot := range uint64(to + 1) {
			if err := beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{0xff, byte(slot)}); err != nil {
				return err
			}
		}
		return nil
	}))
	readHeader := func(slot uint64, _ kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
		return headers[slot], slot, common.Hash{}, nil
	}

	require.NoError(t, indexBeaconSnapshots(t.Context(), db, 0, to, batchSize, readHeader, nil))

	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		for slot := range uint64(to + 1) {
			var want common.Hash
			if header := headers[slot]; header != nil {
				var err error
				want, err = header.Header.HashSSZ()
				require.NoError(t, err)
			} else if slot < firstSlot || slot == to {
				want = common.Hash{0xff, byte(slot)}
			}
			got, err := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
			require.NoError(t, err)
			require.Equal(t, want, got, "slot %d", slot)
		}
		return nil
	}))
}

func TestAntiquateFullUint64List(t *testing.T) {
	buf := &bytes.Buffer{}
	compressor := newTestCompressor(buf)
	collector := newTestCollector(t)
	defer collector.Close()

	// Build a uint64 list: [10, 20, 30]
	raw := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(raw[0:], 10)
	binary.LittleEndian.PutUint64(raw[8:], 20)
	binary.LittleEndian.PutUint64(raw[16:], 30)

	slot := uint64(100)
	require.NoError(t, antiquateFullUint64List(collector, slot, raw, buf, compressor))

	collected := collectAll(t, collector)
	compressed, ok := collected[string(base_encoding.Encode64ToBytes4(slot))]
	require.True(t, ok, "expected key for slot %d", slot)

	// Decompress and verify round-trip
	dec, err := zstd.NewReader(bytes.NewReader(compressed))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, raw, decompressed)
}

func TestAntiquateFullUint64List_Empty(t *testing.T) {
	buf := &bytes.Buffer{}
	compressor := newTestCompressor(buf)
	collector := newTestCollector(t)
	defer collector.Close()

	require.NoError(t, antiquateFullUint64List(collector, 0, nil, buf, compressor))

	collected := collectAll(t, collector)
	compressed := collected[string(base_encoding.Encode64ToBytes4(0))]

	dec, err := zstd.NewReader(bytes.NewReader(compressed))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Empty(t, decompressed)
}

func TestAntiquateField(t *testing.T) {
	buf := &bytes.Buffer{}
	compressor := newTestCompressor(buf)
	collector := newTestCollector(t)
	defer collector.Close()

	data := []byte("hello world antiquary field data")
	slot := uint64(clparams.SlotsPerDump*3 + 42) // not aligned to SlotsPerDump
	require.NoError(t, antiquateField(slot, data, buf, compressor, collector))

	collected := collectAll(t, collector)
	// antiquateField rounds the slot down to SlotsPerDump boundary
	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	compressed, ok := collected[string(base_encoding.Encode64ToBytes4(roundedSlot))]
	require.True(t, ok, "expected key for rounded slot %d", roundedSlot)

	dec, err := zstd.NewReader(bytes.NewReader(compressed))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, data, decompressed)
}

func TestAntiquateField_SlotAligned(t *testing.T) {
	buf := &bytes.Buffer{}
	compressor := newTestCompressor(buf)
	collector := newTestCollector(t)
	defer collector.Close()

	data := []byte("aligned slot data")
	slot := uint64(clparams.SlotsPerDump * 5) // exactly aligned
	require.NoError(t, antiquateField(slot, data, buf, compressor, collector))

	collected := collectAll(t, collector)
	_, ok := collected[string(base_encoding.Encode64ToBytes4(slot))]
	require.True(t, ok, "expected key for aligned slot %d", slot)
}

func TestAntiquateBytesListDiff(t *testing.T) {
	collector := newTestCollector(t)
	defer collector.Close()

	old := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(old[0:], 100)
	binary.LittleEndian.PutUint64(old[8:], 200)
	binary.LittleEndian.PutUint64(old[16:], 300)

	// new has same length but different values
	newData := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(newData[0:], 100)
	binary.LittleEndian.PutUint64(newData[8:], 250) // changed
	binary.LittleEndian.PutUint64(newData[16:], 300)

	key := base_encoding.Encode64ToBytes4(42)
	// Use a simple diff function that just writes the new data
	simpleDiff := func(w io.Writer, oldVal, newVal []byte) error {
		_, err := w.Write(newVal)
		return err
	}

	require.NoError(t, antiquateBytesListDiff(key, old, newData, &bytes.Buffer{}, collector, simpleDiff))

	collected := collectAll(t, collector)
	result, ok := collected[string(key)]
	require.True(t, ok)
	require.Equal(t, newData, result)
}

func TestAntiquateBytesListDiff_WithRealDiffFn(t *testing.T) {
	collector := newTestCollector(t)
	defer collector.Close()

	old := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(old[0:], 100)
	binary.LittleEndian.PutUint64(old[8:], 200)
	binary.LittleEndian.PutUint64(old[16:], 300)

	newData := make([]byte, 4*8) // one extra element
	binary.LittleEndian.PutUint64(newData[0:], 100)
	binary.LittleEndian.PutUint64(newData[8:], 200)
	binary.LittleEndian.PutUint64(newData[16:], 300)
	binary.LittleEndian.PutUint64(newData[24:], 400)

	key := base_encoding.Encode64ToBytes4(99)
	require.NoError(t, antiquateBytesListDiff(
		key, old, newData, &bytes.Buffer{}, collector,
		base_encoding.ComputeCompressedSerializedUint64ListDiff,
	))

	collected := collectAll(t, collector)
	_, ok := collected[string(key)]
	require.True(t, ok, "expected diff output")
}

func TestFindNearestSlotBackwards(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	cfg := &clparams.MainnetBeaconConfig

	// Write canonical roots at slots 0, 32, 64 (epoch boundaries with SlotsPerEpoch=32)
	for _, slot := range []uint64{0, 32, 64} {
		root := common.Hash{byte(slot)}
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
	}

	// From slot 64 (epoch boundary with canonical root) → should return 64
	result, err := findNearestSlotBackwards(tx, cfg, 64)
	require.NoError(t, err)
	require.Equal(t, uint64(64), result)

	// From slot 70 (not epoch boundary, no canonical root) → should walk back to 64
	result, err = findNearestSlotBackwards(tx, cfg, 70)
	require.NoError(t, err)
	require.Equal(t, uint64(64), result)

	// From slot 50 (between 32 and 64) → should walk back to 32
	result, err = findNearestSlotBackwards(tx, cfg, 50)
	require.NoError(t, err)
	require.Equal(t, uint64(32), result)

	// From slot 32 → should return 32
	result, err = findNearestSlotBackwards(tx, cfg, 32)
	require.NoError(t, err)
	require.Equal(t, uint64(32), result)
}

func TestFindNearestSlotBackwards_NoRoots(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	cfg := &clparams.MainnetBeaconConfig

	// No canonical roots at all → should walk all the way back to 0
	result, err := findNearestSlotBackwards(tx, cfg, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(0), result)
}

func TestPtcWindowEpochReconstructionStart(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	cfg := clparams.MainnetBeaconConfig
	cfg.GloasForkEpoch = 1000
	forkSlot := cfg.GloasForkEpoch * cfg.SlotsPerEpoch
	lastPreForkEpochStart := forkSlot - cfg.SlotsPerEpoch
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, lastPreForkEpochStart, common.Hash{1}))
	const targetSlot = uint64(1_000_000)

	missing := func(string, []byte) ([]byte, error) { return nil, nil }
	attempt, forced, err := ptcWindowEpochReconstructionStart(tx, &cfg, 0, targetSlot, missing)
	require.NoError(t, err)
	require.True(t, forced)
	require.Equal(t, lastPreForkEpochStart, attempt)

	present := func(table string, key []byte) ([]byte, error) {
		require.Equal(t, kv.PtcWindowEpochTable, table)
		require.Equal(t, base_encoding.Encode64ToBytes4(forkSlot), key)
		return []byte{1}, nil
	}
	attempt, forced, err = ptcWindowEpochReconstructionStart(tx, &cfg, 0, targetSlot, present)
	require.NoError(t, err)
	require.False(t, forced)
	require.Equal(t, targetSlot, attempt)

	t.Run("nothing processed", func(t *testing.T) {
		cfg.GloasForkEpoch = 0
		getter := func(string, []byte) ([]byte, error) {
			t.Fatal("unexpected PtcWindowEpoch lookup")
			return nil, nil
		}
		attempt, forced, err := ptcWindowEpochReconstructionStart(tx, &cfg, 0, 0, getter)
		require.NoError(t, err)
		require.False(t, forced)
		require.Zero(t, attempt)
	})

	t.Run("post-fork anchor", func(t *testing.T) {
		cfg.GloasForkEpoch = 0
		const anchorSlot = uint64(128)
		presentAtAnchor := func(table string, key []byte) ([]byte, error) {
			require.Equal(t, kv.PtcWindowEpochTable, table)
			require.Equal(t, base_encoding.Encode64ToBytes4(anchorSlot), key)
			return []byte{1}, nil
		}
		attempt, forced, err := ptcWindowEpochReconstructionStart(tx, &cfg, anchorSlot, targetSlot, presentAtAnchor)
		require.NoError(t, err)
		require.False(t, forced)
		require.Equal(t, targetSlot, attempt)
	})
}

func TestComputeSlotToBeRequested(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	cfg := &clparams.MainnetBeaconConfig

	// Write canonical roots at epoch boundaries
	for slot := uint64(0); slot <= 200000; slot += cfg.SlotsPerEpoch {
		root := common.Hash{}
		binary.LittleEndian.PutUint64(root[:], slot)
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, root))
	}

	// If targetSlot > SlotsPerDump * backoffStep, we get findNearestSlotBackwards(targetSlot - SlotsPerDump*backoffStep)
	targetSlot := uint64(100000)
	backoffStep := uint64(10)
	result, err := computeSlotToBeRequested(tx, cfg, 0, targetSlot, backoffStep)
	require.NoError(t, err)
	// expected: findNearestSlotBackwards(100000 - 1536*10 = 84640)
	// 84640 / 32 * 32 = 84640 (already epoch-aligned), but need canonical root → nearest epoch boundary
	expected := (targetSlot - clparams.SlotsPerDump*backoffStep)
	expected = (expected / cfg.SlotsPerEpoch) * cfg.SlotsPerEpoch
	require.Equal(t, expected, result)

	// If targetSlot is small (less than SlotsPerDump * backoffStep), return genesis
	result, err = computeSlotToBeRequested(tx, cfg, 0, 1000, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(0), result)
}

func TestComputeSlotToBeRequested_ReturnsGenesis(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	cfg := &clparams.MainnetBeaconConfig

	genesisSlot := uint64(100)
	// targetSlot < SlotsPerDump * backoffStep → returns genesisSlot
	result, err := computeSlotToBeRequested(tx, cfg, genesisSlot, 500, 10)
	require.NoError(t, err)
	require.Equal(t, genesisSlot, result)
}

func TestNewAntiquary(t *testing.T) {
	ctx := context.Background()
	cfg := &clparams.MainnetBeaconConfig

	a := NewAntiquary(ctx, nil, nil, nil, cfg, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), true, true, true, false, 0, nil, nil)
	require.NotNil(t, a)
	require.True(t, a.states)
	require.True(t, a.blocks)
	require.True(t, a.blobs)
	require.False(t, a.snapgen)
	require.False(t, a.backfilled.Load())
	require.False(t, a.blobBackfilled.Load())
}

func TestNotifyBackfilled(t *testing.T) {
	ctx := context.Background()
	a := NewAntiquary(ctx, nil, nil, nil, &clparams.MainnetBeaconConfig, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), true, true, true, false, 0, nil, nil)

	require.False(t, a.backfilled.Load())
	a.NotifyBackfilled()
	require.True(t, a.backfilled.Load())
}

func TestNotifyBlobBackfilled(t *testing.T) {
	ctx := context.Background()
	a := NewAntiquary(ctx, nil, nil, nil, &clparams.MainnetBeaconConfig, datadir.Dirs{}, nil, nil, nil, nil, nil, nil, log.New(), true, true, true, false, 0, nil, nil)

	require.False(t, a.blobBackfilled.Load())
	a.NotifyBlobBackfilled(true)
	require.True(t, a.blobBackfilled.Load())
	a.NotifyBlobBackfilled(false)
	require.False(t, a.blobBackfilled.Load())
}

func TestBeaconStatesCollector_CollectStateRoot(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	root := common.HexToHash("0xdeadbeef")
	require.NoError(t, c.collectStateRoot(42, root))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	// Verify the state root was written
	val, err := tx.GetOne("StateRoot", base_encoding.Encode64ToBytes4(42))
	require.NoError(t, err)
	require.Equal(t, root[:], val)
}

func TestBeaconStatesCollector_CollectBlockRoot(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	root := common.HexToHash("0xcafebabe")
	require.NoError(t, c.collectBlockRoot(100, root))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	val, err := tx.GetOne("BlockRoot", base_encoding.Encode64ToBytes4(100))
	require.NoError(t, err)
	require.Equal(t, root[:], val)
}

func TestBeaconStatesCollector_CollectEpochRandaoMix(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	c := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer c.close()

	mix := common.HexToHash("0xabcdef1234567890")
	epoch := uint64(5)
	require.NoError(t, c.collectEpochRandaoMix(epoch, mix))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	// collectEpochRandaoMix stores at slot = epoch * SlotsPerEpoch
	expectedSlot := epoch * cfg.SlotsPerEpoch
	val, err := tx.GetOne("RandaoMixes", base_encoding.Encode64ToBytes4(expectedSlot))
	require.NoError(t, err)
	require.Equal(t, mix[:], val)
}

func TestBeaconStatesCollector_CollectIntraEpochRandaoMix(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	mix := common.HexToHash("0x1111222233334444")
	require.NoError(t, c.collectIntraEpochRandaoMix(77, mix))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	val, err := tx.GetOne("IntraRandaoMixes", base_encoding.Encode64ToBytes4(77))
	require.NoError(t, err)
	require.Equal(t, mix[:], val)
}

func TestBeaconStatesCollector_CollectSlashings(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	// Build raw slashings data (3 uint64s)
	slashings := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(slashings[0:], 1000)
	binary.LittleEndian.PutUint64(slashings[8:], 2000)
	binary.LittleEndian.PutUint64(slashings[16:], 3000)

	require.NoError(t, c.collectSlashings(200, slashings))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	val, err := tx.GetOne("ValidatorSlashings", base_encoding.Encode64ToBytes4(200))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// Decompress and verify
	dec, err := zstd.NewReader(bytes.NewReader(val))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, slashings, decompressed)
}

func TestBeaconStatesCollector_CollectBalancesDiffs(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	old := make([]byte, 2*8)
	binary.LittleEndian.PutUint64(old[0:], 100)
	binary.LittleEndian.PutUint64(old[8:], 200)

	newBal := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(newBal[0:], 100)
	binary.LittleEndian.PutUint64(newBal[8:], 250)
	binary.LittleEndian.PutUint64(newBal[16:], 300)

	require.NoError(t, c.collectBalancesDiffs(500, old, newBal))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	val, err := tx.GetOne("ValidatorBalance", base_encoding.Encode64ToBytes4(500))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// Verify we can apply the diff to reconstruct
	reconstructed, err := base_encoding.ApplyCompressedSerializedUint64ListDiff(old, nil, val, false)
	require.NoError(t, err)
	require.Equal(t, newBal, reconstructed)
}

func TestBeaconStatesCollector_CollectBalancesDump(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	balances := make([]byte, 4*8)
	binary.LittleEndian.PutUint64(balances[0:], 32_000_000_000)
	binary.LittleEndian.PutUint64(balances[8:], 32_100_000_000)
	binary.LittleEndian.PutUint64(balances[16:], 31_900_000_000)
	binary.LittleEndian.PutUint64(balances[24:], 32_050_000_000)

	slot := uint64(clparams.SlotsPerDump * 2) // aligned to dump boundary
	require.NoError(t, c.collectBalancesDump(slot, balances))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	val, err := tx.GetOne("BalancesDump", base_encoding.Encode64ToBytes4(roundedSlot))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// Decompress
	dec, err := zstd.NewReader(bytes.NewReader(val))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, balances, decompressed)
}

func TestBeaconStatesCollector_CollectActiveIndices(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	c := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer c.close()

	indices := []uint32{0, 1, 5, 10, 100, 999}
	epoch := uint64(7)
	require.NoError(t, c.collectActiveIndices(epoch, indices))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	expectedSlot := epoch * cfg.SlotsPerEpoch
	val, err := tx.GetOne("ActiveValidatorIndicies", base_encoding.Encode64ToBytes4(expectedSlot))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// Decode back
	decoded, err := base_encoding.ReadRabbits(nil, bytes.NewReader(val))
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 1, 5, 10, 100, 999}, decoded)
}

func TestBeaconStatesCollector_FlushMultipleCollections(t *testing.T) {
	cfg := &clparams.MainnetBeaconConfig
	c := newBeaconStatesCollector(cfg, t.TempDir(), log.New())
	defer c.close()

	// Collect several different types of data
	root1 := common.HexToHash("0xaaa")
	root2 := common.HexToHash("0xbbb")
	mix := common.HexToHash("0xccc")

	require.NoError(t, c.collectStateRoot(10, root1))
	require.NoError(t, c.collectBlockRoot(10, root2))
	require.NoError(t, c.collectIntraEpochRandaoMix(10, mix))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	// Verify all three are present
	val, err := tx.GetOne("StateRoot", base_encoding.Encode64ToBytes4(10))
	require.NoError(t, err)
	require.Equal(t, root1[:], val)

	val, err = tx.GetOne("BlockRoot", base_encoding.Encode64ToBytes4(10))
	require.NoError(t, err)
	require.Equal(t, root2[:], val)

	val, err = tx.GetOne("IntraRandaoMixes", base_encoding.Encode64ToBytes4(10))
	require.NoError(t, err)
	require.Equal(t, mix[:], val)
}

func TestBeaconStatesCollector_CollectInactivityScores(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	// Build inactivity scores: 3 uint64s
	scores := make([]byte, 3*8)
	binary.LittleEndian.PutUint64(scores[0:], 0)
	binary.LittleEndian.PutUint64(scores[8:], 5)
	binary.LittleEndian.PutUint64(scores[16:], 10)

	require.NoError(t, c.collectInactivityScores(300, scores))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	val, err := tx.GetOne("InactivityScores", base_encoding.Encode64ToBytes4(300))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	dec, err := zstd.NewReader(bytes.NewReader(val))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, scores, decompressed)
}

func TestBeaconStatesCollector_CollectEffectiveBalancesDump(t *testing.T) {
	c := newBeaconStatesCollector(&clparams.MainnetBeaconConfig, t.TempDir(), log.New())
	defer c.close()

	numValidators := 3
	validators := solid.NewValidatorSet(numValidators)
	for i := range numValidators {
		v := solid.NewValidator()
		v.SetEffectiveBalance(uint64((i + 1) * 32_000_000_000))
		validators.Append(v)
	}

	slot := uint64(clparams.SlotsPerDump * 4)
	require.NoError(t, c.collectEffectiveBalancesDump(slot, validators))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(context.Background())
	require.NoError(t, err)
	defer tx.Rollback()

	require.NoError(t, c.flush(context.Background(), tx))

	roundedSlot := slot - (slot % clparams.SlotsPerDump)
	val, err := tx.GetOne("EffectiveBalancesDump", base_encoding.Encode64ToBytes4(roundedSlot))
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// Decompress and verify effective balances were extracted
	dec, err := zstd.NewReader(bytes.NewReader(val))
	require.NoError(t, err)
	decompressed, err := io.ReadAll(dec)
	require.NoError(t, err)
	require.Equal(t, numValidators*8, len(decompressed))

	for i := range numValidators {
		eb := binary.LittleEndian.Uint64(decompressed[i*8:])
		require.Equal(t, uint64((i+1)*32_000_000_000), eb)
	}
}

type noopDownloaderClient struct {
	dbservices.NoopSeederClient
}

func (noopDownloaderClient) Download(context.Context, *downloaderproto.DownloadRequest) error {
	return nil
}

func TestLoopWarnsOnUnsupportedSnapgen(t *testing.T) {
	for _, snapgen := range []bool{true, false} {
		t.Run(fmt.Sprintf("snapgen=%t", snapgen), func(t *testing.T) {
			a := &Antiquary{
				cfg:     &clparams.BeaconChainConfig{DepositNetworkID: 42},
				dirs:    datadir.New(t.TempDir()),
				logger:  log.New(),
				snapgen: snapgen,
			}
			require.NoError(t, os.WriteFile(filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
			var warnings []*log.Record
			a.logger.SetHandler(log.FilterHandler(func(r *log.Record) bool {
				if r.Lvl == log.LvlWarn {
					warnings = append(warnings, r)
				}
				return false
			}, log.DiscardHandler()))

			require.NoError(t, a.Loop())
			if !snapgen {
				require.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			require.Contains(t, warnings[0].Msg, "--caplin.snapgen")
			require.Equal(t, []any{"depositNetworkID", a.cfg.DepositNetworkID}, warnings[0].Ctx)
		})
	}
}

func TestLoopReturnsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	a := &Antiquary{
		ctx:        ctx,
		blocks:     true,
		cfg:        &clparams.MainnetBeaconConfig,
		downloader: noopDownloaderClient{},
		logger:     log.New(),
		backfilled: &atomic.Bool{},
	}

	done := make(chan error, 1)
	go func() {
		done <- a.Loop()
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Loop did not return after context cancellation")
	}
}

// The retirement loop runs for the process lifetime, so a cancelled context must end it
// rather than leave the select spinning on an always-ready ctx.Done.
func TestRetirementLoopReturnsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	a := &Antiquary{
		ctx:            ctx,
		cfg:            &clparams.MainnetBeaconConfig,
		logger:         log.New(),
		backfilled:     &atomic.Bool{},
		blobBackfilled: &atomic.Bool{},
	}

	done := make(chan error, 1)
	go func() {
		done <- a.retirementLoop()
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("retirementLoop did not return after context cancellation")
	}
}

func staticSnapshotHeaderReader(slot uint64, tx kv.Tx) (*cltypes.SignedBeaconBlockHeader, uint64, common.Hash, error) {
	return &cltypes.SignedBeaconBlockHeader{
		Header: &cltypes.BeaconBlockHeader{
			Slot:       slot,
			Root:       common.Hash{byte(slot % 251)},
			ParentRoot: common.Hash{byte((slot + 1) % 251)},
		},
	}, slot + 1, common.Hash{byte((slot + 2) % 251)}, nil
}

// BlocksAvailable is the inclusive last readable slot and ReadBeaconBlockBodyBySlot serves that slot
// from the snapshot path, but indexBeaconSnapshots takes an exclusive bound. Handing it the
// inclusive tip leaves that slot unindexed while the cursor records it as done, so a reader that
// resolves roots through the canonical index sees a block with no root there for as long as the tip
// stays put.
func TestRebuildBeaconSnapshotIndexIndexesTheVisibleTip(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := context.Background()
	const tip = uint64(antiquaryIndexBatchSlots + 3)

	_, err := rebuildBeaconSnapshotIndex(ctx, db, func() uint64 { return tip },
		staticSnapshotHeaderReader, antiquaryIndexBatchSlots, nil, log.New())
	require.NoError(t, err)

	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		root, err := beacon_indicies.ReadCanonicalBlockRoot(tx, tip)
		require.NoError(t, err)
		require.NotEqual(t, common.Hash{}, root, "the visible snapshot tip was left unindexed")

		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Equal(t, tip+1, progress, "the cursor must be the first slot not yet indexed")
		return nil
	}))
}

// Re-running against an unchanged tip must be a no-op rather than treating a cursor of tip+1 as
// progress that ran ahead of the snapshots.
func TestRebuildBeaconSnapshotIndexIsIdempotentAtAStaticTip(t *testing.T) {
	baseDB := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	ctx := context.Background()
	const tip = uint64(4)
	tipFn := func() uint64 { return tip }

	_, err := rebuildBeaconSnapshotIndex(ctx, baseDB, tipFn, staticSnapshotHeaderReader, antiquaryIndexBatchSlots, nil, log.New())
	require.NoError(t, err)

	db := &countingRwDB{RwDB: baseDB}
	_, err = rebuildBeaconSnapshotIndex(ctx, db, tipFn, staticSnapshotHeaderReader, antiquaryIndexBatchSlots, nil, log.New())
	require.NoError(t, err)
	require.Zero(t, db.commits, "a static tip must not be re-indexed")

	require.NoError(t, baseDB.View(ctx, func(tx kv.Tx) error {
		progress, err := beacon_indicies.ReadLastBeaconSnapshot(tx)
		require.NoError(t, err)
		require.Equal(t, tip+1, progress)
		return nil
	}))
}

func TestBlobSegmentCompleteRejectsACountAboveTheBlock(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, 3, common.Hash{3}))
	storage := mock_services.NewMockBlobStorage(gomock.NewController(t))
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).Return(uint32(3), nil).AnyTimes()
	storage.EXPECT().BlobSidecarExists(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil).AnyTimes()
	a := &Antiquary{ctx: t.Context(), logger: log.New(), blobStorage: storage, blobBackfilled: &atomic.Bool{}}

	for _, want := range []uint64{2, 0} {
		complete, err := a.blobSegmentComplete(tx, 3, 4, func(kv.Tx, uint64) (uint64, bool, error) { return want, false, nil })
		require.NoError(t, err)
		require.False(t, complete, "the dump requires the counts to be equal, want %d", want)
	}
}

// A count row stays after its sidecar file is lost, so the scan must check the files. It rescans from the gap.
func TestBlobSegmentCompleteScansFilesAndResumesAtTheGap(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	tx, err := db.BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	wants := map[uint64]uint64{3: 2, 5: 2}
	for slot := range wants {
		require.NoError(t, beacon_indicies.MarkRootCanonical(tx, slot, common.Hash{byte(slot)}))
	}
	lost := map[uint64]bool{5: true}
	storage := mock_services.NewMockBlobStorage(gomock.NewController(t))
	storage.EXPECT().KzgCommitmentsCount(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, root common.Hash) (uint32, error) {
		return uint32(wants[uint64(root[0])]), nil
	}).AnyTimes()
	storage.EXPECT().BlobSidecarExists(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, slot uint64, _ common.Hash, idx uint64) (bool, error) {
		return idx != 1 || !lost[slot], nil
	}).AnyTimes()
	a := &Antiquary{ctx: t.Context(), logger: log.New(), blobStorage: storage, blobBackfilled: &atomic.Bool{}}
	var asked []uint64
	blobCount := func(_ kv.Tx, slot uint64) (uint64, bool, error) {
		asked = append(asked, slot)
		return wants[slot], false, nil
	}

	complete, err := a.blobSegmentComplete(tx, 0, 5, blobCount)
	require.NoError(t, err)
	require.True(t, complete, "the segment below the gap is complete")

	complete, err = a.blobSegmentComplete(tx, 0, 8, blobCount)
	require.NoError(t, err)
	require.False(t, complete, "the sidecar file of slot 5 is lost")
	require.Equal(t, uint64(5), a.blobCheckedTo)
	require.Equal(t, uint64(5), mxBlobRetirementGapSlot.GetValueUint64())

	lost = map[uint64]bool{3: true}
	complete, err = a.blobSegmentComplete(tx, 0, 8, blobCount)
	require.NoError(t, err)
	require.False(t, complete, "the gap at slot 5 is filled, but the file of slot 3 is lost")
	require.Equal(t, uint64(3), mxBlobRetirementGapSlot.GetValueUint64())

	lost, asked = nil, nil
	complete, err = a.blobSegmentComplete(tx, 0, 8, blobCount)
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, uint64(3), asked[0], "the scan resumes at the last known gap")
	require.Zero(t, mxBlobRetirementGapSlot.GetValueUint64())

	asked = nil
	complete, err = a.blobSegmentComplete(tx, 8, 9, blobCount)
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, uint64(8), asked[0], "the next segment starts above a gap that has retired")

	a.blobBackfilled.Store(true)
	lost, asked = map[uint64]bool{5: true}, nil
	complete, err = a.blobSegmentComplete(tx, 0, 8, blobCount)
	require.NoError(t, err)
	require.False(t, complete, "a finished backfill does not make a lost file stored")
	require.Equal(t, uint64(5), mxBlobRetirementGapSlot.GetValueUint64())
}

func TestBlobRetirementGapIsReported(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&buf, log.LogfmtFormat()))
	a := &Antiquary{logger: logger}

	a.reportBlobRetirementGap(10_000, 12_345, time.Unix(1_000, 0))
	a.reportBlobRetirementGap(10_000, 12_346, time.Unix(1_060, 0))
	require.Equal(t, uint64(12_346), mxBlobRetirementGapSlot.GetValueUint64(), "the rate limit covers only the log")
	require.Equal(t, 1, strings.Count(buf.String(), "gapSlot="), "the log is rate limited")

	a.reportBlobRetirementGap(10_000, 12_345, time.Unix(1_000, 0).Add(blobRetirementGapLogInterval))
	require.Equal(t, 2, strings.Count(buf.String(), "gapSlot="))
}

func TestCanonicalHeadCapIsReportedOncePerInterval(t *testing.T) {
	var buf bytes.Buffer
	logger := log.New()
	logger.SetHandler(log.StreamHandler(&buf, log.LogfmtFormat()))
	a := &Antiquary{logger: logger}

	start := time.Unix(1_000, 0)
	a.reportCanonicalHeadCap(9_998, 10_000, start)
	a.reportCanonicalHeadCap(9_998, 10_000, start.Add(10*time.Minute-time.Second))
	require.Equal(t, 1, strings.Count(buf.String(), "canonicalHead="), "the log is rate limited to once per 10 minutes")

	a.reportCanonicalHeadCap(9_998, 10_000, start.Add(10*time.Minute))
	require.Equal(t, 2, strings.Count(buf.String(), "canonicalHead="))
}

func TestPrivateMarkerRoundTripAfterFreeze(t *testing.T) {
	a := localRangeNode(t, false, localRangeSlots(19_999, 52_000, 500), common.Hash{1}, 50_100)
	marker := filepath.Join(a.dirs.Snap, snaptype.PrivateMarkerName)
	target := filepath.Join(a.dirs.Snap, "unrelated")
	require.NoError(t, os.WriteFile(target, []byte("original"), 0o600))
	if err := os.Symlink(target, marker+".tmp"); err != nil {
		require.NoError(t, os.Link(target, marker+".tmp"))
	}
	require.NoError(t, a.antiquate())
	require.NoFileExists(t, marker+".tmp")
	content, err := os.ReadFile(marker)
	require.NoError(t, err)
	require.Equal(t, "private\n20000\n", string(content))
	data, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, "original", string(data))
	info, err := os.Lstat(marker)
	require.NoError(t, err)
	require.True(t, info.Mode().IsRegular())
	present, err := snaptype.HasPrivateMarker(a.dirs.Snap)
	require.NoError(t, err)
	require.True(t, present)
	isPrivate, err := snaptype.PrivateNames(a.dirs.Snap)
	require.NoError(t, err)
	require.True(t, isPrivate(snaptype.BeaconBlocks.FileName(snaptype.BeaconBlocks.Versions().Current, 20_000, 30_000)))
}

func TestCheckPrivateMarkerDropsMarkerWithoutBeaconSegments(t *testing.T) {
	archive := clparams.CaplinConfig{Retention: clparams.CaplinRetention{Blocks: true}}
	for _, withSegment := range []bool{false, true} {
		t.Run(fmt.Sprint(withSegment), func(t *testing.T) {
			dirs := datadir.New(t.TempDir())
			require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), []byte("private\n0\n"), 0o600))
			if withSegment {
				require.NoError(t, os.WriteFile(filepath.Join(dirs.Snap, "v1.1-000000-000100-beaconblocks.seg"), nil, 0o600))
				err := CheckPrivateMarker(dirs, archive)
				require.ErrorContains(t, err, "--caplin.prune.distance=keep-all")
				require.ErrorContains(t, err, "preverified.toml")
				require.ErrorContains(t, err, "stop Erigon first")
				require.ErrorContains(t, err, "--caplin.blocks-archive")
				require.ErrorContains(t, err, "remove "+filepath.Join(dirs.DataDir, "caplin")+", the beacon block segments and their indexes (*-beaconblocks.seg and *-beaconblocks.idx in "+dirs.Snap+")")
				require.FileExists(t, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName))
				return
			}
			require.NoError(t, CheckPrivateMarker(dirs, archive))
			require.NoFileExists(t, filepath.Join(dirs.Snap, snaptype.PrivateMarkerName), "marker kept on a folder with no beacon segment")
		})
	}
}
