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

package snapshotsync

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/node/ethconfig"
)

func slotDataWord(validators uint64) []byte {
	word := make([]byte, 9+72+16+8+8)
	binary.LittleEndian.PutUint64(word[9+72+16+8:], validators)
	return word
}

func TestEffectiveBalanceDiffRequired(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 4

	tests := []struct {
		name  string
		rows  map[uint64]uint64 // slot -> validator count of the block
		holes map[uint64]bool   // slots SlotData does not cover
		slot  uint64
		want  bool
	}{
		{name: "first block of a new epoch", rows: map[uint64]uint64{3: 10, 4: 10}, slot: 4, want: true},
		{name: "second block in the same epoch", rows: map[uint64]uint64{4: 10, 5: 10}, slot: 5, want: false},
		{name: "validator count change inside an epoch", rows: map[uint64]uint64{4: 10, 5: 11}, slot: 5, want: true},
		{name: "empty slot", rows: map[uint64]uint64{4: 10}, slot: 5, want: false},
		{name: "new epoch after empty slots", rows: map[uint64]uint64{2: 10, 5: 10}, slot: 5, want: true},
		{name: "same epoch after empty slots", rows: map[uint64]uint64{4: 10, 7: 10}, slot: 7, want: false},
		{name: "genesis slot", rows: map[uint64]uint64{0: 10}, slot: 0, want: false},
		{name: "first block after genesis in the genesis epoch", rows: map[uint64]uint64{0: 10, 1: 10}, slot: 1, want: false},
		{name: "first block after genesis with a new count", rows: map[uint64]uint64{0: 10, 1: 11}, slot: 1, want: true},
		{name: "first block after genesis in the next epoch", rows: map[uint64]uint64{0: 10, 4: 10}, slot: 4, want: true},
		{name: "first block after genesis without a genesis row", rows: map[uint64]uint64{1: 10}, slot: 1, want: false},
		{name: "first row of the history in a later epoch", rows: map[uint64]uint64{5: 10}, slot: 5, want: false},
		{name: "hole in SlotData between the blocks", rows: map[uint64]uint64{2: 10, 5: 10}, holes: map[uint64]bool{3: true, 4: true}, slot: 5, want: false},
		{name: "slot not covered by SlotData", rows: map[uint64]uint64{4: 10}, holes: map[uint64]bool{5: true}, slot: 5, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			slotData := func(slot uint64) ([]byte, bool, error) {
				if tt.holes[slot] {
					return nil, false, nil
				}
				if validators, ok := tt.rows[slot]; ok {
					return slotDataWord(validators), true, nil
				}
				return nil, true, nil
			}
			got, err := EffectiveBalanceDiffRequired(&cfg, tt.slot, slotData)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}

	t.Run("short SlotData word is an error", func(t *testing.T) {
		_, err := EffectiveBalanceDiffRequired(&cfg, 5, func(uint64) ([]byte, bool, error) { return make([]byte, 20), true, nil })
		require.Error(t, err)
	})
}

type effectiveBalanceDumpEnv struct {
	db        kv.RwDB
	dirs      datadir.Dirs
	snapshots *CaplinStateSnapshots
}

func newEffectiveBalanceDumpEnv(t *testing.T) *effectiveBalanceDumpEnv {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.SlotsPerEpoch = 16
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	all := MakeCaplinStateSnapshotsTypes(db, &cfg)
	types := all
	types.KeyValueGetters = map[string]KeyValueGetter{
		kv.SlotData:                  all.KeyValueGetters[kv.SlotData],
		kv.ValidatorEffectiveBalance: all.KeyValueGetters[kv.ValidatorEffectiveBalance],
	}
	dirs := datadir.New(t.TempDir())
	require.NoError(t, os.MkdirAll(dirs.SnapCaplin, 0o755))
	require.NoError(t, os.MkdirAll(dirs.Tmp, 0o755))
	snapshots := NewCaplinStateSnapshots(ethconfig.BlocksFreezing{ChainName: "test"}, dirs, types, log.New())
	t.Cleanup(snapshots.Close)
	return &effectiveBalanceDumpEnv{db: db, dirs: dirs, snapshots: snapshots}
}

func (e *effectiveBalanceDumpEnv) put(t *testing.T, table string, slot uint64, value []byte) {
	t.Helper()
	require.NoError(t, e.db.Update(context.Background(), func(tx kv.RwTx) error {
		return tx.Put(table, base_encoding.Encode64ToBytes4(slot), value)
	}))
}

func (e *effectiveBalanceDumpEnv) putBlocks(t *testing.T, validators map[uint64]uint64) {
	t.Helper()
	for slot, count := range validators {
		e.put(t, kv.SlotData, slot, slotDataWord(count))
	}
}

func (e *effectiveBalanceDumpEnv) deleteSlotData(t *testing.T, from, to uint64) {
	t.Helper()
	require.NoError(t, e.db.Update(context.Background(), func(tx kv.RwTx) error {
		for slot := from; slot < to; slot++ {
			if err := tx.Delete(kv.SlotData, base_encoding.Encode64ToBytes4(slot)); err != nil {
				return err
			}
		}
		return nil
	}))
}

func (e *effectiveBalanceDumpEnv) dump(t *testing.T, to uint64) {
	t.Helper()
	require.NoError(t, e.snapshots.DumpCaplinState(context.Background(), to, 8, 0, e.dirs, 1, log.LvlDebug, log.New()))
	require.NoError(t, e.snapshots.OpenFolder())
}

func (e *effectiveBalanceDumpEnv) files(t *testing.T, table string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(e.dirs.SnapCaplin, "*-"+table+".seg"))
	require.NoError(t, err)
	return files
}

func TestDumpRefusesMissingRequiredEffectiveBalanceRow(t *testing.T) {
	e := newEffectiveBalanceDumpEnv(t)
	e.putBlocks(t, map[uint64]uint64{0: 10, 3: 10, 5: 11})

	e.dump(t, 8)
	require.Empty(t, e.files(t, kv.ValidatorEffectiveBalance))
	require.Len(t, e.files(t, kv.SlotData), 1)

	// The SlotData rows are frozen now; the second dump must read them from the snapshot.
	e.deleteSlotData(t, 0, 8)
	e.dump(t, 8)
	require.Empty(t, e.files(t, kv.ValidatorEffectiveBalance))

	e.put(t, kv.ValidatorEffectiveBalance, 5, []byte{1})
	e.dump(t, 8)
	files := e.files(t, kv.ValidatorEffectiveBalance)
	require.Len(t, files, 1)
	words := readSegmentWords(t, files[0])
	require.Len(t, words, 8)
	for slot, word := range words {
		require.Equal(t, slot == 5, len(word) != 0, "slot %d", slot)
	}
}

func TestDumpRefusesMissingEffectiveBalanceRowAtBatchBoundary(t *testing.T) {
	e := newEffectiveBalanceDumpEnv(t)
	e.putBlocks(t, map[uint64]uint64{122: 10, 128: 10})
	dump := func() {
		t.Helper()
		require.NoError(t, e.snapshots.DumpCaplinState(t.Context(), 1000, 1000, 0, e.dirs, 1, log.LvlDebug, log.New()))
	}
	dump()
	require.Empty(t, e.files(t, kv.ValidatorEffectiveBalance))

	e.put(t, kv.ValidatorEffectiveBalance, 128, []byte{1})
	dump()
	require.Len(t, e.files(t, kv.ValidatorEffectiveBalance), 1)
}

func TestDumpRefusesMissingEffectiveBalanceRowAfterFileBoundary(t *testing.T) {
	e := newEffectiveBalanceDumpEnv(t)
	e.putBlocks(t, map[uint64]uint64{0: 10, 7: 10})
	e.dump(t, 8)
	require.Len(t, e.files(t, kv.ValidatorEffectiveBalance), 1)

	// Slot 8 follows slot 7 in the same epoch with a new validator count; slot 7 lives only in the first SlotData file.
	e.deleteSlotData(t, 0, 8)
	e.putBlocks(t, map[uint64]uint64{8: 11})
	e.dump(t, 16)
	require.Len(t, e.files(t, kv.ValidatorEffectiveBalance), 1)
	require.Len(t, e.files(t, kv.SlotData), 2)

	e.put(t, kv.ValidatorEffectiveBalance, 8, []byte{1})
	e.dump(t, 16)
	require.Len(t, e.files(t, kv.ValidatorEffectiveBalance), 2)
}
