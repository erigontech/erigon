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

package state_accessors

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snapshotsync/snapshotsynctest"
)

type validatorCursorTx struct {
	kv.Tx
	cursor kv.Cursor
}

func (tx validatorCursorTx) Cursor(string) (kv.Cursor, error) { return tx.cursor, nil }

type validatorErrorCursor struct {
	kv.Cursor
	row      []byte
	firstErr error
	nextErr  error
}

func (c validatorErrorCursor) First() ([]byte, []byte, error) {
	if c.firstErr != nil {
		return []byte{}, nil, c.firstErr
	}
	return []byte{0, 0, 0, 0}, c.row, nil
}

func (c validatorErrorCursor) Next() ([]byte, []byte, error) { return []byte{}, nil, c.nextErr }
func (c validatorErrorCursor) Close()                        {}

func TestReadValidatorsTableReturnsCursorError(t *testing.T) {
	var row bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(solid.NewValidator().View(), 0).Serialize(&row))

	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	wantErr := errors.New("cursor failed")
	for _, test := range []struct {
		name   string
		cursor validatorErrorCursor
	}{
		{name: "First", cursor: validatorErrorCursor{firstErr: wantErr}},
		{name: "Next after a row", cursor: validatorErrorCursor{row: row.Bytes(), nextErr: wantErr}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := db.View(t.Context(), func(tx kv.Tx) error {
				return ReadValidatorsTable(validatorCursorTx{Tx: tx, cursor: test.cursor}, NewStaticValidatorTable())
			})
			require.ErrorIs(t, err, wantErr)
		})
	}
}

func TestStaticValidatorTable(t *testing.T) {
	// Make 5 validators.
	vals := []solid.Validator{solid.NewValidator(), solid.NewValidator(), solid.NewValidator(), solid.NewValidator(), solid.NewValidator()}

	table := NewStaticValidatorTable()
	for i := range vals {
		require.NoError(t, table.AddValidator(vals[i].View(), uint64(i), 0))
	}
	// Now let us play with this
	require.NoError(t, table.AddExitEpoch(1, 32, 34))
	require.NoError(t, table.AddExitEpoch(1, 38, 35))
	require.NoError(t, table.AddExitEpoch(1, 2000, 500))

	require.Equal(t, uint64(0), table.validatorTable[1].ExitEpoch(31))
	require.Equal(t, uint64(34), table.validatorTable[1].ExitEpoch(32))
	require.Equal(t, uint64(34), table.validatorTable[1].ExitEpoch(37))
	require.Equal(t, uint64(35), table.validatorTable[1].ExitEpoch(38))
	require.Equal(t, uint64(35), table.validatorTable[1].ExitEpoch(450))
	require.Equal(t, uint64(500), table.validatorTable[1].ExitEpoch(1_000_000))
	// do the same for withdrawable epoch
	require.NoError(t, table.AddWithdrawableEpoch(1, 32, 34))
	require.NoError(t, table.AddWithdrawableEpoch(1, 38, 35))
	require.NoError(t, table.AddWithdrawableEpoch(1, 2000, 500))

	require.Equal(t, uint64(0), table.validatorTable[1].WithdrawableEpoch(31))
	require.Equal(t, uint64(34), table.validatorTable[1].WithdrawableEpoch(32))
	require.Equal(t, uint64(34), table.validatorTable[1].WithdrawableEpoch(37))
	require.Equal(t, uint64(35), table.validatorTable[1].WithdrawableEpoch(38))
	require.Equal(t, uint64(35), table.validatorTable[1].WithdrawableEpoch(450))
	require.Equal(t, uint64(500), table.validatorTable[1].WithdrawableEpoch(1_000_000))
	// now for withdrawal credentials
	require.NoError(t, table.AddWithdrawalCredentials(1, 32, common.HexToHash("0x2")))
	require.NoError(t, table.AddWithdrawalCredentials(1, 38, common.HexToHash("0x3")))
	require.NoError(t, table.AddWithdrawalCredentials(1, 2000, common.HexToHash("0x40")))
	require.Equal(t, common.Hash{}, table.validatorTable[1].WithdrawalCredentials(31))
	require.Equal(t, table.validatorTable[1].WithdrawalCredentials(32), common.HexToHash("0x2"))
	require.Equal(t, table.validatorTable[1].WithdrawalCredentials(37), common.HexToHash("0x2"))
	require.Equal(t, table.validatorTable[1].WithdrawalCredentials(38), common.HexToHash("0x3"))
	require.Equal(t, table.validatorTable[1].WithdrawalCredentials(450), common.HexToHash("0x3"))
	require.Equal(t, table.validatorTable[1].WithdrawalCredentials(1_000_000), common.HexToHash("0x40"))
	// Now lets try to get the validator at a specific epoch
	new := solid.NewValidator()
	table.validatorTable[1].ToValidator(new, 38)
	require.Equal(t, uint64(35), new.WithdrawableEpoch())
	require.Equal(t, uint64(35), new.ExitEpoch())
	require.Equal(t, new.WithdrawalCredentials(), common.HexToHash("0x3"))
	// Lastly serialize and deserialization
	table.ForEach(func(validatorIndex uint64, validator *StaticValidator) bool {
		var b bytes.Buffer
		require.NoError(t, validator.Serialize(&b))
		tmp := &StaticValidator{}
		require.NoError(t, tmp.Deserialize(&b))
		require.Equal(t, validator, tmp)
		return true
	})
}

func TestReadValidatorsTableGap(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	var b bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(solid.NewValidator().View(), 0).Serialize(&b))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, index := range []uint64{0, 2} {
			if err := tx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(index), b.Bytes()); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		table := NewStaticValidatorTable()
		require.NoError(t, ReadValidatorsTable(tx, table))
		require.Len(t, table.validatorTable, 1)
		return nil
	}))
}

func TestLoadedValidatorTableChecks(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	var data bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(solid.NewValidator().View(), 0).Serialize(&data))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, index := range []uint64{0, 2} {
			if err := tx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(index), data.Bytes()); err != nil {
				return err
			}
		}
		return SetStateProcessingProgress(tx, 96)
	}))
	for _, tc := range []struct {
		name            string
		archive, replay bool
		slot, length    uint64
		want            error
	}{
		{"archive covered", true, true, 96, 1, nil},
		{"archive no replay truncated", true, false, 96, 3, ErrValidatorTableTruncated},
		{"archive no replay ahead", true, false, 97, 3, ErrValidatorTableHistoryDisabled},
		{"archive replay behind", true, true, 97, 3, ErrValidatorTableBehind},
		{"archive replay truncated", true, true, 96, 3, ErrValidatorTableTruncated},
		{"no archive behind", false, false, 97, 3, ErrValidatorTableHistoryDisabled},
		{"no archive at genesis", false, false, 0, 3, ErrValidatorTableHistoryDisabled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				table, err := LoadStaticValidatorTable(tx, tc.archive, tc.replay)
				require.NoError(t, err)
				validators, err := table.CopyValidatorsAtSlot(tc.slot, tc.length, 10, false)
				if tc.want != nil {
					require.ErrorIs(t, err, tc.want)
				} else {
					require.NoError(t, err)
					require.Equal(t, int(tc.length), validators.Length())
				}
				return nil
			}))
		})
	}
}

func TestLoadedValidatorTableGapRepairPending(t *testing.T) {
	var data bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(solid.NewValidator().View(), 0).Serialize(&data))
	for _, tc := range []struct {
		name          string
		rows          []uint64
		replay        bool
		moveTable     bool
		length        uint64
		wantTruncated bool
		wantPending   bool
	}{
		{name: "gap", rows: []uint64{0, 2}, replay: true, length: 3, wantTruncated: true, wantPending: true},
		{name: "gap at the first index", rows: []uint64{1, 2}, replay: true, length: 1, wantTruncated: true, wantPending: true},
		{name: "rows below the gap stay readable", rows: []uint64{0, 2}, replay: true, length: 1},
		{name: "gap without replay", rows: []uint64{0, 2}, replay: false, length: 3, wantTruncated: true},
		{name: "missing tail rows", rows: []uint64{0, 1}, replay: true, length: 3, wantTruncated: true, wantPending: true},
		{name: "no rows", replay: true, length: 1, wantTruncated: true, wantPending: true},
		{name: "missing tail rows without replay", rows: []uint64{0, 1}, replay: false, length: 3, wantTruncated: true},
		{name: "gap after replay moves the table", rows: []uint64{0, 2}, replay: true, moveTable: true, length: 3, wantTruncated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
			require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
				for _, index := range tc.rows {
					if err := tx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(index), data.Bytes()); err != nil {
						return err
					}
				}
				return SetStateProcessingProgress(tx, 96)
			}))
			var table *StaticValidatorTable
			require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
				var err error
				table, err = LoadStaticValidatorTable(tx, true, tc.replay)
				return err
			}))
			if tc.moveTable {
				table.SetSlot(96)
			}
			_, err := table.CopyValidatorsAtSlot(96, tc.length, 10, false)
			require.Equal(t, tc.wantTruncated, errors.Is(err, ErrValidatorTableTruncated), "err: %v", err)
			require.Equal(t, tc.wantPending, errors.Is(err, ErrValidatorTableRepairPending), "err: %v", err)
			if !tc.wantTruncated {
				require.NoError(t, err)
			}
		})
	}
}

func TestZeroValueValidatorTableRejectsGap(t *testing.T) {
	db := mdbxtest.NewTestDB(t, dbcfg.ChainDB)
	var data bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(solid.NewValidator().View(), 0).Serialize(&data))
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, index := range []uint64{0, 2} {
			if err := tx.Put(kv.StaticValidators, base_encoding.Encode64ToBytes4(index), data.Bytes()); err != nil {
				return err
			}
		}
		return SetStateProcessingProgress(tx, 96)
	}))
	require.NoError(t, db.View(t.Context(), func(tx kv.Tx) error {
		var table StaticValidatorTable
		require.NoError(t, ReadValidatorsTable(tx, &table))
		require.Equal(t, uint64(96), table.Slot())
		_, err := table.CopyValidatorsAtSlot(96, 3, 10, false)
		require.ErrorIs(t, err, ErrValidatorTableTruncated)
		return nil
	}))
}

func TestFillStaticValidatorsTableContinuesAfterAMissingSegmentWord(t *testing.T) {
	events := NewStateEvents()
	events.AddValidator(0, solid.NewValidator().View())
	snapshots := snapshotsynctest.OpenShortStateSegment(t, kv.StateEvents, 997, func(slot uint64) []byte {
		if slot == 1 {
			return events.CopyBytes()
		}
		return nil
	})
	table := NewStaticValidatorTable()
	records := make(chan *log.Record, 10)
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.ChannelHandler(records)))
	refilled, err := FillStaticValidatorsTableIfNeeded(t.Context(), logger, snapshots, table)
	require.NoError(t, err)
	require.True(t, refilled)
	require.Equal(t, 1, table.Length())
	require.Len(t, records, 1, "one warning for all missing slots")
	requireMissingWordsWarning(t, <-records, 3, 997)
}

func requireMissingWordsWarning(t *testing.T, record *log.Record, slots, first uint64) {
	t.Helper()
	require.Len(t, record.Ctx, 4)
	require.Equal(t, []any{"slots", slots, "first"}, record.Ctx[:3])
	require.ErrorContains(t, record.Ctx[3].(error), fmt.Sprintf("cannot read ID %d at", first))
}

func TestFillStaticValidatorsTableWarnsWhenAMissingWordFailsTheReplay(t *testing.T) {
	lost, later := NewStateEvents(), NewStateEvents()
	lost.AddValidator(0, solid.NewValidator().View())
	later.AddValidator(1, solid.NewValidator().View())
	snapshots := snapshotsynctest.OpenShortStateSegment(t, kv.StateEvents, 999, func(slot uint64) []byte {
		switch slot {
		case 999:
			return lost.CopyBytes()
		case 1500:
			return later.CopyBytes()
		}
		return nil
	})
	records := make(chan *log.Record, 10)
	logger := log.New()
	logger.SetHandler(log.LvlFilterHandler(log.LvlWarn, log.ChannelHandler(records)))
	_, err := FillStaticValidatorsTableIfNeeded(t.Context(), logger, snapshots, NewStaticValidatorTable())
	require.ErrorContains(t, err, "replay validator events at slot 1500")
	require.Len(t, records, 1)
	requireMissingWordsWarning(t, <-records, 1, 999)
}

func TestGetValFnMissingSegmentWordOfABlockRowTable(t *testing.T) {
	const noBlock, canonical, onlySlotData = 1, 2, 3
	tx, err := mdbxtest.NewTestDB(t, dbcfg.ChainDB).BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, beacon_indicies.MarkRootCanonical(tx, canonical, common.Hash{1}))
	require.NoError(t, tx.Put(kv.SlotData, base_encoding.Encode64ToBytes4(onlySlotData), []byte{1}))
	for _, table := range []string{kv.SlotData, kv.Builders} {
		t.Run(table, func(t *testing.T) {
			view := snapshotsynctest.OpenShortStateSegment(t, table, 0, func(uint64) []byte { return nil }).View()
			defer view.Close()
			get := GetValFnTxAndSnapshot(tx, view)
			row, err := get(table, base_encoding.Encode64ToBytes4(noBlock))
			require.NoError(t, err)
			require.Empty(t, row)
			for _, slot := range []uint64{0, canonical} {
				_, err = get(table, base_encoding.Encode64ToBytes4(slot))
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord, slot)
			}
			if table != kv.SlotData {
				_, err = get(table, base_encoding.Encode64ToBytes4(onlySlotData))
				require.ErrorIs(t, err, snapshotsync.ErrMissingWord)
			}
		})
	}
}

type failingSlotDataTx struct {
	kv.Tx
	err error
}

func (tx failingSlotDataTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == kv.SlotData {
		return nil, tx.err
	}
	return tx.Tx.GetOne(table, key)
}

func TestGetValFnMissingSegmentWordReturnsTheSlotDataError(t *testing.T) {
	tx, err := mdbxtest.NewTestDB(t, dbcfg.ChainDB).BeginRo(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	view := snapshotsynctest.OpenShortStateSegment(t, kv.Builders, 0, func(uint64) []byte { return nil }).View()
	defer view.Close()
	readErr := errors.New("read failed")
	_, err = GetValFnTxAndSnapshot(failingSlotDataTx{tx, readErr}, view)(kv.Builders, base_encoding.Encode64ToBytes4(1))
	require.ErrorIs(t, err, readErr)
	require.NotErrorIs(t, err, snapshotsync.ErrMissingWord)
}

func TestGetValFnReadsTheTableAfterAMissingSegmentWord(t *testing.T) {
	frozen, stored := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	view := snapshotsynctest.OpenShortStateSegment(t, kv.BlockRoot, 999, func(uint64) []byte { return frozen }).View()
	defer view.Close()
	tx, err := mdbxtest.NewTestDB(t, dbcfg.ChainDB).BeginRw(t.Context())
	require.NoError(t, err)
	defer tx.Rollback()
	get := GetValFnTxAndSnapshot(tx, view)
	missing := base_encoding.Encode64ToBytes4(999)

	_, err = get(kv.BlockRoot, missing)
	require.ErrorIs(t, err, snapshotsync.ErrMissingWord)

	for _, slot := range []uint64{998, 999} {
		require.NoError(t, tx.Put(kv.BlockRoot, base_encoding.Encode64ToBytes4(slot), stored))
	}
	row, err := get(kv.BlockRoot, missing)
	require.NoError(t, err)
	require.Equal(t, stored, row)
	row, err = get(kv.BlockRoot, base_encoding.Encode64ToBytes4(998))
	require.NoError(t, err)
	require.Equal(t, frozen, row)
}
