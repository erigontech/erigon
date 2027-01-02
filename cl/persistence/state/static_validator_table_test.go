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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
	"github.com/erigontech/erigon/db/seg"
	"github.com/erigontech/erigon/db/snapshotsync"
	"github.com/erigontech/erigon/db/snaptype"
	"github.com/erigontech/erigon/node/ethconfig"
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

// openShortStateSegment opens segments of 1000 slots of the table. The segment of firstLost lost its words from that
// slot on after it was indexed. The segment after it is intact.
func openShortStateSegment(tb testing.TB, table string, firstLost uint64, word func(slot uint64) []byte) *snapshotsync.CaplinStateSnapshots {
	tb.Helper()
	const width = 1000
	from := firstLost - firstLost%width
	dirs, logger := datadir.New(tb.TempDir()), log.New()
	types := snapshotsync.SnapshotTypes{KeyValueGetters: map[string]snapshotsync.KeyValueGetter{
		table: func(slot uint64) ([]byte, []byte, error) { return nil, word(slot), nil },
	}}
	open := func() *snapshotsync.CaplinStateSnapshots {
		s := snapshotsync.NewCaplinStateSnapshots(ethconfig.BlocksFreezing{}, dirs, types, logger)
		tb.Cleanup(s.Close)
		return s
	}
	dump := open()
	require.NoError(tb, dump.DumpCaplinState(tb.Context(), from+2*width, width, 0, dirs, 1, log.LvlDebug, logger))
	dump.Close() // Windows cannot remove an open file
	typeIndex := slices.IndexFunc(snaptype.CaplinStateSnapshotTypes, func(t snaptype.Type) bool { return t.Name() == table })
	file := snaptype.CaplinStateSnapshotTypes[typeIndex].FileInfo(dirs.SnapCaplin, from, from+width).Path
	require.NoError(tb, dir.RemoveFile(file))
	short, err := seg.NewCompressor(tb.Context(), "test", file, dirs.Tmp, seg.DefaultCfg, log.LvlDebug, logger)
	require.NoError(tb, err)
	defer short.Close()
	for slot := from; slot < firstLost; slot++ {
		require.NoError(tb, short.AddUncompressedWord(word(slot)))
	}
	require.NoError(tb, short.Compress())
	snapshots := open()
	require.NoError(tb, snapshots.OpenFolder())
	_, err = snapshots.Get(table, firstLost)
	require.ErrorIs(tb, err, snapshotsync.ErrMissingWord)
	return snapshots
}

func TestFillStaticValidatorsTableContinuesAfterAMissingSegmentWord(t *testing.T) {
	events := NewStateEvents()
	events.AddValidator(0, solid.NewValidator().View())
	snapshots := openShortStateSegment(t, kv.StateEvents, 997, func(slot uint64) []byte {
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

func TestGetValFnReturnsNilForAMissingSegmentWord(t *testing.T) {
	snapshots := openShortStateSegment(t, kv.StateEvents, 997, func(uint64) []byte { return []byte{1} })
	view := snapshots.View()
	defer view.Close()
	getVal := GetValFnTxAndSnapshot(nil, view)
	for slot, want := range map[uint64][]byte{996: {1}, 997: nil} {
		row, err := getVal(kv.StateEvents, base_encoding.Encode64ToBytes4(slot))
		require.NoError(t, err)
		require.Equal(t, want, row)
	}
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
	snapshots := openShortStateSegment(t, kv.StateEvents, 999, func(slot uint64) []byte {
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
