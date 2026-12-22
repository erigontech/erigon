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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/cbor"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/mdbx/mdbxtest"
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
				validators, err := table.CopyValidatorsAtSlot(tc.slot, tc.length, 10, clparams.Phase0Version)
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
			_, err := table.CopyValidatorsAtSlot(96, tc.length, 10, clparams.Phase0Version)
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
		_, err := table.CopyValidatorsAtSlot(96, 3, 10, clparams.Phase0Version)
		require.ErrorIs(t, err, ErrValidatorTableTruncated)
		return nil
	}))
}

func TestCopyValidatorsAtSlotIzar(t *testing.T) {
	v := solid.NewValidatorPQ()
	v.SetVersion(1)
	v.SetPublicKey(common.Bytes48{8: 0x11, 47: 0x22})
	v.SetVrfRoot(common.Bytes40{0x33})
	v.SetExecutionAddress(common.Address{0x44})
	v.SetMaxEffectiveBalance(64_000_000_000)
	v.SetSlashed(true)
	v.SetActivationEligibilityEpoch(1)
	v.SetActivationEpoch(2)
	v.SetExitEpoch(3)
	v.SetWithdrawableEpoch(4)

	var data bytes.Buffer
	require.NoError(t, NewStaticValidatorFromValidator(v.View(), 0).Serialize(&data))
	stored := &StaticValidator{}
	require.NoError(t, stored.Deserialize(&data))
	table := NewStaticValidatorTable()
	table.validatorTable = append(table.validatorTable, stored)

	validators, err := table.CopyValidatorsAtSlot(0, 1, 10, clparams.IzarVersion)
	require.NoError(t, err)
	require.Equal(t, v, validators.Get(0).Clone())
	_, err = validators.HashSSZProgressive()
	require.NoError(t, err)

	bls, err := table.CopyValidatorsAtSlot(0, 1, 10, clparams.HezeVersion)
	require.NoError(t, err)
	require.Len(t, bls.Get(0).Clone(), solid.ValidatorSize)
}

func TestCopyValidatorsAtSlotClearsIzarFieldsOfBLSRows(t *testing.T) {
	izar := solid.NewValidatorPQ()
	izar.SetVersion(1)
	izar.SetPublicKey(common.Bytes48{8: 0x11})
	izar.SetVrfRoot(common.Bytes40{0x33})
	izar.SetExecutionAddress(common.Address{0x44})
	izar.SetMaxEffectiveBalance(64_000_000_000)
	bls := solid.NewValidatorFromParameters(common.Bytes48{1}, common.Hash{2}, 32_000_000_000, false, 1, 2, 3, 4)

	table := NewStaticValidatorTable()
	require.NoError(t, table.AddValidator(izar.View(), 0, 0))
	require.NoError(t, table.AddValidator(bls.View(), 1, 0))
	require.Nil(t, table.validatorTable[1].izar)

	validators, err := table.CopyValidatorsAtSlot(0, 2, 10, clparams.IzarVersion)
	require.NoError(t, err)
	got := validators.Get(1)
	require.Zero(t, got.MaxEffectiveBalance())
	require.Equal(t, common.Address{}, got.ExecutionAddress())
	require.Equal(t, common.Bytes40{}, got.VrfRoot())
	require.Zero(t, got.Version())
}

func TestStaticValidatorIzarMaxEffectiveBalanceHistory(t *testing.T) {
	v := solid.NewValidatorPQ()
	v.SetPublicKey(common.Bytes48{8: 0x11})
	v.SetMaxEffectiveBalance(64_000_000_000)

	table := NewStaticValidatorTable()
	require.NoError(t, table.AddValidator(v.View(), 0, 0))
	require.NoError(t, table.AddMaxEffectiveBalance(0, 10, 128_000_000_000))

	table.SetSlot(10)
	maxEffectiveBalanceAt := func(table *StaticValidatorTable, slot uint64) uint64 {
		validators, err := table.CopyValidatorsAtSlot(slot, 1, 10, clparams.IzarVersion)
		require.NoError(t, err)
		return validators.Get(0).MaxEffectiveBalance()
	}
	require.Equal(t, uint64(64_000_000_000), maxEffectiveBalanceAt(table, 9))
	require.Equal(t, uint64(128_000_000_000), maxEffectiveBalanceAt(table, 10))

	var data bytes.Buffer
	require.NoError(t, table.validatorTable[0].Serialize(&data))
	stored := &StaticValidator{}
	require.NoError(t, stored.Deserialize(&data))
	require.Equal(t, uint64(64_000_000_000), stored.MaxEffectiveBalance(9))
	require.Equal(t, uint64(128_000_000_000), stored.MaxEffectiveBalance(10))

	stored.Reset(9)
	require.Equal(t, uint64(64_000_000_000), stored.MaxEffectiveBalance(10))
}

func TestStaticValidatorReadsBLSRowsWithoutIzarFields(t *testing.T) {
	v := solid.NewValidatorFromParameters(common.Bytes48{1}, common.Hash{2}, 32_000_000_000, false, 1, 2, 3, 4)
	validator := NewStaticValidatorFromValidator(v.View(), 7)
	require.Nil(t, validator.izar)

	type oldRow struct {
		PublicKeys            []staticValidatorField[common.Bytes48]
		WithdrawalCredentials []staticValidatorField[common.Hash]
		Slashed               []staticValidatorField[bool]
		ActivationEligibility []staticValidatorField[uint64]
		ActivationEpoch       []staticValidatorField[uint64]
		ExitEpoch             []staticValidatorField[uint64]
		WithdrawableEpoch     []staticValidatorField[uint64]
	}
	var old bytes.Buffer
	require.NoError(t, cbor.Marshal(&old, oldRow{
		PublicKeys:            []staticValidatorField[common.Bytes48]{{7, common.Bytes48{1}}},
		WithdrawalCredentials: []staticValidatorField[common.Hash]{{7, common.Hash{2}}},
		Slashed:               []staticValidatorField[bool]{{7, false}},
		ActivationEligibility: []staticValidatorField[uint64]{{7, 1}},
		ActivationEpoch:       []staticValidatorField[uint64]{{7, 2}},
		ExitEpoch:             []staticValidatorField[uint64]{{7, 3}},
		WithdrawableEpoch:     []staticValidatorField[uint64]{{7, 4}},
	}))

	decoded := &StaticValidator{}
	require.NoError(t, decoded.Deserialize(bytes.NewReader(old.Bytes())))
	require.Equal(t, validator, decoded)
}
