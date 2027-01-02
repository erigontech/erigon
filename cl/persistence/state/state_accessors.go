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
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/cl/persistence/beacon_indicies"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/snapshotsync"
)

type GetValFn func(table string, key []byte) ([]byte, error)

// blockRowTables have rows only at slots with a block, except for the rows of the genesis state. The reader accepts a
// slot without a row in them.
var blockRowTables = map[string]struct{}{
	kv.SlotData:                   {},
	kv.ValidatorEffectiveBalance:  {},
	kv.InactivityScores:           {},
	kv.ValidatorSlashings:         {},
	kv.Eth1DataVotes:              {},
	kv.PendingDeposits:            {},
	kv.PendingConsolidations:      {},
	kv.PendingPartialWithdrawals:  {},
	kv.Builders:                   {},
	kv.BuilderPendingWithdrawals:  {},
	kv.PayloadExpectedWithdrawals: {},
}

// GetValFnTxAndSnapshot reads the state segments first. If a segment does not have the word, it returns the row of the
// table. When the table does not have the row either, it returns nil for a block row table at a slot without a block
// after the genesis slot, and ErrMissingWord in all other cases. A failed read of the table, of the SlotData row or of
// the canonical root returns its own error instead. The state prune deletes the rows of a range that segments cover
// without reading each word, so the row is there only until the prune reaches it.
func GetValFnTxAndSnapshot(tx kv.Tx, snapshotRoTx *snapshotsync.CaplinStateView) GetValFn {
	var get GetValFn
	get = func(table string, key []byte) ([]byte, error) {
		if snapshotRoTx != nil {
			slot := uint64(binary.BigEndian.Uint32(key))
			segment, ok := snapshotRoTx.VisibleSegment(slot, table)
			if ok {
				row, err := segment.Get(slot)
				if !errors.Is(err, snapshotsync.ErrMissingWord) {
					return row, err
				}
				if row, txErr := tx.GetOne(table, key); txErr != nil || len(row) != 0 {
					return row, txErr
				}
				if _, ok := blockRowTables[table]; !ok || slot == 0 {
					return nil, err
				}
				if table != kv.SlotData { // every block has a SlotData row
					slotData, slotDataErr := get(kv.SlotData, key)
					if slotDataErr != nil {
						return nil, slotDataErr
					}
					if len(slotData) != 0 {
						return nil, err
					}
				}
				root, rootErr := beacon_indicies.ReadCanonicalBlockRoot(tx, slot)
				if rootErr != nil {
					return nil, rootErr
				}
				if root != (common.Hash{}) {
					return nil, err
				}
				return nil, nil
			}
		}
		return tx.GetOne(table, key)
	}
	return get
}

func GetStateProcessingProgress(tx kv.Tx) (uint64, error) {
	progressByytes, err := tx.GetOne(kv.StatesProcessingProgress, kv.StatesProcessingKey)
	if err != nil {
		return 0, err
	}
	if len(progressByytes) == 0 {
		return 0, nil
	}
	return base_encoding.Decode64FromBytes4(progressByytes), nil
}

func SetStateProcessingProgress(tx kv.RwTx, progress uint64) error {
	return tx.Put(kv.StatesProcessingProgress, kv.StatesProcessingKey, base_encoding.Encode64ToBytes4(progress))
}

func ReadStatePruneProgress(tx kv.Tx, table string) (uint64, error) {
	v, err := tx.GetOne(kv.StatesPruneProgress, []byte(table))
	if err != nil {
		return 0, err
	}
	if len(v) == 0 {
		return 0, nil
	}
	return base_encoding.Decode64FromBytes4(v), nil
}

func SetStatePruneProgress(tx kv.RwTx, table string, slot uint64) error {
	return tx.Put(kv.StatesPruneProgress, []byte(table), base_encoding.Encode64ToBytes4(slot))
}

func ReadSlotData(getFn GetValFn, slot uint64) (*SlotData, error) {
	v, err := getFn(kv.SlotData, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, nil
	}
	if err := ValidateSlotDataWord(v); err != nil {
		return nil, err
	}
	sd := &SlotData{}
	err = sd.decode(clparams.StateVersion(v[0]), v[9:])
	return sd, err
}

// ReadEpochData reads the epoch row stored at slot; callers pass an epoch-start slot.
// ProposerLookahead is nil for a pre-upgrade row; see IsPreUpgradeEpochBoundary.
func ReadEpochData(getFn GetValFn, slot uint64, beaconConfig *clparams.BeaconChainConfig) (*EpochData, error) {
	ed := &EpochData{
		BeaconConfig: beaconConfig,
		Version:      beaconConfig.GetCurrentStateVersion(slot / beaconConfig.SlotsPerEpoch),
	}
	v, err := getFn(kv.EpochData, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, nil
	}
	if IsPreUpgradeEpochBoundary(beaconConfig, slot) && ValidateEpochDataWord(v, clparams.ElectraVersion, beaconConfig) == nil {
		ed.Version = clparams.ElectraVersion
	}
	buf := bytes.NewBuffer(v)

	err = ed.Deserialize(buf)
	return ed, err
}

// ReadCheckpoints reads the checkpoints from the database, Current, Previous and Finalized
func ReadCheckpoints(getFn GetValFn, slot uint64, beaconConfig *clparams.BeaconChainConfig) (current solid.Checkpoint, previous solid.Checkpoint, finalized solid.Checkpoint, ok bool, err error) {
	ed, err := ReadEpochData(getFn, slot, beaconConfig)
	if err != nil {
		return solid.Checkpoint{}, solid.Checkpoint{}, solid.Checkpoint{}, false, err
	}
	if ed == nil {
		return solid.Checkpoint{}, solid.Checkpoint{}, solid.Checkpoint{}, false, nil
	}
	return ed.CurrentJustifiedCheckpoint, ed.PreviousJustifiedCheckpoint, ed.FinalizedCheckpoint, true, nil
}

// ReadNextSyncCommittee returns nil if the slot has no row.
func ReadNextSyncCommittee(getFn GetValFn, slot uint64) (committee *solid.SyncCommittee, err error) {
	v, err := getFn(kv.NextSyncCommittee, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, nil
	}
	committee = solid.NewSyncCommitteeWithSize(len(v)/48 - 1)
	if err := committee.DecodeSSZ(v, 0); err != nil {
		return nil, err
	}
	return
}

// ReadCurrentSyncCommittee returns nil if the slot has no row.
func ReadCurrentSyncCommittee(getFn GetValFn, slot uint64) (committee *solid.SyncCommittee, err error) {
	v, err := getFn(kv.CurrentSyncCommittee, base_encoding.Encode64ToBytes4(slot))
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, nil
	}
	committee = solid.NewSyncCommitteeWithSize(len(v)/48 - 1)
	if err := committee.DecodeSSZ(v, 0); err != nil {
		return nil, err
	}
	return
}

func ReadValidatorsTable(tx kv.Tx, out *StaticValidatorTable) error {
	cursor, err := tx.Cursor(kv.StaticValidators)
	if err != nil {
		return err
	}
	defer cursor.Close()

	var buf bytes.Buffer
	k, v, err := cursor.First()
	for ; err == nil && k != nil; k, v, err = cursor.Next() {
		if len(k) != 4 {
			return fmt.Errorf("%w at index %d", ErrValidatorTableTruncated, len(out.validatorTable))
		}
		if base_encoding.Decode64FromBytes4(k) != uint64(len(out.validatorTable)) {
			break
		}
		staticValidator := &StaticValidator{}
		buf.Reset()
		if _, err := buf.Write(v); err != nil {
			return err
		}
		if err := staticValidator.Deserialize(&buf); err != nil {
			return err
		}
		out.validatorTable = append(out.validatorTable, staticValidator)
	}
	if err != nil {
		return err
	}
	slot, err := GetStateProcessingProgress(tx)
	if err != nil {
		return err
	}
	out.slot = slot
	out.repairPending = true
	return err
}

func ReadActiveIndicies(getFn GetValFn, slot uint64) ([]uint64, error) {
	key := base_encoding.Encode64ToBytes4(slot)
	v, err := getFn(kv.ActiveValidatorIndicies, key)
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, nil
	}
	buf := bytes.NewBuffer(v)
	return base_encoding.ReadRabbits(nil, buf)
}

func LoadStaticValidatorTable(tx kv.Tx, archiveStates, replayEnabled bool) (*StaticValidatorTable, error) {
	table := NewStaticValidatorTable()
	table.archiveStatesDisabled = !archiveStates
	table.SetReplayEnabled(replayEnabled)
	if archiveStates {
		if err := ReadValidatorsTable(tx, table); err != nil {
			return nil, err
		}
	}
	return table, nil
}
