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
	"fmt"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/db/kv"
)

// EffectiveBalanceDiffRequired reports whether ValidatorEffectiveBalance must have a row at the slot: a block slot
// whose epoch or validator count differs from the previous block. With no earlier SlotData row, or an earlier slot
// that SlotData does not cover, the previous block is unknown and the row is not required. slotData returns the
// SlotData row, and false if it does not cover the slot. Call it for an empty row only: it reads back to the
// previous block.
func EffectiveBalanceDiffRequired(cfg *clparams.BeaconChainConfig, slot uint64, slotData func(slot uint64) ([]byte, bool, error)) (bool, error) {
	word, ok, err := slotData(slot)
	if err != nil || !ok || len(word) == 0 {
		return false, err
	}
	validators, err := base_encoding.SlotDataValidatorLength(word)
	if err != nil {
		return false, err
	}
	for prev := slot; prev > 0; {
		prev--
		prevWord, ok, err := slotData(prev)
		if err != nil || !ok {
			return false, err
		}
		if len(prevWord) != 0 {
			prevValidators, err := base_encoding.SlotDataValidatorLength(prevWord)
			if err != nil {
				return false, err
			}
			return prev/cfg.SlotsPerEpoch != slot/cfg.SlotsPerEpoch || prevValidators != validators, nil
		}
	}
	return false, nil
}

// requireEffectiveBalanceRows fails a dump of a ValidatorEffectiveBalance range that has a required row missing.
// SlotData comes from the visible segments first: the DB rows of a frozen range are pruned.
func (s *CaplinStateSnapshots) requireEffectiveBalanceRows(view *CaplinStateView, getter KeyValueGetter) KeyValueGetter {
	cfg, dbSlotData := s.snapshotTypes.beaconCfg, s.snapshotTypes.KeyValueGetters[kv.SlotData]
	if cfg == nil || dbSlotData == nil {
		return getter
	}
	slotData := func(slot uint64) ([]byte, bool, error) {
		if segment, ok := view.VisibleSegment(slot, kv.SlotData); ok {
			word, err := segment.Get(slot)
			return word, true, err
		}
		_, word, err := dbSlotData(slot)
		return word, true, err
	}
	return func(slot uint64) ([]byte, []byte, error) {
		key, value, err := getter(slot)
		if err != nil || len(value) != 0 {
			return key, value, err
		}
		required, err := EffectiveBalanceDiffRequired(cfg, slot, slotData)
		if err != nil {
			return nil, nil, fmt.Errorf("state table %s slot %d: %w", kv.ValidatorEffectiveBalance, slot, err)
		}
		if required {
			return nil, nil, fmt.Errorf("%w: %s slot %d", errIncompleteStateRange, kv.ValidatorEffectiveBalance, slot)
		}
		return key, value, nil
	}
}
