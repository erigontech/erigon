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
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/persistence/base_encoding"
	"github.com/erigontech/erigon/db/kv"
)

// PQRegistrationsReplay replays the rows of the PQRegistrations table in slot order. It checks that every row names
// the row before it as its previous row, and that every diff row applies to the lists left by the rows before it.
// Diff rows are applied only after a full row has been seen, so a replay that starts in the middle of an interval
// checks the links but not the diffs up to the next full row; Prime avoids that.
type PQRegistrationsReplay struct {
	forkSlot uint64
	// lastRow is the slot of the last row added, or base_encoding.PQRegistrationsNoPreviousRow before the first.
	lastRow uint64
	// validators and builders are the encoded entries after lastRow, nil until a full row is added.
	validators, builders         []byte
	validatorLimit, builderLimit uint64
}

func NewPQRegistrationsReplay(cfg *clparams.BeaconChainConfig) *PQRegistrationsReplay {
	return &PQRegistrationsReplay{
		forkSlot:       forkSlot(cfg, cfg.HezeForkEpoch),
		lastRow:        base_encoding.PQRegistrationsNoPreviousRow,
		validatorLimit: cfg.ValidatorRegistryLimit,
		builderLimit:   cfg.BuilderRegistryLimit,
	}
}

// Add checks the non-empty row at the slot against the rows added before it. The row must already pass
// CheckPQRegistrationsRow.
func (r *PQRegistrationsReplay) Add(slot uint64, row []byte) error {
	kind, previous, _, err := base_encoding.ParsePQRegistrationsRow(row)
	if err != nil {
		return fmt.Errorf("row at slot %d: %w", slot, err)
	}
	switch {
	case r.lastRow != base_encoding.PQRegistrationsNoPreviousRow:
		if previous != r.lastRow {
			return fmt.Errorf("row at slot %d names slot %d as its previous row, the row before it is at slot %d", slot, previous, r.lastRow)
		}
	case slot == r.forkSlot && previous != base_encoding.PQRegistrationsNoPreviousRow:
		return fmt.Errorf("row at the fork slot %d names slot %d as its previous row", slot, previous)
	}
	if kind == base_encoding.PQRegistrationsRowFull {
		err = r.setFull(slot, row)
		if err != nil {
			return err
		}
	} else if r.validators != nil {
		diff := base_encoding.PQRegistrationsDiff{Slot: slot, Payload: row}
		if r.validators, r.builders, err = base_encoding.ApplyPQRegistrationsDiffRow(r.validators, r.builders, diff, int(r.validatorLimit), int(r.builderLimit)); err != nil {
			return err
		}
	}
	r.lastRow = slot
	return nil
}

func (r *PQRegistrationsReplay) setFull(slot uint64, row []byte) error {
	lists, err := base_encoding.DecompressPQRegistrationsRow(row)
	if err != nil {
		return fmt.Errorf("full row at slot %d: %w", slot, err)
	}
	validators, builders, err := base_encoding.SplitPQRegistrations(lists, r.validatorLimit, r.builderLimit)
	if err != nil {
		return fmt.Errorf("full row at slot %d: %w", slot, err)
	}
	r.validators, r.builders = bytes.Clone(validators), bytes.Clone(builders)
	return nil
}

// Prime adds the rows of the interval that precedes the slot, from its full row, so that a replay that continues at
// the slot has the lists and the last row slot of a replay from the start. An interval without its full row, or a row
// that does not replay, wraps errIncompleteStateRange. Errors of rowAt are returned as they are.
func (r *PQRegistrationsReplay) Prime(rowAt func(slot uint64) ([]byte, error), from uint64) error {
	if from <= r.forkSlot {
		return nil
	}
	last := from - 1
	first := max(r.forkSlot, last-last%clparams.SlotsPerDump)
	var slots []uint64
	var rows [][]byte
	for slot := last; ; slot-- {
		row, err := rowAt(slot)
		if err != nil {
			return err
		}
		if len(row) != 0 {
			slots, rows = append(slots, slot), append(rows, row)
			if row[0] == base_encoding.PQRegistrationsRowFull {
				for i := range slices.Backward(rows) {
					if err := r.Add(slots[i], rows[i]); err != nil {
						return fmt.Errorf("%w: %s: replay the rows before slot %d: %w", errIncompleteStateRange, kv.PQRegistrations, from, err)
					}
				}
				return nil
			}
		}
		if slot == first {
			return fmt.Errorf("%w: %s: no full row at slot %d before slot %d", errIncompleteStateRange, kv.PQRegistrations, first, from)
		}
	}
}

// replayPQRegistrationsRows replays the rows of the range that ends before the slot to. After its last slot it also
// checks that the first row from to up to the next dump slot names the last row of the range.
func replayPQRegistrationsRows(replay *PQRegistrationsReplay, getter, lookAhead KeyValueGetter, to uint64) KeyValueGetter {
	return func(slot uint64) ([]byte, []byte, error) {
		key, value, err := getter(slot)
		if err != nil {
			return key, value, err
		}
		if len(value) != 0 {
			if err := replay.Add(slot, value); err != nil {
				return nil, nil, fmt.Errorf("%w: %s: %w", errIncompleteStateRange, kv.PQRegistrations, err)
			}
		}
		if slot == to-1 {
			if err := replay.checkNextRowLink(lookAhead, to); err != nil {
				return nil, nil, err
			}
		}
		return key, value, nil
	}
}

func (r *PQRegistrationsReplay) checkNextRowLink(getter KeyValueGetter, to uint64) error {
	for slot, last := to, to-1; slot <= last-last%clparams.SlotsPerDump+clparams.SlotsPerDump; slot++ {
		_, row, err := getter(slot)
		if errors.Is(err, errMissingPQRegistrationsRow) {
			continue
		}
		if err != nil {
			return err
		}
		if len(row) == 0 {
			continue
		}
		_, previous, _, _ := base_encoding.ParsePQRegistrationsRow(row)
		if previous != r.lastRow {
			return fmt.Errorf("%w: %s: row at slot %d names slot %d as its previous row, the last row before slot %d is at slot %d", errIncompleteStateRange, kv.PQRegistrations, slot, previous, to, r.lastRow)
		}
		return nil
	}
	return nil
}
