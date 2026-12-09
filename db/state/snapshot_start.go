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

package state

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/db/kv"
)

// With no files, firstTxNum selects the first step to publish. Receipt builders
// choose it from MDBX. Other domains track their earliest write until the first
// step is reserved. frozenEnd is the exclusive end protected from further writes.
type snapshotStart struct {
	firstTxNum, frozenEnd uint64
}

func snapshotStartKey(table string) []byte { return []byte(table + "snapshotStart") }

func readSnapshotStart(tx kv.Tx, table string) (r snapshotStart, found bool, err error) {
	v, err := tx.GetOne(kv.TblPruningValsProg, snapshotStartKey(table))
	if err != nil || v == nil {
		return r, false, err
	}
	r.firstTxNum, r.frozenEnd, err = decodeRange(v)
	return r, true, err
}

func isReceiptDomain(name kv.Domain) bool { return name == kv.ReceiptDomain || name == kv.RCacheDomain }

func (r snapshotStart) save(tx kv.RwTx, table string) error {
	return tx.Put(kv.TblPruningValsProg, snapshotStartKey(table), encodeRange(r.firstTxNum, r.frozenEnd))
}

func (w *DomainBufferedWriter) checkSnapshotWrite(tx kv.RwTx) error {
	s, found, err := readSnapshotStart(tx, w.valsTable)
	if err != nil {
		return err
	}
	first := w.minWriteStep.ToTxNum(w.h.ii.stepSize)
	if end := max(s.frozenEnd, w.visibleEnd); first < end {
		return fmt.Errorf("cannot write %s step %d: snapshot already covers txNums below %d", w.name, w.minWriteStep, end)
	}
	if isReceiptDomain(w.name) || (found && first >= s.firstTxNum) {
		return nil
	}
	if !found {
		// A non-receipt domain with existing rows and no recorded start keeps its genesis start.
		key, err := kv.FirstKey(tx, w.valsTable)
		if err != nil {
			return err
		}
		if key != nil {
			first = 0
		}
	}
	return (snapshotStart{firstTxNum: first}).save(tx, w.valsTable)
}

// Only the first file can skip earlier writes. Recheck the selected step in the
// same MDBX writer transaction that records the reservation before collation.
func (d *Domain) prepareSnapshotStep(ctx context.Context, db kv.RwDB, next, step kv.Step, unaligned bool) (bool, error) {
	if next != 0 {
		return step == next, nil
	}
	receipts := isReceiptDomain(d.Name)
	if step != 0 && !receipts && !unaligned {
		return false, nil
	}
	check := func(tx kv.Tx) (bool, *snapshotStart, error) {
		s, found, err := readSnapshotStart(tx, d.ValuesTable)
		if err != nil {
			return false, nil, err
		}
		if step == 0 {
			if s.frozenEnd != 0 {
				return s.firstTxNum == 0, nil, nil
			}
			if !receipts && unaligned && (!found || s.firstTxNum != 0) {
				// Pin the decision to start at genesis across an interrupted rebuild.
				return true, &snapshotStart{}, nil
			}
			return true, nil, nil
		}
		start := step.ToTxNum(d.stepSize)
		if !found && receipts {
			first, err := d.firstReceiptStepInDB(tx)
			if err != nil || first != step {
				return false, nil, err
			}
			s.firstTxNum = start
		} else if !found || s.firstTxNum != start {
			return false, nil, nil
		}
		if s.frozenEnd > start {
			return true, nil, nil
		}
		s.frozenEnd = (step + 1).ToTxNum(d.stepSize)
		return true, &s, nil
	}
	var ready bool
	var reserve *snapshotStart
	err := db.View(ctx, func(tx kv.Tx) (err error) {
		ready, reserve, err = check(tx)
		return err
	})
	if err != nil || reserve == nil {
		return ready, err
	}
	err = db.Update(ctx, func(tx kv.RwTx) (err error) {
		ready, reserve, err = check(tx)
		if err != nil || reserve == nil {
			return err
		}
		return reserve.save(tx, d.ValuesTable)
	})
	return ready, err
}

// ResetSnapshotProgress clears the pruning bookmark for an emptied table and
// releases a late first receipt file so an offline rebuild can start earlier.
func ResetSnapshotProgress(tx kv.Putter, table string) error {
	if err := InvalidatePruneProgress(tx, table); err != nil {
		return err
	}
	if table == kv.TblReceiptVals || table == kv.TblRCacheVals {
		return tx.Delete(kv.TblPruningValsProg, snapshotStartKey(table))
	}
	return nil
}
