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

// A late first file freezes everything below its exclusive end, including the gap
// before it. Keep the chosen start across a restart before the file is published.
type receiptSnapshotReservation struct {
	firstTxNum, frozenEnd uint64
}

func receiptSnapshotReservationKey(table string) []byte { return []byte(table + "snapshotStart") }

func readSnapshotRange(tx kv.Getter, key []byte) (from, to uint64, found bool, err error) {
	v, err := tx.GetOne(kv.TblPruningValsProg, key)
	if err != nil || v == nil {
		return 0, 0, false, err
	}
	from, to, err = decodeRange(v)
	return from, to, true, err
}

func readReceiptSnapshotReservation(tx kv.Tx, table string) (r receiptSnapshotReservation, found bool, err error) {
	r.firstTxNum, r.frozenEnd, found, err = readSnapshotRange(tx, receiptSnapshotReservationKey(table))
	return r, found, err
}

func isReceiptDomain(name kv.Domain) bool { return name == kv.ReceiptDomain || name == kv.RCacheDomain }

func (r receiptSnapshotReservation) save(tx kv.RwTx, table string) error {
	return tx.Put(kv.TblPruningValsProg, receiptSnapshotReservationKey(table), encodeRange(r.firstTxNum, r.frozenEnd))
}

func (w *DomainBufferedWriter) checkSnapshotWrite(tx kv.RwTx) error {
	reservation, _, err := readReceiptSnapshotReservation(tx, w.valsTable)
	if err != nil {
		return err
	}
	first := w.minWriteStep.ToTxNum(w.h.ii.stepSize)
	if end := max(reservation.frozenEnd, w.visibleEnd); first < end {
		return fmt.Errorf("cannot write %s step %d: snapshot already covers txNums below %d", w.name, w.minWriteStep, end)
	}
	return nil
}

// Starting or resetting replay is serialized with publication. Between those
// transitions, replay writes only at or above its checkpoint. An ordinary
// contiguous build can therefore collate without acquiring the MDBX writer.
func (d *Domain) prepareReceiptStep(ctx context.Context, db kv.RwDB, next, step, buildEnd kv.Step) (bool, error) {
	if next != 0 && next != step {
		return false, nil
	}
	var ready bool
	var write *receiptSnapshotReservation
	check := func(tx kv.Tx) error {
		ready, write = false, nil
		progress, target, _, err := ReceiptBackfillProgress(tx, d.Name)
		if err != nil {
			return err
		}
		pending := progress < target
		if next != 0 && !pending {
			ready = true
			return nil
		}
		reservation, found, err := readReceiptSnapshotReservation(tx, d.ValuesTable)
		if err != nil {
			return err
		}
		if next == 0 {
			if found && reservation.firstTxNum != step.ToTxNum(d.stepSize) {
				return nil
			}
			if !found && step != 0 {
				first, err := d.firstReceiptStepInDB(tx)
				if err != nil || first != step {
					return err
				}
				reservation.firstTxNum = step.ToTxNum(d.stepSize)
			}
		}
		end := step + 1
		if pending {
			end = min(buildEnd, kv.Step(progress/d.stepSize))
			if end <= step {
				return nil
			}
		}
		ready = true
		// A late first file freezes its skipped prefix. During replay, reserve
		// only complete steps so an unwind cannot change them during collation.
		if (pending || (next == 0 && step != 0)) && reservation.frozenEnd < end.ToTxNum(d.stepSize) {
			reservation.frozenEnd = end.ToTxNum(d.stepSize)
			write = &reservation
		}
		return nil
	}
	if err := db.View(ctx, check); err != nil || write == nil {
		return ready, err
	}
	err := db.Update(ctx, func(tx kv.RwTx) error {
		if err := check(tx); err != nil || write == nil {
			return err
		}
		return write.save(tx, d.ValuesTable)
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
		return tx.Delete(kv.TblPruningValsProg, receiptSnapshotReservationKey(table))
	}
	return nil
}
