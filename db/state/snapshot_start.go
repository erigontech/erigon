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

func readReceiptSnapshotReservation(tx kv.Tx, table string) (r receiptSnapshotReservation, found bool, err error) {
	v, err := tx.GetOne(kv.TblPruningValsProg, receiptSnapshotReservationKey(table))
	if err != nil || v == nil {
		return r, false, err
	}
	r.firstTxNum, r.frozenEnd, err = decodeRange(v)
	return r, true, err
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

// A late first file is the only ordinary build that can skip earlier steps.
// Recheck under the same MDBX writer lock used to flush receipts, before collation.
func (d *Domain) prepareReceiptStep(ctx context.Context, db kv.RwDB, next, step kv.Step) (bool, error) {
	if next != 0 {
		return step == next, nil
	}
	var ready, needsReservation bool
	check := func(tx kv.Tx) error {
		reservation, found, err := readReceiptSnapshotReservation(tx, d.ValuesTable)
		if err != nil {
			return err
		}
		if found || step == 0 {
			ready = !found || reservation.firstTxNum == step.ToTxNum(d.stepSize)
			needsReservation = false
			return nil
		}
		first, err := d.firstReceiptStepInDB(tx)
		ready = first == step
		needsReservation = ready
		return err
	}
	if err := db.View(ctx, check); err != nil || !needsReservation {
		return ready, err
	}
	err := db.Update(ctx, func(tx kv.RwTx) error {
		if err := check(tx); err != nil || !needsReservation {
			return err
		}
		r := receiptSnapshotReservation{firstTxNum: step.ToTxNum(d.stepSize), frozenEnd: (step + 1).ToTxNum(d.stepSize)}
		return r.save(tx, d.ValuesTable)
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
