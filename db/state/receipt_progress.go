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
	"math"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/changeset"
)

func isReceiptDomain(name kv.Domain) bool {
	return name == kv.ReceiptDomain || name == kv.RCacheDomain
}

var receiptBackfillKey = [kv.DomainLen][]byte{
	kv.ReceiptDomain: []byte(kv.TblReceiptVals + "backfill"),
	kv.RCacheDomain:  []byte(kv.TblRCacheVals + "backfill"),
}

// ReceiptBackfillProgress returns the saved progress (next) and target, both
// exclusive transaction bounds. Advancing the execution head leaves the checkpoint
// in place. If next falls inside a step, replay can restart at that step's beginning.
func ReceiptBackfillProgress(tx kv.Tx, domain kv.Domain) (next, target uint64, ok bool, err error) {
	return readSnapshotRange(tx, receiptBackfillKey[domain])
}

func saveReceiptBackfillProgress(tx kv.Putter, domain kv.Domain, next, target uint64) error {
	return tx.Put(kv.TblPruningValsProg, receiptBackfillKey[domain], encodeRange(next, target))
}

// ResetReceiptBackfill releases each selected domain's reservation and clears undo
// beyond its contiguous value files. Reset preserves undo for files hidden by a
// lagging domain. Replay may rebuild their receipts in MDBX if the files remain hidden.
func ResetReceiptBackfill(ctx context.Context, tx kv.TemporalRwTx, domains []kv.Domain) error {
	first := make(map[kv.Domain]kv.Step, len(domains))
	for _, domain := range domains {
		if !isReceiptDomain(domain) {
			return fmt.Errorf("cannot reset receipt backfill in %s", domain)
		}
		a := AggTx(tx).a
		d := a.d[domain]
		a.dirtyFilesLock.Lock()
		files := d.visibleValueFiles(math.MaxUint64)
		first[domain] = kv.Step(contiguousEnd(files) / d.stepSize)
		a.dirtyFilesLock.Unlock()
		if err := tx.Delete(kv.TblPruningValsProg, receiptSnapshotReservationKey(d.ValuesTable)); err != nil {
			return err
		}
		if err := saveReceiptBackfillProgress(tx, domain, 0, math.MaxUint64); err != nil {
			return err
		}
	}
	return changeset.ClearDomainDiffs(ctx, tx, first)
}

// beginReceiptBackfill resumes after the last replayed transaction or the frozen
// range, whichever is further ahead. A reserved file may still be under construction.
func (at *AggregatorRoTx) beginReceiptBackfill(tx kv.RwTx, domain kv.Domain, target uint64) (uint64, error) {
	d := at.d[domain]
	reservation, _, err := readReceiptSnapshotReservation(tx, d.d.ValuesTable)
	if err != nil {
		return 0, err
	}
	next, _, _, err := ReceiptBackfillProgress(tx, domain)
	if err != nil {
		return 0, err
	}
	next = max(next, reservation.frozenEnd, d.files.EndTxNum())
	return next, saveReceiptBackfillProgress(tx, domain, next, target)
}

// A pending backfill can publish only whole steps below its next transaction.
// A completed or absent checkpoint leaves the build range unchanged.
func (d *Domain) receiptBuildEnd(tx kv.Tx, end kv.Step) (kv.Step, error) {
	next, target, _, err := ReceiptBackfillProgress(tx, d.Name)
	if err != nil {
		return 0, err
	}
	if next < target {
		end = min(end, kv.Step(next/d.stepSize))
	}
	return end, nil
}

func unwindReceiptBackfill(tx kv.RwTx, domain kv.Domain, end uint64) error {
	next, target, _, err := ReceiptBackfillProgress(tx, domain)
	if err != nil || next <= end {
		return err
	}
	if next >= target {
		target = end
	}
	return saveReceiptBackfillProgress(tx, domain, end, target)
}
