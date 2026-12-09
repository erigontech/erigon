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

// ResetReceiptBackfill marks the selected domains for replay and clears undo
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

type receiptAlignment uint8

const (
	receiptsAligned receiptAlignment = iota
	receiptsPending
	receiptsCatchingUp
)

func readReceiptAlignment(ctx context.Context, db kv.RoDB) ([kv.DomainLen]receiptAlignment, error) {
	var alignment [kv.DomainLen]receiptAlignment
	if db == nil {
		return alignment, nil
	}
	err := db.View(ctx, func(tx kv.Tx) error {
		for _, id := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
			next, target, found, err := ReceiptBackfillProgress(tx, id)
			if err != nil {
				return err
			}
			if next < target {
				alignment[id] = receiptsPending
			} else if found {
				alignment[id] = receiptsCatchingUp
			}
		}
		return nil
	})
	return alignment, err
}

// RefreshReceiptAlignment keeps a domain out of the shared file ceiling until
// replay and publication have both caught up.
func (a *Aggregator) RefreshReceiptAlignment(ctx context.Context, db kv.RoDB) error {
	alignment, err := readReceiptAlignment(ctx, db)
	if err != nil {
		return err
	}
	a.dirtyFilesLock.Lock()
	defer a.dirtyFilesLock.Unlock()
	a.receiptAlignment = alignment
	a.recalcVisibleFiles(nil)
	return nil
}

// UpdateReceiptBackfill runs the initial checkpoint or reset between snapshot
// builds. Acquire the build gate before opening the writer so a running builder
// can finish even if it needs an MDBX reservation.
func (a *Aggregator) UpdateReceiptBackfill(ctx context.Context, db kv.TemporalRwDB, update func(kv.TemporalRwTx) error) error {
	if err := a.receiptBuildGate.Acquire(ctx, 1); err != nil {
		return err
	}
	defer a.receiptBuildGate.Release(1)
	if err := db.UpdateTemporal(ctx, update); err != nil {
		return err
	}
	return a.RefreshReceiptAlignment(context.WithoutCancel(ctx), db)
}
