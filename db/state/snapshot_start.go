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
	"encoding/binary"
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

func readSnapshotRange(tx kv.Getter, key []byte) (from, to uint64, found bool, err error) {
	v, err := tx.GetOne(kv.TblPruningValsProg, key)
	if err != nil || v == nil {
		return 0, 0, false, err
	}
	from, to, err = decodeRange(v)
	return from, to, true, err
}

func readSnapshotStart(tx kv.Tx, table string) (s snapshotStart, found bool, err error) {
	s.firstTxNum, s.frozenEnd, found, err = readSnapshotRange(tx, snapshotStartKey(table))
	return s, found, err
}

func (s snapshotStart) save(tx kv.RwTx, table string) error {
	return tx.Put(kv.TblPruningValsProg, snapshotStartKey(table), encodeRange(s.firstTxNum, s.frozenEnd))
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

// An unwind can remove a step's last value row while earlier receipts in its history
// are still readable. The first file must cover the oldest step in either table.
func (d *Domain) firstReceiptStepInDB(tx kv.Tx) (kv.Step, error) {
	valueKey, err := kv.LastKey(tx, d.ValuesTable)
	if err != nil {
		return 0, err
	}
	first := kv.NoStepBound
	if valueKey != nil {
		first = valsKeyStep(valueKey)
	}
	historyKey, err := kv.FirstKey(tx, d.History.KeysTable)
	if err != nil || historyKey == nil {
		return first, err
	}
	return min(first, kv.Step(binary.BigEndian.Uint64(historyKey)/d.stepSize)), nil
}

func (d *Domain) checkSnapshotStep(tx kv.Tx, next, step, buildEnd kv.Step) (bool, *snapshotStart, error) {
	if isReceiptDomain(d.Name) {
		return d.checkReceiptSnapshotStep(tx, next, step, buildEnd)
	}
	if next != 0 {
		return step == next, nil, nil
	}
	s, found, err := readSnapshotStart(tx, d.ValuesTable)
	if err != nil {
		return false, nil, err
	}
	if step == 0 {
		if found && (s.firstTxNum == 0 || s.frozenEnd != 0) {
			return s.firstTxNum == 0, nil, nil
		}
		// Starting at zero also pins that choice if the build stops before publication.
		return true, &snapshotStart{}, nil
	}
	if !found || s.firstTxNum != step.ToTxNum(d.stepSize) {
		return false, nil, nil
	}
	end := (step + 1).ToTxNum(d.stepSize)
	if s.frozenEnd >= end {
		return true, nil, nil
	}
	s.frozenEnd = end
	return true, &s, nil
}

// A ready receipt step returns a reservation if the builder still needs to record it in MDBX.
func (d *Domain) checkReceiptSnapshotStep(tx kv.Tx, next, step, buildEnd kv.Step) (bool, *snapshotStart, error) {
	if next != 0 && step != next {
		return false, nil, nil
	}
	s, _, err := readSnapshotStart(tx, d.ValuesTable)
	if err != nil {
		return false, nil, err
	}
	if next == 0 {
		switch {
		case s.frozenEnd != 0:
			if step != kv.Step(s.firstTxNum/d.stepSize) {
				return false, nil, nil
			}
		case step != 0:
			// A backfill may start at zero. A late first file must include the oldest receipt.
			first, readErr := d.firstReceiptStepInDB(tx)
			if readErr != nil || step != first {
				return false, nil, readErr
			}
			s.firstTxNum = step.ToTxNum(d.stepSize)
		}
	}
	reserved := s.frozenEnd >= (step + 1).ToTxNum(d.stepSize)
	if reserved && s.frozenEnd >= buildEnd.ToTxNum(d.stepSize) {
		return true, nil, nil
	}
	through, err := d.receiptBuildEnd(tx, buildEnd)
	if err != nil {
		return false, nil, err
	}
	end := through.ToTxNum(d.stepSize)
	if reserved && s.frozenEnd >= end {
		return true, nil, nil
	}
	if through <= step {
		return false, nil, nil
	}
	s.frozenEnd = end
	return true, &s, nil
}

// An aligned receipt domain with a published prefix holds the shared visible end there until its next step is ready.
// Check the whole step before collation. Fileless and unaligned domains can wait independently.
func (at *AggregatorRoTx) prepareBuildStep(ctx context.Context, db kv.RoDB, step, buildEnd kv.Step) ([]*Domain, error) {
	writer, _ := db.(kv.RwDB)
	writable := writer != nil && !writer.ReadOnly()
	domains := make([]*Domain, 0, len(at.d))
	var needsWrite bool
	check := func(tx kv.Tx, rw kv.RwTx) error {
		domains = domains[:0]
		end := step + 1
		if rw != nil && buildEnd > end {
			var err error
			end, err = at.sharedReceiptBuildEnd(tx, step, buildEnd)
			if err != nil {
				return err
			}
		}
		for id, dt := range at.d {
			if dt == nil || !dt.d.Enabled {
				continue
			}
			d := dt.d
			next := dt.FirstStepNotInFiles()
			if step < next {
				continue
			}
			receipt := isReceiptDomain(d.Name)
			// Aligned state files must cover step zero before they can be published.
			if !receipt && next == 0 && step != 0 && !at.visible.unalignedDomain[id] {
				continue
			}
			ready, reservation, err := d.checkSnapshotStep(tx, next, step, end)
			if err != nil {
				return fmt.Errorf("checking %s snapshot start: %w", d.Name, err)
			}
			if reservation != nil && !writable {
				ready = step == 0 && !receipt
			}
			if !ready {
				if !receipt {
					continue
				}
				at.a.deferredDomainWarnings[id].Do(func() {
					at.a.logger.Warn("[snapshots] domain snapshot deferred", "domain", d.Name,
						"filesEndStep", next, "buildStep", step, "action", "finish backfilling the domain through this step")
				})
				if next != 0 && !at.visible.unalignedDomain[id] {
					return errStepNotReady
				}
				continue
			}
			domains = append(domains, d)
			if reservation != nil && writable {
				if rw == nil {
					needsWrite = true
				} else if err := reservation.save(rw, d.ValuesTable); err != nil {
					return fmt.Errorf("reserving %s snapshot step: %w", d.Name, err)
				}
			}
		}
		return nil
	}
	if err := db.View(ctx, func(tx kv.Tx) error { return check(tx, nil) }); err != nil {
		return nil, err
	}
	// Recheck under the writer lock. Earlier backfill writes are included, and later
	// writers see the reservations at flush. A blocked step reserves nothing.
	if needsWrite {
		if err := writer.Update(ctx, func(tx kv.RwTx) error { return check(tx, tx) }); err != nil {
			return nil, err
		}
	}
	return domains, nil
}

// Reserve only steps the shared build can reach. Otherwise a later backfill
// would skip the unpublished range when it resumes at the reservation.
func (at *AggregatorRoTx) sharedReceiptBuildEnd(tx kv.Tx, step, end kv.Step) (kv.Step, error) {
	for _, id := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
		dt := at.d[id]
		if dt == nil || !dt.d.Enabled || at.visible.unalignedDomain[id] {
			continue
		}
		published := dt.FirstStepNotInFiles()
		if step < published {
			// Recheck this domain when the build reaches its next file.
			end = min(end, published)
			continue
		}
		complete, err := dt.d.receiptBuildEnd(tx, end)
		if err != nil {
			return 0, err
		}
		if published == 0 && complete <= step {
			// A fileless domain can sit out this step. Check again before
			// reserving later steps in case its first file becomes eligible.
			complete = step + 1
		}
		end = min(end, complete)
	}
	return end, nil
}
