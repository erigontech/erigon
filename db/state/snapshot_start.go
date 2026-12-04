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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"

	"github.com/erigontech/erigon/db/kv"
)

// Reads and pruning treat everything below the file end as frozen. A fileless
// domain tracks its earliest write in firstTxNum. Writers can lower that start
// until the builder reserves its first file. frozenEnd is the exclusive end
// of the reserved range, including receipt files still being built.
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

// ResetSnapshotProgress clears the snapshot start and pruning bookmarks when a table is emptied.
func ResetSnapshotProgress(tx kv.Putter, table string) error {
	if err := InvalidatePruneProgress(tx, table); err != nil {
		return err
	}
	return tx.Delete(kv.TblPruningValsProg, snapshotStartKey(table))
}

func (s snapshotStart) save(tx kv.RwTx, table string) error {
	return tx.Put(kv.TblPruningValsProg, snapshotStartKey(table), encodeRange(s.firstTxNum, s.frozenEnd))
}

func (w *DomainBufferedWriter) recordSnapshotStart(tx kv.RwTx) error {
	s, found, err := readSnapshotStart(tx, w.valsTable)
	if err != nil {
		return err
	}
	first := w.minWriteStep.ToTxNum(w.h.ii.stepSize)
	if end := max(s.frozenEnd, w.visibleEnd); first < end {
		return fmt.Errorf("cannot write %s step %d: snapshot already covers txNums below %d", w.name, w.minWriteStep, end)
	}
	if found && first >= s.firstTxNum {
		return nil
	}
	if !found {
		existing, err := kv.FirstKey(tx, w.valsTable)
		if err != nil {
			return err
		}
		if existing != nil {
			// Older binaries wrote no start record. Their rows may predate this batch.
			legacy, err := legacySnapshotStart(tx, w.name, w.valsTable, w.largeVals)
			if err != nil {
				return err
			}
			first = min(first, legacy.ToTxNum(w.h.ii.stepSize))
		}
	}
	return (snapshotStart{firstTxNum: first}).save(tx, w.valsTable)
}

// Receipt steps are stored in reverse order within each logical key. Receipt
// metadata uses three keys and the receipt cache uses one, so finding the oldest
// step needs a bounded number of seeks even when millions of receipts are in MDBX.
func legacySnapshotStart(tx kv.Tx, name kv.Domain, table string, largeValues bool) (kv.Step, error) {
	if !isReceiptDomain(name) {
		return 0, nil // A late start cannot be proven without scanning these tables.
	}
	if largeValues {
		first, err := kv.FirstKey(tx, table)
		if err != nil || first == nil {
			return kv.NoStepBound, err
		}
		last, err := kv.LastKey(tx, table)
		if err != nil {
			return 0, err
		}
		if len(first) < 8 || len(last) < 8 || !bytes.Equal(first[:len(first)-8], last[:len(last)-8]) {
			return 0, nil // A different key layout cannot certify a nonzero start.
		}
		return kv.Step(^binary.BigEndian.Uint64(last[len(last)-8:])), nil
	}

	c, err := tx.CursorDupSort(table)
	if err != nil {
		return 0, err
	}
	defer c.Close()
	oldest := kv.NoStepBound
	for k, _, err := c.First(); ; k, _, err = c.NextNoDup() {
		if err != nil || k == nil {
			return oldest, err
		}
		v, err := c.LastDup()
		if err != nil {
			return 0, err
		}
		if len(v) < 8 {
			return 0, fmt.Errorf("invalid %s value: missing step", table)
		}
		oldest = min(oldest, kv.Step(^binary.BigEndian.Uint64(v)))
		if oldest == 0 {
			return oldest, nil
		}
	}
}

// A ready domain returns a reservation if the builder still needs to record it in MDBX.
func (d *Domain) checkSnapshotStep(tx kv.Tx, next, step, buildEnd kv.Step) (bool, *snapshotStart, error) {
	receipt := isReceiptDomain(d.Name)
	if next != 0 && (step != next || !receipt) {
		return step == next, nil, nil
	}
	s, found, err := readSnapshotStart(tx, d.ValuesTable)
	if err != nil {
		return false, nil, err
	}
	end := (step + 1).ToTxNum(d.stepSize)
	var ready, reserved bool
	switch {
	case next != 0:
		ready, reserved = true, s.frozenEnd >= end
	case step == 0:
		// An explicit backfill can start at zero until a late start is reserved.
		ready = s.frozenEnd == 0 || s.firstTxNum < d.stepSize
		reserved = found && s.firstTxNum == 0 && (!receipt || s.frozenEnd >= end)
		s.firstTxNum = 0
	default:
		if !found {
			first, err := legacySnapshotStart(tx, d.Name, d.ValuesTable, d.LargeValues)
			if err != nil || first == kv.NoStepBound {
				return false, nil, err
			}
			s.firstTxNum = first.ToTxNum(d.stepSize)
		}
		ready = kv.Step(s.firstTxNum/d.stepSize) == step
		reserved = s.frozenEnd >= end
	}
	if !ready || (reserved && (!receipt || s.frozenEnd >= buildEnd.ToTxNum(d.stepSize))) {
		return ready, nil, nil
	}
	if receipt {
		through, err := d.receiptBuildEnd(tx, buildEnd)
		if err != nil {
			return false, nil, err
		}
		end = through.ToTxNum(d.stepSize)
		if reserved && s.frozenEnd >= end {
			return true, nil, nil
		}
		if through <= step {
			return false, nil, nil
		}
	}
	if step != 0 || receipt {
		s.frozenEnd = end
	}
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
			ready, reservation, err := d.checkSnapshotStep(tx, next, step, end)
			if err != nil {
				return fmt.Errorf("checking %s snapshot start: %w", d.Name, err)
			}
			if reservation != nil && !writable {
				ready = step == 0 && !isReceiptDomain(d.Name)
			}
			if !ready {
				at.a.deferredDomainWarnings[id].Do(func() {
					at.a.logger.Warn("[snapshots] domain snapshot deferred", "domain", d.Name,
						"filesEndStep", next, "buildStep", step, "action", "finish backfilling the domain through this step")
				})
				if next != 0 && isReceiptDomain(d.Name) && !at.visible.unalignedDomain[id] {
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
