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
	"math"

	"github.com/erigontech/erigon/db/kv"
)

func isReceiptDomain(name kv.Domain) bool {
	return name == kv.ReceiptDomain || name == kv.RCacheDomain
}

var (
	receiptBackfillKey = [kv.DomainLen][]byte{
		kv.ReceiptDomain: []byte(kv.TblReceiptVals + "backfill"),
		kv.RCacheDomain:  []byte(kv.TblRCacheVals + "backfill"),
	}
	receiptExecutionKey = [kv.DomainLen][]byte{
		kv.ReceiptDomain: []byte(kv.TblReceiptVals + "receiptExecution"),
		kv.RCacheDomain:  []byte(kv.TblRCacheVals + "receiptExecution"),
	}
)

// ReceiptBackfillProgress returns the next transaction to replay and the exclusive
// target. A paused replay remains authoritative even if live execution is far ahead.
func ReceiptBackfillProgress(tx kv.Tx, domain kv.Domain) (next, target uint64, ok bool, err error) {
	return readSnapshotRange(tx, receiptBackfillKey[domain])
}

func saveReceiptBackfillProgress(tx kv.Putter, domain kv.Domain, next, target uint64) error {
	return tx.Put(kv.TblPruningValsProg, receiptBackfillKey[domain], encodeRange(next, target))
}

// ResetReceiptBackfill keeps the cleared tables writable until replay establishes a target.
func ResetReceiptBackfill(tx kv.Putter, domain kv.Domain) error {
	if err := tx.Delete(kv.TblPruningValsProg, receiptExecutionKey[domain]); err != nil {
		return err
	}
	return saveReceiptBackfillProgress(tx, domain, 0, math.MaxUint64)
}

// Replay resumes after both the verified prefix and any reserved file.
// A reserved file may still be under construction.
func (at *AggregatorRoTx) receiptBackfillStart(tx kv.Tx, domain kv.Domain) (start, target uint64, err error) {
	next, target, _, err := ReceiptBackfillProgress(tx, domain)
	if err != nil {
		return 0, 0, err
	}
	d := at.d[domain]
	s, _, err := readSnapshotStart(tx, d.d.ValuesTable)
	return max(next, s.frozenEnd, d.files.EndTxNum()), target, err
}

func (at *AggregatorRoTx) beginReceiptBackfill(tx kv.RwTx, domain kv.Domain, target uint64) (uint64, error) {
	next, _, err := at.receiptBackfillStart(tx, domain)
	if err != nil {
		return 0, err
	}
	return next, saveReceiptBackfillProgress(tx, domain, next, target)
}

// ReceiptReplayRange joins the verified prefix to live coverage and finishes any
// saved replay target. Without live coverage, replay runs through the execution tip.
func ReceiptReplayRange(tx kv.TemporalTx, domain kv.Domain, executionEnd uint64) (from, end uint64, err error) {
	from, target, err := AggTx(tx).receiptBackfillStart(tx, domain)
	if err != nil {
		return 0, 0, err
	}
	if target == math.MaxUint64 {
		return 0, 0, nil // An explicit reset reserves the history for the backfill command.
	}
	liveStart, liveEnd, recorded, err := readSnapshotRange(tx, receiptExecutionKey[domain])
	if err != nil {
		return 0, 0, err
	}
	end = executionEnd
	if recorded && liveEnd >= executionEnd {
		end = min(max(liveStart, target), executionEnd)
	}
	if from >= end {
		return 0, 0, nil
	}
	return from, end, nil
}

// RecordReceiptExecution joins consecutive execution batches, including batches
// with no receipts. A batch that starts above a gap certifies only its own range.
func RecordReceiptExecution(tx kv.GetPut, domain kv.Domain, from, end uint64) error {
	if from >= end {
		return nil
	}
	key := receiptExecutionKey[domain]
	lo, hi, found, err := readSnapshotRange(tx, key)
	if err != nil {
		return err
	}
	if found && lo <= from && from <= hi {
		from = lo
		if end == hi {
			return nil
		}
	}
	return tx.Put(kv.TblPruningValsProg, key, encodeRange(from, end))
}

func (d *Domain) receiptStepComplete(tx kv.Tx, step kv.Step) (bool, error) {
	first, last := step.ToTxNum(d.stepSize), step.LastTxNum(d.stepSize)
	next, target, found, err := ReceiptBackfillProgress(tx, d.Name)
	if err != nil {
		return false, err
	}
	if found {
		if next > last {
			return true, nil
		}
		if next < target {
			return false, nil
		}
		// The last replay batch can end in the middle of a step. Live
		// execution must cover the rest, including any gap before this step.
		first = next
	}
	// Legacy receipt history can contain gaps between backfill and live execution.
	// Keep the step writable until a producer has recorded coverage through its end.
	from, end, recorded, err := readSnapshotRange(tx, receiptExecutionKey[d.Name])
	return recorded && from <= first && last < end, err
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

// UnwindReceiptExecution truncates the live producer's range in the same
// overlay as execution progress, before any replacement blocks extend it.
func UnwindReceiptExecution(tx kv.GetPut, end uint64) error {
	for _, domain := range []kv.Domain{kv.ReceiptDomain, kv.RCacheDomain} {
		key := receiptExecutionKey[domain]
		from, to, _, err := readSnapshotRange(tx, key)
		if err != nil {
			return err
		}
		if end < to {
			if err := tx.Put(kv.TblPruningValsProg, key, encodeRange(min(from, end), end)); err != nil {
				return err
			}
		}
	}
	return nil
}
