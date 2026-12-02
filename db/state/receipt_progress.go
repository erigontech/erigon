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
	"fmt"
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

// ReceiptReplayMode records whether a replay writes metadata at block boundaries.
// Live execution only writes metadata for transactions with a receipt.
type ReceiptReplayMode byte

const (
	ReceiptReplayOffline ReceiptReplayMode = iota
	ReceiptReplayLive
	receiptReplayModeUnknown
)

type receiptCheckpoint struct {
	next, target uint64
	mode         ReceiptReplayMode
}

func readReceiptCheckpoint(tx kv.Tx, domain kv.Domain) (receiptCheckpoint, bool, error) {
	v, err := tx.GetOne(kv.TblPruningValsProg, receiptBackfillKey[domain])
	if err != nil || v == nil {
		return receiptCheckpoint{}, false, err
	}
	next, target, err := decodeRange(v)
	// Both writers used the same range encoding before the mode was recorded.
	p := receiptCheckpoint{next, target, receiptReplayModeUnknown}
	if len(v) > 16 {
		p.mode = ReceiptReplayMode(v[16])
		if p.mode > ReceiptReplayLive {
			return p, true, fmt.Errorf("unknown replay mode %d for %s", p.mode, domain)
		}
	}
	return p, true, err
}

func (p receiptCheckpoint) pending() bool {
	return p.next < p.target && p.target != math.MaxUint64
}

func (p receiptCheckpoint) save(tx kv.Putter, domain kv.Domain) error {
	v := encodeRange(p.next, p.target)
	if domain == kv.ReceiptDomain && p.pending() && p.mode != receiptReplayModeUnknown {
		v = append(v, byte(p.mode))
	}
	return tx.Put(kv.TblPruningValsProg, receiptBackfillKey[domain], v)
}

// ReceiptBackfillProgress returns the next transaction to replay and the exclusive
// target. A paused replay remains authoritative even if live execution is far ahead.
func ReceiptBackfillProgress(tx kv.Tx, domain kv.Domain) (next, target uint64, ok bool, err error) {
	p, ok, err := readReceiptCheckpoint(tx, domain)
	return p.next, p.target, ok, err
}

func saveReceiptBackfillProgress(tx kv.Putter, domain kv.Domain, next, target uint64) error {
	return (receiptCheckpoint{next, target, ReceiptReplayOffline}).save(tx, domain)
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
func (at *AggregatorRoTx) receiptBackfillStart(tx kv.Tx, domain kv.Domain) (receiptCheckpoint, error) {
	p, _, err := readReceiptCheckpoint(tx, domain)
	if err != nil {
		return p, err
	}
	d := at.d[domain]
	s, _, err := readSnapshotStart(tx, d.d.ValuesTable)
	p.next = max(p.next, s.frozenEnd, d.files.EndTxNum())
	return p, err
}

func (at *AggregatorRoTx) beginReceiptBackfill(tx kv.RwTx, domain kv.Domain, target uint64, mode ReceiptReplayMode) (receiptCheckpoint, error) {
	p, err := at.receiptBackfillStart(tx, domain)
	if err != nil {
		return p, err
	}
	// A different caller can resume a partial replay. Only a new job
	// takes its metadata format from the caller.
	if !p.pending() {
		p.mode = mode
	} else if domain == kv.ReceiptDomain && p.mode == receiptReplayModeUnknown {
		return p, fmt.Errorf("unfinished %s checkpoint has no replay mode, run stage_custom_trace --reset --domain=%s before replay", domain, domain)
	}
	p.target = target
	return p, p.save(tx, domain)
}

// ReceiptReplayRange selects the initial range from the verified prefix, live
// coverage and any saved replay target. Without live coverage it runs to the tip.
func ReceiptReplayRange(tx kv.TemporalTx, domain kv.Domain, executionEnd uint64) (from, end uint64, err error) {
	p, err := AggTx(tx).receiptBackfillStart(tx, domain)
	if err != nil {
		return 0, 0, err
	}
	if p.target == math.MaxUint64 {
		return 0, 0, nil // An explicit reset reserves the history for the backfill command.
	}
	liveStart, liveEnd, recorded, err := readSnapshotRange(tx, receiptExecutionKey[domain])
	if err != nil {
		return 0, 0, err
	}
	end = executionEnd
	if recorded && liveEnd >= executionEnd {
		end = min(max(liveStart, p.target), executionEnd)
	}
	if p.next >= end {
		return 0, 0, nil
	}
	return p.next, end, nil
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
	p, _, err := readReceiptCheckpoint(tx, domain)
	if err != nil || p.next <= end {
		return err
	}
	if p.next >= p.target {
		p.target = end
	}
	p.next = end
	return p.save(tx, domain)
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
