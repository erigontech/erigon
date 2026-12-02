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
	"math"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
)

var receiptKeys = [kv.DomainLen][][]byte{
	kv.ReceiptDomain: {rawtemporaldb.CumulativeGasUsedInBlockKey, rawtemporaldb.CumulativeBlobGasUsedInBlockKey, rawtemporaldb.LogIndexAfterTxKey},
	kv.RCacheDomain:  {rawtemporaldb.ReceiptCacheKey},
}

// ReceiptBackfill replaces mutable receipt data and advances its checkpoint in the
// same write transaction. Each domain resumes at its first incomplete step.
type ReceiptBackfill struct {
	tx                 kv.TemporalRwTx
	domains            []kv.Domain
	start              [kv.DomainLen]uint64
	first, end, target uint64
	tail               [kv.DomainLen][]receiptTailValue
	mode               ReceiptReplayMode
	nextStepEnd        uint64
}

func BeginReceiptBackfill(tx kv.TemporalRwTx, domains []kv.Domain, target uint64, mode ReceiptReplayMode) (*ReceiptBackfill, error) {
	b := &ReceiptBackfill{tx: tx, domains: domains, first: target, target: target, mode: mode}
	for i := range b.start {
		b.start[i] = target
	}
	at := AggTx(tx)
	for _, name := range domains {
		if !isReceiptDomain(name) {
			return nil, fmt.Errorf("cannot backfill receipts in %s", name)
		}
		p, err := at.beginReceiptBackfill(tx, name, target, mode)
		if err != nil {
			return nil, err
		}
		if name == kv.ReceiptDomain {
			b.mode = p.mode
		}
		if p.next < target {
			// MDBX stores one latest value per step. Replay the whole last step
			// if an earlier run stopped inside it.
			b.start[name] = p.next - p.next%at.d[name].stepSize
			b.first = min(b.first, b.start[name])
		}
	}
	return b, nil
}

// FirstTxNum is the first transaction to replay, or the target if all domains are complete.
func (b *ReceiptBackfill) FirstTxNum() uint64 { return b.first }

// Target is the exclusive replay end. Finish can extend it until repaired and live metadata agree.
func (b *ReceiptBackfill) Target() uint64 { return b.target }

// Replace clears the old versions in [start, end) for each domain. Only the
// execution tip can end inside a step, since no later value shares that step.
func (b *ReceiptBackfill) Replace(ctx context.Context, end, executionEnd uint64) error {
	if end > min(b.target, executionEnd) {
		return fmt.Errorf("receipt backfill end %d exceeds target %d or execution end %d", end, b.target, executionEnd)
	}
	if b.first < end && end < executionEnd && end%b.tx.Debug().StepSize() != 0 {
		return fmt.Errorf("receipt backfill end %d splits a writable step below execution end %d", end, executionEnd)
	}
	b.end = end
	for _, name := range b.domains {
		from := b.start[name]
		if from >= end {
			continue
		}
		d := AggTx(b.tx).d[name]
		historyEnd := end
		if end < executionEnd {
			checkHandoff := name == kv.ReceiptDomain && b.mode == ReceiptReplayLive && end == b.target
			if checkHandoff {
				b.nextStepEnd = end + min(d.stepSize, executionEnd-end)
			}
			tail, err := d.readReceiptTail(b.tx, end, checkHandoff)
			if err != nil {
				return err
			}
			b.tail[name] = tail
			historyEnd++ // Replace the before-image at the first live transaction too.
		}
		if err := d.clearReceiptRange(ctx, b.tx, from, end, historyEnd); err != nil {
			return err
		}
	}
	return nil
}

func (b *ReceiptBackfill) Contains(domain kv.Domain, txNum uint64) bool {
	return b.start[domain] <= txNum && txNum < b.end
}

func (b *ReceiptBackfill) WritesMetadata(txNum uint64, hasReceipt bool) bool {
	return b.Contains(kv.ReceiptDomain, txNum) && (hasReceipt || b.mode == ReceiptReplayOffline)
}

type receiptBackfillReader struct {
	kv.TemporalTx
	backfill *ReceiptBackfill
}

// Reader bounds receipt lookups to the last complete step. Each reader uses
// its own transaction so concurrent reads never share a cursor.
func (b *ReceiptBackfill) Reader(tx kv.TemporalTx) kv.TemporalTx {
	return receiptBackfillReader{tx, b}
}

func (r receiptBackfillReader) GetLatest(domain kv.Domain, key []byte, opts kv.GetLatestOptions) ([]byte, kv.Step, error) {
	if start := r.backfill.start[domain]; start < r.backfill.end {
		if start == 0 {
			return nil, 0, nil
		}
		opts = opts.WithMaxStep(kv.Step(start/r.TemporalTx.Debug().StepSize() - 1))
	}
	return r.TemporalTx.GetLatest(domain, key, opts)
}

// Finish runs after the replay writer flushes and before its transaction commits.
// GetAsOf searches forward for the next change. Store the closing value at a
// checkpoint with a live tail so an older read cannot pick up later live history.
func (b *ReceiptBackfill) Finish(ctx context.Context) error {
	for _, name := range b.domains {
		if err := b.finishBoundary(ctx, name); err != nil {
			return err
		}
	}
	p := receiptCheckpoint{b.end, b.target, b.mode}
	for _, name := range b.domains {
		if b.start[name] >= b.end {
			continue
		}
		if err := p.save(b.tx, name); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// History needs the value after the first live transaction. The domain table
// needs the last value in that step, which may still come from the range being replaced.
type receiptTailValue struct {
	key, beforeFirstTx, afterFirstTx, endOfStep []byte
}

func (dt *DomainRoTx) readReceiptTail(tx kv.TemporalTx, end uint64, checkHandoff bool) ([]receiptTailValue, error) {
	opts := kv.GetLatestOptions{}.WithMaxStep(kv.Step(end / dt.stepSize))
	var tail []receiptTailValue
	for _, key := range receiptKeys[dt.name] {
		v := receiptTailValue{key: key}
		if checkHandoff {
			before, _, err := tx.GetAsOf(dt.name, key, end)
			if err != nil {
				return nil, err
			}
			v.beforeFirstTx = bytes.Clone(before)
		}
		after, _, err := tx.GetAsOf(dt.name, key, end+1)
		if err != nil {
			return nil, err
		}
		v.afterFirstTx = bytes.Clone(after)
		last, _, err := tx.GetLatest(dt.name, key, opts)
		if err != nil {
			return nil, err
		}
		v.endOfStep = bytes.Clone(last)
		tail = append(tail, v)
	}
	return tail, nil
}

func (b *ReceiptBackfill) finishBoundary(ctx context.Context, domain kv.Domain) error {
	tail := b.tail[domain]
	if len(tail) == 0 {
		return nil
	}
	dt := AggTx(b.tx).d[domain]
	w := dt.NewWriter(nil)
	defer w.Close()
	step := kv.Step(b.end / dt.stepSize)
	opts := kv.GetLatestOptions{}.WithMaxStep(step - 1)
	for _, v := range tail {
		replayed, _, err := b.tx.GetLatest(domain, v.key, opts)
		if err != nil {
			return err
		}
		// Empty blocks can carry the old value beyond the gap. Keep the next
		// step writable until the repaired and live values agree.
		if domain == kv.ReceiptDomain && b.nextStepEnd != 0 && !bytes.Equal(replayed, v.beforeFirstTx) {
			b.target = b.nextStepEnd
		}
		// Receipt metadata records changes. The cache records each transaction,
		// including one whose encoded receipt is empty.
		if domain == kv.RCacheDomain || !bytes.Equal(replayed, v.afterFirstTx) {
			if err := w.h.AddPrevValue(v.key, b.end, replayed); err != nil {
				return err
			}
		}
		if !bytes.Equal(replayed, v.endOfStep) {
			if err := w.addValue(v.key, v.endOfStep, step); err != nil {
				return err
			}
		}
	}
	return w.Flush(ctx, b.tx)
}

func (dt *DomainRoTx) clearReceiptRange(ctx context.Context, tx kv.RwTx, from, end, historyEnd uint64) error {
	h := dt.ht.h
	deleteRange := func(table string, lo, hi []byte) error {
		if dr, ok := tx.(kv.HasDeleteRange); ok {
			_, err := dr.DeleteRange(table, lo, hi)
			return err
		}
		_, err := DeleteRangeFromTbl(ctx, table, lo, hi, math.MaxUint64, nil, dt.d.logger, tx)
		return err
	}
	if err := deleteRange(h.KeysTable, hexutil.EncodeTs(from), hexutil.EncodeTs(historyEnd)); err != nil {
		return err
	}
	keys := receiptKeys[dt.name]
	clearVersions := func(table string, large bool, first, last uint64) error {
		if large {
			for _, key := range keys {
				lo := binary.BigEndian.AppendUint64(bytes.Clone(key), first)
				hi := binary.BigEndian.AppendUint64(bytes.Clone(key), last)
				// These keys end in a fixed-width number. A trailing zero gives
				// an exclusive upper bound even when last is MaxUint64.
				if err := deleteRange(table, lo, append(hi, 0)); err != nil {
					return err
				}
			}
			return nil
		}
		c, err := tx.RwCursorDupSort(table)
		if err != nil {
			return err
		}
		defer c.Close()
		lo := hexutil.EncodeTs(first)
		for _, key := range keys {
			v, scanErr := c.SeekBothRange(key, lo)
			for scanErr == nil && v != nil {
				if len(v) < 8 {
					return fmt.Errorf("%s: missing version prefix for key %x", table, key)
				}
				if binary.BigEndian.Uint64(v) > last {
					break
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := c.DeleteCurrent(); err != nil {
					return err
				}
				_, v, scanErr = c.NextDup()
			}
			if scanErr != nil {
				return scanErr
			}
		}
		return nil
	}
	if err := clearVersions(h.ValuesTable, h.HistoryLargeValues, from, historyEnd-1); err != nil {
		return err
	}
	// Domain values are ordered by descending step within each logical key.
	return clearVersions(dt.d.ValuesTable, dt.d.LargeValues, ^((end - 1) / dt.stepSize), ^(from / dt.stepSize))
}
