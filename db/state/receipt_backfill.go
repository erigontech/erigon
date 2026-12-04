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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/dbservices"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/changeset"
)

var receiptKeys = [kv.DomainLen][][]byte{
	kv.ReceiptDomain: {rawtemporaldb.CumulativeGasUsedInBlockKey, rawtemporaldb.CumulativeBlobGasUsedInBlockKey, rawtemporaldb.LogIndexAfterTxKey},
	kv.RCacheDomain:  {rawtemporaldb.ReceiptCacheKey},
}

// ReceiptBackfill replaces mutable receipts, updates their retained unwind data
// and advances the checkpoint in one transaction. Each domain resumes at its first incomplete step.
type ReceiptBackfill struct {
	tx                 kv.TemporalRwTx
	domains            []kv.Domain
	start              [kv.DomainLen]uint64
	first, end, target uint64
	firstRetained      uint64
	blocks             []receiptBlockChanges
	tail               map[kv.Domain][]receiptTailValue
}

func BeginReceiptBackfill(tx kv.TemporalRwTx, domains []kv.Domain, target uint64) (*ReceiptBackfill, error) {
	b := &ReceiptBackfill{tx: tx, domains: domains, first: target, target: target}
	for i := range b.start {
		b.start[i] = target
	}
	at := AggTx(tx)
	for _, name := range domains {
		if !isReceiptDomain(name) {
			return nil, fmt.Errorf("cannot backfill receipts in %s", name)
		}
		next, err := at.beginReceiptBackfill(tx, name, target)
		if err != nil {
			return nil, err
		}
		if next < target {
			// MDBX stores one latest value per step. Replay the whole last step
			// if an earlier run stopped inside it.
			b.start[name] = next - next%at.d[name].stepSize
			b.first = min(b.first, b.start[name])
		}
	}
	return b, nil
}

// FirstTxNum is the first transaction to replay, or the target if all domains are complete.
func (b *ReceiptBackfill) FirstTxNum() uint64 { return b.first }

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
	if b.first >= end {
		return nil
	}
	oldest, err := changeset.ReadLowestUnwindableBlock(b.tx)
	if err != nil {
		return err
	}
	b.firstRetained = oldest
	historyEnd := end
	if end < executionEnd {
		b.tail = make(map[kv.Domain][]receiptTailValue)
		historyEnd++ // The first live transaction also needs a new previous value.
	}
	for _, name := range b.domains {
		from := b.start[name]
		if from >= end {
			continue
		}
		d := AggTx(b.tx).d[name]
		if end < executionEnd {
			tail, err := d.readReceiptTail(b.tx, end)
			if err != nil {
				return err
			}
			b.tail[name] = tail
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

type receiptBackfillReader struct {
	kv.TemporalTx
	backfill *ReceiptBackfill
}

type receiptWriteBatch interface {
	AsPutDel(kv.TemporalTx) kv.TemporalPutDel
	SetChangesetAccumulator(*changeset.StateChangeSet)
}

// WriterForBlock selects the undo record for the next block in replay order.
// Reads see earlier replayed writes and fall back to the last complete step.
func (b *ReceiptBackfill) WriterForBlock(doms receiptWriteBatch, tx kv.TemporalTx, number uint64, hash common.Hash) kv.TemporalPutDel {
	doms.SetChangesetAccumulator(b.blockChanges(number, hash))
	return doms.AsPutDel(receiptBackfillReader{tx, b})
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

type receiptBlockChanges struct {
	number uint64
	hash   common.Hash
	diff   changeset.StateChangeSet
}

func (b *ReceiptBackfill) blockChanges(number uint64, hash common.Hash) *changeset.StateChangeSet {
	if b.first >= b.end || number < b.firstRetained {
		return nil
	}
	if n := len(b.blocks); n != 0 {
		last := &b.blocks[n-1]
		if last.number == number && last.hash == hash {
			return &last.diff
		}
	}
	b.blocks = append(b.blocks, receiptBlockChanges{number: number, hash: hash})
	return &b.blocks[len(b.blocks)-1].diff
}

// The first live transaction can be in the next block, outside the replay stream.
func (b *ReceiptBackfill) liveBlockChanges(ctx context.Context, blocks dbservices.FullBlockReader) (*changeset.StateChangeSet, error) {
	if len(b.tail) == 0 || b.firstRetained == math.MaxUint64 {
		return nil, nil
	}
	number, ok, err := blocks.BlockForTxNum(ctx, b.tx, b.end)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("no block contains first live receipt transaction %d", b.end)
	}
	if number < b.firstRetained {
		return nil, nil
	}
	hash, ok, err := blocks.CanonicalHash(ctx, b.tx, number)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("missing canonical hash for block %d", number)
	}
	return b.blockChanges(number, hash), nil
}

// Finish joins the replay to the live tail after the writer flushes. Its
// history, retained block changesets and checkpoint commit together.
func (b *ReceiptBackfill) Finish(ctx context.Context, blocks dbservices.FullBlockReader) error {
	if b.first >= b.end {
		return ctx.Err()
	}
	live, err := b.liveBlockChanges(ctx, blocks)
	if err != nil {
		return err
	}
	size := b.tx.Debug().StepSize()
	replayed := make(map[kv.Domain]kv.Step, len(b.domains))
	for _, name := range b.domains {
		if b.start[name] >= b.end {
			continue
		}
		replayed[name] = kv.Step(b.start[name] / size)
		if tail := b.tail[name]; len(tail) != 0 {
			var diff *kv.DomainDiff
			if live != nil {
				diff = &live.Diffs[name]
			}
			if err := AggTx(b.tx).d[name].writeReceiptBoundary(ctx, b.tx, b.end, tail, diff); err != nil {
				return err
			}
		}
		if err := saveReceiptBackfillProgress(b.tx, name, b.end, b.target); err != nil {
			return err
		}
	}
	for i := range b.blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		block := &b.blocks[i]
		if err := changeset.RewriteDiffSet(b.tx, block.number, block.hash, replayed, kv.Step((b.end-1)/size), &block.diff); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// History needs the value after the first live transaction. The domain table
// needs the last value in that step, which may still come from the range being replaced.
type receiptTailValue struct {
	key, afterFirstTx, endOfStep []byte
}

func (dt *DomainRoTx) readReceiptTail(tx kv.TemporalTx, end uint64) ([]receiptTailValue, error) {
	opts := kv.GetLatestOptions{}.WithMaxStep(kv.Step(end / dt.stepSize))
	var tail []receiptTailValue
	for _, key := range receiptKeys[dt.name] {
		after, _, err := tx.GetAsOf(dt.name, key, end+1)
		if err != nil {
			return nil, err
		}
		v := receiptTailValue{key: key, afterFirstTx: bytes.Clone(after)}
		last, _, err := tx.GetLatest(dt.name, key, opts)
		if err != nil {
			return nil, err
		}
		v.endOfStep = bytes.Clone(last)
		tail = append(tail, v)
	}
	return tail, nil
}

func (dt *DomainRoTx) writeReceiptBoundary(ctx context.Context, tx kv.TemporalRwTx, end uint64, tail []receiptTailValue, diff *kv.DomainDiff) error {
	w := dt.NewWriter(nil)
	defer w.Close()
	step := kv.Step(end / dt.stepSize)
	opts := kv.GetLatestOptions{}.WithMaxStep(step - 1)
	for _, v := range tail {
		replayed, _, err := tx.GetLatest(dt.name, v.key, opts)
		if err != nil {
			return err
		}
		// The boundary starts a step. This is the undo value for the whole
		// step in this block, even if its first live write is now redundant.
		if diff != nil {
			diff.DomainUpdate(v.key, step, replayed)
		}
		// Receipt metadata records changes. The cache records each transaction,
		// including one whose encoded receipt is empty.
		if dt.name == kv.RCacheDomain || !bytes.Equal(replayed, v.afterFirstTx) {
			if err := w.h.AddPrevValue(v.key, end, replayed); err != nil {
				return err
			}
		}
		if !bytes.Equal(replayed, v.endOfStep) {
			if err := w.addValue(v.key, v.endOfStep, step); err != nil {
				return err
			}
		}
	}
	return w.Flush(ctx, tx)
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
