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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/c2h5oh/datasize"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dir"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/etl"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
	"github.com/erigontech/erigon/execution/commitment/v3/pbt"
	"github.com/erigontech/erigon/execution/types/accounts"
	"golang.org/x/sync/errgroup"
)

type PBinLeaf struct {
	Key   []byte
	Value []byte
	Stamp uint64
}

type pbinLatestCursor struct {
	iter  *DomainLatestIterFile
	key   []byte
	value []byte
	stamp uint64
	ok    bool
}

func ForEachPBinLeaf(at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, emit func(PBinLeaf) error) error {
	return ForEachPBinLeafWithWorkers(context.Background(), at, roTx, filesOnly, 1, emit)
}

func ForEachPBinLeafWithWorkers(ctx context.Context, at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, workers int, emit func(PBinLeaf) error) error {
	if at == nil {
		return fmt.Errorf("pbin leaf stream: nil aggregator transaction")
	}
	if emit == nil {
		return fmt.Errorf("pbin leaf stream: nil emitter")
	}
	if !filesOnly && roTx == nil {
		return fmt.Errorf("pbin leaf stream: nil database transaction")
	}
	workers = max(workers, 1)
	if workers > 1 && filesOnly {
		return pbinForEachLeafParallel(ctx, at, workers, emit)
	}
	return pbinForEachLeafSerial(ctx, at, roTx, filesOnly, emit)
}

func VerifyPBinSourceStamps(ctx context.Context, at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, endTxNum uint64, workers int, report func(uint64)) error {
	if at == nil {
		return fmt.Errorf("pbin stamp walk: nil aggregator transaction")
	}
	if !filesOnly && roTx == nil {
		return fmt.Errorf("pbin stamp walk: nil database transaction")
	}
	if !filesOnly {
		workers = 1
	}
	workers = max(workers, 1)
	ranges := pbinAddressRanges(workers)
	pin := at.Pin()
	defer pin.Close()
	g, walkCtx := errgroup.WithContext(ctx)
	for worker := range workers {
		g.Go(func() error {
			workerAt := pin.BeginFilesRo()
			defer workerAt.Close()
			return verifyPBinSourceStampRange(walkCtx, workerAt, roTx, filesOnly, ranges[worker], endTxNum, report)
		})
	}
	return g.Wait()
}

func verifyPBinSourceStampRange(ctx context.Context, at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, addressRange pbinLeafAddressRange, endTxNum uint64, report func(uint64)) error {
	cursors, err := openPBinCursors(at, roTx, filesOnly, addressRange, 0)
	if err != nil {
		return err
	}
	defer cursors.close()
	var done, reported uint64
	defer func() {
		if report != nil {
			report(done - reported)
		}
	}()
	for i := range cursors {
		for cursors[i].ok {
			current := &cursors[i]
			if current.stamp > endTxNum {
				return fmt.Errorf("pbin stamp walk: key %x has stamp %d after conversion txNum %d", current.key, current.stamp, endTxNum)
			}
			done++
			if report != nil && done-reported >= 4096 {
				report(done - reported)
				reported = done
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			if err := current.advance(); err != nil {
				return err
			}
		}
	}
	return nil
}

func pbinForEachLeafSerial(ctx context.Context, at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, emit func(PBinLeaf) error) error {
	collector := etl.NewCollector("pbin-leaf-stream", at.Dirs().Tmp, etl.NewSortableBuffer(etl.BufferOptimalSize), log.Root()).SortAndFlushInBackground(true).MergeInBackground(true)
	defer collector.Close()
	progress := NewPBTProgress(PBTProgressConfig{Message: "PBT leaf stream progress", Phase: "source leaf walk", TempDir: at.Dirs().Tmp})
	err := pbinWalkLeafRange(ctx, at, roTx, filesOnly, pbinLeafAddressRange{}, collector, progress.Add)
	progress.Done()
	if err != nil {
		return err
	}
	leafProgress := NewPBTProgress(PBTProgressConfig{Message: "PBT leaf stream progress", Phase: "leaf load", Total: collector.Collected(), TempDir: at.Dirs().Tmp})
	return pbinLoadSortedLeafCollectors(ctx, []*etl.Collector{collector}, emit, leafProgress)
}

type pbinLeafAddressRange struct {
	from []byte
	to   []byte
}

type pbinLeafProgressPublisher struct {
	mu        sync.Mutex
	allocated []uint64
	progress  *PBTProgress
	workers   int
	budget    uint64
	published atomic.Uint64
}

func (p *pbinLeafProgressPublisher) publish(worker int, current, done uint64) {
	p.publishWithHook(worker, current, done, nil)
}

func (p *pbinLeafProgressPublisher) publishWithHook(worker int, current, done uint64, before func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if before != nil {
		before()
	}
	if current != 0 && p.allocated[worker] < current {
		p.allocated[worker] = current
	}
	var total uint64
	for _, allocated := range p.allocated {
		total += allocated
	}
	p.published.Store(total)
	if p.progress != nil {
		p.progress.SetFields("workers", p.workers, "etl_a_buffer_budget_bytes", p.budget, "etl_a_buffer_bytes", total)
		p.progress.Add(done)
	}
}

func (p *pbinLeafProgressPublisher) finish(collectors []*etl.Collector) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, collector := range collectors {
		current := uint64(collector.InMemoryCapacity())
		if p.allocated[i] < current {
			p.allocated[i] = current
		}
	}
	var total uint64
	for _, allocated := range p.allocated {
		total += allocated
	}
	p.published.Store(total)
	if p.progress != nil {
		p.progress.SetFields("workers", p.workers, "etl_a_buffer_budget_bytes", p.budget, "etl_a_buffer_bytes", total)
	}
}

const pbinLeafBufferBytes = 2 * datasize.GB

func pbinLeafWorkerBuffer(workers int) datasize.ByteSize {
	return (pbinLeafBufferBytes / datasize.ByteSize(workers)) * 7 / 8
}

func pbinForEachLeafParallel(ctx context.Context, at *AggregatorRoTx, workers int, emit func(PBinLeaf) error) error {
	ranges := pbinLeafAddressRanges(workers)
	collectors := make([]*etl.Collector, workers)
	for i := range collectors {
		collectors[i] = etl.NewCollector(fmt.Sprintf("pbin-leaf-stream-%d", i), at.Dirs().Tmp, etl.NewSortableBuffer(pbinLeafWorkerBuffer(workers)), log.Root()).MergeInBackground(true)
	}
	defer func() {
		for _, collector := range collectors {
			collector.Close()
		}
	}()
	pin := at.Pin()
	defer pin.Close()
	progress := NewPBTProgress(PBTProgressConfig{
		Message: "PBT leaf stream progress",
		Phase:   "source leaf walk",
		Fields:  []any{"workers", workers, "etl_a_buffer_budget_bytes", uint64(pbinLeafBufferBytes), "etl_a_buffer_bytes", uint64(0)},
		TempDir: at.Dirs().Tmp,
	})
	g, walkCtx := errgroup.WithContext(ctx)
	publisher := &pbinLeafProgressPublisher{allocated: make([]uint64, workers), progress: progress, workers: workers, budget: uint64(pbinLeafBufferBytes)}
	for worker := range workers {
		g.Go(func() error {
			workerAt := pin.BeginFilesRo()
			defer workerAt.Close()
			collector := collectors[worker]
			report := func(n uint64) {
				current := uint64(collector.InMemoryCapacity())
				if current == 0 && n != 0 {
					current = 1
				}
				publisher.publish(worker, current, n)
			}
			for rangeIndex := worker; rangeIndex < len(ranges); rangeIndex += workers {
				if err := pbinWalkLeafRange(walkCtx, workerAt, nil, true, ranges[rangeIndex], collector, report); err != nil {
					return err
				}
				report(0)
			}
			return nil
		})
	}
	err := g.Wait()
	publisher.finish(collectors)
	progress.Done()
	if err != nil {
		return err
	}
	total := uint64(0)
	for _, collector := range collectors {
		total += collector.Collected()
	}
	leafProgress := NewPBTProgress(PBTProgressConfig{Message: "PBT leaf stream progress", Phase: "leaf load", Total: total, TempDir: at.Dirs().Tmp})
	return pbinLoadSortedLeafCollectors(ctx, collectors, emit, leafProgress)
}

func pbinLeafAddressRanges(workers int) []pbinLeafAddressRange {
	return pbinAddressRanges(4 * workers)
}

func pbinAddressRanges(rangeCount int) []pbinLeafAddressRange {
	space := new(big.Int).Lsh(big.NewInt(1), uint(pbinAddressLength*8))
	count := big.NewInt(int64(rangeCount))
	ranges := make([]pbinLeafAddressRange, rangeCount)
	for i := range ranges {
		from := new(big.Int).Mul(space, big.NewInt(int64(i)))
		from.Quo(from, count)
		to := new(big.Int).Mul(space, big.NewInt(int64(i+1)))
		to.Quo(to, count)
		ranges[i] = pbinLeafAddressRange{from: pbinAddressBoundary(from), to: pbinAddressBoundary(to)}
	}
	return ranges
}

func pbinAddressBoundary(value *big.Int) []byte {
	if value.Sign() == 0 || value.Bit(pbinAddressLength*8) != 0 {
		return nil
	}
	return value.FillBytes(make([]byte, pbinAddressLength))
}

func pbinWalkLeafRange(ctx context.Context, at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, r pbinLeafAddressRange, collector *etl.Collector, report func(uint64)) error {
	cursors, err := openPBinCursors(at, roTx, filesOnly, r, 0)
	if err != nil {
		return err
	}
	defer cursors.close()
	accountsCursor, codeCursor, storageCursor := cursors[0], cursors[1], cursors[2]
	emitter := pbt.NewRebuildFeedOpEmitter()
	var leafCollector [8 + eip8297.ValueLength]byte
	var sourceDone, sourceReported uint64
	defer func() { report(sourceDone - sourceReported) }()
	for accountsCursor.ok || codeCursor.ok || storageCursor.ok {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		address, err := pbinNextAddress(accountsCursor, codeCursor, storageCursor)
		if err != nil {
			return err
		}
		sourceDone++
		if sourceDone-sourceReported >= 4096 {
			report(sourceDone - sourceReported)
			sourceReported = sourceDone
		}
		if accountsCursor.ok && bytes.Equal(accountsCursor.key, address) {
			var account accounts.Account
			if err := accounts.DeserialiseV3(&account, accountsCursor.value); err != nil {
				return fmt.Errorf("pbin leaf stream: account %x: %w", address, err)
			}
			codeStamp := uint64(0)
			var code []byte
			if codeCursor.ok && bytes.Equal(codeCursor.key, address) {
				if !eip8297.IsEmptyCodeHash(account.CodeHash.Value()) {
					code = codeCursor.value
					codeStamp = codeCursor.stamp
				}
				if err := codeCursor.advance(); err != nil {
					return err
				}
			}
			leafStamp := max(accountsCursor.stamp, codeStamp)
			feedAccount := commitment.PBinFeedAccount{
				Address:     address,
				Exists:      true,
				Nonce:       account.Nonce,
				Balance:     account.Balance,
				CodeHash:    account.CodeHash.Value(),
				CodeWritten: true,
				Code:        code,
			}
			if err := emitter.EmitAccount(feedAccount, func(op pbt.Op) error {
				stamp := leafStamp
				if len(op.Key) > 0 && op.Key[0] == eip8297.CodeZone {
					stamp = codeStamp
				}
				return pbinCollectOp(collector, &leafCollector, op, stamp)
			}); err != nil {
				return err
			}
			if err := accountsCursor.advance(); err != nil {
				return err
			}
			for storageCursor.ok && bytes.Equal(storageCursor.key[:len(address)], address) {
				slot := commitment.PBinFeedSlot{Key: storageCursor.key[len(address):], Value: storageCursor.value}
				stamp := storageCursor.stamp
				if err := emitter.EmitStorageSlot(address, slot, func(op pbt.Op) error {
					return pbinCollectOp(collector, &leafCollector, op, stamp)
				}); err != nil {
					return err
				}
				if err := storageCursor.advance(); err != nil {
					return err
				}
			}
			continue
		}
		for storageCursor.ok && bytes.Equal(storageCursor.key[:len(address)], address) {
			if err := storageCursor.advance(); err != nil {
				return err
			}
		}
		if codeCursor.ok && bytes.Equal(codeCursor.key, address) {
			if err := codeCursor.advance(); err != nil {
				return err
			}
		}
	}
	return nil
}

type pbinCursors [3]pbinLatestCursor

func openPBinCursors(at *AggregatorRoTx, roTx kv.Tx, filesOnly bool, r pbinLeafAddressRange, after uint64) (pbinCursors, error) {
	var cursors pbinCursors
	for i, domain := range [...]kv.Domain{kv.AccountsDomain, kv.CodeDomain, kv.StorageDomain} {
		dt := at.DbgDomain(domain)
		if dt == nil {
			cursors.close()
			return pbinCursors{}, fmt.Errorf("pbin leaf stream: domain %s is unavailable", domain)
		}
		var err error
		switch {
		case after != 0:
			cursors[i].iter, err = dt.debugRangeLatestFromFilesAfter(r.from, r.to, kv.Unlim, after)
		case filesOnly:
			cursors[i].iter, err = dt.DebugRangeLatestFromFiles(r.from, r.to, kv.Unlim)
		default:
			cursors[i].iter, err = dt.DebugRangeLatest(roTx, r.from, r.to, kv.Unlim)
		}
		if err == nil {
			err = cursors[i].advance()
		}
		if err != nil {
			cursors.close()
			return pbinCursors{}, err
		}
	}
	return cursors, nil
}

func (c *pbinCursors) close() {
	for i := len(c) - 1; i >= 0; i-- {
		if it := c[i].iter; it != nil {
			it.Close()
		}
	}
}

func (c *pbinLatestCursor) advance() error {
	if !c.iter.HasNext() {
		c.ok = false
		c.key = nil
		c.value = nil
		return nil
	}
	key, value, err := c.iter.Next()
	if err != nil {
		return err
	}
	c.key = bytes.Clone(key)
	c.value = bytes.Clone(value)
	c.stamp = c.iter.Stamp()
	c.ok = true
	return nil
}

func pbinNextAddress(cursors ...pbinLatestCursor) ([]byte, error) {
	var address []byte
	for _, cursor := range cursors {
		if !cursor.ok {
			continue
		}
		if len(cursor.key) < pbinAddressLength {
			return nil, fmt.Errorf("pbin leaf stream: key has length %d, want at least %d", len(cursor.key), pbinAddressLength)
		}
		candidate := cursor.key[:pbinAddressLength]
		if address == nil || bytes.Compare(candidate, address) < 0 {
			address = candidate
		}
	}
	return address, nil
}

const pbinAddressLength = 20

func pbinCollectOp(collector *etl.Collector, scratch *[8 + eip8297.ValueLength]byte, op pbt.Op, stamp uint64) error {
	if op.Value == ([eip8297.ValueLength]byte{}) {
		return nil
	}
	binary.BigEndian.PutUint64(scratch[:], stamp)
	copy(scratch[8:], op.Value[:])
	return collector.Collect(op.Key, scratch[:])
}

func pbinLoadSortedLeafCollectors(ctx context.Context, collectors []*etl.Collector, emit func(PBinLeaf) error, progress *PBTProgress) error {
	var batch *pbtProgressBatch
	if progress != nil {
		batch = &pbtProgressBatch{progress: progress, threshold: 4096}
	}
	var pending PBinLeaf
	flush := func() error {
		if pending.Key == nil {
			return nil
		}
		return emit(pending)
	}
	err := etl.MergeLoad("pbin leaf stream", collectors, func(key, value []byte) error {
		batch.Add(1)
		if pending.Key != nil && bytes.Equal(pending.Key, key) {
			if !bytes.Equal(pending.Value, value[8:]) {
				return fmt.Errorf("pbin leaf stream: conflicting values for key %x", key)
			}
			pending.Stamp = max(pending.Stamp, binary.BigEndian.Uint64(value))
			return nil
		}
		if err := flush(); err != nil {
			return err
		}
		row := slices.Concat(key, value[8:])
		pending.Key = row[:len(key):len(key)]
		pending.Value = row[len(key):]
		pending.Stamp = binary.BigEndian.Uint64(value)
		return nil
	}, etl.TransformArgs{Quit: ctx.Done()})
	batch.Done()
	if errors.Is(err, common.ErrStopped) && ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	return flush()
}

type pbinPartition [2]byte

func pbinPartitionOf(key []byte) pbinPartition {
	if len(key) < 2 {
		return pbinPartition{}
	}
	return pbinPartition{key[0], key[1] >> 4}
}

type pbinPartitionRange struct {
	partition pbinPartition
	offset    int64
	size      int64
	keyLen    int
}

type pbinPartitionCursor struct {
	pbinPartitionRange
	reader   *bufio.Reader
	next     pbt.Op
	stamp    uint64
	stampBuf [8]byte
}

func (c *pbinPartitionCursor) advance() error {
	if c.size == 0 {
		c.next.Key = nil
		return nil
	}
	c.next.Key = make([]byte, c.keyLen)
	if _, err := io.ReadFull(c.reader, c.next.Key); err != nil {
		return err
	}
	if pbinPartitionOf(c.next.Key) != c.partition {
		return fmt.Errorf("commitment rebuild: unexpected leaf partition for key %x", c.next.Key)
	}
	if _, err := io.ReadFull(c.reader, c.next.Value[:]); err != nil {
		return err
	}
	if _, err := io.ReadFull(c.reader, c.stampBuf[:]); err != nil {
		return err
	}
	c.stamp = binary.BigEndian.Uint64(c.stampBuf[:])
	c.size -= int64(c.keyLen + len(c.next.Value) + len(c.stampBuf))
	return nil
}

func pbinForEachLeafBatch(tmpDir string, maxOps, maxBytes int, cancel context.CancelFunc, visit func(batch []pbt.Op, stamps []uint64, lookahead [][]byte, final bool) error, stream func(func(PBinLeaf) error) error) (retErr error) {
	sortedFile, createErr := os.CreateTemp(tmpDir, "pbin-ops-*.bin")
	if createErr != nil {
		return createErr
	}
	sortedPath := sortedFile.Name()
	defer func() {
		_ = sortedFile.Close()
		_ = dir.RemoveFile(sortedPath)
	}()
	sortedWriter := bufio.NewWriter(sortedFile)
	var stampBuf [8]byte
	var partitions []pbinPartitionRange
	var offset int64
	var previousKey []byte
	writeProgress := NewPBTProgress(PBTProgressConfig{Message: "PBT ETL progress", Phase: "pbin-ops file write", TempDir: tmpDir})
	writeProgressBatch := &pbtProgressBatch{progress: writeProgress, threshold: 4096}
	emit := func(leaf PBinLeaf) error {
		key := leaf.Key
		if len(key) == 0 {
			return errors.New("commitment rebuild: empty leaf key")
		}
		if size, ok := eip8297.ZoneKeyLength(key[0]); !ok || len(key) != size {
			return fmt.Errorf("commitment rebuild: invalid leaf key %x", key)
		}
		if len(leaf.Value) != eip8297.ValueLength {
			return fmt.Errorf("pbin range writer: leaf %x has value length %d", key, len(leaf.Value))
		}
		if previousKey != nil && bytes.Compare(key, previousKey) <= 0 {
			return fmt.Errorf("commitment rebuild: operation stream is not strictly ordered: key %x after %x", key, previousKey)
		}
		previousKey = append(previousKey[:0], key...)
		if partition := pbinPartitionOf(key); len(partitions) == 0 || partitions[len(partitions)-1].partition != partition {
			partitions = append(partitions, pbinPartitionRange{partition: partition, offset: offset, keyLen: len(key)})
		}
		binary.BigEndian.PutUint64(stampBuf[:], leaf.Stamp)
		if _, err := sortedWriter.Write(key); err != nil {
			return err
		}
		if _, err := sortedWriter.Write(leaf.Value); err != nil {
			return err
		}
		if _, err := sortedWriter.Write(stampBuf[:]); err != nil {
			return err
		}
		offset += int64(len(key) + len(leaf.Value) + len(stampBuf))
		part := &partitions[len(partitions)-1]
		part.size = offset - part.offset
		writeProgressBatch.Add(1)
		return nil
	}
	streamErr := stream(emit)
	writeProgressBatch.Done()
	if streamErr != nil {
		return streamErr
	}
	if err := sortedWriter.Flush(); err != nil {
		return err
	}
	if err := sortedFile.Close(); err != nil {
		return err
	}
	if maxOps <= 0 {
		maxOps = int(^uint(0) >> 1)
	}
	if maxBytes <= 0 {
		maxBytes = int(^uint(0) >> 1)
	}
	readerFile, err := os.Open(sortedPath)
	if err != nil {
		return err
	}
	defer readerFile.Close()
	streamProgress := NewPBTProgress(PBTProgressConfig{Message: "PBT range writer progress", Phase: "range leaf stream", TempDir: tmpDir, Total: writeProgressBatch.done})
	defer func() {
		if retErr != nil && cancel != nil {
			cancel()
		}
		streamProgress.Done()
	}()
	live := make([]*pbinPartitionCursor, 0, len(partitions))
	for _, partition := range partitions {
		cursor := &pbinPartitionCursor{pbinPartitionRange: partition, reader: bufio.NewReader(io.NewSectionReader(readerFile, partition.offset, partition.size))}
		if err := cursor.advance(); err != nil {
			return err
		}
		live = append(live, cursor)
	}
	batch := make([]pbt.Op, 0, min(maxOps, 1024))
	stamps := make([]uint64, 0, cap(batch))
	lookahead := make([][]byte, 0, len(live))
	for len(live) > 0 {
		quota := max(1, maxOps/len(live))
		batch, stamps = batch[:0], stamps[:0]
		batchBytes := 0
		full := false
		for _, cursor := range live {
			for taken := 0; taken < quota && cursor.next.Key != nil && !full; taken++ {
				op := cursor.next
				opBytes := len(op.Key) + len(op.Value)
				if len(batch) > 0 && batchBytes+opBytes > maxBytes {
					full = true
					break
				}
				batch = append(batch, op)
				stamps = append(stamps, cursor.stamp)
				batchBytes += opBytes
				if err := cursor.advance(); err != nil {
					return err
				}
			}
		}
		next := live[:0]
		lookahead = lookahead[:0]
		for _, cursor := range live {
			if cursor.next.Key != nil {
				next = append(next, cursor)
				lookahead = append(lookahead, cursor.next.Key)
			}
		}
		live = next
		streamProgress.Add(uint64(len(batch)))
		if err := visit(batch, stamps, lookahead, len(live) == 0); err != nil {
			return err
		}
	}
	return nil
}
