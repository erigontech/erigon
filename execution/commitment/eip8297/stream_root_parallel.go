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

package eip8297

import (
	"context"
	"errors"
	"sync"

	"github.com/erigontech/erigon/common"
)

var ErrParallelStreamRootWorkers = errors.New("eip8297: parallel stream root worker count is not positive")

type parallelStreamRootBatch struct {
	shard   int
	arena   []byte
	keyEnds []int
}

type ParallelStreamRoot struct {
	sum       HashFn
	inputs    []chan *parallelStreamRootBatch
	queued    chan struct{}
	stopped   chan struct{}
	stopOnce  sync.Once
	parts     []*StreamRootBuilder
	workerErr error
	wg        sync.WaitGroup
	closed    bool
	prevKey   []byte
	err       error
	root      common.Hash
	current   *parallelStreamRootBatch
}

func NewParallelStreamRoot(sum HashFn, workers int) (*ParallelStreamRoot, error) {
	return newParallelStreamRoot(sum, workers, parallelStreamRootQueueBatches)
}

func newParallelStreamRoot(sum HashFn, workers, maxBatches int) (*ParallelStreamRoot, error) {
	if sum == nil {
		return nil, ErrStreamRootHash
	}
	if workers <= 0 {
		return nil, ErrParallelStreamRootWorkers
	}
	if maxBatches <= 0 {
		return nil, errors.New("eip8297: parallel stream root queue budget is too small")
	}
	b := &ParallelStreamRoot{
		sum:     sum,
		inputs:  make([]chan *parallelStreamRootBatch, workers),
		queued:  make(chan struct{}, maxBatches),
		stopped: make(chan struct{}),
		parts:   make([]*StreamRootBuilder, 1<<pbinStreamRootPartitionBits),
	}
	for worker := range workers {
		input := make(chan *parallelStreamRootBatch, maxBatches)
		b.inputs[worker] = input
		b.wg.Go(func() { b.run(input) })
	}
	return b, nil
}

func (b *ParallelStreamRoot) AddContext(ctx context.Context, key, value []byte) error {
	if b.err != nil {
		return b.err
	}
	if b.closed {
		return errors.New("eip8297: parallel stream root is closed")
	}
	select {
	case <-b.stopped:
		b.err = b.workerErr
		return b.err
	default:
	}
	if err := validateStreamRootLeaf(b.prevKey, key, value); err != nil {
		b.err = err
		return err
	}
	shard := streamRootShard(key)
	first := b.current == nil || b.current.shard != shard
	if first || !b.current.canAppend(key, value) {
		size := maxReferenceKeyLength + ValueLength
		if !first {
			size = min(32*cap(b.current.arena), parallelStreamRootBatchBytes)
		}
		if err := b.flush(ctx); err != nil {
			return err
		}
		b.current = &parallelStreamRootBatch{
			shard:   shard,
			arena:   make([]byte, 0, size),
			keyEnds: make([]int, 0, size/(1+ValueLength)),
		}
	}
	b.current.arena = append(b.current.arena, key...)
	b.current.keyEnds = append(b.current.keyEnds, len(b.current.arena))
	b.current.arena = append(b.current.arena, value...)
	b.prevKey = append(b.prevKey[:0], key...)
	return nil
}

func (b *ParallelStreamRoot) flush(ctx context.Context) error {
	if b.current == nil {
		return nil
	}
	batch := b.current
	b.current = nil
	select {
	case b.queued <- struct{}{}:
	case <-b.stopped:
		b.err = b.workerErr
		return b.err
	case <-ctx.Done():
		b.err = ctx.Err()
		return b.err
	}
	b.inputs[batch.shard%len(b.inputs)] <- batch
	return nil
}

func (b *ParallelStreamRoot) RootHash() (common.Hash, error) {
	if b.closed {
		return b.root, b.err
	}
	b.closed = true
	if b.err == nil {
		_ = b.flush(context.Background())
	}
	b.current = nil
	for _, input := range b.inputs {
		close(input)
	}
	b.wg.Wait()
	parts := b.parts
	b.parts = nil
	if b.err == nil {
		b.err = b.workerErr
	}
	if b.err != nil {
		return common.Hash{}, b.err
	}
	for level := pbinStreamRootPartitionBits - 1; level >= 0; level-- {
		width := 1 << (pbinStreamRootPartitionBits - level)
		for i := 0; i < len(parts); i += width {
			left, right := parts[i], parts[i+width/2]
			if left == nil {
				parts[i] = right
			} else if right != nil {
				left.push(level)
				left.right, _ = right.fold(level)
			}
		}
	}
	if parts[0] == nil {
		b.root = EmptyTreeHash
	} else {
		b.root, b.err = parts[0].RootHash()
	}
	return b.root, b.err
}

func (b *ParallelStreamRoot) run(input <-chan *parallelStreamRootBatch) {
	for {
		var batch *parallelStreamRootBatch
		var ok bool
		select {
		case <-b.stopped:
			return
		case batch, ok = <-input:
			if !ok {
				return
			}
		}
		builder := b.parts[batch.shard]
		if builder == nil {
			builder = &StreamRootBuilder{sum: b.sum}
			b.parts[batch.shard] = builder
		}
		start := 0
		for _, end := range batch.keyEnds {
			if err := builder.Add(batch.arena[start:end], batch.arena[end:end+ValueLength]); err != nil {
				b.stopOnce.Do(func() {
					b.workerErr = err
					close(b.stopped)
				})
				return
			}
			start = end + ValueLength
		}
		<-b.queued
	}
}

func (b *parallelStreamRootBatch) canAppend(key, value []byte) bool {
	return len(b.arena)+len(key)+len(value) <= cap(b.arena)
}

func streamRootShard(key []byte) int {
	shard := int(key[0]) << 4
	if len(key) > 1 {
		shard |= int(key[1] >> 4)
	}
	return shard
}

const (
	parallelStreamRootBatchBytes   = 4 * 1024 * 1024
	parallelStreamRootQueueBatches = 512
	pbinStreamRootPartitionBits    = 12
)
