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
	"encoding/binary"
	"errors"
	"sync"

	"github.com/erigontech/erigon/common"
)

var ErrParallelStreamRootWorkers = errors.New("eip8297: parallel stream root worker count is not positive")

type parallelStreamRootBatch struct {
	shard int
	data  []byte
}

type ParallelStreamRoot struct {
	sum     HashFn
	inputs  []chan *parallelStreamRootBatch
	queued  chan struct{}
	parts   []*StreamRootBuilder
	wg      sync.WaitGroup
	closed  bool
	prevKey []byte
	err     error
	root    common.Hash
	current *parallelStreamRootBatch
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
		sum:    sum,
		inputs: make([]chan *parallelStreamRootBatch, workers),
		queued: make(chan struct{}, maxBatches),
		parts:  make([]*StreamRootBuilder, 1<<pbinStreamRootPartitionBits),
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
	if err := validateStreamRootLeaf(b.prevKey, key, value); err != nil {
		b.err = err
		return err
	}
	shard := streamRootShard(key)
	need := 2 + len(key) + ValueLength
	first := b.current == nil || b.current.shard != shard
	if first || len(b.current.data)+need > cap(b.current.data) {
		size := max(1024, need)
		if !first {
			size = max(size, min(2*cap(b.current.data), parallelStreamRootBatchBytes))
		}
		if err := b.flush(ctx); err != nil {
			return err
		}
		b.current = &parallelStreamRootBatch{shard: shard, data: make([]byte, 0, size)}
	}
	data := binary.BigEndian.AppendUint16(b.current.data, uint16(len(key)))
	start := len(data)
	data = append(data, key...)
	b.prevKey = data[start:]
	data = append(data, value...)
	b.current.data = data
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
	b.prevKey = nil
	for _, input := range b.inputs {
		close(input)
	}
	b.wg.Wait()
	parts := b.parts
	b.parts = nil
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
	for batch := range input {
		builder := b.parts[batch.shard]
		if builder == nil {
			builder = &StreamRootBuilder{sum: b.sum}
			b.parts[batch.shard] = builder
		}
		for data := batch.data; len(data) > 0; {
			n := int(binary.BigEndian.Uint16(data))
			data = data[2:]
			builder.add(data[:n], data[n:n+ValueLength])
			data = data[n+ValueLength:]
		}
		<-b.queued
	}
}

func streamRootShard(key []byte) int {
	shard := int(key[0]) << 4
	if len(key) > 1 {
		shard |= int(key[1] >> 4)
	}
	return shard
}

const (
	parallelStreamRootBatchBytes   = 256 * 1024
	parallelStreamRootQueueBatches = 512
	pbinStreamRootPartitionBits    = 12
)
