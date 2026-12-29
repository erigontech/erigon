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
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common"
)

var ErrParallelStreamRootWorkers = errors.New("eip8297: parallel stream root worker count is not positive")

type streamRootSubtree struct {
	firstBits []byte
	branches  []streamRootBranch
	lastLeaf  common.Hash
	direct    bool
	hasLeaf   bool
}

type parallelStreamRootBatch struct {
	shard   int
	arena   []byte
	keyEnds []int
}

type ParallelStreamRoot struct {
	sum          HashFn
	inputs       []chan *parallelStreamRootBatch
	queued       chan struct{}
	stopped      chan struct{}
	stopOnce     sync.Once
	parts        []map[int]streamRootSubtree
	workerErrs   []error
	workerErrMu  sync.Mutex
	workerFailed atomic.Bool
	wg           sync.WaitGroup
	closed       bool
	prevKey      []byte
	err          error
	root         common.Hash
	rootReady    bool
	current      *parallelStreamRootBatch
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
		sum:        sum,
		inputs:     make([]chan *parallelStreamRootBatch, workers),
		queued:     make(chan struct{}, maxBatches),
		stopped:    make(chan struct{}),
		parts:      make([]map[int]streamRootSubtree, workers),
		workerErrs: make([]error, workers),
	}
	for worker := range workers {
		b.inputs[worker] = make(chan *parallelStreamRootBatch, maxBatches)
		b.parts[worker] = make(map[int]streamRootSubtree)
		b.wg.Add(1)
		go b.run(worker)
	}
	return b, nil
}

func (b *ParallelStreamRoot) AddContext(ctx context.Context, key, value []byte) error {
	if b.err != nil {
		return b.err
	}
	if b.workerFailed.Load() {
		err := b.workerError()
		b.err = err
		return err
	}
	if b.closed {
		return errors.New("eip8297: parallel stream root is closed")
	}
	if err := validateStreamRootLeaf(key, value); err != nil {
		b.err = err
		return err
	}
	if bytes.Compare(key, b.prevKey) <= 0 {
		b.err = errors.New("eip8297: stream keys are not strictly ascending")
		return b.err
	}
	if len(b.prevKey) > 0 && bytes.HasPrefix(key, b.prevKey) {
		b.err = errors.New("eip8297: stream keys are not prefix-free")
		return b.err
	}
	shard := streamRootShard(key)
	first := b.current == nil || b.current.shard != shard
	if first || !b.current.canAppend(key, value) {
		if err := b.flush(ctx); err != nil {
			return err
		}
		size := parallelStreamRootBatchBytes
		if first {
			size = maxReferenceKeyLength + ValueLength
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
		b.err = b.workerError()
		return b.err
	case <-ctx.Done():
		b.err = ctx.Err()
		return b.err
	}
	b.inputs[batch.shard%len(b.inputs)] <- batch
	return nil
}

func (b *ParallelStreamRoot) RootHash() (common.Hash, error) {
	if b.rootReady {
		return b.root, b.err
	}
	if b.closed {
		return common.Hash{}, b.err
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
	if b.err != nil {
		return common.Hash{}, b.err
	}
	if err := b.workerError(); err != nil {
		b.err = err
		return common.Hash{}, err
	}
	var nodes [1 << pbinStreamRootPartitionBits]streamRootSubtree
	for worker := range b.parts {
		for shard, subtree := range b.parts[worker] {
			nodes[shard] = subtree
		}
	}
	for level := pbinStreamRootPartitionBits - 1; level >= 0; level-- {
		groupSize := 1 << (pbinStreamRootPartitionBits - level)
		half := groupSize / 2
		for base := 0; base < len(nodes); base += groupSize {
			nodes[base] = combineStreamRootSubtrees(b.sum, level, nodes[base], nodes[base+half])
		}
	}
	root := nodes[0]
	if len(root.branches) == 0 && !root.hasLeaf {
		b.root = EmptyTreeHash
	} else {
		b.root = root.hashAt(b.sum, -1)
	}
	b.rootReady = true
	return b.root, nil
}

func (b *ParallelStreamRoot) run(worker int) {
	defer b.wg.Done()
	input := b.inputs[worker]
	var builder *StreamRootBuilder
	currentShard := -1
	for {
		var batch *parallelStreamRootBatch
		var ok bool
		select {
		case batch, ok = <-input:
			if !ok {
				if builder != nil {
					b.parts[worker][currentShard] = builder.subtree()
				}
				return
			}
		case <-b.stopped:
			return
		}
		if b.workerFailed.Load() {
			return
		}
		var err error
		if builder == nil || currentShard != batch.shard {
			if builder != nil {
				b.parts[worker][currentShard] = builder.subtree()
			}
			builder, err = NewStreamRootBuilder(b.sum)
			currentShard = batch.shard
		}
		if err == nil {
			start := 0
			for _, end := range batch.keyEnds {
				if err = builder.Add(batch.arena[start:end], batch.arena[end:end+ValueLength]); err != nil {
					break
				}
				start = end + ValueLength
			}
		}
		if err != nil {
			b.workerErrMu.Lock()
			b.workerErrs[worker] = err
			b.workerErrMu.Unlock()
			b.workerFailed.Store(true)
			b.stopOnce.Do(func() { close(b.stopped) })
			return
		}
		<-b.queued
	}
}

func (b *parallelStreamRootBatch) canAppend(key, value []byte) bool {
	return len(b.arena)+len(key)+len(value) <= cap(b.arena)
}

func (b *ParallelStreamRoot) workerError() error {
	b.workerErrMu.Lock()
	defer b.workerErrMu.Unlock()
	for _, err := range b.workerErrs {
		if err != nil {
			return err
		}
	}
	return nil
}

func streamRootShard(key []byte) int {
	shard := int(key[0]) << 4
	if len(key) > 1 {
		shard |= int(key[1] >> 4)
	}
	return shard
}

func combineStreamRootSubtrees(sum HashFn, level int, left, right streamRootSubtree) streamRootSubtree {
	if len(left.branches) == 0 && !left.hasLeaf {
		return right
	}
	if len(right.branches) == 0 && !right.hasLeaf {
		return left
	}
	return streamRootSubtree{
		firstBits: left.firstBits,
		branches: []streamRootBranch{{
			split: level,
			left:  left.hashAt(sum, level),
			right: right.hashAt(sum, level),
		}},
		direct: true,
	}
}

func (s streamRootSubtree) hashAt(sum HashFn, parentDepth int) common.Hash {
	if len(s.branches) == 0 {
		return s.lastLeaf
	}
	if s.direct {
		branch := s.branches[0]
		prefix := s.firstBits[parentDepth+1 : branch.split]
		return hashStreamRootBranch(sum, prefix, branch.left, branch.right)
	}
	root := s.lastLeaf
	for i, branch := range slices.Backward(s.branches) {
		prefix := branch.prefix
		if i == 0 {
			prefix = s.firstBits[parentDepth+1 : branch.split]
		}
		root = hashStreamRootBranch(sum, prefix, branch.left, root)
	}
	return root
}

func hashStreamRootBranch(sum HashFn, prefix []byte, left, right common.Hash) common.Hash {
	preimage := make([]byte, 0, 1+2+(len(prefix)+7)/8+2*len(left))
	preimage = append(preimage, BranchTag)
	preimage = append(preimage, EncodeBitPrefix(prefix)...)
	preimage = append(preimage, left[:]...)
	preimage = append(preimage, right[:]...)
	return common.Hash(sum(preimage))
}

const (
	parallelStreamRootBatchBytes   = 4 * 1024 * 1024
	parallelStreamRootQueueBatches = 512
	pbinStreamRootPartitionBits    = 12
)
