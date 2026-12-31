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

package pbt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
)

type phaseTaskKind uint8

const (
	phaseBucket phaseTaskKind = iota
	phaseBucketSubtask
	phaseChain
	phaseJoin
)

type phaseTask struct {
	kind         phaseTaskKind
	key          string
	prefix       eip8297.Bitpath
	zone         byte
	nibble       byte
	ops          []Op
	dependencies []int
	resultStart  int
	resultEnd    int
	batch        []phaseTask
	initial      phaseBucketResult
}

type phasePlan struct {
	tasks   []phaseTask
	results int
}

type phaseGroup struct {
	zone   byte
	nibble byte
	stem   []byte
}

func phaseOpGroup(op *Op) (phaseGroup, error) {
	key := opKey(*op)
	if len(op.Drop) != 0 {
		if len(key) != 33 || (key[0] != eip8297.AccountZone && key[0] != eip8297.StorageZone) {
			return phaseGroup{}, errInsertKey
		}
	} else if len(key) == 0 {
		return phaseGroup{}, errInsertKey
	} else if keyLen, ok := eip8297.ZoneKeyLength(key[0]); !ok || len(key) != keyLen {
		return phaseGroup{}, fmt.Errorf("invalid tree key")
	}
	group := phaseGroup{zone: key[0], nibble: key[1] >> 4}
	if group.zone == eip8297.StorageZone {
		group.stem = key[:33]
	}
	return group, nil
}

func (g *phaseGroup) same(other *phaseGroup) bool {
	return g.zone == other.zone && g.nibble == other.nibble && bytes.Equal(g.stem, other.stem)
}

const (
	phaseGrainMin       = 128
	phaseGrainPerWorker = 4
)

func phaseGrainFor(roundKeys, workers int) int {
	return max(phaseGrainMin, roundKeys/(phaseGrainPerWorker*max(workers, 1)))
}

type phaseScan struct {
	tasks        []phaseTask
	chainIndexes []int
	buckets      []phaseGroup
	bucketOps    [][]Op
}

func scanPhaseOps(ops []Op) (phaseScan, error) {
	var scan phaseScan
	if err := validateOps(ops); err != nil {
		return scan, err
	}
	add := func(group phaseGroup, run []Op) {
		if group.stem == nil {
			scan.chainIndexes = append(scan.chainIndexes, len(scan.tasks))
			scan.tasks = append(scan.tasks, phaseTask{kind: phaseChain, zone: group.zone, nibble: group.nibble, prefix: chainPrefix(group.zone, group.nibble), ops: run})
			return
		}
		scan.buckets = append(scan.buckets, group)
		scan.bucketOps = append(scan.bucketOps, run)
	}
	var group phaseGroup
	start := 0
	for i := range ops {
		next, err := phaseOpGroup(&ops[i])
		if err != nil {
			return phaseScan{}, err
		}
		if i > 0 && !next.same(&group) {
			add(group, ops[start:i:i])
			start = i
		}
		group = next
	}
	if len(ops) > 0 {
		add(group, ops[start:len(ops):len(ops)])
	}
	scan.tasks = slices.Grow(scan.tasks, len(scan.buckets)+17)
	return scan, nil
}

func (s *phaseScan) bucketTask(b int) (phaseTask, error) {
	path := eip8297.PathFromBits(s.buckets[b].stem, 264)
	key, err := EncodeRowKey(&path)
	if err != nil {
		return phaseTask{}, err
	}
	return phaseTask{kind: phaseBucket, key: string(key), prefix: path, ops: s.bucketOps[b]}, nil
}

func (s *phaseScan) splitBucket(bucket *phaseTask) {
	ops := bucket.ops
	bucket.ops = nil
	bucket.dependencies = make([]int, 0, 16)
	start := 0
	for i := 1; i <= len(ops); i++ {
		if i < len(ops) && ops[i].Key[33]>>4 == ops[start].Key[33]>>4 {
			continue
		}
		bucket.dependencies = append(bucket.dependencies, len(s.tasks))
		s.tasks = append(s.tasks, phaseTask{kind: phaseBucketSubtask, key: bucket.key, prefix: eip8297.PathFromBits(ops[start].Key, bucket.prefix.BitLen+4), ops: ops[start:i:i]})
		start = i
	}
}

func (s *phaseScan) finish(deps *[16][]int) phasePlan {
	for nibble, indexes := range deps {
		if len(indexes) == 0 {
			continue
		}
		task := phaseTask{kind: phaseChain, zone: eip8297.StorageZone, nibble: byte(nibble), prefix: chainPrefix(eip8297.StorageZone, byte(nibble)), dependencies: indexes}
		s.chainIndexes = append(s.chainIndexes, len(s.tasks))
		s.tasks = append(s.tasks, task)
	}
	s.tasks = append(s.tasks, phaseTask{kind: phaseJoin, dependencies: s.chainIndexes})
	results := 0
	for i := range s.tasks {
		s.tasks[i].resultStart = results
		results += max(1, len(s.tasks[i].batch))
		s.tasks[i].resultEnd = results
	}
	return phasePlan{tasks: s.tasks, results: results}
}

func buildPhasePlanGrain(ops []Op, grain int) (phasePlan, error) {
	scan, err := scanPhaseOps(ops)
	if err != nil {
		return phasePlan{}, err
	}
	type unit struct{ first, last, ops int }
	units := make([]unit, 0, len(scan.buckets))
	for b := 0; b < len(scan.buckets); {
		u := unit{first: b, last: b + 1, ops: len(scan.bucketOps[b])}
		for u.last < len(scan.buckets) && scan.buckets[u.last].nibble == scan.buckets[b].nibble && u.ops+len(scan.bucketOps[u.last]) <= grain {
			u.ops += len(scan.bucketOps[u.last])
			u.last++
		}
		units = append(units, u)
		b = u.last
	}
	slices.SortStableFunc(units, func(a, b unit) int { return b.ops - a.ops })
	var deps [16][]int
	for _, u := range units {
		task := phaseTask{kind: phaseBucket}
		if u.last-u.first == 1 {
			task, err = scan.bucketTask(u.first)
			if err != nil {
				return phasePlan{}, err
			}
			if len(task.ops) > grain && !hasDrop(task.ops) {
				scan.splitBucket(&task)
			}
		} else {
			task.batch = make([]phaseTask, 0, u.last-u.first)
			for b := u.first; b < u.last; b++ {
				single, err := scan.bucketTask(b)
				if err != nil {
					return phasePlan{}, err
				}
				task.batch = append(task.batch, single)
			}
		}
		nibble := scan.buckets[u.first].nibble
		deps[nibble] = append(deps[nibble], len(scan.tasks))
		scan.tasks = append(scan.tasks, task)
	}
	return scan.finish(&deps), nil
}

func chainPrefix(zone, nibble byte) eip8297.Bitpath {
	return eip8297.PathFromBits([]byte{zone, nibble << 4}, 12)
}

func hasDrop(ops []Op) bool {
	for _, op := range ops {
		if len(op.Drop) != 0 {
			return true
		}
	}
	return false
}

func runPhasePlan(ctx context.Context, workers int, plan phasePlan, factory commitment.TrieContextFactory, run func(context.Context, commitment.PatriciaContext, phaseTask) error) error {
	if len(plan.tasks) == 0 {
		return nil
	}
	if workers <= 0 {
		workers = runtime.NumCPU()
	}
	workers = min(workers, len(plan.tasks))
	done := make([]chan struct{}, len(plan.tasks))
	for i := range done {
		done[i] = make(chan struct{})
	}
	var next atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	for range workers {
		g.Go(func() error {
			var workerContext commitment.PatriciaContext
			var cleanup func()
			if factory != nil {
				workerContext, cleanup = factory(gctx)
				if cleanup != nil {
					defer cleanup()
				}
				if workerContext == nil {
					return errors.New("trie context factory returned a nil context")
				}
			}
			for {
				if err := gctx.Err(); err != nil {
					return err
				}
				i := int(next.Add(1)) - 1
				if i >= len(plan.tasks) {
					return nil
				}
				for _, dependency := range plan.tasks[i].dependencies {
					select {
					case <-done[dependency]:
					case <-gctx.Done():
						return gctx.Err()
					}
				}
				if err := run(gctx, workerContext, plan.tasks[i]); err != nil {
					return err
				}
				close(done[i])
			}
		})
	}
	return g.Wait()
}

func (t *Trie) ProcessParallelContext(ctx context.Context, ops []Op, workers int) (common.Hash, error) {
	return t.processParallelContext(ctx, ops, workers, phaseGrainFor(len(ops), workers))
}

func (t *Trie) processParallelContext(ctx context.Context, ops []Op, workers, grain int) (common.Hash, error) {
	if err := ctx.Err(); err != nil {
		return common.Hash{}, err
	}
	if err := t.beginDeferredRound(); err != nil {
		return common.Hash{}, err
	}
	if t.ctx == nil || workers == 1 || len(ops) < 2 || mergeNeedsSerialBoundary(ops) {
		return t.Process(ops)
	}
	if t.roundPending {
		t.ResetContext(t.ctx)
	}
	plan, err := buildPhasePlanGrain(ops, grain)
	if err != nil {
		return common.Hash{}, err
	}
	t.roundPending = true
	hash, err := t.processParallelPhaseA(ctx, workers, plan)
	if err != nil {
		t.ResetContext(t.ctx)
	}
	return hash, err
}

func mergeNeedsSerialBoundary(ops []Op) bool {
	if len(ops) == 0 {
		return false
	}
	if ops[0].merge != nil && ops[0].merge.kind == mergeCodeHash {
		return true
	}
	last := ops[len(ops)-1].merge
	return last != nil && last.kind == mergeBasicData
}
