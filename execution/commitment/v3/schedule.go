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

package v3

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/execution/commitment"
)

type accountPlan struct {
	entry    accountEntry
	oldValue []byte
	found    bool
	delete   bool
	skip     bool
	value    []byte
	err      error
}

const (
	storageOversubscribe = 4
	accountPlaneFanout   = 16
)

func runStoragePhase(ctx context.Context, rawCtx commitment.PatriciaContext, factory commitment.TrieContextFactory, storage []storageTask, roots [][32]byte, parts []deltaParts, workers, fanOutMin int, done func(i int)) error {
	if len(storage) == 0 {
		return nil
	}
	if factory == nil || workers <= 1 {
		for i, task := range storage {
			if err := ctx.Err(); err != nil {
				return err
			}
			root, taskParts, err := runStorageTaskWithPlan(ctx, rawCtx, task, foldPlan{})
			if err != nil {
				return err
			}
			roots[i], parts[i] = root, taskParts
			done(i)
		}
		return nil
	}

	return startStorageWorkers(ctx, rawCtx, factory, storage, roots, parts, workers, fanOutMin, done)()
}

func startStorageWorkers(ctx context.Context, caller commitment.PatriciaContext, factory commitment.TrieContextFactory, storage []storageTask, roots [][32]byte, parts []deltaParts, workers, fanOutMin int, done func(i int)) func() error {
	var next atomic.Int64
	g, gCtx := errgroup.WithContext(ctx)
	if fanOutMin <= 0 {
		fanOutMin = defaultStorageFanOutMin
	}
	run := func(runCtx context.Context, reader commitment.PatriciaContext) error {
		taskPlan := foldPlan{ctx: runCtx, factory: factory, workers: accountPlaneFanout, fanOutMin: fanOutMin}
		for {
			if err := runCtx.Err(); err != nil {
				return err
			}
			i := int(next.Add(1)) - 1
			if i >= len(storage) {
				return nil
			}
			root, taskParts, err := runStorageTaskWithPlan(runCtx, reader, storage[i], taskPlan)
			if err != nil {
				return err
			}
			roots[i], parts[i] = root, taskParts
			done(i)
		}
	}
	for range min(workers, len(storage)) {
		g.Go(func() error {
			worker := foldWorker{ctx: gCtx, factory: factory}
			defer worker.close()
			workerCtx := worker.acquire()
			if workerCtx == nil {
				return gCtx.Err()
			}
			return run(gCtx, workerCtx)
		})
	}
	return func() error {
		if err := g.Wait(); err != nil || next.Load() != 0 {
			return err
		}
		return run(ctx, caller)
	}
}

// storageWorkerCount is the storage phase's worker count: workers when set, else procs oversubscribed, at most maxWorkers when set.
func storageWorkerCount(workers, procs, maxWorkers int) int {
	n := workers
	if n <= 0 {
		n = procs * storageOversubscribe
	}
	if maxWorkers > 0 {
		n = min(n, maxWorkers)
	}
	return n
}

func runScheduledPhases(ctx context.Context, rawCtx commitment.PatriciaContext, factory commitment.TrieContextFactory, storage []storageTask, accounts []accountEntry, workers, storageWorkersMax, fanOutMin int) ([32]byte, deltaParts, error) {
	accountWorkers := workers
	if workers <= 0 {
		accountWorkers = min(runtime.GOMAXPROCS(0), accountPlaneFanout)
	}
	storageWorkers := storageWorkerCount(workers, runtime.GOMAXPROCS(0), storageWorkersMax)
	storageRoots := make([][32]byte, len(storage))
	storageParts := make([]deltaParts, len(storage))
	accountFold := foldPlan{ctx: ctx, factory: factory, workers: accountWorkers}
	g := graph{plane: PlaneAccount}
	var hasAccounts [16]bool
	for i := range accounts {
		hasAccounts[accounts[i].hashedKey[0]] = true
	}
	taskOf := make(map[[32]byte]int, len(storage))
	var storageLeft [16]atomic.Int32
	for i, task := range storage {
		taskOf[task.addrHash] = i
		storageLeft[task.addrHash[0]>>4].Add(1)
	}
	ready := make(chan int, 16)
	for nib := range 16 {
		if hasAccounts[nib] && storageLeft[nib].Load() == 0 {
			ready <- nib
		}
	}
	taskDone := func(i int) {
		if nib := storage[i].addrHash[0] >> 4; storageLeft[nib].Add(-1) == 0 && hasAccounts[nib] {
			ready <- int(nib)
		}
	}
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	eg, egCtx := errgroup.WithContext(workCtx)
	var waitStorage func() error
	if factory != nil && storageWorkers > 1 && len(storage) != 0 {
		waitStorage = startStorageWorkers(egCtx, rawCtx, factory, storage, storageRoots, storageParts, storageWorkers, fanOutMin, taskDone)
	} else {
		err := runStoragePhase(egCtx, rawCtx, factory, storage, storageRoots, storageParts, storageWorkers, fanOutMin, taskDone)
		waitStorage = func() error { return err }
	}
	root, err := g.loadRoot(rawCtx)
	if err != nil {
		cancel()
		_ = waitStorage()
		return [32]byte{}, nil, err
	}
	plans := make([]accountPlan, len(accounts))
	accountValues := make([]byte, accountLeafScratch*len(plans))
	encode := func(i int) {
		plan := &plans[i]
		if plan.skip || plan.delete {
			return
		}
		storageRoot := empty.RootHash
		if plan.entry.storageDirty {
			task, ok := taskOf[hashAddressPath(plan.entry.hashedKey)]
			if !ok {
				plans[i].err = errNodeRecord
				return
			}
			storageRoot = storageRoots[task]
			if !plan.found && plan.entry.update == nil && storageRoot == empty.RootHash {
				plan.skip = true
				return
			}
		}
		update, existingRoot, updateErr := accountUpdate(plan.oldValue, plan.found, plan.entry.update)
		if updateErr != nil {
			plans[i].err = updateErr
			return
		}
		if !plan.entry.storageDirty && plan.found {
			copy(storageRoot[:], existingRoot)
		}
		at := i * accountLeafScratch
		plans[i].value = EncodeAccountLeaf(update, storageRoot[:], accountValues[at:at:at+accountLeafScratch])
	}

	var pipelined [16]bool
	var groupHashes [16][32]byte
	var groupParts [16]deltaParts
	var pending [16]*pendingRemoval
	var unfinished [16]bool
	materialize := func(reader brancher, nib int) error {
		hash, err := g.materialize(ctx, reader, root.child(nib), root, &groupParts[nib])
		if err != nil {
			return err
		}
		groupHashes[nib], pipelined[nib] = hash, true
		return nil
	}
	pipeline := func(workerCtx brancher, nib int, group []int) error {
		child := root.child(nib)
		if len(root.path) != 0 || child == nil || len(child.path) != 1 {
			return nil
		}
		for k, i := range group {
			encode(i)
			if err := plans[i].err; err != nil {
				return err
			}
			plan := &plans[i]
			switch {
			case plan.skip:
			case plan.delete:
				state, err := remove(child, plan.entry.hashedKey)
				if err != nil {
					return err
				}
				if state.kind != removalKeep {
					pending[nib] = &pendingRemoval{state: state, rest: group[k+1:]}
					return nil
				}
			default:
				if err := insert(child, plan.entry.hashedKey, plans[i].value); err != nil {
					return err
				}
			}
		}
		if err := materialize(workerCtx, nib); !errors.Is(err, errNoWorker) {
			return err
		}
		unfinished[nib] = true
		return nil
	}
	startPipeline := func(groups [16][]int, workers int) {
		for range workers {
			eg.Go(func() error {
				worker := foldWorker{ctx: egCtx, factory: factory}
				defer worker.close()
				for {
					nib, ok := worker.nextReady(ready)
					if err := egCtx.Err(); !ok || err != nil {
						return err
					}
					if err := pipeline(&worker, nib, groups[nib]); err != nil {
						return err
					}
				}
			})
		}
	}
	if err := g.planAccounts(rawCtx, root, accounts, plans, accountFold, startPipeline); err != nil {
		cancel()
		_ = waitStorage()
		return [32]byte{}, nil, err
	}
	storageErr := waitStorage()
	close(ready)
	if err := eg.Wait(); err != nil {
		return [32]byte{}, nil, err
	}
	for nib, resume := range unfinished {
		if !resume {
			continue
		}
		if err := materialize(rawCtx, nib); err != nil {
			return [32]byte{}, nil, err
		}
	}
	if storageErr != nil {
		return [32]byte{}, nil, storageErr
	}

	remaining := make([]int, 0, len(plans))
	for i := range plans {
		if nib := plans[i].entry.hashedKey[0]; !pipelined[nib] && pending[nib] == nil {
			remaining = append(remaining, i)
		}
	}
	for nib := range 16 {
		switch {
		case pipelined[nib]:
			root.setStoredChild(nib, groupHashes[nib][:], nil)
		case pending[nib] != nil:
			applyRemoval(root, nib, pending[nib].state)
			remaining = append(remaining, pending[nib].rest...)
		}
	}
	slices.Sort(remaining)
	parallelFor(len(remaining), workers, 1024, func(k int) { encode(remaining[k]) })
	var groups [16][]int
	var rest []int
	for _, i := range remaining {
		if err := plans[i].err; err != nil {
			return [32]byte{}, nil, err
		}
		plan := &plans[i]
		if plan.skip {
			continue
		}
		nib := plan.entry.hashedKey[0]
		if child := root.child(int(nib)); !plan.delete && len(root.path) == 0 && child != nil && len(child.path) == len(root.path)+1 {
			groups[nib] = append(groups[nib], i)
			continue
		}
		rest = append(rest, i)
	}
	var groupErrs [16]error
	parallelFor(16, min(workers, (len(remaining)+1023)/1024), 1, func(nib int) {
		for _, i := range groups[nib] {
			if err := insert(root, plans[i].entry.hashedKey, plans[i].value); err != nil {
				groupErrs[nib] = err
				return
			}
		}
	})
	for _, err := range groupErrs {
		if err != nil {
			return [32]byte{}, nil, err
		}
	}
	for _, i := range rest {
		hashedKey := plans[i].entry.hashedKey
		if plans[i].delete {
			if err := removeRoot(root, hashedKey); err != nil {
				return [32]byte{}, nil, err
			}
			continue
		}
		if err := insertRoot(root, hashedKey, plans[i].value); err != nil {
			return [32]byte{}, nil, err
		}
	}
	accountParts, hash, err := g.persistGraph(ctx, rawCtx, root, accountFold)
	if err != nil {
		return [32]byte{}, nil, err
	}
	return hash, slices.Concat(slices.Concat(storageParts...), slices.Concat(groupParts[:]...), accountParts), nil
}

type pendingRemoval struct {
	state removalState
	rest  []int
}

func (g graph) planAccounts(ctx commitment.PatriciaContext, root *node, accounts []accountEntry, plans []accountPlan, plan foldPlan, startPipeline func([16][]int, int)) error {
	planOne := func(ctx commitment.PatriciaContext, i int) error {
		p, err := g.accountPlanFor(ctx, root, accounts[i])
		plans[i] = p
		return err
	}
	fanned, err := g.fanOutRoot(ctx, root, len(accounts), func(i int) byte { return accounts[i].hashedKey[0] }, plan, planOne, startPipeline)
	if err != nil || fanned {
		return err
	}
	for i := range accounts {
		if err := planOne(ctx, i); err != nil {
			return err
		}
	}
	return nil
}

func parallelFor(n, workers, chunk int, fn func(i int)) {
	w := min(workers, (n+chunk-1)/chunk)
	if w <= 1 {
		for i := range n {
			fn(i)
		}
		return
	}
	var next atomic.Int64
	var wg sync.WaitGroup
	for range w {
		wg.Go(func() {
			for {
				lo := int(next.Add(int64(chunk))) - chunk
				if lo >= n {
					return
				}
				for i := lo; i < min(lo+chunk, n); i++ {
					fn(i)
				}
			}
		})
	}
	wg.Wait()
}

func (g graph) accountPlanFor(ctx commitment.PatriciaContext, root *node, entry accountEntry) (accountPlan, error) {
	oldValue, found, stored := accountLeafAt(root, entry.hashedKey)
	if stored {
		if err := g.ensurePath(ctx, root, entry.hashedKey); err != nil {
			return accountPlan{}, fmt.Errorf("%w: account path %x: %w", errNodeRecord, entry.hashedKey, err)
		}
		oldValue, found, _ = accountLeafAt(root, entry.hashedKey)
	}
	plan := accountPlan{entry: entry, oldValue: oldValue, found: found}
	switch {
	case entry.update != nil && entry.update.Deleted():
		plan.delete = found
		plan.skip = !found
	case !entry.storageDirty && entry.update == nil:
		plan.skip = true
	}
	return plan, nil
}

func (g graph) ensureRootChildren(ctx commitment.PatriciaContext, root *node, nibs []int) error {
	for _, nib := range nibs {
		bit := uint16(1) << nib
		if root.childMask&bit == 0 || root.leafMask&bit != 0 || root.child(nib) != nil {
			continue
		}
		if !root.hasChildHash(nib) {
			return errNodeRecord
		}
		child, err := g.unfoldChild(ctx, root.childPath(nib, nil))
		if err != nil {
			return err
		}
		root.setChild(nib, child)
	}
	return nil
}

func (g graph) fanOutRoot(ctx commitment.PatriciaContext, root *node, n int, nibOf func(i int) byte, plan foldPlan, fn func(ctx commitment.PatriciaContext, i int) error, startPipeline func([16][]int, int)) (bool, error) {
	if !plan.parallel() || len(root.path) != 0 {
		return false, nil
	}
	var groups [16][]int
	for i := range n {
		nib := nibOf(i)
		groups[nib] = append(groups[nib], i)
	}
	nibs := make([]int, 0, 16)
	for nib := range groups {
		if len(groups[nib]) != 0 {
			nibs = append(nibs, nib)
		}
	}
	if len(nibs) < 2 {
		return false, nil
	}
	if err := g.ensureRootChildren(ctx, root, nibs); err != nil {
		return true, err
	}
	if err := plan.run(ctx, nibs, func(workerCtx commitment.PatriciaContext, _, nib int) error {
		for _, i := range groups[nib] {
			if err := fn(workerCtx, i); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return true, err
	}
	if startPipeline != nil {
		startPipeline(groups, min(plan.workers, len(nibs)))
	}
	return true, nil
}

func (w *foldWorker) nextReady(ready <-chan int) (int, bool) {
	select {
	case nib, ok := <-ready:
		return nib, ok
	default:
		w.close()
	}
	select {
	case nib, ok := <-ready:
		return nib, ok
	case <-w.ctx.Done():
		return 0, false
	}
}
