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
	"fmt"
	"math/bits"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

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

	workers = min(workers, len(storage))
	// largest tasks start first, so the longest one does not start last and hold back the accounts that wait on it
	order := make([]int, len(storage))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return len(storage[b].entries) - len(storage[a].entries) })
	ProbeStorWorkers.Add(int64(workers))
	var next atomic.Int64
	g, gCtx := errgroup.WithContext(ctx)
	if fanOutMin <= 0 {
		fanOutMin = defaultStorageFanOutMin
	}
	taskPlan := foldPlan{ctx: gCtx, factory: factory, workers: accountPlaneFanout, fanOutMin: fanOutMin, tryAcquire: true}
	for range workers {
		g.Go(func() error {
			tf := time.Now()
			workerCtx, cleanup := factory(gCtx)
			ProbeStorSetupNs.Add(int64(time.Since(tf)))
			if cleanup != nil {
				defer cleanup()
			}
			for {
				if err := gCtx.Err(); err != nil {
					return err
				}
				k := int(next.Add(1)) - 1
				if k >= len(storage) {
					return nil
				}
				i := order[k]
				tt := time.Now()
				root, taskParts, err := runStorageTaskWithPlan(gCtx, workerCtx, storage[i], taskPlan)
				d := int64(time.Since(tt))
				ProbeStorTaskN.Add(1)
				ProbeStorTaskSumNs.Add(d)
				for m := ProbeStorTaskMaxNs.Load(); d > m && !ProbeStorTaskMaxNs.CompareAndSwap(m, d); m = ProbeStorTaskMaxNs.Load() {
				}
				if err != nil {
					return err
				}
				roots[i], parts[i] = root, taskParts
				done(i)
			}
		})
	}
	return g.Wait()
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
	if n := probeFanOutMin; n > 0 {
		fanOutMin = n
	}
	if n := probeStorWorkers; n > 0 {
		storageWorkersMax = n
	}
	accountWorkers := workers
	if workers <= 0 {
		accountWorkers = min(runtime.GOMAXPROCS(0), accountPlaneFanout)
	}
	storageWorkers := storageWorkerCount(workers, runtime.GOMAXPROCS(0), storageWorkersMax)
	storageRoots := make([][32]byte, len(storage))
	storageParts := make([]deltaParts, len(storage))
	accountFold := foldPlan{ctx: ctx, factory: factory, workers: accountWorkers}
	storageAsync := factory != nil && storageWorkers > 1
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
	storageCtx, cancelStorage := context.WithCancel(ctx)
	defer cancelStorage()
	storageReady := make(chan struct{})
	var storageErr error
	collectStorage := func() {
		defer close(storageReady)
		ts := time.Now()
		defer func() { ProbeStorNs.Add(int64(time.Since(ts))) }()
		storageErr = runStoragePhase(storageCtx, rawCtx, factory, storage, storageRoots, storageParts, storageWorkers, fanOutMin, taskDone)
	}
	nextReady := func() int {
		tw := time.Now()
		defer func() { ProbeReadyWaitNs.Add(int64(time.Since(tw))) }()
		select {
		case nib := <-ready:
			return nib
		case <-storageReady:
			if storageErr != nil {
				return -1
			}
			return <-ready
		}
	}
	if storageAsync {
		go collectStorage()
	} else {
		collectStorage()
	}
	tl := time.Now()
	root, err := g.loadRoot(rawCtx)
	ProbeLoadRootNs.Add(int64(time.Since(tl)))
	if err != nil {
		cancelStorage()
		<-storageReady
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
	pipeline := func(workerCtx commitment.PatriciaContext, nib int, group []int) error {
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
		hash, err := g.materialize(ctx, workerCtx, child, root, &groupParts[nib])
		if err != nil {
			return err
		}
		groupHashes[nib], pipelined[nib] = hash, true
		return nil
	}
	tp := time.Now()
	if err := g.planAccounts(rawCtx, root, accounts, plans, accountFold, nextReady, pipeline); err != nil {
		cancelStorage()
		<-storageReady
		return [32]byte{}, nil, err
	}
	tw := time.Now()
	ProbePlanNs.Add(int64(tw.Sub(tp)))
	<-storageReady
	ProbeStorTailWaitNs.Add(int64(time.Since(tw)))
	defer func() { ProbeTailNs.Add(int64(time.Since(tw))) }()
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
	parallelFor(len(remaining), accountWorkers, 1024, func(k int) { encode(remaining[k]) })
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
		if plan.delete || len(root.path) != 0 {
			rest = append(rest, i)
			continue
		}
		nib := plan.entry.hashedKey[0]
		groups[nib] = append(groups[nib], i)
	}
	children := root.childMask
	for nib, group := range groups {
		if len(group) != 0 {
			children |= 1 << nib
		}
	}
	for nib, group := range groups {
		if len(group) == 0 {
			continue
		}
		if root.childMask&(1<<nib) == 0 && bits.OnesCount16(children) > 1 && plans[group[0]].entry.hashedKey[1] != plans[group[len(group)-1]].entry.hashedKey[1] {
			root.setChild(nib, fork([]byte{byte(nib)}))
		}
		if child := root.child(nib); child == nil || len(child.path) != 1 {
			rest = append(rest, group...)
			groups[nib] = nil
		}
	}
	slices.Sort(rest)
	var groupErrs [16]error
	parallelFor(16, min(accountWorkers, (len(remaining)+1023)/1024), 1, func(nib int) {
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

func (g graph) planAccounts(ctx commitment.PatriciaContext, root *node, accounts []accountEntry, plans []accountPlan, plan foldPlan, next func() int, after func(ctx commitment.PatriciaContext, nib int, group []int) error) error {
	planOne := func(ctx commitment.PatriciaContext, i int) error {
		p, err := g.accountPlanFor(ctx, root, accounts[i])
		plans[i] = p
		return err
	}
	fanned, err := g.fanOutRoot(ctx, root, len(accounts), func(i int) byte { return accounts[i].hashedKey[0] }, plan, planOne, next, after)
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

func (g graph) fanOutRoot(ctx commitment.PatriciaContext, root *node, n int, nibOf func(i int) byte, plan foldPlan, fn func(ctx commitment.PatriciaContext, i int) error, next func() int, after func(ctx commitment.PatriciaContext, nib int, group []int) error) (bool, error) {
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
	}); err != nil || after == nil {
		return true, err
	}
	return true, plan.runEach(ctx, len(nibs), func(int) int { return next() }, func(workerCtx commitment.PatriciaContext, _, nib int) error {
		return after(workerCtx, nib, groups[nib])
	})
}
