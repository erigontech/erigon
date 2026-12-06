// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful, but WITHOUT ANY
// WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
// FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License for
// more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package v3

import (
	"bytes"
	"context"
	"errors"

	"github.com/erigontech/erigon/common/empty"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
)

var errPhaseAUpdate = errors.New("commitment v3: invalid phase A update")

type storageEntry struct {
	path    []byte
	value   []byte
	deleted bool
}

func storageEntryOf(path []byte, update *commitment.Update) (storageEntry, error) {
	switch {
	case update.Deleted():
		return storageEntry{path: path, deleted: true}, nil
	case update.Flags&commitment.StorageUpdate == 0 || update.StorageLen < 0 || int(update.StorageLen) > len(update.Storage):
		return storageEntry{}, errPhaseAUpdate
	}
	return storageEntry{path: path, value: update.Storage[:update.StorageLen]}, nil
}

type storageTask struct {
	addrHash [32]byte
	entries  []storageEntry
	wipe     bool
}

type accountEntry struct {
	hashedKey    []byte
	update       *commitment.Update
	storageDirty bool
}

type partitioner struct {
	storage  []storageTask
	accounts []accountEntry
	entries  []storageEntry // backs the entries of the tasks that add creates; keys arrive grouped by account
}

// partitionSorted splits items, sorted by hashed key, into storage tasks and account entries.
func partitionSorted(items []feedEntry) ([]storageTask, []accountEntry, error) {
	slots := 0
	for i := range items {
		if len(items[i].hashedKey) > 64 {
			slots++
		}
	}
	p := &partitioner{entries: make([]storageEntry, 0, slots)}
	for i := range items {
		if err := p.add(items[i].hashedKey, items[i].update); err != nil {
			return nil, nil, err
		}
	}
	storage, accounts := p.done()
	return storage, accounts, nil
}

func (p *partitioner) add(hashedKey []byte, update *commitment.Update) error {
	accountHash := hashedKey[:64:64]
	if len(p.accounts) == 0 || !bytes.Equal(p.accounts[len(p.accounts)-1].hashedKey, accountHash) {
		p.accounts = append(p.accounts, accountEntry{hashedKey: accountHash})
	}
	current := &p.accounts[len(p.accounts)-1]

	if len(hashedKey) == 64 {
		current.update = update
		return nil
	}

	if !current.storageDirty {
		p.storage = append(p.storage, storageTask{addrHash: hashAddressPath(current.hashedKey)})
		current.storageDirty = true
	}
	entry, err := storageEntryOf(hashedKey[64:128:128], update)
	if err != nil {
		return err
	}
	p.entries = append(p.entries, entry)
	task := &p.storage[len(p.storage)-1]
	end := len(p.entries)
	task.entries = p.entries[end-len(task.entries)-1 : end : end]
	return nil
}

func (p *partitioner) done() (storage []storageTask, accounts []accountEntry) {
	storage, accounts = p.storage, p.accounts
	next := 0
	for i := range accounts {
		task := -1
		if accounts[i].storageDirty {
			task, next = next, next+1
		}
		update := accounts[i].update
		switch {
		case update == nil:
		case update.Deleted():
			wipe := storageTask{addrHash: hashAddressPath(accounts[i].hashedKey), wipe: true}
			if task >= 0 {
				storage[task] = wipe
				continue
			}
			storage = append(storage, wipe)
		case update.DeleteStorageSubtree:
			if task >= 0 {
				storage[task].wipe = true
				continue
			}
			storage = append(storage, storageTask{addrHash: hashAddressPath(accounts[i].hashedKey), wipe: true})
			accounts[i].storageDirty = true
		}
	}
	return storage, accounts
}

func hashAddressPath(path []byte) [32]byte {
	var addrHash [32]byte
	PackPath(path, addrHash[:0])
	return addrHash
}

const defaultStorageFanOutMin = 1024

const storageCancelCheckEvery = 256

func runStorageTaskWithPlan(runCtx context.Context, ctx commitment.PatriciaContext, task storageTask, plan foldPlan) ([32]byte, deltaParts, error) {
	if ctx == nil {
		return [32]byte{}, nil, errors.New("commitment v3: nil phase A context")
	}
	g := graph{plane: PlaneStorage, addrHash: task.addrHash[:]}
	if task.wipe {
		records, err := enumerateStorageRecords(runCtx, ctx, task.addrHash)
		if err != nil {
			return [32]byte{}, nil, err
		}
		if len(task.entries) != 0 {
			return g.rebuildStorage(ctx, task.entries, records)
		}
		if len(records) == 0 {
			return empty.RootHash, nil, nil
		}
		return empty.RootHash, deltaParts{records}, nil
	}

	root, err := g.loadRoot(ctx)
	if err != nil {
		return [32]byte{}, nil, err
	}

	fanned := false
	if len(task.entries) >= plan.fanOutMin {
		fanned, err = g.fanOutRoot(ctx, root, len(task.entries), func(i int) byte { return task.entries[i].path[0] }, plan, func(ctx commitment.PatriciaContext, i int) error {
			if i%storageCancelCheckEvery == 0 {
				if err := runCtx.Err(); err != nil {
					return err
				}
			}
			return g.ensurePath(ctx, root, task.entries[i].path)
		}, nil, nil)
		if err != nil {
			return [32]byte{}, nil, err
		}
	}
	var inserted [16]bool
	if fanned {
		if inserted, err = insertByRootChild(runCtx, root, task.entries, plan.workers); err != nil {
			return [32]byte{}, nil, err
		}
	} else {
		plan = foldPlan{}
	}

	for i, entry := range task.entries {
		if i%storageCancelCheckEvery == 0 {
			if err := runCtx.Err(); err != nil {
				return [32]byte{}, nil, err
			}
		}
		if inserted[entry.path[0]] {
			continue
		}
		if !fanned && bytes.HasPrefix(entry.path, root.path) {
			if err := g.ensurePath(ctx, root, entry.path); err != nil {
				return [32]byte{}, nil, err
			}
		}
		if entry.deleted {
			if err := removeRoot(root, entry.path); err != nil {
				if errors.Is(err, ErrRemoveNotFound) {
					continue
				}
				return [32]byte{}, nil, err
			}
			continue
		}
		if err := insertRoot(root, entry.path, entry.value); err != nil {
			return [32]byte{}, nil, err
		}
	}

	parts, hash, err := g.persistGraph(runCtx, ctx, root, plan)
	return hash, parts, err
}

// insertByRootChild inserts the entries under each root child that is a branch one nibble deep, one
// worker per child, and reports the nibbles it inserted. A nibble without a child whose entries diverge
// right below it gets that branch first, as serial inserts would build it. Nibbles with deletes are left
// to the caller.
func insertByRootChild(runCtx context.Context, root *node, entries []storageEntry, workers int) ([16]bool, error) {
	var inserted [16]bool
	if err := runCtx.Err(); err != nil {
		return inserted, err
	}
	var start, end [16]int
	var hasDelete [16]bool
	for i, e := range entries {
		nib := e.path[0]
		if i > 0 && nib < entries[i-1].path[0] {
			return inserted, nil
		}
		if end[nib] == 0 {
			start[nib] = i
		}
		end[nib] = i + 1
		hasDelete[nib] = hasDelete[nib] || e.deleted
	}
	for nib := range 16 {
		if end[nib] == 0 || hasDelete[nib] {
			continue
		}
		if root.childMask&(1<<nib) == 0 && entries[start[nib]].path[1] != entries[end[nib]-1].path[1] {
			root.setChild(nib, fork([]byte{byte(nib)}))
		}
		if child := root.child(nib); child != nil && len(child.path) == 1 {
			inserted[nib] = true
		}
	}
	var errs [16]error
	parallelFor(16, min(workers, (len(entries)+1023)/1024), 1, func(nib int) {
		if !inserted[nib] {
			return
		}
		child := root.child(nib)
		for i := start[nib]; i < end[nib]; i++ {
			if (i-start[nib])%storageCancelCheckEvery == 0 {
				if errs[nib] = runCtx.Err(); errs[nib] != nil {
					return
				}
			}
			if err := insert(child, entries[i].path, entries[i].value); err != nil {
				errs[nib] = err
				return
			}
		}
	})
	for _, err := range errs {
		if err != nil {
			return inserted, err
		}
	}
	return inserted, nil
}

func (g graph) rebuildStorage(ctx commitment.PatriciaContext, entries []storageEntry, wiped []recordDelta) ([32]byte, deltaParts, error) {
	root := fork(nil)
	root.loaded, root.plane = true, g.plane
	for _, entry := range entries {
		if entry.deleted {
			continue
		}
		if err := insertRoot(root, entry.path, entry.value); err != nil {
			return [32]byte{}, nil, err
		}
	}
	parts, hash, err := g.persistGraph(context.Background(), wipedContext{ctx}, root, foldPlan{})
	if err != nil {
		return [32]byte{}, nil, err
	}
	prev := make(map[string][]byte, len(wiped))
	for _, r := range wiped {
		prev[string(r.Key)] = r.Prev
	}
	var out deltaParts
	for _, part := range parts {
		for _, d := range part {
			if p, ok := prev[string(d.Key)]; ok {
				d.Prev = p
				delete(prev, string(d.Key))
			}
			out.add(d)
		}
	}
	for _, r := range wiped {
		if _, ok := prev[string(r.Key)]; ok {
			out.add(r)
		}
	}
	return hash, out, nil
}

type wipedContext struct{ commitment.PatriciaContext }

func (wipedContext) Branch([]byte) ([]byte, kv.Step, error) { return nil, 0, nil }
