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
	"errors"
	"fmt"
	"slices"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/eip8297"
)

type Op struct {
	Key   []byte
	Drop  []byte
	Value [eip8297.ValueLength]byte
	merge *feedMerge
}

var errOperationOrder = fmt.Errorf("operation list must be sorted by key with at most one operation per key; drops must precede writes under their prefix")

func Drop(prefix []byte) Op { return Op{Drop: bytes.Clone(prefix)} }

type trieHooks struct {
	phase        func(phaseTask, *Op) error
	join         func(phaseTask, commitment.PatriciaContext) error
	coreEncode   func(phaseTask, []byte) error
	coreActivity func(bool)
	fold         func(*rowNode)
	hash         func([]byte)
}

type Trie struct {
	ctx                   commitment.PatriciaContext
	ctxFactory            commitment.TrieContextFactory
	phaseBase             commitment.PatriciaContext
	hooks                 trieHooks
	deferUpdates          bool
	deferred              [][]commitment.BranchDelta
	deferredRoot          []byte
	deferredRootSet       bool
	coreTask              *phaseTask
	ownedPrefix           *eip8297.Bitpath
	suppressRoot          bool
	suppressBucketRecords bool
	rootKey               []byte
	rootPath              eip8297.Bitpath
	bucketMode            bool
	upperOnly             bool
	upperStops            []eip8297.Bitpath
	root                  *treeRoot
	rootLoaded            bool
	verifyOnly            bool
	roundPending          bool
	rootDirty             bool
	foldedRoot            common.Hash
	foldedRootReady       bool
	rows                  map[string]*rowNode
	dirtyRows             map[string]*rowNode
	routingRows           []*rowNode
	rowChunks             []*rowChunk
	rowChunkIndex         int
	cellChunks            []*cellChunk
	cellChunkIndex        int
	bucketDirty           map[string][]byte
	deltas                []commitment.BranchDelta
	roundPrev             map[string][]byte
	pendingExistingBasic  []byte
	verifiedBucketKeys    map[string]struct{}
	verifiedChains        map[string]verifiedChain
	verifyProgress        func([]byte)
	verifyRows            map[string][]byte
	verifyRowsUsed        map[string]struct{}
	verifyRowsExact       bool
	verifyUpperRows       map[string][]byte
	verifyUpperRowsUsed   map[string]struct{}
	verifyTaskRows        uint64
	verifyTaskBytes       uint64
	verifyTaskLoaded      bool
	verifyHeldRows        uint64
	verifyHeldBytes       uint64
	verifyRowByteLimit    uint64
	verifyNext            func() ([]byte, []byte, bool)
	verifyStop            func()
	verifyStreamKey       []byte
	verifyStreamErr       error
	verifyReferencedKeys  uint64
	verifyStats           *VerifyStats
	verifyMemory          *VerifyMemory
}

func NewTrie(ctx commitment.PatriciaContext) *Trie {
	return &Trie{
		ctx:         ctx,
		rows:        make(map[string]*rowNode),
		dirtyRows:   make(map[string]*rowNode),
		bucketDirty: make(map[string][]byte),
	}
}

func (t *Trie) SetVerifyProgress(progress func([]byte)) {
	t.verifyProgress = progress
}

func (t *Trie) Reset() {
	t.rowChunks = nil
	t.cellChunks = nil
	t.deferredRoot, t.deferredRootSet = nil, false
	t.ResetContext(t.ctx)
}

func newBucketTrie(ctx commitment.PatriciaContext, key []byte) (*Trie, error) {
	path, err := bucketPathForKey(key)
	if err != nil {
		return nil, err
	}
	t := NewTrie(ctx)
	t.rootKey = bytes.Clone(key)
	t.rootPath = path
	t.bucketMode = true
	return t, nil
}

func newSubtreeTrie(ctx commitment.PatriciaContext, prefix eip8297.Bitpath, descriptor bucketDescriptor, present bool) (*Trie, error) {
	key, err := rowKeyForPath(&prefix)
	if err != nil {
		return nil, err
	}
	t := NewTrie(ctx)
	t.rootKey = key
	t.rootPath = prefix
	t.ownedPrefix = &prefix
	t.suppressRoot = true
	t.suppressBucketRecords = true
	t.rootLoaded = true
	t.root = &treeRoot{form: RowRoot}
	if !present {
		return t, nil
	}
	switch descriptor.form {
	case LeafRoot:
		t.root.form = LeafRoot
		t.root.leaf = descriptor.leaf
	case ExtRoot:
		t.root.form = ExtRoot
		t.root.self = prefix
		t.root.self.Append(&descriptor.self)
		t.root.left = descriptor.left
		t.root.right = descriptor.right
	case RowRoot:
		if descriptor.row == nil {
			return nil, fmt.Errorf("subtree descriptor has no row")
		}
		record := descriptor.row.record()
		row := t.rowFromRecord(prefix, key, descriptor.row.raw, &record)
		t.root.form = RowRoot
		t.root.row = row
		t.root.raw = row.raw
		t.root.prev = row.raw
		t.rows[string(key)] = row
	default:
		return nil, fmt.Errorf("unknown subtree descriptor form %d", descriptor.form)
	}
	return t, nil
}

func (t *Trie) SetTrieContextFactory(factory commitment.TrieContextFactory) { t.ctxFactory = factory }

func (t *Trie) SetCoreActivityHook(hook func(bool)) { t.hooks.coreActivity = hook }

func (t *Trie) SetDeferCommitmentUpdates(deferUpdates bool) { t.deferUpdates = deferUpdates }

func (t *Trie) TakeDeferredDeltas() [][]commitment.BranchDelta {
	parts := t.deferred
	t.deferred = nil
	return parts
}

var errDeferredNotTaken = errors.New("pbin: deferred updates were not taken")

func (t *Trie) beginDeferredRound() error {
	if t.deferUpdates && len(t.deferred) != 0 {
		return errDeferredNotTaken
	}
	t.deferredRoot, t.deferredRootSet = nil, false
	return nil
}

func (t *Trie) keepDeferred(parts [][]commitment.BranchDelta) {
	t.deferred = parts
	for _, part := range parts {
		for i := range part {
			if bytes.Equal(part[i].Key, GlobalRootKey()) {
				t.deferredRoot, t.deferredRootSet = part[i].Data, true
			}
		}
	}
}

func (t *Trie) deferBaseWrites() bool {
	return t.deferUpdates && t.phaseBase == nil
}

func (t *Trie) foldRowResult(row *rowNode) (FoldResult, error) {
	if t.hooks.fold != nil {
		t.hooks.fold(row)
	}
	record := row.record()
	node, err := foldRowWithRefs(row.path, &record, row, t.hooks.hash)
	if err != nil {
		return FoldResult{}, err
	}
	return FoldResult{Split: node.split, Left: node.left, Right: node.right}, nil
}

func (t *Trie) ResetContext(ctx commitment.PatriciaContext) {
	t.ctx = ctx
	if len(t.deferred) == 0 {
		t.deferredRoot, t.deferredRootSet = nil, false
	}
	t.phaseBase = nil
	t.root = nil
	t.rootLoaded = false
	t.roundPending = false
	t.rootDirty = false
	t.foldedRoot = common.Hash{}
	t.foldedRootReady = false
	clear(t.rows)
	clear(t.dirtyRows)
	if t.rows == nil {
		t.rows = make(map[string]*rowNode)
	}
	if t.dirtyRows == nil {
		t.dirtyRows = make(map[string]*rowNode)
	}
	t.routingRows = t.routingRows[:0]
	if len(t.rowChunks) > arenaChunkLimit {
		clear(t.rowChunks[arenaChunkLimit:])
		t.rowChunks = t.rowChunks[:arenaChunkLimit]
	}
	for _, chunk := range t.rowChunks {
		clear(chunk.rows)
		chunk.used = 0
	}
	t.rowChunkIndex = 0
	if len(t.cellChunks) > arenaChunkLimit {
		clear(t.cellChunks[arenaChunkLimit:])
		t.cellChunks = t.cellChunks[:arenaChunkLimit]
	}
	for _, chunk := range t.cellChunks {
		clear(chunk.cells)
		chunk.used = 0
	}
	t.cellChunkIndex = 0
	clear(t.bucketDirty)
	if t.bucketDirty == nil {
		t.bucketDirty = make(map[string][]byte)
	}
	t.deltas = nil
	t.roundPrev = nil
	t.pendingExistingBasic = nil
}

func (t *Trie) rootRecordKey() []byte {
	if t.bucketMode {
		return t.rootKey
	}
	return GlobalRootKey()
}

func (t *Trie) rootRecordPath() eip8297.Bitpath {
	if t.bucketMode {
		return t.rootPath
	}
	return eip8297.Bitpath{}
}

func (t *Trie) Process(ops []Op) (common.Hash, error) {
	success := false
	defer func() {
		if !success {
			t.pendingExistingBasic = nil
		}
	}()
	if t.ctx == nil {
		return common.Hash{}, fmt.Errorf("nil Patricia context")
	}
	if err := t.beginDeferredRound(); err != nil {
		return common.Hash{}, err
	}
	if t.roundPending {
		pending := t.pendingExistingBasic
		t.ResetContext(t.ctx)
		if len(ops) != 0 {
			t.pendingExistingBasic = pending
		}
	}
	if err := validateOps(ops); err != nil {
		return common.Hash{}, err
	}
	t.roundPending = true
	if t.roundPrev == nil {
		t.roundPrev = make(map[string][]byte)
	} else {
		clear(t.roundPrev)
	}
	if t.bucketDirty == nil {
		t.bucketDirty = make(map[string][]byte)
	} else {
		clear(t.bucketDirty)
	}
	t.foldedRoot = common.Hash{}
	t.foldedRootReady = false
	if _, err := t.loadRoot(); err != nil {
		return common.Hash{}, err
	}
	t.rememberPrev(t.rootRecordKey(), t.root.prev)
	t.deltas = t.deltas[:0]
	for i := range ops {
		op := ops[i]
		op.Key = bytes.Clone(op.Key)
		if err := t.coreApply(&op); err != nil {
			return common.Hash{}, err
		}
		if op.merge == nil {
			t.pendingExistingBasic = nil
		}
		var err error
		switch {
		case len(op.Drop) != 0:
			if op.Drop[0] == eip8297.StorageZone {
				if bucketKey, bucketErr := bucketKeyForPrefix(op.Drop); bucketErr == nil {
					t.touchBucket(bucketKey)
				}
			}
			err = t.dropPrefix(op.Drop)
		case op.merge != nil:
			err = t.applyMerge(op)
		default:
			if len(op.Key) == eip8297.StorageKeyLength && op.Key[0] == eip8297.StorageZone {
				if bucketKey, bucketErr := bucketKeyForStorage(op.Key); bucketErr == nil {
					t.touchBucket(bucketKey)
				}
			}
			if op.Value == ([eip8297.ValueLength]byte{}) {
				err = t.remove(op.Key)
			} else {
				err = t.insert(op.Key, op.Value)
			}
		}
		if err != nil {
			return common.Hash{}, err
		}
		if err := t.refreshRouting(); err != nil {
			return common.Hash{}, err
		}
		t.rootDirty = true
	}
	if err := t.normalize(); err != nil {
		return common.Hash{}, err
	}
	if err := t.foldDirtyRows(); err != nil {
		return common.Hash{}, err
	}
	if err := t.write(); err != nil {
		return common.Hash{}, err
	}
	if t.deferBaseWrites() && len(t.deltas) != 0 {
		t.keepDeferred([][]commitment.BranchDelta{slices.Clone(t.deltas)})
	}
	root, err := t.rootHash()
	if err != nil {
		return common.Hash{}, err
	}
	success = true
	return root, nil
}

func (t *Trie) RootHash() (common.Hash, error) {
	if t.ctx == nil {
		return common.Hash{}, fmt.Errorf("nil Patricia context")
	}
	if _, err := t.loadRoot(); err != nil {
		return common.Hash{}, err
	}
	return t.rootHash()
}

func (t *Trie) Release() { t.ctx = nil }

func (t *Trie) rootHash() (common.Hash, error) {
	if t.foldedRootReady {
		return t.foldedRoot, nil
	}
	if t.root == nil || t.root.row == nil && t.root.form == RowRoot {
		return eip8297.EmptyTreeHash, nil
	}
	switch t.root.form {
	case LeafRoot:
		return leafHash(&t.root.leaf, t.hooks.hash), nil
	case ExtRoot:
		return branchHash(&t.root.self, &t.root.left, &t.root.right, t.hooks.hash), nil
	case RowRoot:
		record := t.root.row.record()
		return fold(t.rootRecordKey(), &record, t.hooks.hash)
	default:
		return common.Hash{}, fmt.Errorf("unknown root form %d", t.root.form)
	}
}

func (t *Trie) write() error {
	type recordChange struct {
		data, prev []byte
	}
	final := make(map[string]recordChange, len(t.dirtyRows)+len(t.bucketDirty)+1)
	for key, row := range t.dirtyRows {
		if !t.ownsRecordKey(row.key) {
			continue
		}
		prev := t.previousRecord([]byte(key), row.prev)
		if err := t.coreEncode(row.key); err != nil {
			return err
		}
		if row.tombstone {
			final[key] = recordChange{[]byte{}, prev}
			continue
		}
		record := row.record()
		data, err := EncodeRecord(row.key, &record)
		if err != nil {
			return err
		}
		final[key] = recordChange{data, prev}
	}
	rootKeyBytes := t.rootRecordKey()
	rootKey := string(rootKeyBytes)
	if !t.suppressRoot && t.rootDirty && t.ownsRecordKey(rootKeyBytes) && (t.root.form != RowRoot || t.root.row == nil) {
		data := []byte{}
		if t.root.form != RowRoot {
			record := t.rootRecord()
			if err := t.coreEncode(rootKeyBytes); err != nil {
				return err
			}
			encoded, err := EncodeRecord(rootKeyBytes, &record)
			if err != nil {
				return err
			}
			data = encoded
		}
		final[rootKey] = recordChange{data, t.previousRecord(rootKeyBytes, t.root.prev)}
	}
	for key, bucketKey := range t.bucketDirty {
		if t.suppressBucketRecords || !t.ownsRecordKey(bucketKey) {
			continue
		}
		descriptor, ok, err := t.bucketDescriptor(bucketKey)
		if err != nil {
			return err
		}
		prev, err := t.bucketRecordPrevious(bucketKey)
		if err != nil {
			return err
		}
		if err := t.coreEncode(bucketKey); err != nil {
			return err
		}
		if !ok {
			final[key] = recordChange{[]byte{}, prev}
			continue
		}
		record := descriptor.record()
		data, err := EncodeRecord(bucketKey, &record)
		if err != nil {
			return err
		}
		final[key] = recordChange{data, prev}
	}
	keys := make([]string, 0, len(final))
	for key, change := range final {
		if !bytes.Equal(change.data, change.prev) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	t.deltas = slices.Grow(t.deltas, len(keys))
	for _, key := range keys {
		change := final[key]
		delta := commitment.BranchDelta{Key: []byte(key), Data: change.data, Prev: change.prev}
		if !t.deferBaseWrites() {
			if err := t.ctx.PutBranch(delta.Key, delta.Data, delta.Prev); err != nil {
				return err
			}
		}
		t.deltas = append(t.deltas, delta)
	}
	for key, row := range t.dirtyRows {
		if change, ok := final[key]; ok {
			row.raw = bytes.Clone(change.data)
			row.prev = row.raw
			row.dirty = false
			row.tombstone = len(change.data) == 0
		}
	}
	if change, ok := final[rootKey]; ok {
		t.root.raw = bytes.Clone(change.data)
		t.root.prev = t.root.raw
	}
	clear(t.dirtyRows)
	clear(t.bucketDirty)
	t.clearRoutingRows()
	t.rootDirty = false
	return nil
}

func (t *Trie) rootRecord() Record {
	switch t.root.form {
	case LeafRoot:
		return Record{Form: LeafRoot, Cells: [maxCells]Cell{0: t.root.leaf}}
	case ExtRoot:
		self := t.root.self
		if self.BitLen > t.rootRecordPath().BitLen {
			self = self.Slice(t.rootRecordPath().BitLen, self.BitLen)
		}
		return Record{Form: ExtRoot, SelfExt: self, Left: t.root.left, Right: t.root.right}
	case RowRoot:
		return t.root.row.record()
	default:
		return Record{}
	}
}

func (t *Trie) registerRow(row *rowNode) {
	if row.key == nil {
		key, err := rowKeyForPath(&row.path)
		if err != nil {
			return
		}
		row.key = key
		row.name = string(key)
	}
	if len(row.prev) != 0 {
		t.rememberPrevName(row.name, row.prev)
	}
	t.rows[row.name] = row
	if row.dirty {
		t.dirtyRows[row.name] = row
		if !row.routing {
			row.routing = true
			t.routingRows = append(t.routingRows, row)
		}
	}
}

func (t *Trie) rememberPrev(key, data []byte) {
	t.rememberPrevName(string(key), data)
}

func (t *Trie) rememberPrevName(name string, data []byte) {
	if t.roundPrev == nil {
		return
	}
	if _, ok := t.roundPrev[name]; !ok {
		t.roundPrev[name] = data
	}
}

func (t *Trie) touchBucket(key []byte) {
	if t.bucketMode {
		return
	}
	t.bucketDirty[string(key)] = bytes.Clone(key)
}

func validateOps(ops []Op) error {
	var previous []byte
	for i, op := range ops {
		key := opKey(op)
		if i != 0 && bytes.Compare(previous, key) >= 0 {
			return errOperationOrder
		}
		previous = key
	}
	return nil
}

func (t *Trie) previousRecord(key, fallback []byte) []byte {
	if data, ok := t.roundPrev[string(key)]; ok {
		return data
	}
	return fallback
}

func (t *Trie) markDirty(row *rowNode) {
	for row != nil {
		row.markDirty()
		if !row.routing {
			row.routing = true
			t.routingRows = append(t.routingRows, row)
		}
		t.registerRow(row)
		row = row.parent
	}
}

func (t *Trie) clearRoutingRows() {
	for _, row := range t.routingRows {
		row.routing = false
	}
	t.routingRows = t.routingRows[:0]
}
