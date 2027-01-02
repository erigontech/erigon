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

package forkchoice

import (
	"sync"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/common"
)

type envelopeIndexRepairEntry struct {
	generation  uint64
	notify      bool
	valuesKnown bool
	slot        uint64
	blockNumber uint64
	blockHash   common.Hash
	signature   common.Bytes96
}

const envelopeIndexRepairCapacity = queueCacheSize * 2

type envelopeIndexRepairToken struct {
	root common.Hash
	envelopeIndexRepairEntry
	// Only the caller holds the disk copy. The repair queue stores index values alone.
	persisted *cltypes.SignedExecutionPayloadEnvelope
}

type envelopeIndexRepairTracker struct {
	mu             sync.Mutex
	entries        map[common.Hash]envelopeIndexRepairEntry
	order          []common.Hash
	nextGeneration uint64
}

func (t *envelopeIndexRepairTracker) claim(root common.Hash) (envelopeIndexRepairToken, bool) {
	return t.add(root, envelopeIndexRepairCapacity)
}

func (t *envelopeIndexRepairTracker) claimAnchor(root common.Hash) (envelopeIndexRepairToken, bool) {
	return t.add(root, envelopeIndexRepairCapacity+1)
}

func (t *envelopeIndexRepairTracker) add(root common.Hash, capacity int) (envelopeIndexRepairToken, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.addLocked(root, capacity)
}

func (t *envelopeIndexRepairTracker) addLocked(root common.Hash, capacity int) (envelopeIndexRepairToken, bool) {
	if entry, ok := t.entries[root]; ok {
		return tokenForEnvelopeIndexRepair(root, entry), true
	}
	if len(t.entries) >= capacity {
		return envelopeIndexRepairToken{}, false
	}
	if t.entries == nil {
		t.entries = make(map[common.Hash]envelopeIndexRepairEntry, queueCacheSize)
	}
	t.nextGeneration++
	if t.nextGeneration == 0 {
		t.nextGeneration++
	}
	t.entries[root] = envelopeIndexRepairEntry{generation: t.nextGeneration}
	t.order = append(t.order, root)
	return tokenForEnvelopeIndexRepair(root, t.entries[root]), true
}

func (t *envelopeIndexRepairTracker) setValues(token envelopeIndexRepairToken, slot, blockNumber uint64, blockHash common.Hash, signature common.Bytes96) envelopeIndexRepairToken {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[token.root]
	if !ok || entry.generation != token.generation {
		return envelopeIndexRepairToken{}
	}
	entry.setValues(slot, blockNumber, blockHash, signature)
	t.entries[token.root] = entry
	return tokenForEnvelopeIndexRepair(token.root, entry)
}

func (entry *envelopeIndexRepairEntry) setValues(slot, blockNumber uint64, blockHash common.Hash, signature common.Bytes96) {
	entry.valuesKnown = true
	entry.slot = slot
	entry.blockNumber = blockNumber
	entry.blockHash = blockHash
	entry.signature = signature
}

func (t *envelopeIndexRepairTracker) markNotify(token envelopeIndexRepairToken) envelopeIndexRepairToken {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[token.root]
	if !ok || entry.generation != token.generation {
		return envelopeIndexRepairToken{}
	}
	entry.notify = true
	t.entries[token.root] = entry
	return tokenForEnvelopeIndexRepair(token.root, entry)
}

// A fresh writer and an importer may both have a notification for the same
// generation. Only the caller that retires it owns the event.
func (t *envelopeIndexRepairTracker) finishWrite(token envelopeIndexRepairToken, notify bool) bool {
	token.notify = token.notify || notify
	return t.complete(token) && notify
}

// Only the caller that retires this generation may send its pending notification.
func (t *envelopeIndexRepairTracker) complete(token envelopeIndexRepairToken) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[token.root]
	if !ok || entry.generation != token.generation {
		return false
	}
	// A stale waiter cannot retire a notification the writer has since queued.
	if entry.notify && !token.notify {
		return false
	}
	t.remove(token.root)
	return true
}

func (t *envelopeIndexRepairTracker) repairs() []envelopeIndexRepairToken {
	t.mu.Lock()
	defer t.mu.Unlock()
	repairs := make([]envelopeIndexRepairToken, 0, len(t.entries))
	for _, root := range t.order {
		entry, ok := t.entries[root]
		if ok {
			repairs = append(repairs, tokenForEnvelopeIndexRepair(root, entry))
		}
	}
	return repairs
}

func tokenForEnvelopeIndexRepair(root common.Hash, entry envelopeIndexRepairEntry) envelopeIndexRepairToken {
	return envelopeIndexRepairToken{root: root, envelopeIndexRepairEntry: entry}
}

func (t *envelopeIndexRepairTracker) retryFailed(token envelopeIndexRepairToken) {
	t.mu.Lock()
	defer t.mu.Unlock()
	entry, ok := t.entries[token.root]
	if !ok || entry.generation != token.generation {
		return
	}
	t.moveToBack(token.root)
}

func (t *envelopeIndexRepairTracker) remove(root common.Hash) {
	delete(t.entries, root)
	for i, queuedRoot := range t.order {
		if queuedRoot == root {
			t.order = append(t.order[:i], t.order[i+1:]...)
			return
		}
	}
}

func (t *envelopeIndexRepairTracker) moveToBack(root common.Hash) {
	for i, queuedRoot := range t.order {
		if queuedRoot == root {
			copy(t.order[i:], t.order[i+1:])
			t.order[len(t.order)-1] = root
			return
		}
	}
}
