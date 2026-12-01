package cache

import (
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/db/kv"
)

// Stub: a per-published-state read map on the StateCache hot path. Any
// authoritative cache write drops it and bumps the generation before and after
// the write, so a value read around a write never enters the map.

const (
	hotMapCap          = 64 << 10
	hotMapPublishEvery = 256
)

type hotEntry struct {
	val   []byte
	txNum uint64
}

type hotDomain struct {
	snap    atomic.Pointer[map[string]hotEntry]
	mu      sync.Mutex
	pending map[string]hotEntry
	adds    int
}

func (m *hotDomain) get(key []byte) ([]byte, uint64, bool) {
	p := m.snap.Load()
	if p == nil {
		return nil, 0, false
	}
	e, ok := (*p)[string(key)]
	return e.val, e.txNum, ok
}

func (m *hotDomain) add(gen *atomic.Uint64, readGen uint64, key, val []byte, txNum uint64) {
	if !m.mu.TryLock() {
		return
	}
	defer m.mu.Unlock()
	if gen.Load() != readGen {
		return
	}
	old := m.snap.Load()
	n := 0
	if old != nil {
		n = len(*old)
	}
	if n+len(m.pending) >= hotMapCap {
		return
	}
	if m.pending == nil {
		m.pending = map[string]hotEntry{}
	}
	m.pending[string(key)] = hotEntry{val: val, txNum: txNum}
	m.adds++
	if m.adds < hotMapPublishEvery {
		return
	}
	m.adds = 0
	next := make(map[string]hotEntry, n+len(m.pending))
	if old != nil {
		for k, v := range *old {
			next[k] = v
		}
	}
	for k, v := range m.pending {
		next[k] = v
	}
	m.pending = nil
	m.snap.Store(&next)
}

func (m *hotDomain) drop() {
	m.mu.Lock()
	m.pending = nil
	m.adds = 0
	m.snap.Store(nil)
	m.mu.Unlock()
}

type hotMap struct {
	gen     atomic.Uint64
	domains [kv.DomainLen]hotDomain
}

// invalidate drops every domain's map; callers run it before and after an authoritative write.
func (h *hotMap) invalidate() {
	h.gen.Add(1)
	for i := range h.domains {
		h.domains[i].drop()
	}
}
