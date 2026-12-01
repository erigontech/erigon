package cache

import (
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
)

// Probe only (STUB_SC_MEMO=true): a read-only snapshot map in front of the
// domain caches, to bound the cost of the otter lookup path. Any cache write
// other than a fill drops the whole memo.
var stubSCMemo = dbg.EnvBool("STUB_SC_MEMO", false)

type memoEntry struct {
	val   []byte
	txNum uint64
}

type domainMemo struct {
	snap    atomic.Pointer[map[string]memoEntry]
	mu      sync.Mutex
	pending map[string]memoEntry
}

func (m *domainMemo) get(key []byte) ([]byte, uint64, bool) {
	p := m.snap.Load()
	if p == nil {
		return nil, 0, false
	}
	e, ok := (*p)[string(key)]
	return e.val, e.txNum, ok
}

func (m *domainMemo) add(key, val []byte, txNum uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pending == nil {
		m.pending = map[string]memoEntry{}
	}
	m.pending[string(key)] = memoEntry{val: val, txNum: txNum}
	old := m.snap.Load()
	n := 0
	if old != nil {
		n = len(*old)
	}
	if len(m.pending) < max(64, n/4) {
		return
	}
	next := make(map[string]memoEntry, n+len(m.pending))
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

func (m *domainMemo) drop() {
	m.mu.Lock()
	m.pending = nil
	m.snap.Store(nil)
	m.mu.Unlock()
}

type stateMemo [kv.DomainLen]domainMemo

func (s *stateMemo) dropAll() {
	if !stubSCMemo {
		return
	}
	for i := range s {
		s[i].drop()
	}
}
