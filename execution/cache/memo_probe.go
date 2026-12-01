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
	adds    int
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
	if !m.mu.TryLock() {
		return
	}
	defer m.mu.Unlock()
	if m.pending == nil {
		m.pending = map[string]memoEntry{}
	}
	m.pending[string(key)] = memoEntry{val: val, txNum: txNum}
	m.adds++
	if m.adds < 256 {
		return
	}
	m.adds = 0
	old := m.snap.Load()
	n := 0
	if old != nil {
		n = len(*old)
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
	m.adds = 0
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

// Probe only (STUB_SC_NOCOUNT=true): skip the shared hit/miss counters on the read path.
var stubSCNoCount = dbg.EnvBool("STUB_SC_NOCOUNT", false)

// Probe only (STUB_SC_QUIET=true): 15 of 16 ByteLRU hits skip otter's read bookkeeping (clock, stats, read buffer).
var stubSCQuiet = dbg.EnvBool("STUB_SC_QUIET", false)
