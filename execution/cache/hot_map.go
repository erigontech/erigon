package cache

import (
	"sync/atomic"
	"unsafe"

	"github.com/puzpuzpuz/xsync/v4"

	"github.com/erigontech/erigon/db/kv"
)

// Stub: a per-published-state read map on the StateCache hot path. An
// authoritative write bumps the generation and swaps in empty maps before and
// after it runs; a reader stores a value only into the map it loaded, and only
// while the generation it saw before its domain-cache read is still current.

const hotMapCap = 64 << 10

type hotEntry struct {
	val   []byte
	txNum uint64
}

type hotDomain struct {
	m    *xsync.Map[string, hotEntry]
	size atomic.Int64
}

type hotMap struct {
	gen     atomic.Uint64
	domains [kv.DomainLen]atomic.Pointer[hotDomain]
}

func (h *hotMap) load(domain kv.Domain) *hotDomain {
	d := h.domains[domain].Load()
	if d == nil {
		d = &hotDomain{m: xsync.NewMap[string, hotEntry]()}
		if !h.domains[domain].CompareAndSwap(nil, d) {
			d = h.domains[domain].Load()
		}
	}
	return d
}

func (d *hotDomain) get(key []byte) ([]byte, uint64, bool) {
	if len(key) == 0 {
		return nil, 0, false
	}
	e, ok := d.m.Load(unsafe.String(&key[0], len(key)))
	return e.val, e.txNum, ok
}

func (d *hotDomain) add(gen *atomic.Uint64, readGen uint64, key, val []byte, txNum uint64) {
	if gen.Load() != readGen || d.size.Load() >= hotMapCap {
		return
	}
	d.size.Add(1)
	d.m.Store(string(key), hotEntry{val: val, txNum: txNum})
}

// invalidate swaps every domain to an empty map; callers run it before and after an authoritative write.
func (h *hotMap) invalidate() {
	h.gen.Add(1)
	for i := range h.domains {
		h.domains[i].Store(nil)
	}
}
