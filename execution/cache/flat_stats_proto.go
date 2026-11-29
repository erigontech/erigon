package cache

import (
	"encoding/binary"
	"math/rand/v2"
	"time"

	"github.com/c2h5oh/datasize"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
)

// Prototype-only: per-interval hit rates for the A/B measurement.

const (
	flatAccountWidth = 20 + 84 // address + max SerialiseV3 account
	flatStorageWidth = 52 + 36 // address+slot + 32-byte value, rounded to 8
)

func (c *StateCache) counters(d kv.Domain) (hits, misses uint64, entries int) {
	switch dc := c.caches[d].(type) {
	case *DomainCache:
		return dc.hits.Load(), dc.misses.Load(), dc.Len()
	case *FlatCache:
		return dc.hits.Load(), dc.misses.Load(), dc.Len()
	}
	return 0, 0, 0
}

func (c *StateCache) logHitRates() {
	var prevH, prevM [kv.DomainLen]uint64
	for range time.Tick(10 * time.Second) {
		args := []any{}
		for _, d := range []kv.Domain{kv.AccountsDomain, kv.StorageDomain} {
			h, m, n := c.counters(d)
			dh, dm := h-prevH[d], m-prevM[d]
			prevH[d], prevM[d] = h, m
			rate := 0.0
			if dh+dm > 0 {
				rate = float64(dh) / float64(dh+dm) * 100
			}
			args = append(args, d.String()+"_hits", dh, d.String()+"_misses", dm, d.String()+"_rate", int(rate*10)/10, d.String()+"_entries", n)
		}
		log.Info("[cache-proto] hit rates", args...)
	}
}

// prefill fills Account and Storage with synthetic entries up to their
// capacity, so a node that does not follow the tip carries the heap of a full cache.
func (c *StateCache) prefill() {
	type sized interface {
		Cache
		SizeBytes() int64
		CapacityBytes() datasize.ByteSize
	}
	r := rand.New(rand.NewPCG(7, 7))
	for _, d := range []struct {
		domain kv.Domain
		klen   int
		vmax   int
	}{{kv.AccountsDomain, 20, 70}, {kv.StorageDomain, 52, 32}} {
		sc, ok := c.caches[d.domain].(sized)
		if !ok {
			continue
		}
		target := int64(sc.CapacityBytes()) * 95 / 100
		key := make([]byte, d.klen)
		val := make([]byte, d.vmax)
		n := 0
		for ; sc.SizeBytes() < target && n < 50_000_000; n++ {
			binary.BigEndian.PutUint64(key[d.klen-8:], r.Uint64())
			binary.BigEndian.PutUint64(key, r.Uint64())
			v := make([]byte, 1+r.IntN(d.vmax))
			copy(v, val)
			sc.Put(key, v, 1)
		}
		log.Info("[cache-proto] prefilled", "domain", d.domain.String(), "puts", n, "entries", sc.Len(), "size_mb", sc.SizeBytes()>>20, "capacity_mb", int64(sc.CapacityBytes()>>20))
	}
}
