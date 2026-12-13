package bls

import (
	"encoding/binary"
	"math/rand/v2"
	"runtime"
	"testing"
	"unsafe"

	blst "github.com/supranational/blst/bindings/go"

	"github.com/erigontech/erigon/common/maphash"
)

const coldKeys = 1 << 20

var (
	decompressedSink *blst.P1Affine
	byteSink         byte
)

func freshMap[V any](_ *maphash.Map[V]) *maphash.Map[V] { return maphash.NewMap[V]() }

func useFreshCache(b *testing.B) {
	prevEnabled, prevCache := enabledCache, pkCache
	b.Cleanup(func() { enabledCache, pkCache = prevEnabled, prevCache })
	enabledCache = true
	maphash.SetSeed(1)
	pkCache = freshMap(pkCache)
}

func syntheticKey(key []byte, n int) { binary.BigEndian.PutUint64(key[publicKeyLength-8:], uint64(n)) }

func pointOf(b *testing.B, key []byte) blst.P1Affine {
	p := new(blst.P1Affine).Uncompress(key)
	if p == nil {
		b.Fatal("invalid key")
	}
	return *p
}

func BenchmarkPublicKeyCacheHit(b *testing.B) {
	useFreshCache(b)
	a := mustHex(b, keyA)
	if err := LoadPublicKeyIntoCache(a, true); err != nil {
		b.Fatal(err)
	}
	if pkCache.Len() != 1 {
		b.Fatalf("cache len %d, want 1", pkCache.Len())
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := NewPublicKeyFromBytes(a); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublicKeyCacheHitColdWorkingSet(b *testing.B) {
	useFreshCache(b)
	a := mustHex(b, keyA)
	point := pointOf(b, a)
	keys := make([][publicKeyLength]byte, coldKeys)
	for j := range keys {
		keys[j] = [publicKeyLength]byte(a)
		syntheticKey(keys[j][:], j)
		p := point
		loadAffineIntoCache(keys[j][:], &p)
	}
	if pkCache.Len() != coldKeys {
		b.Fatalf("cache len %d, want %d", pkCache.Len(), coldKeys)
	}
	rand.New(rand.NewPCG(1, 2)).Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	runtime.GC()
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		p := getAffineFromCache(keys[i&(coldKeys-1)][:])
		i++
		if p == nil {
			b.Fatal("cache miss")
		}
		raw := unsafe.Slice((*byte)(unsafe.Pointer(p)), unsafe.Sizeof(*p))
		byteSink = raw[0] + raw[len(raw)-1]
	}
}

func BenchmarkPublicKeyCacheInsert(b *testing.B) {
	useFreshCache(b)
	a := mustHex(b, keyA)
	point := pointOf(b, a)
	key := [publicKeyLength]byte(a)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	b.ReportAllocs()
	n := 0
	for b.Loop() {
		syntheticKey(key[:], n)
		n++
		p := point
		decompressedSink = &p
		loadAffineIntoCache(key[:], decompressedSink)
	}
	if pkCache.Len() != n {
		b.Fatalf("cache len %d, want %d", pkCache.Len(), n)
	}
	decompressedSink = nil
	runtime.GC()
	runtime.ReadMemStats(&after)
	b.ReportMetric(float64(after.HeapAlloc-before.HeapAlloc)/float64(n), "retained-MiB/Mi-entries")
}
