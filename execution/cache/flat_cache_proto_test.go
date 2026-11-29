package cache

import (
	"encoding/binary"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/c2h5oh/datasize"
	"github.com/stretchr/testify/require"
)

func TestFlatCacheSemantics(t *testing.T) {
	c := NewFlatCache(4*datasize.MB, flatStorageWidth)
	k := []byte("0123456789012345678901234567890123456789012345678901")
	_, ok := c.Get(k)
	require.False(t, ok)
	c.Put(k, []byte{1, 2, 3}, 10)
	v, tx, ok := c.GetWithTxNum(k)
	require.True(t, ok)
	require.Equal(t, []byte{1, 2, 3}, v)
	require.Equal(t, uint64(10), tx)
	v[0] = 9 // a copy: the cache must not change
	v, _ = c.Get(k)
	require.Equal(t, []byte{1, 2, 3}, v)

	c.PutIfAbsent(k, []byte{4}, 11)
	v, _ = c.Get(k)
	require.Equal(t, []byte{1, 2, 3}, v)

	c.Put(k, nil, 12)
	v, ok = c.Get(k)
	require.True(t, ok)
	require.Nil(t, v)
	c.Put(k, []byte{}, 12)
	v, ok = c.Get(k)
	require.True(t, ok)
	require.NotNil(t, v)
	require.Empty(t, v)

	c.Unwind(12)
	_, ok = c.Get(k)
	require.False(t, ok, "entry at the unwind floor is stale")

	c.Put(k, []byte{5}, 5)
	c.Put(k, make([]byte, 64), 6) // oversize supersedes the cached value
	_, ok = c.Get(k)
	require.False(t, ok)

	c.Put(k, []byte{7}, 7)
	c.Delete(k)
	_, ok = c.Get(k)
	require.False(t, ok)
	c.Put(k, []byte{7}, 7)
	c.Clear()
	require.Equal(t, 0, c.Len())
}

func TestFlatCacheBoundedAndEvicts(t *testing.T) {
	c := NewFlatCache(1*datasize.MB, flatStorageWidth)
	key := make([]byte, 52)
	for i := range 100_000 {
		binary.BigEndian.PutUint64(key, uint64(i))
		c.Put(key, []byte{byte(i)}, uint64(i))
	}
	require.LessOrEqual(t, c.SizeBytes(), int64(1*datasize.MB))
	require.Positive(t, c.evictions.Load())
}

// zipf trace over nKeys storage-shaped keys.
func protoTrace(n, nKeys int) [][]byte {
	r := rand.New(rand.NewPCG(1, 2))
	z := rand.NewZipf(r, 1.1, 1, uint64(nKeys-1))
	out := make([][]byte, n)
	for i := range out {
		k := make([]byte, 52)
		binary.BigEndian.PutUint64(k[20:], z.Uint64())
		out[i] = k
	}
	return out
}

func protoHitRate(c Cache, trace [][]byte) float64 {
	val := make([]byte, 32)
	hits := 0
	for _, k := range trace {
		if _, ok := c.Get(k); ok {
			hits++
		} else {
			c.PutIfAbsent(k, val, 1)
		}
	}
	return float64(hits) / float64(len(trace))
}

func TestFlatCacheProtoHitRate(t *testing.T) {
	trace := protoTrace(4_000_000, 2_000_000)
	for _, mb := range []datasize.ByteSize{16 * datasize.MB, 64 * datasize.MB, 256 * datasize.MB} {
		otterC := NewDomainCacheMode(mb, ModeEvictLRU)
		flat := NewFlatCache(mb, flatStorageWidth)
		ho := protoHitRate(otterC, trace)
		hf := protoHitRate(flat, trace)
		otterC.data.c.CleanUp()
		t.Logf("%4d MB: otter hit %.1f%% entries %d | flat hit %.1f%% entries %d", mb/datasize.MB, ho*100, otterC.Len(), hf*100, flat.Len())
		otterC.Close()
	}
}

func TestFlatCacheProtoHeapObjects(t *testing.T) {
	for _, name := range []string{"otter", "flat"} {
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		var c Cache
		if name == "otter" {
			c = NewDomainCacheMode(256*datasize.MB, ModeEvictLRU)
		} else {
			c = NewFlatCache(256*datasize.MB, flatStorageWidth)
		}
		key := make([]byte, 52)
		for i := range 3_000_000 {
			binary.BigEndian.PutUint64(key, uint64(i))
			c.Put(key, make([]byte, 32), uint64(i))
		}
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		t.Logf("%s: entries %d, live objects +%d, heap +%d MB", name, c.Len(), int64(after.HeapObjects)-int64(before.HeapObjects), (int64(after.HeapAlloc)-int64(before.HeapAlloc))>>20)
		runtime.KeepAlive(c)
		c.Close()
	}
}

func benchGet(b *testing.B, c Cache) {
	keys := protoTrace(1<<16, 1<<15)
	val := make([]byte, 32)
	for _, k := range keys {
		c.Put(k, val, 1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := rand.IntN(len(keys))
		for pb.Next() {
			c.Get(keys[i&(len(keys)-1)])
			i++
		}
	})
}

func BenchmarkProtoGetOtter(b *testing.B) {
	benchGet(b, NewDomainCacheMode(256*datasize.MB, ModeEvictLRU))
}
func BenchmarkProtoGetFlat(b *testing.B) {
	benchGet(b, NewFlatCache(256*datasize.MB, flatStorageWidth))
}

func benchPut(b *testing.B, c Cache) {
	keys := protoTrace(1<<18, 1<<22)
	val := make([]byte, 32)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := rand.IntN(len(keys))
		for pb.Next() {
			c.Put(keys[i&(len(keys)-1)], val, 1)
			i++
		}
	})
}

func BenchmarkProtoPutOtter(b *testing.B) {
	benchPut(b, NewDomainCacheMode(64*datasize.MB, ModeEvictLRU))
}
func BenchmarkProtoPutFlat(b *testing.B) { benchPut(b, NewFlatCache(64*datasize.MB, flatStorageWidth)) }

func benchGetUniform(b *testing.B, c Cache) {
	keys := make([][]byte, 1<<18)
	val := make([]byte, 32)
	for i := range keys {
		k := make([]byte, 52)
		binary.BigEndian.PutUint64(k[20:], uint64(i)*0x9E3779B97F4A7C15)
		keys[i] = k
		c.Put(k, val, 1)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := rand.IntN(len(keys))
		for pb.Next() {
			c.Get(keys[i&(len(keys)-1)])
			i += 7919
		}
	})
}

func BenchmarkProtoGetUniformOtter(b *testing.B) {
	benchGetUniform(b, NewDomainCacheMode(256*datasize.MB, ModeEvictLRU))
}
func BenchmarkProtoGetUniformFlat(b *testing.B) {
	benchGetUniform(b, NewFlatCache(256*datasize.MB, flatStorageWidth))
}
