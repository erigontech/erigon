package forkchoice

import (
	"math"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

// A validator's stored vote must survive any number of other validators'
// distinct messages (more than fit in a 16-bit id space).
func TestLatestMessagesStoreSetSurvivesDistinctMessageChurn(t *testing.T) {
	l := newLatestMessagesStore(2)

	pinned := LatestMessage{Epoch: 1, Root: common.Hash{0x01}}
	l.set(0, pinned)

	got, ok := l.get(0)
	require.True(t, ok)
	require.Equal(t, pinned, got)

	for i := range math.MaxUint16 + 2 {
		l.set(1, LatestMessage{Epoch: uint64(i + 2), Root: common.Hash{0xff}, Slot: uint64(i)})
	}

	got, ok = l.get(0)
	require.True(t, ok)
	require.Equal(t, pinned, got)
}

// Growing the store past its capacity must preserve previously stored votes.
func TestLatestMessagesStoreGrowthPreservesEntries(t *testing.T) {
	l := newLatestMessagesStore(2)

	pinned := LatestMessage{Epoch: 1, Root: common.Hash{0x01}}
	l.set(0, pinned)
	l.set(100, LatestMessage{Epoch: 2, Root: common.Hash{0x02}})

	require.Equal(t, 101, l.latestMessagesCount())
	got, ok := l.get(0)
	require.True(t, ok)
	require.Equal(t, pinned, got)

	_, ok = l.get(50)
	require.False(t, ok)
}

func snapshotLatestMessages(l *latestMessagesStore) []LatestMessage {
	view, release := l.readView()
	defer release()
	out := make([]LatestMessage, view.len())
	for i := range out {
		out[i], _ = view.get(i)
	}
	return out
}

func restoreLatestMessages(messages []LatestMessage) *latestMessagesStore {
	l := newLatestMessagesStore(len(messages))
	for i, m := range messages {
		if m != (LatestMessage{}) {
			l.set(i, m)
		}
	}
	return l
}

func TestCompactLatestMessageSize(t *testing.T) {
	require.Equal(t, uintptr(40), unsafe.Sizeof(compactLatestMessage{}))
}

func TestLatestMessagesStoreExactRoundTrips(t *testing.T) {
	root := common.Hash{0x07}
	big := uint64(math.MaxUint32)
	cases := map[string]LatestMessage{
		"gloas epoch zero nonzero slot": {Slot: 5, Root: root},
		"payload present":               {Epoch: 1, Slot: 2, Root: root, PayloadPresent: true},
		"payload absent":                {Epoch: 1, Slot: 2, Root: root},
		"epoch max uint32":              {Epoch: big, Slot: 1, Root: root},
		"epoch max uint32 plus one":     {Epoch: big + 1, Slot: 1, Root: root},
		"epoch max uint64":              {Epoch: math.MaxUint64, Slot: 1, Root: root, PayloadPresent: true},
		"slot max uint32":               {Epoch: 1, Slot: big, Root: root},
		"slot max uint32 plus one":      {Epoch: 1, Slot: big + 1, Root: root, PayloadPresent: true},
		"slot max uint64":               {Epoch: 1, Slot: math.MaxUint64, Root: root},
		"nonzero message zero root":     {Epoch: 3, Slot: 4},
		"only payload present":          {PayloadPresent: true},
		"only epoch":                    {Epoch: 1},
		"only big epoch":                {Epoch: math.MaxUint64},
		"slot 2^29":                     {Epoch: 1, Slot: 1 << 29, Root: root},
		"slot 2^29 payload":             {Epoch: 1, Slot: 1 << 29, Root: root, PayloadPresent: true},
		"slot max compact":              {Epoch: math.MaxUint32, Slot: maxCompactSlot, Root: root},
		"slot max compact payload":      {Epoch: math.MaxUint32, Slot: maxCompactSlot, Root: root, PayloadPresent: true},
		"slot max compact plus one":     {Epoch: 1, Slot: maxCompactSlot + 1, Root: root},
		"slot max compact plus one pl":  {Epoch: 1, Slot: maxCompactSlot + 1, Root: root, PayloadPresent: true},
		"slot 2^31":                     {Epoch: 1, Slot: 1 << 31, Root: root},
		"slot 2^31 payload":             {Epoch: 1, Slot: 1 << 31, Root: root, PayloadPresent: true},
	}
	for name, m := range cases {
		t.Run(name, func(t *testing.T) {
			l := newLatestMessagesStore(3)
			l.set(1, m)
			got, ok := l.get(1)
			require.True(t, ok)
			require.Equal(t, m, got)
			if m.Slot > maxCompactSlot || m.Epoch > math.MaxUint32 {
				require.Len(t, l.overflow, 1)
			} else {
				require.Nil(t, l.overflow)
			}
			_, ok = l.get(0)
			require.False(t, ok)
			_, ok = l.get(2)
			require.False(t, ok)
		})
	}

	l := newLatestMessagesStore(2)
	l.set(0, LatestMessage{Epoch: 1, Root: root})
	l.set(0, LatestMessage{})
	got, ok := l.get(0)
	require.False(t, ok)
	require.Equal(t, LatestMessage{}, got)
	_, ok = l.get(-1)
	require.False(t, ok)
	_, ok = l.get(2)
	require.False(t, ok)
}

func TestLatestMessagesStoreOverflowTransitions(t *testing.T) {
	root := common.Hash{0x09}
	compact := LatestMessage{Epoch: 1, Slot: 2, Root: root, PayloadPresent: true}
	over := LatestMessage{Epoch: math.MaxUint64, Slot: 2, Root: root}

	l := newLatestMessagesStore(2)
	l.set(0, compact)
	l.set(0, over)
	l.set(1, over)
	require.Len(t, l.overflow, 2)
	got, _ := l.get(0)
	require.Equal(t, over, got)

	l.set(0, compact)
	require.Len(t, l.overflow, 1)
	got, ok := l.get(0)
	require.True(t, ok)
	require.Equal(t, compact, got)

	l.set(0, over)
	l.set(0, LatestMessage{})
	_, ok = l.get(0)
	require.False(t, ok)
	require.Len(t, l.overflow, 1)

	l.set(1, LatestMessage{})
	require.Nil(t, l.overflow)
	_, ok = l.get(1)
	require.False(t, ok)

	l.set(1, over)
	l.set(1, LatestMessage{PayloadPresent: true})
	require.Nil(t, l.overflow)
	got, ok = l.get(1)
	require.True(t, ok)
	require.Equal(t, LatestMessage{PayloadPresent: true}, got)
}

func TestLatestMessagesStorePayloadBits(t *testing.T) {
	root := common.Hash{0x0a}
	indices := []int{0, 1, 7, 8, 9, 62, 63, 64, 65, 127, 128}
	l := newLatestMessagesStore(130)
	for _, i := range indices {
		l.set(i, LatestMessage{Epoch: 1, Root: root})
	}
	check := func(want map[int]bool) {
		t.Helper()
		for _, i := range indices {
			got, ok := l.get(i)
			require.True(t, ok)
			require.Equal(t, want[i], got.PayloadPresent, "index %d", i)
			require.Equal(t, uint64(1), got.Epoch)
		}
	}
	want := map[int]bool{}
	check(want)
	for _, i := range indices {
		l.set(i, LatestMessage{Epoch: 1, Root: root, PayloadPresent: true})
		want[i] = true
		check(want)
	}
	for _, i := range indices {
		l.set(i, LatestMessage{Epoch: 1, Root: root})
		want[i] = false
		check(want)
	}
	l.set(8, LatestMessage{Epoch: 1, Root: root, PayloadPresent: true})
	l.set(8, LatestMessage{})
	l.set(8, LatestMessage{Epoch: 1, Root: root})
	got, _ := l.get(8)
	require.False(t, got.PayloadPresent)
}

func TestLatestMessagesStoreGrowthBoundaries(t *testing.T) {
	root := func(i int) common.Hash { return common.Hash{byte(i), byte(i >> 8), 1} }
	msg := func(i int) LatestMessage {
		return LatestMessage{Epoch: uint64(i), Slot: uint64(i), Root: root(i), PayloadPresent: i%2 == 0}
	}
	for _, idx := range []int{9, 10, 11, 12, 100, 100_000} {
		l := newLatestMessagesStore(10)
		for i := range 10 {
			l.set(i, msg(i+1))
		}
		l.set(idx, msg(idx+1))
		require.Equal(t, max(idx+1, 10), l.latestMessagesCount())
		for i := range 10 {
			got, ok := l.get(i)
			require.True(t, ok)
			require.Equal(t, msg(i+1), got)
		}
		got, ok := l.get(idx)
		require.True(t, ok)
		require.Equal(t, msg(idx+1), got)
		if idx > 10 {
			_, ok = l.get(idx - 1)
			require.False(t, ok)
		}
	}

	l := newLatestMessagesStore(0)
	for i := 300; i >= 0; i-- {
		l.set(i, msg(i+1))
	}
	require.Equal(t, 301, l.latestMessagesCount())
	for i := range 301 {
		got, ok := l.get(i)
		require.True(t, ok)
		require.Equal(t, msg(i+1), got)
	}

	l = newLatestMessagesStore(0)
	for i := range 1000 {
		l.set(i, msg(i+1))
	}
	for i := range 1000 {
		got, _ := l.get(i)
		require.Equal(t, msg(i+1), got)
	}
}

func TestLatestMessagesStoreDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	l := newLatestMessagesStore(50)
	ref := map[int]LatestMessage{}
	length := 50
	randomMessage := func() LatestMessage {
		pick := func() uint64 {
			switch rng.Intn(11) {
			case 0:
				return 0
			case 1:
				return math.MaxUint32
			case 2:
				return math.MaxUint32 + 1
			case 3:
				return math.MaxUint64
			case 4:
				return 1 << 29
			case 5:
				return 1 << 30
			case 6:
				return 1 << 31
			case 7:
				return maxCompactSlot
			case 8:
				return maxCompactSlot + 1
			default:
				return uint64(rng.Intn(1000))
			}
		}
		m := LatestMessage{Epoch: pick(), Slot: pick(), PayloadPresent: rng.Intn(2) == 0}
		if rng.Intn(5) != 0 {
			m.Root = common.Hash{byte(rng.Intn(4) + 1)}
		}
		if rng.Intn(8) == 0 {
			m = LatestMessage{}
		}
		return m
	}
	for step := range 20_000 {
		idx := rng.Intn(length + 5)
		if rng.Intn(500) == 0 {
			idx = length + rng.Intn(2000)
		}
		m := randomMessage()
		l.set(idx, m)
		ref[idx] = m
		length = max(length, idx+1)
		if step%1009 == 0 {
			require.Equal(t, length, l.latestMessagesCount())
			for i := range length {
				got, ok := l.get(i)
				want := ref[i]
				require.Equal(t, want, got, "index %d", i)
				require.Equal(t, want != (LatestMessage{}), ok)
			}
		}
	}
	for i := range length {
		got, ok := l.get(i)
		require.Equal(t, ref[i], got)
		require.Equal(t, ref[i] != (LatestMessage{}), ok)
	}
	require.Equal(t, length, len(snapshotLatestMessages(l)))
}

func TestLatestMessagesStoreConcurrentReadWrite(t *testing.T) {
	const n = 2000
	l := newLatestMessagesStore(10)
	msg := func(i int) LatestMessage {
		return LatestMessage{Epoch: uint64(i), Slot: uint64(i), Root: common.Hash{byte(i), 1}}
	}
	var wg sync.WaitGroup
	done := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				for i := 0; i < n; i += 37 {
					if got, ok := l.get(i); ok {
						assert.Equal(t, msg(i), got)
					}
				}
				view, release := l.readView()
				for i := range view.len() {
					if got, ok := view.get(i); ok {
						assert.Equal(t, msg(i), got)
					}
				}
				release()
			}
		})
	}
	for i := range n {
		l.set(i, msg(i))
	}
	close(done)
	wg.Wait()
	require.Equal(t, n, l.latestMessagesCount())
}

func TestLatestMessagesStoreRetainedMemory(t *testing.T) {
	const validators = 2_420_000
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	l := newLatestMessagesStore(validators)
	for i := 0; i < validators; i += 3 {
		l.set(i, LatestMessage{Epoch: 100, Slot: 3200, Root: common.Hash{byte(i), 1}, PayloadPresent: i%2 == 0})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("retained %.1f MiB", float64(retained)/(1<<20))
	require.Less(t, retained, int64(100<<20))
	require.Nil(t, l.overflow)
	runtime.KeepAlive(l)
}

func TestLatestMessagesStoreWarmAccessDoesNotAllocate(t *testing.T) {
	l := newLatestMessagesStore(1000)
	m := LatestMessage{Epoch: 1, Slot: 2, Root: common.Hash{1}, PayloadPresent: true}
	require.Zero(t, testing.AllocsPerRun(100, func() {
		l.set(5, m)
		_, _ = l.get(5)
	}))
}

func TestLatestMessagesViewMatchesGet(t *testing.T) {
	l := newLatestMessagesStore(0)
	compact := LatestMessage{Epoch: 3, Slot: 4, Root: common.Hash{1}, PayloadPresent: true}
	overflow := LatestMessage{Epoch: math.MaxUint32 + 1, Slot: math.MaxUint64, Root: common.Hash{2}}
	l.set(0, compact)
	l.set(2, overflow)
	l.set(4, LatestMessage{})

	view, release := l.readView()
	defer release()
	require.Equal(t, l.latestMessagesCount(), view.len())
	for i := range view.len() + 1 {
		want, wantOK := l.get(i)
		got, gotOK := view.get(i)
		require.Equal(t, want, got)
		require.Equal(t, wantOK, gotOK)
	}
	got, ok := view.get(0)
	require.True(t, ok)
	require.Equal(t, compact, got)
	got, ok = view.get(2)
	require.True(t, ok)
	require.Equal(t, overflow, got)
	_, ok = view.get(1)
	require.False(t, ok)
}
