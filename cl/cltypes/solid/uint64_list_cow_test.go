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

package solid

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/merkle_tree"
	"github.com/erigontech/erigon/common/crypto"
)

const uint64TestLimit = 1 << 40

func uint64TestValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = 32_000_000_000 + uint64(i)*7919
	}
	return values
}

func encodeUint64s(values []uint64) []byte {
	out := make([]byte, 0, len(values)*8)
	for _, v := range values {
		out = binary.LittleEndian.AppendUint64(out, v)
	}
	return out
}

func newDecodedUint64List(t testing.TB, values []uint64, progressive bool) *uint64ListSSZ {
	t.Helper()
	list := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
	list.SetProgressiveHashing(progressive)
	require.NoError(t, list.DecodeSSZ(encodeUint64s(values), 0))
	return list
}

func bytesAllocated(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

func TestUint64ListBytesReturnsCopy(t *testing.T) {
	list := NewUint64ListSSZFromSlice(16, []uint64{1, 2})
	vector := NewUint64VectorSSZ(2)
	vector.Set(0, 1)
	for _, l := range []IterableSSZ[uint64]{list, vector} {
		raw := l.Bytes()
		raw[0] = 9
		require.Equal(t, uint64(1), l.Get(0))
	}
}

func TestUint64SliceEncodeSSZKeepsSpareCapacity(t *testing.T) {
	const sentinel = 0xAB
	for _, n := range []int{0, 1, 2, 3, 4, 5, 255, 256, 257, 259} {
		for _, prefix := range [][]byte{nil, {1, 2, 3}} {
			t.Run(fmt.Sprintf("n=%d/prefix=%d", n, len(prefix)), func(t *testing.T) {
				values := uint64TestValues(n)
				arr := NewUint64Slice(uint64TestLimit)
				for _, v := range values {
					arr.Append(v)
				}
				backing := bytes.Repeat([]byte{sentinel}, len(prefix)+n*8+64)
				buf := backing[:copy(backing, prefix)]

				out, err := arr.EncodeSSZ(buf)

				require.NoError(t, err)
				require.Equal(t, append(append([]byte{}, prefix...), encodeUint64s(values)...), out)
				for i := len(out); i < len(backing); i++ {
					require.Equalf(t, byte(sentinel), backing[i], "byte %d past the encoding was overwritten", i)
				}
			})
		}
	}
}

func TestUint64ListCopyToSharesValues(t *testing.T) {
	const n = 1 << 16
	// bytesAllocated counts the whole process, and the runtime can start an OS
	// thread while it measures. Such noise only adds bytes, so check the minimum.
	allocated := uint64(math.MaxUint64)
	for range 5 {
		src := newDecodedUint64List(t, uint64TestValues(n), false)
		_, err := src.HashSSZ()
		require.NoError(t, err)
		dst := NewUint64ListSSZ(uint64TestLimit)

		allocated = min(allocated, bytesAllocated(func() { src.CopyTo(dst) }))

		srcRoot, err := src.HashSSZ()
		require.NoError(t, err)
		dstRoot, err := dst.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, srcRoot, dstRoot)
	}
	require.Less(t, allocated, uint64(n*8/16))
}

func TestUint64ListSameValueSetsDoNotCloneChunks(t *testing.T) {
	const n = 1 << 16
	src := newDecodedUint64List(t, uint64TestValues(n), false)
	_, err := src.HashSSZ()
	require.NoError(t, err)
	dst := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
	src.CopyTo(dst)

	for i := range n {
		dst.Set(i, dst.Get(i))
	}

	srcChunks, dstChunks := src.u.list.chunks, dst.u.list.chunks
	require.Len(t, dstChunks, len(srcChunks))
	for i := range srcChunks {
		require.Samef(t, srcChunks[i].Load(), dstChunks[i].Load(), "chunk %d was cloned", i)
	}
}

func uint64ModelRoot(t testing.TB, values []uint64, limit int, progressive bool) [32]byte {
	t.Helper()
	packed := encodeUint64s(values)
	if progressive {
		root, err := merkle_tree.ProgressiveBasicListRoot(packed, uint64(len(values)))
		require.NoError(t, err)
		return root
	}
	core := uint64ModelVectorRoot(t, values, (limit+3)/4)
	lengthRoot := merkle_tree.Uint64Root(uint64(len(values)))
	return crypto.Sha256(core[:], lengthRoot[:])
}

func uint64ModelVectorRoot(t testing.TB, values []uint64, limitLeaves int) [32]byte {
	t.Helper()
	packed := encodeUint64s(values)
	leaves := make([][32]byte, (len(packed)+31)/32)
	for i := range leaves {
		copy(leaves[i][:], packed[i*32:])
	}
	root, err := merkle_tree.MerkleizeVector(leaves, uint64(limitLeaves))
	require.NoError(t, err)
	return root
}

// liveUint64List pairs a list under test with its reference model.
type liveUint64List struct {
	list        *uint64ListSSZ
	model       []uint64
	progressive bool
}

func (l *liveUint64List) hash() ([32]byte, error) {
	if l.progressive {
		return l.list.HashSSZProgressive()
	}
	return l.list.HashSSZ()
}

func (l *liveUint64List) check(t testing.TB, label string) {
	t.Helper()
	require.Equal(t, len(l.model), l.list.Length(), label)
	encoded, err := l.list.EncodeSSZ([]byte{})
	require.NoError(t, err, label)
	require.Equal(t, encodeUint64s(l.model), encoded, label)
	ranged := make([]uint64, 0, len(l.model))
	l.list.Range(func(i int, v uint64, n int) bool {
		ranged = append(ranged, v)
		return i < n
	})
	if !slices.Equal(l.model, ranged) {
		require.Equal(t, append([]uint64{}, l.model...), ranged, label)
	}
	root, err := l.hash()
	require.NoError(t, err, label)
	if want := uint64ModelRoot(t, l.model, uint64TestLimit, l.progressive); want != root {
		require.Equal(t, want, root, label)
	}
}

// uint64EdgeLengths are value counts around leaf, chunk and progressive segment boundaries.
func uint64EdgeLengths() []int {
	var lengths []int
	for _, edge := range []int{0, 4, 20, 84, 172, 256, 340, 1024, 1364, 2048, 2388, 4096, 5460, 21844} {
		for d := -2; d <= 2; d++ {
			if edge+d >= 0 {
				lengths = append(lengths, edge+d)
			}
		}
	}
	return lengths
}

func TestUint64ListOracleDifferential(t *testing.T) {
	for seed := range int64(6) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			edges := uint64EdgeLengths()
			lives := make([]*liveUint64List, 4)
			for i := range lives {
				values := uint64TestValues(edges[rng.Intn(len(edges))])
				progressive := rng.Intn(2) == 0
				lives[i] = &liveUint64List{list: newDecodedUint64List(t, values, progressive), model: values, progressive: progressive}
			}
			for step := range 400 {
				live := lives[rng.Intn(len(lives))]
				var op string
				switch r := rng.Intn(100); {
				case r < 35:
					op = "set"
					if len(live.model) == 0 {
						break
					}
					i := rng.Intn(len(live.model))
					v := rng.Uint64()
					if rng.Intn(4) == 0 {
						v = live.model[i]
					}
					live.list.Set(i, v)
					live.model[i] = v
				case r < 50:
					op = "append"
					for range 1 + rng.Intn(9) {
						v := rng.Uint64()
						live.list.Append(v)
						live.model = append(live.model, v)
					}
				case r < 60:
					op = "pop"
					for range 1 + rng.Intn(9) {
						if len(live.model) == 0 {
							break
						}
						require.Equal(t, live.model[len(live.model)-1], live.list.Pop())
						live.model = live.model[:len(live.model)-1]
					}
				case r < 75:
					op = "copy"
					dst := lives[rng.Intn(len(lives))]
					if dst == live {
						dst = &liveUint64List{list: NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)}
						lives[rng.Intn(len(lives))] = dst
					}
					live.list.CopyTo(dst.list)
					dst.model = slices.Clone(live.model)
					dst.progressive = live.progressive
				case r < 80:
					op = "switch layout"
					live.progressive = !live.progressive
					live.list.SetProgressiveHashing(live.progressive)
				case r < 85:
					op = "decode"
					live.model = uint64TestValues(edges[rng.Intn(len(edges))])
					require.NoError(t, live.list.DecodeSSZ(encodeUint64s(live.model), 0))
				case r < 88:
					op = "clear"
					live.list.Clear()
					live.model = nil
				default:
					op = "hash"
					_, err := live.hash()
					require.NoError(t, err)
				}
				label := fmt.Sprintf("step %d %s", step, op)
				for _, l := range lives {
					l.check(t, label)
				}
			}
		})
	}
}

func TestUint64ListRootsAtSegmentEdges(t *testing.T) {
	lengths := uint64EdgeLengths()
	for k := 7; k <= 10; k++ {
		start := 4 * ((1<<(2*k) - 1) / 3)
		lengths = append(lengths, start-1, start, start+1)
	}
	lengths = append(lengths, 1_000_000, 2_413_613)
	for _, n := range lengths {
		for _, progressive := range []bool{false, true} {
			live := &liveUint64List{list: newDecodedUint64List(t, uint64TestValues(n), progressive), model: uint64TestValues(n), progressive: progressive}
			label := fmt.Sprintf("n=%d progressive=%v", n, progressive)
			live.check(t, label)
			for _, i := range []int{0, n / 3, n / 2, n - 1} {
				if i >= 0 && i < n {
					live.list.Set(i, uint64(i)+1)
					live.model[i] = uint64(i) + 1
				}
			}
			live.check(t, label+" after writes")
		}
	}
}

func TestUint64VectorRootsMatchModel(t *testing.T) {
	for _, n := range []int{1, 3, 4, 5, 64, 1023, 1024, 1025, 8192} {
		values := uint64TestValues(n)
		vector := NewUint64VectorSSZ(n)
		require.NoError(t, vector.DecodeSSZ(encodeUint64s(values), 0))
		root, err := vector.HashSSZ()
		require.NoError(t, err)
		require.Equal(t, uint64ModelVectorRoot(t, values, (n+3)/4), root, "n=%d", n)

		values[n/2]++
		vector.Set(n/2, values[n/2])
		copied := NewUint64VectorSSZ(n)
		vector.CopyTo(copied)
		for _, v := range []Uint64VectorSSZ{vector, copied} {
			root, err = v.HashSSZ()
			require.NoError(t, err)
			require.Equal(t, uint64ModelVectorRoot(t, values, (n+3)/4), root, "n=%d after write", n)
		}
	}
}

// Mirrors ProcessInactivityScores: unlocked reads and mutex-guarded writes on a
// fresh copy, while a sibling copy is hashed.
func TestUint64ListParallelSetsAfterCopyMatchSerialRun(t *testing.T) {
	for _, progressive := range []bool{false, true} {
		t.Run(fmt.Sprintf("progressive=%v", progressive), func(t *testing.T) {
			const n = 20_000
			src := newDecodedUint64List(t, uint64TestValues(n), progressive)
			hash := func(l *uint64ListSSZ) [32]byte {
				root, err := (&liveUint64List{list: l, progressive: progressive}).hash()
				require.NoError(t, err)
				return root
			}
			hash(src)
			parallel := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
			serial := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
			sibling := NewUint64ListSSZ(uint64TestLimit).(*uint64ListSSZ)
			src.CopyTo(parallel)
			src.CopyTo(serial)
			src.CopyTo(sibling)
			next := func(i int, v uint64) uint64 {
				if i%97 == 0 {
					return v + 1
				}
				return v
			}

			var mu sync.Mutex
			var wg sync.WaitGroup
			workers := max(4, runtime.NumCPU())
			for w := range workers {
				wg.Go(func() {
					for i := w; i < n; i += workers {
						v := next(i, parallel.Get(i))
						mu.Lock()
						parallel.Set(i, v)
						mu.Unlock()
					}
				})
			}
			var siblingRoot [32]byte
			var siblingErr error
			wg.Go(func() {
				siblingRoot, siblingErr = (&liveUint64List{list: sibling, progressive: progressive}).hash()
			})
			wg.Wait()
			require.NoError(t, siblingErr)
			for i := range n {
				serial.Set(i, next(i, serial.Get(i)))
			}

			require.Equal(t, hash(serial), hash(parallel))
			require.Equal(t, hash(src), siblingRoot)
			require.Equal(t, uint64ModelRoot(t, uint64TestValues(n), uint64TestLimit, progressive), hash(src))
		})
	}
}
