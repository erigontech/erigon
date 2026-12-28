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

package solid_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
)

const uint64ListJSONLimit = 16

var uint64JSONLengths = []int{0, 1, 3, 4, 5, 9}

func uint64JSONValues(n int, seed uint64) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		values[i] = seed + uint64(i)*7 + 1
	}
	return values
}

func uint64JSON(t *testing.T, values []uint64) []byte {
	t.Helper()
	strs := make([]string, len(values))
	for i, v := range values {
		strs[i] = strconv.FormatUint(v, 10)
	}
	data, err := json.Marshal(strs)
	require.NoError(t, err)
	return data
}

func uint64SSZ(values []uint64) []byte {
	buf := make([]byte, 0, len(values)*8)
	for _, v := range values {
		buf = binary.LittleEndian.AppendUint64(buf, v)
	}
	return buf
}

type uint64Iterable interface {
	Length() int
	Get(int) uint64
	HashSSZ() ([32]byte, error)
	EncodeSSZ([]byte) ([]byte, error)
}

func requireSameUint64Iterable(t *testing.T, expected, actual uint64Iterable) {
	t.Helper()
	require.Equal(t, expected.Length(), actual.Length())
	for i := 0; i < expected.Length(); i++ {
		require.Equal(t, expected.Get(i), actual.Get(i), "index %d", i)
	}
	expectedEnc, err := expected.EncodeSSZ(nil)
	require.NoError(t, err)
	actualEnc, err := actual.EncodeSSZ(nil)
	require.NoError(t, err)
	require.Equal(t, expectedEnc, actualEnc)
	expectedRoot, err := expected.HashSSZ()
	require.NoError(t, err)
	actualRoot, err := actual.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, expectedRoot, actualRoot)
}

func TestUint64ListSSZUnmarshalJSON(t *testing.T) {
	for _, n := range uint64JSONLengths {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			values := uint64JSONValues(n, 100)

			list := solid.NewUint64ListSSZ(uint64ListJSONLimit)
			require.NoError(t, json.Unmarshal(uint64JSON(t, values), list))

			requireSameUint64Iterable(t, solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, values), list)
			decoded := solid.NewUint64ListSSZ(uint64ListJSONLimit)
			require.NoError(t, decoded.DecodeSSZ(uint64SSZ(values), 0))
			requireSameUint64Iterable(t, decoded, list)
		})
	}
}

func TestUint64ListSSZUnmarshalJSONReusesList(t *testing.T) {
	for _, n := range uint64JSONLengths {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			list := solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, uint64JSONValues(12, 1000))
			_, err := list.HashSSZ()
			require.NoError(t, err)

			values := uint64JSONValues(n, 100)
			require.NoError(t, json.Unmarshal(uint64JSON(t, values), list))

			requireSameUint64Iterable(t, solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, values), list)
		})
	}
}

func TestUint64ListSSZUnmarshalJSONRejectsOverLimit(t *testing.T) {
	before := uint64JSONValues(3, 1000)
	list := solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, before)
	_, err := list.HashSSZ()
	require.NoError(t, err)

	require.ErrorContains(t, json.Unmarshal(uint64JSON(t, uint64JSONValues(uint64ListJSONLimit+1, 100)), list), "exceeds limit")

	requireSameUint64Iterable(t, solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, before), list)
}

func TestUint64VectorSSZUnmarshalJSON(t *testing.T) {
	for _, n := range uint64JSONLengths {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			values := uint64JSONValues(n, 100)

			vector := solid.NewUint64VectorSSZ(n)
			for i := range n {
				vector.Set(i, 1000+uint64(i))
			}
			_, err := vector.HashSSZ()
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(uint64JSON(t, values), vector))

			expected := solid.NewUint64VectorSSZ(n)
			require.NoError(t, expected.DecodeSSZ(uint64SSZ(values), 0))
			requireSameUint64Iterable(t, expected, vector)
		})
	}
}

func TestUint64VectorSSZUnmarshalJSONRejectsLengthMismatch(t *testing.T) {
	const size = 5
	before := uint64JSONValues(size, 1000)
	for _, n := range []int{0, size - 1, size + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			vector := solid.NewUint64VectorSSZ(size)
			require.NoError(t, vector.DecodeSSZ(uint64SSZ(before), 0))
			_, err := vector.HashSSZ()
			require.NoError(t, err)

			require.ErrorContains(t, json.Unmarshal(uint64JSON(t, uint64JSONValues(n, 100)), vector), "length mismatch")

			expected := solid.NewUint64VectorSSZ(size)
			require.NoError(t, expected.DecodeSSZ(uint64SSZ(before), 0))
			requireSameUint64Iterable(t, expected, vector)
		})
	}
}

func TestUint64ListSSZMarshalJSONMaxUint64(t *testing.T) {
	list := solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, []uint64{math.MaxUint64})
	data, err := json.Marshal(list)
	require.NoError(t, err)
	require.JSONEq(t, `["18446744073709551615"]`, string(data))
}

func TestUint64ListSSZJSONRoundTrip(t *testing.T) {
	for _, n := range uint64JSONLengths {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			values := uint64JSONValues(n, 100)
			if n > 0 {
				values[n-1] = math.MaxInt64
			}
			list := solid.NewUint64ListSSZFromSlice(uint64ListJSONLimit, values)

			data, err := json.Marshal(list)
			require.NoError(t, err)
			decoded := solid.NewUint64ListSSZ(uint64ListJSONLimit)
			require.NoError(t, json.Unmarshal(data, decoded))

			requireSameUint64Iterable(t, list, decoded)
		})
	}
}

func TestUint64VectorSSZJSONRoundTrip(t *testing.T) {
	for _, n := range uint64JSONLengths {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			values := uint64JSONValues(n, 100)
			if n > 0 {
				values[n-1] = math.MaxInt64
			}
			vector := solid.NewUint64VectorSSZ(n)
			require.NoError(t, vector.DecodeSSZ(uint64SSZ(values), 0))

			data, err := json.Marshal(vector)
			require.NoError(t, err)
			decoded := solid.NewUint64VectorSSZ(n)
			require.NoError(t, json.Unmarshal(data, decoded))

			requireSameUint64Iterable(t, vector, decoded)
		})
	}
}

func TestUint64VectorSSZUnmarshalJSONAfterClear(t *testing.T) {
	const size = 5
	values := uint64JSONValues(size, 100)

	vector := solid.NewUint64VectorSSZ(size)
	vector.Clear()
	require.ErrorContains(t, json.Unmarshal([]byte("[]"), vector), "length mismatch")
	require.NoError(t, json.Unmarshal(uint64JSON(t, values), vector))

	expected := solid.NewUint64VectorSSZ(size)
	require.NoError(t, expected.DecodeSSZ(uint64SSZ(values), 0))
	requireSameUint64Iterable(t, expected, vector)
}

func digitBoundaryValues() []uint64 {
	values := []uint64{0, 1, 2, 7, 8, 9}
	for p := uint64(10); ; p *= 10 {
		values = append(values, p-1, p, p+1)
		if p > math.MaxUint64/10 {
			break
		}
	}
	for shift := uint(1); shift < 64; shift++ {
		v := uint64(1) << shift
		values = append(values, v-1, v, v+1)
	}
	values = append(values, math.MaxInt64, math.MaxUint64-1, math.MaxUint64)
	return values
}

func realisticBalanceValues(n int) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		switch i % 16 {
		case 0:
			values[i] = 0
		case 1:
			values[i] = 2_048_000_000_000 + uint64(i)*13
		default:
			values[i] = 32_000_000_000 + uint64(i)*1_000_003
		}
	}
	return values
}

func TestUint64MarshalJSONEquivalence(t *testing.T) {
	cases := []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "single_zero", values: []uint64{0}},
		{name: "single_max", values: []uint64{math.MaxUint64}},
		{name: "leaf_3", values: uint64JSONValues(3, 10)},
		{name: "leaf_4", values: uint64JSONValues(4, 10)},
		{name: "leaf_5", values: uint64JSONValues(5, 10)},
		{name: "progressive_head_83", values: uint64JSONValues(83, 10)},
		{name: "progressive_head_84", values: uint64JSONValues(84, 10)},
		{name: "progressive_head_85", values: uint64JSONValues(85, 10)},
		{name: "chunk_255", values: uint64JSONValues(255, 10)},
		{name: "chunk_256", values: uint64JSONValues(256, 10)},
		{name: "chunk_257", values: uint64JSONValues(257, 10)},
		{name: "chunk_512", values: uint64JSONValues(512, 10)},
		{name: "chunk_513", values: uint64JSONValues(513, 10)},
		{name: "zeros_1024", values: make([]uint64, 1024)},
		{name: "digit_boundaries", values: digitBoundaryValues()},
		{name: "realistic_balances_1024", values: realisticBalanceValues(1024)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expected := uint64JSON(t, tc.values)
			limit := max(len(tc.values), 16)

			for _, progressive := range []bool{false, true} {
				slice := solid.NewUint64Slice(limit)
				slice.SetProgressiveHashing(progressive)
				for _, v := range tc.values {
					slice.Append(v)
				}
				direct, err := slice.MarshalJSON()
				require.NoError(t, err)
				require.Equal(t, expected, direct)

				marshaled, err := json.Marshal(slice)
				require.NoError(t, err)
				require.Equal(t, expected, marshaled)
			}

			list := solid.NewUint64ListSSZFromSlice(limit, tc.values)
			listDirect, err := list.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, expected, listDirect)

			listMarshaled, err := json.Marshal(list)
			require.NoError(t, err)
			require.Equal(t, expected, listMarshaled)

			vector := solid.NewUint64VectorSSZ(len(tc.values))
			require.NoError(t, vector.DecodeSSZ(uint64SSZ(tc.values), 0))
			vecDirect, err := vector.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, expected, vecDirect)

			vecMarshaled, err := json.Marshal(vector)
			require.NoError(t, err)
			require.Equal(t, expected, vecMarshaled)

			decodedList := solid.NewUint64ListSSZ(limit)
			require.NoError(t, json.Unmarshal(listMarshaled, decodedList))
			requireSameUint64Iterable(t, list, decodedList)

			decodedVec := solid.NewUint64VectorSSZ(len(tc.values))
			require.NoError(t, json.Unmarshal(vecMarshaled, decodedVec))
			requireSameUint64Iterable(t, vector, decodedVec)
		})
	}
}

func nilTyped[T any](*T) *T { return nil }

func TestUint64MarshalJSONNil(t *testing.T) {
	var nilList solid.Uint64ListSSZ
	data, err := json.Marshal(nilList)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), data)

	var nilVec solid.Uint64VectorSSZ
	data, err = json.Marshal(nilVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), data)

	nilSlice := nilTyped(solid.NewUint64Slice(0))
	data, err = json.Marshal(nilSlice)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), data)
}

func TestUint64SliceMarshalJSONNilDirectAndExactCapacity(t *testing.T) {
	nilSlice := nilTyped(solid.NewUint64Slice(0))
	data, err := nilSlice.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), data)

	for _, tc := range []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "zeros_1024", values: make([]uint64, 1024)},
		{name: "balances_1024", values: realisticBalanceValues(1024)},
		{name: "max_512", values: func() []uint64 {
			v := make([]uint64, 512)
			for i := range v {
				v[i] = math.MaxUint64
			}
			return v
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slice := solid.NewUint64Slice(max(len(tc.values), 16))
			for _, v := range tc.values {
				slice.Append(v)
			}
			out, err := slice.MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, uint64JSON(t, tc.values), out)
			require.Equal(t, len(out), cap(out))
		})
	}
}

func TestUint64ListMarshalJSONConcurrentCopy(t *testing.T) {
	values := realisticBalanceValues(1024)
	src := solid.NewUint64ListSSZFromSlice(2048, values)
	expected := uint64JSON(t, values)

	dst := solid.NewUint64ListSSZ(2048)
	src.CopyTo(dst)

	errCh := make(chan error, 4)
	var wg sync.WaitGroup
	wg.Add(5)
	for range 4 {
		go func() {
			defer wg.Done()
			for range 20 {
				out, err := src.MarshalJSON()
				if err != nil {
					errCh <- err
					return
				}
				if !bytes.Equal(expected, out) {
					errCh <- fmt.Errorf("unexpected json output len=%d", len(out))
					return
				}
			}
		}()
	}
	go func() {
		defer wg.Done()
		for iter := range 20 {
			for i := 0; i < 1024; i += 17 {
				dst.Set(i, uint64(iter*1000+i))
			}
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}
