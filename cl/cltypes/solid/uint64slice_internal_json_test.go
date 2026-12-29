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
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUint64WrapperZeroValueJSON(t *testing.T) {
	var zeroList uint64ListSSZ
	out, err := zeroList.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = (&zeroList).MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = json.Marshal(zeroList)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = json.Marshal(&zeroList)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	var nilList *uint64ListSSZ
	out, err = json.Marshal(nilList)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	var zeroVec uint64VectorSSZ
	out, err = zeroVec.MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = (&zeroVec).MarshalJSON()
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = json.Marshal(zeroVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	out, err = json.Marshal(&zeroVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)

	var nilVec *uint64VectorSSZ
	out, err = json.Marshal(nilVec)
	require.NoError(t, err)
	require.Equal(t, []byte("null"), out)
}

func TestUint64WrapperWireConsistencyJSON(t *testing.T) {
	cases := []struct {
		name   string
		values []uint64
	}{
		{name: "empty", values: nil},
		{name: "single_zero", values: []uint64{0}},
		{name: "mixed_bounds", values: []uint64{0, 1, 9, 10, 32_000_000_000, math.MaxInt64, math.MaxUint64}},
		{name: "chunk_257", values: func() []uint64 {
			v := make([]uint64, 257)
			for i := range v {
				v[i] = uint64(i)*100_000 + 3
			}
			return v
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			limit := max(len(tc.values), 16)
			list := NewUint64ListSSZFromSlice(limit, tc.values).(*uint64ListSSZ)
			expected, err := list.u.MarshalJSON()
			require.NoError(t, err)

			listVal := *list
			for _, outFn := range []func() ([]byte, error){
				list.MarshalJSON,
				listVal.MarshalJSON,
				func() ([]byte, error) { return json.Marshal(list) },
				func() ([]byte, error) { return json.Marshal(listVal) },
			} {
				out, err := outFn()
				require.NoError(t, err)
				require.Equal(t, expected, out)
			}

			vec := NewUint64VectorSSZ(len(tc.values)).(*uint64VectorSSZ)
			for i, v := range tc.values {
				vec.Set(i, v)
			}
			vecVal := *vec
			for _, outFn := range []func() ([]byte, error){
				vec.MarshalJSON,
				vecVal.MarshalJSON,
				func() ([]byte, error) { return json.Marshal(vec) },
				func() ([]byte, error) { return json.Marshal(vecVal) },
			} {
				out, err := outFn()
				require.NoError(t, err)
				require.Equal(t, expected, out)
			}

			structPayload := struct {
				List Uint64ListSSZ   `json:"list"`
				Vec  Uint64VectorSSZ `json:"vec"`
			}{List: list, Vec: vec}
			wrapped, err := json.Marshal(structPayload)
			require.NoError(t, err)

			decoded := struct {
				List Uint64ListSSZ   `json:"list"`
				Vec  Uint64VectorSSZ `json:"vec"`
			}{
				List: NewUint64ListSSZ(limit),
				Vec:  NewUint64VectorSSZ(len(tc.values)),
			}
			require.NoError(t, json.Unmarshal(wrapped, &decoded))
			require.Equal(t, list.Length(), decoded.List.Length())
			require.Equal(t, vec.Length(), decoded.Vec.Length())
			for i, v := range tc.values {
				require.Equal(t, v, decoded.List.Get(i))
				require.Equal(t, v, decoded.Vec.Get(i))
			}
		})
	}
}
