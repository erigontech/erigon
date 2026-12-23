// Copyright 2024 The Erigon Authors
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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common/ssz"
)

func TestBitListStatic(t *testing.T) {
	require := require.New(t)

	BitList := solid.BitList{}
	isStatic := BitList.Static()

	require.False(isStatic, "BitList Static method did not return false")
}

func TestBitListClear(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(10, 20)
	BitList.Clear()

	require.Zero(BitList.Length(), "BitList Clear did not reset the length to zero")
}

func TestBitListProgressiveHashIgnoresBackingBytesPastLength(t *testing.T) {
	bitlist := solid.NewBitList(1, 2048)
	bitlist.Set(0, 0b00000010)
	bitlist.Set(32, 1)
	want, err := solid.BitlistFromBytes([]byte{0b00000010}, 2048).HashSSZProgressive()
	require.NoError(t, err)

	var got [32]byte
	require.NotPanics(t, func() {
		got, err = bitlist.HashSSZProgressive()
	})
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestBitListBitsIgnoresBackingBytesPastLength(t *testing.T) {
	bitlist := solid.NewBitList(1, 2048)
	bitlist.Set(0, 0b00000010)
	bitlist.Set(32, 1)

	require.Equal(t, 1, bitlist.Bits())
}

func TestBitListGetOnIndices(t *testing.T) {
	for _, tc := range []struct {
		data []byte
		want []int
	}{
		{nil, []int{}},
		{[]byte{0b1}, []int{}},
		{[]byte{0b1101}, []int{0, 2}},
		{[]byte{0b10000001, 0b1}, []int{0, 7}},
		{[]byte{0, 0b101}, []int{8}},
	} {
		require.Equal(t, tc.want, solid.BitlistFromBytes(tc.data, 32).GetOnIndices())
	}
}

func TestBitListMergeIgnoresBackingBytesPastLength(t *testing.T) {
	padded := solid.NewBitList(1, 2048)
	padded.Set(0, 0b00000010)
	padded.Set(32, 1)
	compact := solid.BitlistFromBytes([]byte{0b00000010}, 2048)

	for _, test := range []struct {
		name        string
		left, right *solid.BitList
	}{
		{name: "padded into compact", left: padded, right: compact},
		{name: "compact into padded", left: compact, right: padded},
	} {
		t.Run(test.name, func(t *testing.T) {
			merged, err := test.left.Merge(test.right)
			require.NoError(t, err)
			require.Equal(t, []byte{0b00000010}, merged.Bytes())
		})
	}
}

func TestBitListCopyTo(t *testing.T) {
	require := require.New(t)

	source := solid.NewBitList(5, 10)
	target := solid.NewBitList(0, 0)

	source.CopyTo(target)

	expectedHash, err := source.HashSSZ()
	require.NoError(err)

	actualHash, err := target.HashSSZ()
	require.NoError(err)

	require.Equal(expectedHash, actualHash, "BitList CopyTo did not copy the bits correctly")
	require.Equal(source.Length(), target.Length(), "BitList CopyTo did not set the target length correctly")
}

func TestBitListPop(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	popped := BitList.Pop()

	require.Equal(byte(0), popped, "BitList Pop did not return the expected value")
	require.Equal(4, BitList.Length(), "BitList Pop did not decrement the length")
}

func TestBitListAppend(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	BitList.Append(1)
	BitList.Append(0)

	require.Equal(7, BitList.Length(), "BitList Append did not increment the length correctly")
	require.Equal(byte(1), BitList.Get(5), "BitList Append did not append the bits correctly")
	require.Equal(byte(0), BitList.Get(6), "BitList Append did not append the bits correctly")
}

func TestBitListGet(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	bit := BitList.Get(2)

	require.Zero(bit, "BitList Get did not return the expected value")
}

func TestBitListSet(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	BitList.Set(2, 1)

	require.Equal(byte(1), BitList.Get(2), "BitList Set did not set the bit correctly")
}

func TestBitListLength(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	length := BitList.Length()

	require.Equal(5, length, "BitList Length did not return the expected value")
}

func TestBitListCap(t *testing.T) {
	require := require.New(t)

	BitList := solid.NewBitList(5, 10)

	capacity := BitList.Cap()

	require.Equal(10, capacity, "BitList Cap did not return the expected value")
}

func TestBitListDecodeSSZRejectsNonCanonicalEncoding(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"missing delimiter", []byte{0}},
		{"trailing zero", []byte{1, 0}},
		{"over limit", []byte{0, 2}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bitlist := solid.NewBitList(0, 8)
			require.Error(t, bitlist.DecodeSSZ(test.data, 0))
		})
	}
}

func TestBitListDecodeSSZAcceptsLimit(t *testing.T) {
	bitlist := solid.NewBitList(0, 8)
	require.NoError(t, bitlist.DecodeSSZ([]byte{0, 1}, 0))
	require.Equal(t, 8, bitlist.Bits())
}

// Add more tests as needed for other functions in the BitList struct.

func TestBitlistMerge(t *testing.T) {
	require := require.New(t)

	b1 := solid.BitlistFromBytes([]byte{0b11010000}, 10)
	b2 := solid.BitlistFromBytes([]byte{0b10000101}, 10)

	merged, err := b1.Merge(b2)
	require.NoError(err)

	require.Equal(7, merged.Bits(), "BitList Merge did not return the expected number of bits")
	require.Equal(1, merged.Length(), "BitList Union did not return the expected length")
	require.Equal(byte(0b11010101), merged.Get(0), "BitList Union did not return the expected value")
}

func TestBitSlice(t *testing.T) {
	require := require.New(t)

	bs := solid.NewBitSlice()

	bs.AppendBit(true)
	bs.AppendBit(false)
	bs.AppendBit(true)
	bs.AppendBit(false)

	bytes := bs.Bytes()

	require.Equal([]byte{0b00000101}, bytes, "BitSlice AppendBit did not append the bits correctly")
	require.Equal(4, bs.Length(), "BitSlice AppendBit did not increment the length correctly")
}

func TestBitListDecodeSSZNamesEachFault(t *testing.T) {
	for _, tc := range []struct {
		name    string
		encoded []byte
		want    error
	}{
		{name: "empty input", encoded: []byte{}, want: ssz.ErrBitlistEmpty},
		{name: "no delimiter", encoded: []byte{0x00, 0x00}, want: ssz.ErrBitlistNoDelimiter},
		{name: "one trailing zero byte", encoded: []byte{0x0d, 0x00}, want: ssz.ErrBitlistTrailingZeros},
		{name: "two trailing zero bytes", encoded: []byte{0x0d, 0x00, 0x00}, want: ssz.ErrBitlistTrailingZeros},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, solid.NewBitList(0, 16).DecodeSSZ(tc.encoded, 0), tc.want)
		})
	}
}
