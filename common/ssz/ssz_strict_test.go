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

package ssz

import (
	"errors"
	"testing"

	"github.com/erigontech/erigon/common/clonable"
	"github.com/stretchr/testify/require"
)

type strictListTestElement struct{}

func (*strictListTestElement) EncodeSSZ(dst []byte) ([]byte, error) {
	return dst, nil
}

func (*strictListTestElement) EncodingSizeSSZ() int {
	return 0
}

func (*strictListTestElement) DecodeSSZ([]byte, int) error {
	return nil
}

func (*strictListTestElement) Clone() clonable.Clonable {
	return &strictListTestElement{}
}

var errStrictListTest = errors.New("strict list decode")

type strictRejectingListTestElement struct{}

func (*strictRejectingListTestElement) DecodeSSZ([]byte, int) error {
	return nil
}

func (*strictRejectingListTestElement) DecodeSSZStrict([]byte, int) error {
	return errStrictListTest
}

func (*strictRejectingListTestElement) Clone() clonable.Clonable {
	return &strictRejectingListTestElement{}
}

func TestDecodeDynamicListStrictRejectsNonCanonicalOffsets(t *testing.T) {
	tests := []struct {
		name    string
		encoded []byte
		wantErr error
	}{
		{name: "short offset", encoded: []byte{4}, wantErr: ErrLowBufferSize},
		{name: "zero offset", encoded: []byte{0, 0, 0, 0}, wantErr: ErrOffsetBelowTable},
		{name: "offset inside the table", encoded: []byte{1, 0, 0, 0}, wantErr: ErrOffsetBelowTable},
		{name: "unaligned offset", encoded: []byte{5, 0, 0, 0, 0}, wantErr: ErrOffsetUnaligned},
		{name: "offset past end", encoded: []byte{8, 0, 0, 0}, wantErr: ErrOffsetPastEnd},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := DecodeDynamicListStrict[*strictListTestElement](
				test.encoded,
				0,
				uint32(len(test.encoded)),
				1,
				0,
			)
			require.ErrorIs(t, err, test.wantErr)
		})
	}
}

func TestDecodeDynamicListStrictPropagatesToElements(t *testing.T) {
	encoded := []byte{4, 0, 0, 0}

	_, err := DecodeDynamicList[*strictRejectingListTestElement](encoded, 0, uint32(len(encoded)), 1, 0)
	require.NoError(t, err)
	_, err = DecodeDynamicListStrict[*strictRejectingListTestElement](encoded, 0, uint32(len(encoded)), 1, 0)
	require.ErrorIs(t, err, errStrictListTest)
}

func TestDecodeDynamicListRejectsTruncatedOffsetTableWithoutAllocating(t *testing.T) {
	encoded := []byte{8, 0, 0, 0}
	var err error
	allocs := testing.AllocsPerRun(10, func() {
		_, err = DecodeDynamicList[*strictListTestElement](encoded, 0, uint32(len(encoded)), 2, 0)
	})
	require.ErrorIs(t, err, ErrLowBufferSize)
	require.Zero(t, allocs)
}

func TestDynamicListSingleEmptyElementRoundTrip(t *testing.T) {
	encoded, err := EncodeDynamicList(nil, []*strictListTestElement{{}})
	require.NoError(t, err)
	require.Equal(t, []byte{4, 0, 0, 0}, encoded)

	tests := []struct {
		name   string
		decode func([]byte) ([]*strictListTestElement, error)
	}{
		{
			name: "permissive",
			decode: func(buf []byte) ([]*strictListTestElement, error) {
				return DecodeDynamicList[*strictListTestElement](buf, 0, uint32(len(buf)), 1, 0)
			},
		},
		{
			name: "strict",
			decode: func(buf []byte) ([]*strictListTestElement, error) {
				return DecodeDynamicListStrict[*strictListTestElement](buf, 0, uint32(len(buf)), 1, 0)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			decoded, err := test.decode(encoded)
			require.NoError(t, err)
			require.Len(t, decoded, 1)

			roundTripped, err := EncodeDynamicList(nil, decoded)
			require.NoError(t, err)
			require.Equal(t, encoded, roundTripped)
		})
	}
}

func TestDecodeDynamicListWithDecoderValidatesBeforeCallback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		encoded []byte
		limit   uint64
		want    error
	}{
		{"offset past end", []byte{8, 0, 0, 0}, 2, ErrOffsetPastEnd},
		{"unaligned offset", []byte{5, 0, 0, 0, 0}, 2, ErrOffsetUnaligned},
		{"too many elements", []byte{4, 0, 0, 0}, 0, ErrTooBigList},
		{"element error", []byte{4, 0, 0, 0}, 1, errStrictListTest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			_, err := DecodeDynamicListWithDecoder[*strictListTestElement](tc.encoded, 0, uint32(len(tc.encoded)), tc.limit, 42, true,
				func(obj *strictListTestElement, buf []byte, version int) error {
					calls++
					require.NotNil(t, obj)
					require.Empty(t, buf)
					require.Equal(t, 42, version)
					return errStrictListTest
				})
			require.ErrorIs(t, err, tc.want)
			if errors.Is(tc.want, errStrictListTest) {
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
			}
		})
	}
}

var errRefuseNonEmpty = errors.New("test element refuses non-empty body")

type emptyBodyListTestElement struct{}

func (emptyBodyListTestElement) Clone() clonable.Clonable { return emptyBodyListTestElement{} }
func (emptyBodyListTestElement) DecodeSSZ(buf []byte, _ int) error {
	if len(buf) != 0 {
		return errRefuseNonEmpty
	}
	return nil
}

func TestDecodeDynamicListChecksOffsetTableBeforeBodies(t *testing.T) {
	// 12 bytes offset table: 3 elements * 4 bytes
	// First element: bytes 12..32 (20 bytes, non-empty → will fail decode)
	// Second element: bytes 32..28 (order violation)
	input := []byte{
		12, 0, 0, 0, // offset[0] = 12
		32, 0, 0, 0, // offset[1] = 32
		28, 0, 0, 0, // offset[2] = 28 (< 32, order violation)
		// 20 bytes of data for first element
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
	}
	_, err := DecodeDynamicListStrict[emptyBodyListTestElement](input, 0, uint32(len(input)), 10, 0)
	require.ErrorIs(t, err, ErrOffsetOrder, "should catch offset order before decoding first element")
}

func TestDecodeDynamicListChecksPastEndBeforeBodies(t *testing.T) {
	// 3 elements: offsets [12, 14, 100] in a 20-byte buffer
	// First element: bytes 12..14 (2 bytes, non-empty → would fail decode)
	// Third offset is past end
	input := []byte{
		12, 0, 0, 0, // offset[0] = 12
		14, 0, 0, 0, // offset[1] = 14
		100, 0, 0, 0, // offset[2] = 100 (past end of 20-byte buffer)
		// 8 bytes of data for first two elements
		1, 2, 3, 4, 5, 6, 7, 8,
	}
	_, err := DecodeDynamicListStrict[emptyBodyListTestElement](input, 0, uint32(len(input)), 10, 0)
	require.ErrorIs(t, err, ErrOffsetPastEnd, "should catch offset past end before decoding first element")
}

// A table with an order fault and an offset past the end reports the order fault, as ssz-specs does.
func TestDecodeDynamicListChecksOrderBeforePastEnd(t *testing.T) {
	input := []byte{12, 0, 0, 0, 24, 0, 0, 0, 16, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8}
	_, err := DecodeDynamicListStrict[emptyBodyListTestElement](input, 0, uint32(len(input)), 10, 0)
	require.ErrorIs(t, err, ErrOffsetOrder)
}
