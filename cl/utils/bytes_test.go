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

package utils_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/utils"
	"github.com/erigontech/erigon/common"
)

func TestSSZSnappy(t *testing.T) {
	verySussyMessage := &cltypes.Metadata{
		SeqNumber: 69,          // :D
		Attnets:   [8]byte{96}, // :(
	}
	sussyEncoded, err := utils.EncodeSSZSnappy(verySussyMessage)
	require.NoError(t, err)
	sussyDecoded := &cltypes.Metadata{}
	require.NoError(t, utils.DecodeSSZSnappy(sussyDecoded, sussyEncoded, 0))
	require.Equal(t, verySussyMessage.SeqNumber, sussyDecoded.SeqNumber)
	require.Equal(t, verySussyMessage.Attnets, sussyDecoded.Attnets)
}

func TestPlainSnappy(t *testing.T) {
	msg := common.Hex2Bytes("10103849358111387348383738784374783811111754097864786873478675489485765483936576486387645456876772090909090ff")
	sussyEncoded := utils.CompressSnappy(msg)
	sussyDecoded, err := utils.DecompressSnappy(sussyEncoded, false)
	require.NoError(t, err)
	require.Equal(t, msg, sussyDecoded)
}

func TestLiteralConverters(t *testing.T) {
	require.Equal(t, [4]byte{0x0, 0x0, 0x2, 0x58}, utils.Uint32ToBytes4(600))
	require.Equal(t, []byte{0x58, 0x2, 0x0, 0x0, 0x0, 0x0, 0x00, 0x00}, utils.Uint64ToLE(600))
}

func TestDecompressSnappyWithLimit(t *testing.T) {
	payload := make([]byte, 1024)
	compressed := utils.CompressSnappy(payload)

	decoded, err := utils.DecompressSnappyWithLimit(compressed, 1024)
	require.NoError(t, err)
	require.Equal(t, payload, decoded)

	_, err = utils.DecompressSnappyWithLimit(compressed, 1023)
	require.Error(t, err)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		_, _ = utils.DecompressSnappyWithLimit(compressed, 1023)
	}), "an oversized declared length must be rejected before allocating")
}

func TestIsNonStrictSupersetBitlist(t *testing.T) {
	require.True(t, utils.IsNonStrictSupersetBitlist([]byte{0b1111}, []byte{0b1010}))
	require.False(t, utils.IsNonStrictSupersetBitlist([]byte{0b1111}, []byte{0b0111}))
	require.False(t, utils.IsNonStrictSupersetBitlist([]byte{0xff, 0x01}, []byte{0xff}))
}

func TestAppendSnappyDecodedWithLimit(t *testing.T) {
	payload := []byte("payload")
	compressed := utils.CompressSnappy(payload)
	want := append([]byte{1, 2}, payload...)

	got, err := utils.AppendSnappyDecodedWithLimit([]byte{1, 2}, compressed, 100)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, len(want), cap(got))

	roomy := append(make([]byte, 0, 64), 1, 2)
	got, err = utils.AppendSnappyDecodedWithLimit(roomy, compressed, 100)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Same(t, &roomy[0], &got[0])
}

func TestAppendSnappyDecodedKeepsDstAndGrownCapacityOnCorruptBody(t *testing.T) {
	dst := []byte{1, 2}
	corrupt := []byte{16, 0xff, 0xff} // declares 16 decoded bytes, body is not snappy
	got, err := utils.AppendSnappyDecodedWithLimit(dst, corrupt, 100)
	require.Error(t, err)
	require.Equal(t, dst, got)
	require.GreaterOrEqual(t, cap(got), len(dst)+16)
}

func TestDecompressSnappyOfAnEmptyPayloadIsNonNil(t *testing.T) {
	empty := utils.CompressSnappy(nil)
	got, err := utils.DecompressSnappyWithLimit(empty, 0)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
	got, err = utils.DecompressSnappy(empty, true)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
}
