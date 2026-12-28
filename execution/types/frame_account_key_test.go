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

package types

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
)

func TestFrameAccountKeyLayout(t *testing.T) {
	require.Equal(t, common.FromHex("0xef01010000000000000000000000000000000000008141"), FrameKeyedAccountCode)
	for i, slot := range []string{
		"0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c500",
		"0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c501",
		"0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c502",
	} {
		require.Equal(t, common.HexToHash(slot), FrameKeySlot(i).Value())
	}

	key := common.FromHex("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b2c")
	for _, tc := range []struct {
		k    int
		want []string
	}{
		{k: 43, want: []string{
			"0x00000000000000000000000000000000000081a32b0102030405060708090a0b",
			"0x0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b",
		}},
		{k: 44, want: []string{
			"0x00000000000000000000000000000000000081a32c0102030405060708090a0b",
			"0x0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728292a2b",
			"0x2c00000000000000000000000000000000000000000000000000000000000000",
		}},
	} {
		words := EncodeFrameAccountKey(FrameLeanSphincsVerifier, key[:tc.k])
		require.Len(t, words, len(tc.want))
		for i, want := range tc.want {
			require.Equal(t, common.HexToHash(want), common.Hash(words[i].Bytes32()), "k=%d word %d", tc.k, i)
		}
	}
}
