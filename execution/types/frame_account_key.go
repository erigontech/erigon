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
	"slices"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/length"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types/accounts"
)

var (
	// FrameKeyedAccountCode marks a keyed account: frames that target it run the
	// default code, which authenticates it against the key in its storage.
	FrameKeyedAccountCode     = append(slices.Clone(params.ECDSADisabledDelegationPrefix), FrameDefaultAccount[:]...)
	FrameKeyedAccountCodeHash = crypto.Keccak256Hash(FrameKeyedAccountCode)

	frameKeySlot = uint256.MustFromHex("0x4cf110af0614b7abfdf5bfd60516d2af6541bc1d8bea938b4179b8d8c495c500")
)

const frameAccountKeyPrefix = length.Addr + 1

func FrameKeySlot(i int) accounts.StorageKey {
	slot := new(uint256.Int).AddUint64(frameKeySlot, uint64(i))
	return accounts.InternKey(slot.Bytes32())
}

func FrameAccountKeyWords(k int) int {
	return (frameAccountKeyPrefix + k + length.Hash - 1) / length.Hash
}

// EncodeFrameAccountKey lays out verifier || len(key) || key in 32-byte words,
// padding the last word with zero bytes.
func EncodeFrameAccountKey(verifier common.Address, key []byte) []uint256.Int {
	data := make([]byte, FrameAccountKeyWords(len(key))*length.Hash)
	copy(data, verifier[:])
	data[length.Addr] = byte(len(key))
	copy(data[frameAccountKeyPrefix:], key)
	words := make([]uint256.Int, len(data)/length.Hash)
	for i := range words {
		words[i].SetBytes32(data[i*length.Hash:])
	}
	return words
}

func DecodeFrameAccountKey(data []byte) (verifier common.Address, key []byte, ok bool) {
	k := int(data[length.Addr])
	if k < FrameClaimMinLen || k > FrameClaimMaxLen {
		return verifier, nil, false
	}
	return common.Address(data[:length.Addr]), data[frameAccountKeyPrefix:min(len(data), frameAccountKeyPrefix+k)], true
}
