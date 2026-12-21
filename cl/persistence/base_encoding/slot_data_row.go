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

package base_encoding

import (
	"encoding/binary"
	"fmt"
)

// A SlotData row is a version byte, an 8-byte payload length and the SSZ payload, which starts with
// Eth1Data (72 bytes), Fork (16 bytes), Eth1DepositIndex (8 bytes) and ValidatorLength (8 bytes).
const slotDataValidatorLengthOffset = 9 + 72 + 16 + 8

// SlotDataValidatorLength returns the validator count of a serialized SlotData row.
func SlotDataValidatorLength(word []byte) (uint64, error) {
	if len(word) < slotDataValidatorLengthOffset+8 {
		return 0, fmt.Errorf("SlotData row is too short: %d bytes", len(word))
	}
	return binary.LittleEndian.Uint64(word[slotDataValidatorLengthOffset:]), nil
}
