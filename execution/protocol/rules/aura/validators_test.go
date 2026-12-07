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

package aura

import (
	"github.com/holiman/uint256"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/types"
)

func TestSignalEpochEndDoesNotWriteReceiptsThatHaveABloom(t *testing.T) {
	contract := common.Address{0xaa}
	s := NewValidatorSafeContract(contract, nil)
	header := &types.Header{Number: *uint256.NewInt(5), ParentHash: common.Hash{0x01}}
	data, err := s.abi.Events["InitiateChange"].Inputs.NonIndexed().Pack([]common.Address{{0x02}})
	require.NoError(t, err)
	change := &types.Receipt{Logs: []*types.Log{{Address: contract, Topics: []common.Hash{EVENT_NAME_HASH, header.ParentHash}, Data: data}}}
	published := types.Bloom{0xff}
	change.Bloom = published

	_, err = s.signalEpochEnd(false, header, types.Receipts{{}, change})
	require.NoError(t, err)
	require.Equal(t, published, change.Bloom, "a receipt with a bloom is read-only")
}
