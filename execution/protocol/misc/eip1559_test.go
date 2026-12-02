// Copyright 2021 The go-ethereum Authors
// (original work)
// Copyright 2024 The Erigon Authors
// (modifications)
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

package misc

import (
	"testing"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/types"
)

func config() *chain.Config {
	config := chain.AllProtocolChanges.Copy()
	config.LondonBlock = common.NewUint64(5)
	return config
}

// TestBlockGasLimits tests the gasLimit checks for blocks both across
// the EIP-1559 boundary and post-1559 blocks
func TestBlockGasLimits(t *testing.T) {
	initial := uint256.NewInt(params.InitialBaseFee)

	for i, tc := range []struct {
		pGasLimit uint64
		pNum      uint64
		gasLimit  uint64
		ok        bool
	}{
		// Transitions from non-london to london
		{10000000, 4, 20000000, true},  // No change
		{10000000, 4, 20019530, true},  // Upper limit
		{10000000, 4, 20019531, false}, // Upper +1
		{10000000, 4, 19980470, true},  // Lower limit
		{10000000, 4, 19980469, false}, // Lower limit -1
		// London to London
		{20000000, 5, 20000000, true},
		{20000000, 5, 20019530, true},  // Upper limit
		{20000000, 5, 20019531, false}, // Upper limit +1
		{20000000, 5, 19980470, true},  // Lower limit
		{20000000, 5, 19980469, false}, // Lower limit -1
		{40000000, 5, 40039061, true},  // Upper limit
		{40000000, 5, 40039062, false}, // Upper limit +1
		{40000000, 5, 39960939, true},  // lower limit
		{40000000, 5, 39960938, false}, // Lower limit -1
	} {
		parent := &types.Header{
			GasUsed:  tc.pGasLimit / 2,
			GasLimit: tc.pGasLimit,
			BaseFee:  initial,
			Number:   *uint256.NewInt(tc.pNum),
		}
		header := &types.Header{
			GasUsed:  tc.gasLimit / 2,
			GasLimit: tc.gasLimit,
			BaseFee:  initial,
			Number:   *uint256.NewInt(tc.pNum + 1),
		}
		cfg := config()
		err := VerifyEip1559Header(cfg, parent, header)
		if err == nil {
			err = VerifyParentGasLimit(cfg, parent, header)
		}
		if tc.ok && err != nil {
			t.Errorf("test %d: Expected valid header: %s", i, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("test %d: Expected invalid header", i)
		}
	}
}

// TestCalcBaseFee assumes all blocks are 1559-blocks
func TestCalcBaseFee(t *testing.T) {
	tests := []struct {
		parentBaseFee   uint64
		parentGasLimit  uint64
		parentGasUsed   uint64
		expectedBaseFee uint64
	}{
		{params.InitialBaseFee, 20000000, 10000000, params.InitialBaseFee}, // usage == target
		{params.InitialBaseFee, 20000000, 9000000, 987500000},              // usage below target
		{params.InitialBaseFee, 20000000, 11000000, 1012500000},            // usage above target
	}
	for i, test := range tests {
		parent := &types.Header{
			Number:   *common.Num32,
			GasLimit: test.parentGasLimit,
			GasUsed:  test.parentGasUsed,
			BaseFee:  uint256.NewInt(test.parentBaseFee),
		}
		if have, want := CalcBaseFee(config(), parent), uint256.NewInt(test.expectedBaseFee); have.Cmp(want) != 0 {
			t.Errorf("test %d: have %d  want %d, ", i, have, want)
		}
	}
}

func TestCalcBaseFeeLargeParentBaseFee(t *testing.T) {
	parentBaseFee := uint256.MustFromHex("0x1000000000000000000000000000000000000000000000000000000000007") // 2^240 + 7
	tests := []struct {
		name            string
		parentGasUsed   uint64
		expectedBaseFee string
	}{
		{"usage below target", 0, "0xe00000000000000000000000000000000000000000000000000000000007"},
		{"usage above target", 30_000_000, "0x1200000000000000000000000000000000000000000000000000000000007"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			parent := &types.Header{
				Number:   *common.Num32,
				GasLimit: 30_000_000,
				GasUsed:  test.parentGasUsed,
				BaseFee:  parentBaseFee.Clone(),
			}
			have := CalcBaseFee(config(), parent)
			if want := uint256.MustFromHex(test.expectedBaseFee); have.Cmp(want) != 0 {
				t.Errorf("have %s want %s", have.Hex(), want.Hex())
			}
		})
	}
}
