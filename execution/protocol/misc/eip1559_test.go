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
	initial := uint256.NewInt(params.InitialBaseFee)
	large := uint256.MustFromHex("0x1000000000000000000000000000000000000000000000000000000000007") // 2^240 + 7
	tests := []struct {
		parentBaseFee   *uint256.Int
		parentGasLimit  uint64
		parentGasUsed   uint64
		expectedBaseFee *uint256.Int
	}{
		{initial, 20000000, 10000000, initial},                    // usage == target
		{initial, 20000000, 9000000, uint256.NewInt(987500000)},   // usage below target
		{initial, 20000000, 11000000, uint256.NewInt(1012500000)}, // usage above target

		{large, 30000000, 0, uint256.MustFromHex("0xe00000000000000000000000000000000000000000000000000000000007")},         // usage below target
		{large, 30000000, 21000, uint256.MustFromHex("0xe00b780346dc5d63886594af4f0d844d013a92a305532617c1bda5119ce7")},     // dividing by the denominator before the scaling gives one wei more
		{large, 30000000, 30000000, uint256.MustFromHex("0x1200000000000000000000000000000000000000000000000000000000007")}, // usage above target
	}
	for i, test := range tests {
		parent := &types.Header{
			Number:   *common.Num32,
			GasLimit: test.parentGasLimit,
			GasUsed:  test.parentGasUsed,
			BaseFee:  test.parentBaseFee.Clone(),
		}
		if have := CalcBaseFee(config(), parent); have.Cmp(test.expectedBaseFee) != 0 {
			t.Errorf("test %d: have %s want %s", i, have.Hex(), test.expectedBaseFee.Hex())
		}
	}
}

// TestCalcBaseFeeDenominator checks a configured denominator against the
// eez-rollupX 2/50 vectors.
func TestCalcBaseFeeDenominator(t *testing.T) {
	cfg := config()
	denominator := uint64(50)
	cfg.BaseFeeChangeDenominator = &denominator
	const gasLimit = 30_000_000
	tests := []struct {
		parentBaseFee   uint64
		parentGasUsed   uint64
		expectedBaseFee uint64
	}{
		{params.InitialBaseFee, 0, 980_000_000},
		{params.InitialBaseFee, gasLimit / 2, params.InitialBaseFee},
		{params.InitialBaseFee, gasLimit, 1_020_000_000},
		{49, 0, 49},
		{1, gasLimit, 2},
	}
	for i, test := range tests {
		parent := &types.Header{
			Number:   *common.Num32,
			GasLimit: gasLimit,
			GasUsed:  test.parentGasUsed,
			BaseFee:  uint256.NewInt(test.parentBaseFee),
		}
		if have, want := CalcBaseFee(cfg, parent), uint256.NewInt(test.expectedBaseFee); have.Cmp(want) != 0 {
			t.Errorf("test %d: have %d want %d", i, have, want)
		}
	}
	parent := &types.Header{Number: *common.Num32, GasLimit: gasLimit, BaseFee: uint256.NewInt(params.InitialBaseFee)}
	if have := CalcBaseFee(config(), parent); have.Uint64() != 875_000_000 {
		t.Errorf("default denominator: have %d want 875000000", have)
	}
}
