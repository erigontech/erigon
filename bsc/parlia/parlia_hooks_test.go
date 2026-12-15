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

package parlia

import (
	"crypto/ecdsa"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/tracing"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/execution/vm/evmtypes"
)

const testCancunTime = 100

func newTestParlia() *Parlia {
	cfg := chain.AllProtocolChanges.Copy()
	cfg.ChainID = uint256.NewInt(97)
	cfg.CancunTime = new(uint64(testCancunTime))
	return New(cfg, log.New())
}

func TestIsSystemTransaction(t *testing.T) {
	t.Parallel()
	p := newTestParlia()
	validatorKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	otherKey, err := crypto.GenerateKey()
	require.NoError(t, err)
	header := &types.Header{Coinbase: crypto.PubkeyToAddress(validatorKey.PublicKey)}
	validatorContract := common.HexToAddress("0x0000000000000000000000000000000000001000")
	other := common.HexToAddress("0x0000000000000000000000000000000000009999")

	legacy := func(to *common.Address, gasPrice uint64) types.Transaction {
		if to == nil {
			return types.NewContractCreation(0, uint256.NewInt(0), 100_000, uint256.NewInt(gasPrice), nil)
		}
		return types.NewTransaction(0, *to, uint256.NewInt(0), 100_000, uint256.NewInt(gasPrice), nil)
	}
	dynamic := func(tipCap, feeCap uint64) types.Transaction {
		return &types.DynamicFeeTransaction{
			CommonTx: types.CommonTx{GasLimit: 100_000, To: &validatorContract},
			ChainID:  *p.chainConfig.ChainID,
			TipCap:   *uint256.NewInt(tipCap),
			FeeCap:   *uint256.NewInt(feeCap),
		}
	}
	tests := []struct {
		name string
		tx   types.Transaction
		key  *ecdsa.PrivateKey
		want bool
	}{
		{"zero-price call to a system contract from the validator", legacy(&validatorContract, 0), validatorKey, true},
		{"call to a non-system contract", legacy(&other, 0), validatorKey, false},
		{"contract creation", legacy(nil, 0), validatorKey, false},
		{"non-zero gas price", legacy(&validatorContract, 1), validatorKey, false},
		{"sender is not the validator", legacy(&validatorContract, 0), otherKey, false},
		{"dynamic fee with zero tip cap", dynamic(0, 5), validatorKey, true},
		{"dynamic fee with zero fee cap", dynamic(5, 0), validatorKey, true},
		{"dynamic fee with non-zero caps", dynamic(1, 5), validatorKey, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			signed, err := types.SignTx(tt.tx, *p.signer, tt.key)
			require.NoError(t, err)

			got, err := p.IsSystemTransaction(signed, header)

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestIsSystemTransaction_UnsignedSystemCallIsAnError(t *testing.T) {
	t.Parallel()
	p := newTestParlia()
	to := common.HexToAddress("0x0000000000000000000000000000000000001000")
	tx := types.NewTransaction(0, to, uint256.NewInt(0), 100_000, uint256.NewInt(0), nil)

	_, err := p.IsSystemTransaction(tx, &types.Header{})

	require.Error(t, err)
}

func TestApplySystemTx(t *testing.T) {
	t.Parallel()
	p := newTestParlia()
	validator := common.HexToAddress("0x00000000000000000000000000000000000000aa")
	to := common.HexToAddress("0x0000000000000000000000000000000000001000")
	header := &types.Header{Coinbase: validator}
	for _, reward := range []uint64{0, 7} {
		ts := state.New(state.NewNoopReader())
		require.NoError(t, ts.AddBalance(params.SystemAddress, *uint256.NewInt(10), tracing.BalanceChangeUnspecified))
		tx := types.NewTransaction(0, to, uint256.NewInt(reward), 100_000, uint256.NewInt(0), nil)

		require.NoError(t, p.ApplySystemTx(tx, ts, header))

		system, err := ts.GetBalance(params.SystemAddress)
		require.NoError(t, err)
		coinbase, err := ts.GetBalance(accounts.InternAddress(validator))
		require.NoError(t, err)
		require.Equal(t, 10-reward, system.Uint64(), "reward %d", reward)
		require.Equal(t, reward, coinbase.Uint64(), "reward %d", reward)
	}
}

func TestFeePolicy(t *testing.T) {
	t.Parallel()
	p := newTestParlia()

	require.Equal(t, evmtypes.FeePolicy{TipRecipient: params.SystemAddress},
		p.FeePolicy(&types.Header{Time: testCancunTime - 1}))
	require.Equal(t, evmtypes.FeePolicy{TipRecipient: params.SystemAddress, BlobFeeRecipient: params.SystemAddress},
		p.FeePolicy(&types.Header{Time: testCancunTime}))
}
