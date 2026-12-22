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

package state

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/common"
)

func izarTestState(t *testing.T) *CachingBeaconState {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	cfg.IzarForkEpoch = 0
	s := New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	return s
}

func izarCredentials(increments uint16, address common.Address) (wc common.Hash) {
	wc[0] = 0x02
	binary.LittleEndian.PutUint16(wc[1:3], increments)
	copy(wc[12:], address[:])
	return wc
}

func TestGetValidatorFromDepositIzar(t *testing.T) {
	s := izarTestState(t)
	cfg := s.BeaconConfig()
	address := common.Address{0xaa, 0xbb}
	var pubkey [48]byte
	pubkey[8], pubkey[47] = 0x11, 0x22
	vrfRoot := common.Bytes40{0x33}

	for _, tc := range []struct {
		name       string
		increments uint16
		amount     uint64
		wantMaxEB  uint64
		wantEB     uint64
	}{
		{"no threshold", 0, 40_500_000_000, cfg.MaxEffectiveBalanceIzar, 40_000_000_000},
		{"below min activation balance", 31, 40_000_000_000, cfg.MaxEffectiveBalanceIzar, 40_000_000_000},
		{"min activation balance", 32, 40_000_000_000, 32_000_000_000, 32_000_000_000},
		{"in range", 100, 1_000_000_000_000, 100_000_000_000, 100_000_000_000},
		{"max", 8192, 9_000_000_000_000, cfg.MaxEffectiveBalanceIzar, cfg.MaxEffectiveBalanceIzar},
		{"above max", 8193, 9_000_000_000_000, cfg.MaxEffectiveBalanceIzar, cfg.MaxEffectiveBalanceIzar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := GetValidatorFromDeposit(s, pubkey, vrfRoot, izarCredentials(tc.increments, address), tc.amount)
			require.Len(t, v, solid.ValidatorSizePQ)
			require.Zero(t, v.Version())
			require.Equal(t, pubkey, v.PublicKey())
			require.Equal(t, vrfRoot, v.VrfRoot())
			require.Equal(t, address, v.ExecutionAddress())
			require.Equal(t, tc.wantMaxEB, v.MaxEffectiveBalance())
			require.Equal(t, tc.wantEB, v.EffectiveBalance())
			require.False(t, v.Slashed())
			require.Equal(t, cfg.FarFutureEpoch, v.ActivationEligibilityEpoch())
			require.Equal(t, cfg.FarFutureEpoch, v.ActivationEpoch())
			require.Equal(t, cfg.FarFutureEpoch, v.ExitEpoch())
			require.Equal(t, cfg.FarFutureEpoch, v.WithdrawableEpoch())
			require.Equal(t, tc.wantMaxEB, GetMaxEffectiveBalanceByVersion(v.View(), cfg, clparams.IzarVersion))
		})
	}
}

func izarValidator(address common.Address, maxEffectiveBalance, effectiveBalance, withdrawableEpoch uint64) solid.Validator {
	v := solid.NewValidatorPQ()
	v.SetExecutionAddress(address)
	v.SetMaxEffectiveBalance(maxEffectiveBalance)
	v.SetEffectiveBalance(effectiveBalance)
	v.SetExitEpoch(clparams.MainnetBeaconConfig.FarFutureEpoch)
	v.SetWithdrawableEpoch(withdrawableEpoch)
	return v
}

func TestValidatorsSweepWithdrawalsIzar(t *testing.T) {
	s := izarTestState(t)
	far := s.BeaconConfig().FarFutureEpoch
	address := common.Address{0xaa}

	validators := []struct {
		validator solid.Validator
		balance   uint64
	}{
		// fully withdrawable
		{izarValidator(address, 64_000_000_000, 64_000_000_000, 0), 70_000_000_000},
		// fully withdrawable, but no execution address
		{izarValidator(common.Address{}, 64_000_000_000, 64_000_000_000, 0), 70_000_000_000},
		// partially withdrawable above its own max effective balance
		{izarValidator(address, 64_000_000_000, 64_000_000_000, far), 70_000_000_000},
		// effective balance below its max effective balance
		{izarValidator(address, 64_000_000_000, 63_000_000_000, far), 70_000_000_000},
		// partially withdrawable, but no execution address
		{izarValidator(common.Address{}, 64_000_000_000, 64_000_000_000, far), 70_000_000_000},
	}
	for _, v := range validators {
		require.NoError(t, s.AddValidator(v.validator, v.balance))
	}

	withdrawals, _, processed, err := GetValidatorsSweepWithdrawals(s, 0, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(len(validators)), processed)
	require.Equal(t, []*cltypes.Withdrawal{
		{Index: 0, Validator: 0, Address: address, Amount: 70_000_000_000},
		{Index: 1, Validator: 2, Address: address, Amount: 6_000_000_000},
	}, withdrawals)
}

func TestPendingPartialWithdrawalsIzar(t *testing.T) {
	s := izarTestState(t)
	address := common.Address{0xcc}
	require.NoError(t, s.AddValidator(izarValidator(address, 64_000_000_000, 64_000_000_000, s.BeaconConfig().FarFutureEpoch), 70_000_000_000))
	s.AppendPendingPartialWithdrawal(&solid.PendingPartialWithdrawal{ValidatorIndex: 0, Amount: 1_000_000_000})

	withdrawals, _, processed, err := GetPendingPartialWithdrawals(s, 0, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), processed)
	require.Equal(t, []*cltypes.Withdrawal{{Index: 0, Validator: 0, Address: address, Amount: 1_000_000_000}}, withdrawals)
}
