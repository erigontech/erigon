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

package statechange_test

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

const pqBalance = 32_000_000_000

func pqKey(i int) (key common.Bytes48) {
	binary.LittleEndian.PutUint64(key[8:], uint64(i)+1)
	return key
}

func pqEpochTestState(tb testing.TB, validatorCount int) *state.CachingBeaconState {
	tb.Helper()
	cfg := clparams.MainnetBeaconConfig
	s := state.New(&cfg)
	s.SetVersion(clparams.IzarVersion)
	for i := range validatorCount {
		v := solid.NewValidatorPQ()
		v.SetPublicKey(pqKey(i))
		v.SetActivationEpoch(0)
		v.SetExitEpoch(cfg.FarFutureEpoch)
		v.SetWithdrawableEpoch(cfg.FarFutureEpoch)
		v.SetEffectiveBalance(pqBalance)
		require.NoError(tb, s.AddValidator(v, pqBalance))
		s.AddCurrentEpochParticipationFlags(0)
		s.AddPreviousEpochParticipationFlags(0)
		s.AddInactivityScore(0)
	}
	require.NoError(tb, s.SetSlot(4*cfg.SlotsPerEpoch-1))
	return s
}

func requireRootMatchesReencoded(t *testing.T, s *state.CachingBeaconState) {
	t.Helper()
	root, err := s.HashSSZ()
	require.NoError(t, err)
	enc, err := s.EncodeSSZ(nil)
	require.NoError(t, err)
	decoded := state.New(s.BeaconConfig())
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.IzarVersion)))
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, decodedRoot, root)
}

func TestProcessPendingDepositsPQ(t *testing.T) {
	s := pqEpochTestState(t, 64)
	cfg := s.BeaconConfig()
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	epoch := state.Epoch(s)

	newKey := pqKey(1000)
	var newSignature common.Bytes96
	newSignature[0], newSignature[39], newSignature[40] = 0x5a, 0x5b, 0xff
	newCredentials := common.Hash{0x02, 64}
	newCredentials[31] = 0xab
	legacyKey := common.Bytes48{0x80, 0x01, 0x02}
	legacyCredentials := common.Hash{0x01, 12: 0xee}
	churn := state.GetActivationChurnLimit(s)
	require.GreaterOrEqual(t, churn, uint64(1_000_000_000+3*pqBalance))

	for _, d := range []*solid.PendingDeposit{
		{PubKey: pqKey(3), Amount: 1_000_000_000},
		{PubKey: newKey, WithdrawalCredentials: newCredentials, Amount: pqBalance, Signature: newSignature},
		{PubKey: legacyKey, WithdrawalCredentials: legacyCredentials, Amount: pqBalance, Signature: common.Bytes96{0xee}},
		// BLS withdrawal credentials create no validator.
		{PubKey: pqKey(2000), Amount: pqBalance},
		// A legacy deposit consumes churn.
		{PubKey: common.Bytes48{0x80, 0x09}, WithdrawalCredentials: legacyCredentials, Amount: churn},
	} {
		s.AppendPendingDeposit(d)
	}

	require.NoError(t, statechange.ProcessPendingDeposits(s))
	require.Equal(t, 1, s.GetPendingDeposits().Len())
	require.Equal(t, common.Bytes48{0x80, 0x09}, s.GetPendingDeposits().Get(0).PubKey)
	require.Equal(t, 66, s.ValidatorLength())
	require.Equal(t, churn-1_000_000_000-3*pqBalance, s.GetDepositBalanceToConsume())

	balance, err := s.ValidatorBalance(3)
	require.NoError(t, err)
	require.Equal(t, uint64(pqBalance+1_000_000_000), balance)

	created := s.ValidatorSet().Get(64)
	require.Len(t, created.Clone(), solid.ValidatorSizePQ)
	require.Equal(t, newKey, common.Bytes48(created.PublicKey()))
	require.Equal(t, common.Bytes40(newSignature[:40]), created.VrfRoot())
	require.Equal(t, common.BytesToAddress(newCredentials[12:]), created.ExecutionAddress())
	require.Equal(t, uint64(64_000_000_000), created.MaxEffectiveBalance())
	require.Equal(t, cfg.FarFutureEpoch, created.ExitEpoch())
	require.Equal(t, uint64(pqBalance), created.EffectiveBalance())

	// Vectors are computed by a Python reference of the Izar spec.
	legacy := s.ValidatorSet().Get(65)
	require.Equal(t, common.Bytes40(hexutil.MustDecode("0x5475af0a7e770e2e37f501461a33a1e317e81b8173b790d54615453727a9ed8b0000000000000000")), legacy.XMSSPublicKey())
	require.Equal(t, common.Bytes40(hexutil.MustDecode("0xcec9d5d9cd1a1e2ea0ae5a9f65bc66a4fe2dae1ae25fea38618f779bd3e26bcc0000000000000000")), legacy.VrfRoot())
	require.Equal(t, epoch, legacy.ExitEpoch())
	require.Equal(t, epoch+cfg.MinValidatorWithdrawabilityDelay, legacy.WithdrawableEpoch())
	requireRootMatchesReencoded(t, s)
}

func requirePendingDeposits(t *testing.T, s *state.CachingBeaconState, carry uint64, want ...*solid.PendingDeposit) {
	t.Helper()
	require.Equal(t, carry, s.GetDepositBalanceToConsume())
	pending := s.GetPendingDeposits()
	require.Equal(t, len(want), pending.Len())
	for i, deposit := range want {
		require.Equal(t, deposit, pending.Get(i))
	}
}

func requireValidatorBalance(t *testing.T, s *state.CachingBeaconState, index int, want uint64) {
	t.Helper()
	got, err := s.ValidatorBalance(index)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestProcessPendingDepositsPQChurn(t *testing.T) {
	for _, test := range []struct {
		name          string
		first, second common.Bytes48
	}{
		{"legacy", common.Bytes48{0x80}, common.Bytes48{0x81}},
		{"prefixed", pqKey(1), pqKey(2)},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := pqEpochTestState(t, 1)
			limit := state.GetActivationChurnLimit(s)
			over := &solid.PendingDeposit{PubKey: test.second, WithdrawalCredentials: common.Hash{0x01}, Amount: limit + 1}
			tail := &solid.PendingDeposit{PubKey: pqKey(0), Amount: 1}
			s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: test.first, WithdrawalCredentials: common.Hash{0x01}, Amount: limit})
			s.AppendPendingDeposit(over)
			s.AppendPendingDeposit(tail)

			require.NoError(t, statechange.ProcessPendingDeposits(s))
			require.Equal(t, 2, s.ValidatorLength())
			requirePendingDeposits(t, s, 0, over, tail)

			require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
			require.NoError(t, statechange.ProcessPendingDeposits(s))
			requirePendingDeposits(t, s, limit, over, tail)

			require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
			require.NoError(t, statechange.ProcessPendingDeposits(s))
			requirePendingDeposits(t, s, 0)
			requireValidatorBalance(t, s, 2, over.Amount)
		})
	}
}

func TestProcessPendingDepositsPQMixedChurn(t *testing.T) {
	s := pqEpochTestState(t, 1)
	limit := state.GetActivationChurnLimit(s)
	prefixed := &solid.PendingDeposit{PubKey: pqKey(1), WithdrawalCredentials: common.Hash{0x01}, Amount: limit - 1}
	legacy := &solid.PendingDeposit{PubKey: common.Bytes48{0x80}, WithdrawalCredentials: common.Hash{0x01}, Amount: 2}
	topUp := &solid.PendingDeposit{PubKey: pqKey(0), Amount: limit - 1}
	s.AppendPendingDeposit(prefixed)
	s.AppendPendingDeposit(legacy)
	s.AppendPendingDeposit(topUp)

	require.NoError(t, statechange.ProcessPendingDeposits(s))
	require.Equal(t, 2, s.ValidatorLength())
	requirePendingDeposits(t, s, 1, legacy, topUp)
	requireValidatorBalance(t, s, 1, prefixed.Amount)

	require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	requirePendingDeposits(t, s, 0)
	requireValidatorBalance(t, s, 2, legacy.Amount)
	requireValidatorBalance(t, s, 0, pqBalance+topUp.Amount)
}

func TestProcessPendingDepositsChurnOverflow(t *testing.T) {
	for version := clparams.ElectraVersion; version <= clparams.IzarVersion; version++ {
		cfg := clparams.MainnetBeaconConfig
		t.Run(version.String()+"/amount", func(t *testing.T) {
			s := state.New(&cfg)
			s.SetVersion(version)
			s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: common.Bytes48{0x80}, WithdrawalCredentials: common.Hash{0x01}, Amount: cfg.MinDepositAmount})
			s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: pqKey(1), WithdrawalCredentials: common.Hash{0x01}, Amount: math.MaxUint64})

			err := statechange.ProcessPendingDeposits(s)
			require.ErrorContains(t, err, "overflow", "validators %d, pending %d", s.ValidatorLength(), s.GetPendingDeposits().Len())
		})
		t.Run(version.String()+"/carry", func(t *testing.T) {
			s := state.New(&cfg)
			s.SetVersion(version)
			deposit := &solid.PendingDeposit{PubKey: pqKey(1), WithdrawalCredentials: common.Hash{0x01}, Amount: math.MaxUint64}
			s.AppendPendingDeposit(deposit)
			require.NoError(t, statechange.ProcessPendingDeposits(s))
			limit := cfg.MinPerEpochChurnLimitElectra
			requirePendingDeposits(t, s, limit, deposit)

			s.SetDepositBalanceToConsume(math.MaxUint64 - limit + 1)
			require.ErrorContains(t, statechange.ProcessPendingDeposits(s), "overflow")
		})
	}
}

func TestProcessPendingDepositsPQRejectsNewBLSCredentials(t *testing.T) {
	for name, key := range map[string]common.Bytes48{"legacy": {0x80}, "prefixed": pqKey(1)} {
		t.Run(name, func(t *testing.T) {
			s := pqEpochTestState(t, 1)
			limit := state.GetActivationChurnLimit(s)
			s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: key, WithdrawalCredentials: common.Hash{0, 1}, Amount: limit - 1})
			topUp := &solid.PendingDeposit{PubKey: pqKey(0), Amount: 2}
			s.AppendPendingDeposit(topUp)

			require.NoError(t, statechange.ProcessPendingDeposits(s))
			require.Equal(t, 1, s.ValidatorLength())
			requirePendingDeposits(t, s, 1, topUp)
		})
	}
}

func TestProcessPendingDepositsPQPostponesExitingValidators(t *testing.T) {
	s := pqEpochTestState(t, 1)
	cfg := s.BeaconConfig()
	legacy := common.Bytes48{0x80}
	s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: legacy, WithdrawalCredentials: common.Hash{0x01}, Amount: pqBalance})
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	withdrawable := s.ValidatorSet().Get(1).WithdrawableEpoch()
	require.NoError(t, s.SetExitEpochForValidatorAtIndex(0, state.Epoch(s)))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(0, withdrawable))
	require.NoError(t, s.SetSlot(withdrawable*cfg.SlotsPerEpoch-1))

	limit := state.GetActivationChurnLimit(s)
	first := &solid.PendingDeposit{PubKey: legacy, WithdrawalCredentials: common.Hash{0x01}, Amount: limit + 1}
	second := &solid.PendingDeposit{PubKey: pqKey(0), Amount: limit + 2}
	unfinalized := &solid.PendingDeposit{PubKey: pqKey(2), Slot: cfg.SlotsPerEpoch + 1, WithdrawalCredentials: common.Hash{0x02}, Amount: limit}
	tail := &solid.PendingDeposit{PubKey: pqKey(0), Amount: 1}
	for _, d := range []*solid.PendingDeposit{first, second, unfinalized, tail} {
		s.AppendPendingDeposit(d)
	}
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	s.SetDepositBalanceToConsume(5)
	_, err := s.HashSSZ()
	require.NoError(t, err)
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	requirePendingDeposits(t, s, 0, unfinalized, tail, first, second)
	requireRootMatchesReencoded(t, s)

	require.NoError(t, s.SetSlot(s.Slot()+cfg.SlotsPerEpoch))
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	requirePendingDeposits(t, s, 0)
	requireValidatorBalance(t, s, 1, pqBalance+first.Amount)
	requireValidatorBalance(t, s, 0, pqBalance+tail.Amount+second.Amount)
}

func TestProcessPendingDepositsPQCountLimit(t *testing.T) {
	s := pqEpochTestState(t, 1)
	maxDeposits := s.BeaconConfig().MaxPendingDepositsPerEpoch
	for range maxDeposits {
		s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: pqKey(0), Amount: 1})
	}
	last := &solid.PendingDeposit{PubKey: common.Bytes48{0x80}, WithdrawalCredentials: common.Hash{0x01}, Amount: pqBalance}
	s.AppendPendingDeposit(last)
	s.SetDepositBalanceToConsume(5)

	require.NoError(t, statechange.ProcessPendingDeposits(s))
	requirePendingDeposits(t, s, 0, last)
	requireValidatorBalance(t, s, 0, pqBalance+maxDeposits)
}

func TestQueueExcessActiveBalancePQ(t *testing.T) {
	s := pqEpochTestState(t, 1)
	cfg := s.BeaconConfig()
	require.NoError(t, s.SetValidatorBalance(0, cfg.MinActivationBalance+5))

	require.NoError(t, state.QueueExcessActiveBalance(s, 0, s.ValidatorSet().Get(0)))

	require.Equal(t, 1, s.GetPendingDeposits().Len())
	deposit := s.GetPendingDeposits().Get(0)
	require.Equal(t, pqKey(0), deposit.PubKey)
	require.Equal(t, uint64(5), deposit.Amount)
	require.Equal(t, common.Bytes96{}, deposit.Signature)
}

func TestProcessEpochPQKeepsSyncCommittees(t *testing.T) {
	useFreshValidatorCaches(t)
	s := pqEpochTestState(t, 64)
	cfg := s.BeaconConfig()
	require.NoError(t, s.SetSlot(cfg.EpochsPerSyncCommitteePeriod*cfg.SlotsPerEpoch-1))
	require.NoError(t, state.InitializeAttestingSets(s))
	before := *s.NextSyncCommittee()

	require.NoError(t, statechange.ProcessEpoch(s))

	require.Equal(t, before, *s.NextSyncCommittee())
}

func TestProcessSlashingsIzarUsesAttestingSetBalance(t *testing.T) {
	s := pqEpochTestState(t, 4)
	cfg := s.BeaconConfig()
	epoch := cfg.EpochsPerSlashingsVector / 2
	require.NoError(t, s.SetSlot(epoch*cfg.SlotsPerEpoch))
	require.NoError(t, s.SetValidatorSlashed(0, true))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(0, epoch+cfg.EpochsPerSlashingsVector/2))
	require.NoError(t, s.SetSlashingSegmentAt(0, 10_000_000_000))

	// Attesting set contains only validators 0 and 1 (64 ETH), while total active stake is 128 ETH.
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 0),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), 1),
		1,
	))
	s.SetAttestingSets(sets)

	require.NoError(t, statechange.ProcessSlashings(s))

	// total_balance = 64e9, adjusted = min(3 * 10e9, 64e9) = 30e9, penalty = (30e9 / 64) * 32 = 15e9.
	requireValidatorBalance(t, s, 0, pqBalance-15_000_000_000)
}

func TestProcessEpochIzarUsesAttestingSetForExitedValidatorParticipation(t *testing.T) {
	useFreshValidatorCaches(t)
	s := pqEpochTestState(t, 64)
	cfg := s.BeaconConfig()
	prevEpoch := state.PreviousEpoch(s)
	allFlags := cltypes.ParticipationFlags(0)
	for flagIndex := range cfg.ParticipationWeightsForVersion(clparams.IzarVersion) {
		allFlags = allFlags.Add(flagIndex)
	}

	// Validator 0 exited at prevEpoch but is still in the attesting set for prevEpoch.
	require.NoError(t, s.SetExitEpochForValidatorAtIndex(0, prevEpoch))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(0, prevEpoch+cfg.MinValidatorWithdrawabilityDelay))
	s.SetEpochParticipationForValidatorIndex(false, 0, allFlags)
	require.NoError(t, s.SetValidatorInactivityScore(0, 20))

	// Validator 1 is active but outside the attesting set for prevEpoch.
	s.SetEpochParticipationForValidatorIndex(false, 1, allFlags)
	// Validator 2 is slashed and inside the attesting set for prevEpoch.
	require.NoError(t, s.SetValidatorSlashed(2, true))
	require.NoError(t, s.SetWithdrawableEpochForValidatorAtIndex(2, prevEpoch+cfg.EpochsPerSlashingsVector/2))
	s.SetEpochParticipationForValidatorIndex(false, 2, allFlags)

	core := make([]uint64, 0, 63)
	for i := range 64 {
		if i != 1 {
			core = append(core, uint64(i))
		}
	}
	epoch := state.Epoch(s)
	sets := solid.NewAttestingSets(int(cfg.AttestingSetEpochs), int(cfg.AttestingSetLimit))
	sets.Set(int(prevEpoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		prevEpoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), core...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	sets.Set(int(epoch%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), core[1:]...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	sets.Set(int((epoch+1)%cfg.AttestingSetEpochs), solid.NewAttestingSet(
		epoch+1,
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit), core[1:]...),
		solid.NewAttestingSetIndices(int(cfg.AttestingSetLimit)),
		0,
	))
	s.SetAttestingSets(sets)

	require.NoError(t, statechange.ProcessEpoch(s))

	// Validator 0 attested timely target while unslashed and in the attesting set: 20 - 1 - 16 = 3.
	score0, err := s.ValidatorInactivityScore(0)
	require.NoError(t, err)
	require.Equal(t, uint64(3), score0)
	// Validator 0 is the only unslashed participating validator, so it earns positive net rewards.
	bal0, err := s.ValidatorBalance(0)
	require.NoError(t, err)
	require.Greater(t, bal0, uint64(pqBalance))
	// Validator 1 is outside the attesting set and earns nothing.
	requireValidatorBalance(t, s, 1, pqBalance)
}
