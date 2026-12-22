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
	"crypto/sha3"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2/statechange"
	"github.com/erigontech/erigon/common"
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
	s.SetVersion(clparams.PQVersion)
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
	require.NoError(t, decoded.DecodeSSZ(enc, int(clparams.PQVersion)))
	decodedRoot, err := decoded.HashSSZ()
	require.NoError(t, err)
	require.Equal(t, decodedRoot, root)
}

func TestProcessAggregationCommitteeWindowPQ(t *testing.T) {
	useFreshValidatorCaches(t)
	s := pqEpochTestState(t, 4*32*128)
	cfg := s.BeaconConfig()
	_, err := s.HashSSZ()
	require.NoError(t, err)

	window := s.GetAggregationCommitteeWindow()
	for i := range window.Length() {
		window.Set(i, &solid.AggregationCommittees{Committees: [][]uint64{{uint64(i)}}})
	}
	s.SetAggregationCommitteeWindow(window)
	before := make([]*solid.AggregationCommittees, window.Length())
	for i := range before {
		before[i] = window.Get(i).Copy()
	}

	require.NoError(t, statechange.ProcessAggregationCommitteeWindow(s))

	after := s.GetAggregationCommitteeWindow()
	slotsPerEpoch := int(cfg.SlotsPerEpoch)
	shifted := after.Length() - slotsPerEpoch
	for i := range shifted {
		require.Equal(t, before[i+slotsPerEpoch], after.Get(i), "entry %d", i)
	}
	fillEpoch := state.Epoch(s) + cfg.MinSeedLookahead + 1
	committeeCount := s.CommitteeCount(fillEpoch)
	require.Equal(t, uint64(4), committeeCount)
	for i := range slotsPerEpoch {
		slot := fillEpoch*cfg.SlotsPerEpoch + uint64(i)
		committees := after.Get(shifted + i).Committees
		require.Len(t, committees, int(committeeCount))
		for index, aggregators := range committees {
			members, err := s.GetBeaconCommitee(slot, uint64(index))
			require.NoError(t, err)
			require.Len(t, aggregators, clparams.AggregatorsPerCommittee)
			sorted := slices.Clone(aggregators)
			slices.Sort(sorted)
			require.Len(t, slices.Compact(sorted), clparams.AggregatorsPerCommittee, "aggregators must be distinct")
			for _, aggregator := range aggregators {
				require.Contains(t, members, uint32(aggregator))
			}
		}
	}
	requireRootMatchesReencoded(t, s)
}

func TestRemoveExpiredPreregistrationsPQ(t *testing.T) {
	s := pqEpochTestState(t, 0)
	slotsPerEpoch := s.BeaconConfig().SlotsPerEpoch
	require.NoError(t, s.SetSlot(30*slotsPerEpoch))
	_, err := s.HashSSZ()
	require.NoError(t, err)
	// Expiry follows the epoch of the latest payload, not the state epoch.
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: 10*slotsPerEpoch + 5})

	validators := s.GetValidatorPreregistrations()
	builders := s.GetBuilderPreregistrations()
	for _, expiry := range []uint64{20, 10, 11, 5} {
		validators.Append(&solid.ValidatorPreregistration{PubKey: common.Bytes40{byte(expiry)}, ExpiryEpoch: expiry})
		builders.Append(&solid.BuilderPreregistration{PubKey: common.Bytes40{byte(expiry)}, ExpiryEpoch: expiry})
	}
	s.SetValidatorPreregistrations(validators)
	s.SetBuilderPreregistrations(builders)

	state.RemoveExpiredPreregistrations(s)

	var validatorExpiries, builderExpiries []uint64
	for i := range s.GetValidatorPreregistrations().Len() {
		validatorExpiries = append(validatorExpiries, s.GetValidatorPreregistrations().Get(i).ExpiryEpoch)
	}
	for i := range s.GetBuilderPreregistrations().Len() {
		builderExpiries = append(builderExpiries, s.GetBuilderPreregistrations().Get(i).ExpiryEpoch)
	}
	require.Equal(t, []uint64{20, 11}, validatorExpiries)
	require.Equal(t, []uint64{20, 11}, builderExpiries)
	requireRootMatchesReencoded(t, s)
}

func TestProcessPendingDepositsPQ(t *testing.T) {
	s := pqEpochTestState(t, 64)
	cfg := s.BeaconConfig()
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 1})
	epoch := state.Epoch(s)

	newKey := pqKey(1000)
	var newSignature common.Bytes96
	newSignature[0], newSignature[39], newSignature[40] = 0x5a, 0x5b, 0xff
	legacyKey := common.Bytes48{0x80, 0x01}

	for _, d := range []*solid.PendingDeposit{
		{PubKey: pqKey(3), Amount: 1_000_000_000},
		{PubKey: newKey, WithdrawalCredentials: common.Hash{0x02}, Amount: pqBalance, Signature: newSignature},
		{PubKey: legacyKey, WithdrawalCredentials: common.Hash{0x01}, Amount: pqBalance, Signature: common.Bytes96{0xee}},
	} {
		s.AppendPendingDeposit(d)
	}

	require.NoError(t, statechange.ProcessPendingDeposits(s))
	require.Zero(t, s.GetPendingDeposits().Len())
	require.Equal(t, 66, s.ValidatorLength())

	balance, err := s.ValidatorBalance(3)
	require.NoError(t, err)
	require.Equal(t, uint64(pqBalance+1_000_000_000), balance)

	created := s.ValidatorSet().Get(64)
	require.Len(t, created.Clone(), solid.ValidatorSizePQ)
	require.Equal(t, newKey, common.Bytes48(created.PublicKey()))
	require.Equal(t, common.Bytes40(newSignature[:40]), created.VrfRoot())
	require.Equal(t, cfg.FarFutureEpoch, created.ExitEpoch())
	require.Equal(t, uint64(pqBalance), created.EffectiveBalance())

	legacy := s.ValidatorSet().Get(65)
	require.Equal(t, common.Bytes40(sha3.SumSHAKE256(append(legacyKey[:], 0x00), 40)), legacy.XMSSPublicKey())
	require.Equal(t, common.Bytes40(sha3.SumSHAKE256(append(legacyKey[:], 0x01), 40)), legacy.VrfRoot())
	require.Equal(t, epoch, legacy.ExitEpoch())
	require.Equal(t, epoch+cfg.MinValidatorWithdrawabilityDelay, legacy.WithdrawableEpoch())
	require.Zero(t, s.EarliestExitEpoch())
	require.Zero(t, s.ExitBalanceToConsume())

	require.Zero(t, s.GetDepositBalanceToConsume())
	requireRootMatchesReencoded(t, s)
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
			require.Equal(t, 2, s.GetPendingDeposits().Len())
			require.Equal(t, over, s.GetPendingDeposits().Get(0))
			require.Equal(t, tail, s.GetPendingDeposits().Get(1))
			require.Zero(t, s.GetDepositBalanceToConsume())

			require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
			require.NoError(t, statechange.ProcessPendingDeposits(s))
			require.Equal(t, 2, s.GetPendingDeposits().Len())
			require.Equal(t, limit, s.GetDepositBalanceToConsume())

			require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
			require.NoError(t, statechange.ProcessPendingDeposits(s))
			require.Zero(t, s.GetPendingDeposits().Len())
			require.Zero(t, s.GetDepositBalanceToConsume())
			balance, err := s.ValidatorBalance(2)
			require.NoError(t, err)
			require.Equal(t, over.Amount, balance)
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
	require.Equal(t, 2, s.GetPendingDeposits().Len())
	require.Equal(t, legacy, s.GetPendingDeposits().Get(0))
	require.Equal(t, topUp, s.GetPendingDeposits().Get(1))
	require.Equal(t, uint64(1), s.GetDepositBalanceToConsume())
	balance, err := s.ValidatorBalance(1)
	require.NoError(t, err)
	require.Equal(t, prefixed.Amount, balance)

	require.NoError(t, s.SetSlot(s.Slot()+s.BeaconConfig().SlotsPerEpoch))
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	require.Zero(t, s.GetPendingDeposits().Len())
	require.Zero(t, s.GetDepositBalanceToConsume())
	balance, err = s.ValidatorBalance(2)
	require.NoError(t, err)
	require.Equal(t, legacy.Amount, balance)
	balance, err = s.ValidatorBalance(0)
	require.NoError(t, err)
	require.Equal(t, pqBalance+topUp.Amount, balance)
}

func TestProcessPendingDepositsChurnOverflow(t *testing.T) {
	for version := clparams.ElectraVersion; version <= clparams.PQVersion; version++ {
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
			require.Equal(t, 1, s.GetPendingDeposits().Len())
			require.Equal(t, deposit, s.GetPendingDeposits().Get(0))
			limit := s.GetDepositBalanceToConsume()
			require.Equal(t, cfg.MinPerEpochChurnLimitElectra, limit)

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
			require.Equal(t, 1, s.GetPendingDeposits().Len())
			require.Equal(t, topUp, s.GetPendingDeposits().Get(0))
			require.Equal(t, uint64(1), s.GetDepositBalanceToConsume())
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
	first := &solid.PendingDeposit{PubKey: legacy, Amount: limit + 1}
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
	require.Zero(t, s.GetDepositBalanceToConsume())
	require.Equal(t, 4, s.GetPendingDeposits().Len())
	for i, d := range []*solid.PendingDeposit{unfinalized, tail, first, second} {
		require.Equal(t, d, s.GetPendingDeposits().Get(i))
	}
	requireRootMatchesReencoded(t, s)

	require.NoError(t, s.SetSlot(s.Slot()+cfg.SlotsPerEpoch))
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	require.NoError(t, statechange.ProcessPendingDeposits(s))
	require.Zero(t, s.GetPendingDeposits().Len())
	require.Zero(t, s.GetDepositBalanceToConsume())
	balance, err := s.ValidatorBalance(1)
	require.NoError(t, err)
	require.Equal(t, pqBalance+first.Amount, balance)
	balance, err = s.ValidatorBalance(0)
	require.NoError(t, err)
	require.Equal(t, pqBalance+tail.Amount+second.Amount, balance)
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
	require.Equal(t, 1, s.GetPendingDeposits().Len())
	require.Equal(t, last, s.GetPendingDeposits().Get(0))
	require.Zero(t, s.GetDepositBalanceToConsume())
	balance, err := s.ValidatorBalance(0)
	require.NoError(t, err)
	require.Equal(t, pqBalance+maxDeposits, balance)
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
	before := *s.NextSyncCommittee()

	require.NoError(t, statechange.ProcessEpoch(s))

	require.Equal(t, before, *s.NextSyncCommittee())
}
