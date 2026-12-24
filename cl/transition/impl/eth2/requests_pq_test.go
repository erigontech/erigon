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

package eth2_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
)

const (
	pqRequestsEpoch   = 300 // past SHARD_COMMITTEE_PERIOD for validators active from epoch 0
	pqRequestsSlot    = pqRequestsEpoch * 32
	pqParentBidSlot   = pqRequestsSlot - 1
	pqMaxEffectiveBal = 32_000_000_000
)

var (
	pqKeyA    = common.Bytes40{0xa1}
	pqKeyB    = common.Bytes40{0xb2}
	pqAddress = common.Address{0xee}
	pqVrfRoot = common.Bytes40{0x77}
	legacyKey = common.Bytes48{0x80, 0x01, 0x02}
	// Vector is computed by a Python reference of the Izar spec: the deposit key of legacyKey with
	// the builder credentials.
	legacyBuilderXMSS = common.Bytes40(hexutil.MustDecode("0xf97d00924aa6f1f378de93bd35d43ddbacb96fb1a857fc58864452463bb791440000000000000000"))
	farFutureEp       = clparams.MainnetBeaconConfig.FarFutureEpoch
)

func paddedKey(key common.Bytes40) (out common.Bytes48) {
	copy(out[8:], key[:])
	return out
}

func executionCredentials(prefix byte) (wc common.Hash) {
	wc[0] = prefix
	copy(wc[12:], pqAddress[:])
	return wc
}

func newPQRequestsState(t *testing.T) *state.CachingBeaconState {
	t.Helper()
	s := newPQState(t, pqRequestsSlot)
	s.SetLatestExecutionPayloadBid(&cltypes.ExecutionPayloadBid{Slot: pqParentBidSlot})
	s.SetFinalizedCheckpoint(solid.Checkpoint{Epoch: 2})
	return s
}

func addPQValidator(t *testing.T, s *state.CachingBeaconState, key common.Bytes40) uint64 {
	t.Helper()
	v := solid.NewValidatorPQ()
	v.SetPublicKey(paddedKey(key))
	v.SetExecutionAddress(pqAddress)
	v.SetMaxEffectiveBalance(clparams.MainnetBeaconConfig.MaxEffectiveBalanceIzar)
	v.SetEffectiveBalance(pqMaxEffectiveBal)
	v.SetExitEpoch(farFutureEp)
	v.SetWithdrawableEpoch(farFutureEp)
	require.NoError(t, s.AddValidator(v, pqMaxEffectiveBal))
	return uint64(s.ValidatorLength() - 1)
}

func addPQBuilder(s *state.CachingBeaconState, key common.Bytes40) {
	builder := &cltypes.Builder{
		Pubkey:            paddedKey(key),
		ExecutionAddress:  pqAddress,
		Balance:           pqMaxEffectiveBal,
		WithdrawableEpoch: farFutureEp,
	}
	builder.SetStateVersion(clparams.IzarVersion)
	builders := s.GetBuilders()
	builders.Append(builder)
	s.SetBuilders(builders)
}

func applyPQRequests(t *testing.T, s *state.CachingBeaconState, fill func(*cltypes.ExecutionRequests)) {
	t.Helper()
	cfg := clparams.MainnetBeaconConfig
	requests := cltypes.NewExecutionRequestsWithVersion(&cfg, clparams.IzarVersion)
	fill(requests)
	require.NoError(t, (&eth2.Impl{}).ApplyParentExecutionPayload(s, requests))
}

func TestProcessDepositRequestPQIgnoresLegacyPubkey(t *testing.T) {
	wc := executionCredentials(0x01)
	var signature common.Bytes96
	copy(signature[:], pqVrfRoot[:])
	for _, tc := range []struct {
		name        string
		pubkey      common.Bytes48
		wantDeposit bool
	}{
		{"xmss deposit is queued", paddedKey(pqKeyA), true},
		{"legacy key is ignored", legacyKey, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQRequestsState(t)
			applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
				r.Deposits.Append(&solid.DepositRequest{PubKey: tc.pubkey, WithdrawalCredentials: wc, Amount: pqMaxEffectiveBal, Signature: signature})
			})
			if tc.wantDeposit {
				require.Equal(t, 1, s.GetPendingDeposits().Len())
				require.Equal(t, &solid.PendingDeposit{PubKey: tc.pubkey, WithdrawalCredentials: wc, Amount: pqMaxEffectiveBal, Signature: signature, Slot: pqRequestsSlot}, s.GetPendingDeposits().Get(0))
			} else {
				require.Zero(t, s.GetPendingDeposits().Len())
			}
		})
	}
}

func TestProcessWithdrawalRequestPQIgnoresLegacyPubkey(t *testing.T) {
	s := newPQRequestsState(t)
	index := addPQValidator(t, s, pqKeyA)
	legacy := paddedKey(pqKeyA)
	legacy[0] = 0x80

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.Withdrawals.Append(&solid.WithdrawalRequest{SourceAddress: pqAddress, ValidatorPubKey: legacy})
	})
	exitEpoch, err := s.ValidatorExitEpoch(int(index))
	require.NoError(t, err)
	require.Equal(t, farFutureEp, exitEpoch)

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.Withdrawals.Append(&solid.WithdrawalRequest{SourceAddress: pqAddress, ValidatorPubKey: paddedKey(pqKeyA)})
	})
	exitEpoch, err = s.ValidatorExitEpoch(int(index))
	require.NoError(t, err)
	require.NotEqual(t, farFutureEp, exitEpoch)
}

func TestProcessWithdrawalRequestPQPartial(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sourceAddress common.Address
		want          bool
	}{
		{"execution address", pqAddress, true},
		{"other address", common.Address{0x01}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQRequestsState(t)
			index := addPQValidator(t, s, pqKeyA)
			require.NoError(t, s.SetValidatorBalance(int(index), pqMaxEffectiveBal+5_000_000_000))

			applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
				r.Withdrawals.Append(&solid.WithdrawalRequest{SourceAddress: tc.sourceAddress, ValidatorPubKey: paddedKey(pqKeyA), Amount: 1_000_000_000})
			})
			if !tc.want {
				require.Zero(t, s.GetPendingPartialWithdrawals().Len())
				return
			}
			require.Equal(t, 1, s.GetPendingPartialWithdrawals().Len())
			withdrawal := s.GetPendingPartialWithdrawals().Get(0)
			require.Equal(t, index, withdrawal.ValidatorIndex)
			require.Equal(t, uint64(1_000_000_000), withdrawal.Amount)
		})
	}
}

func TestProcessConsolidationRequestPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	legacy := paddedKey(pqKeyA)
	legacy[0] = 0x80
	for _, tc := range []struct {
		name          string
		sourceAddress common.Address
		source        common.Bytes48
		target        common.Bytes48
		targetMaxEB   uint64
		want          bool
	}{
		{"consolidates", pqAddress, paddedKey(pqKeyA), paddedKey(pqKeyB), cfg.MaxEffectiveBalanceIzar, true},
		{"target max effective balance plus one increment", pqAddress, paddedKey(pqKeyA), paddedKey(pqKeyB), 2*pqMaxEffectiveBal - cfg.EffectiveBalanceIncrement, true},
		{"target max effective balance too low", pqAddress, paddedKey(pqKeyA), paddedKey(pqKeyB), 2*pqMaxEffectiveBal - 2*cfg.EffectiveBalanceIncrement, false},
		{"other source address", common.Address{0x01}, paddedKey(pqKeyA), paddedKey(pqKeyB), cfg.MaxEffectiveBalanceIzar, false},
		{"same source and target", pqAddress, paddedKey(pqKeyA), paddedKey(pqKeyA), cfg.MaxEffectiveBalanceIzar, false},
		{"legacy source", pqAddress, legacy, paddedKey(pqKeyB), cfg.MaxEffectiveBalanceIzar, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQRequestsState(t)
			// Enough active balance for a consolidation churn above MIN_ACTIVATION_BALANCE.
			for i := range 300 {
				index := addPQValidator(t, s, common.Bytes40{0xc0, byte(i), byte(i >> 8)})
				require.NoError(t, s.SetEffectiveBalanceForValidatorAtIndex(int(index), cfg.MaxEffectiveBalanceIzar))
			}
			sourceIndex := addPQValidator(t, s, pqKeyA)
			targetIndex := addPQValidator(t, s, pqKeyB)
			target, err := s.ValidatorForValidatorIndex(int(targetIndex))
			require.NoError(t, err)
			updated := target.Clone()
			updated.SetMaxEffectiveBalance(tc.targetMaxEB)
			s.ValidatorSet().Set(int(targetIndex), updated)

			applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
				r.Consolidations.Append(&solid.ConsolidationRequest{SourceAddress: tc.sourceAddress, SourcePubKey: tc.source, TargetPubKey: tc.target})
			})
			exitEpoch, err := s.ValidatorExitEpoch(int(sourceIndex))
			require.NoError(t, err)
			if !tc.want {
				require.Equal(t, farFutureEp, exitEpoch)
				require.Zero(t, s.GetPendingConsolidations().Len())
				return
			}
			require.NotEqual(t, farFutureEp, exitEpoch)
			require.Equal(t, 1, s.GetPendingConsolidations().Len())
			require.Equal(t, &solid.PendingConsolidation{SourceIndex: sourceIndex, TargetIndex: targetIndex}, s.GetPendingConsolidations().Get(0))
		})
	}
}

func TestProcessBuilderExitRequestPQIgnoresLegacyPubkey(t *testing.T) {
	s := newPQRequestsState(t)
	addPQBuilder(s, pqKeyA)
	legacy := paddedKey(pqKeyA)
	legacy[0] = 0x80

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.BuilderExits.Append(&solid.BuilderExitRequest{SourceAddress: pqAddress, PubKey: legacy})
	})
	require.Equal(t, farFutureEp, s.GetBuilders().Get(0).WithdrawableEpoch)

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.BuilderExits.Append(&solid.BuilderExitRequest{SourceAddress: pqAddress, PubKey: paddedKey(pqKeyA)})
	})
	require.NotEqual(t, farFutureEp, s.GetBuilders().Get(0).WithdrawableEpoch)
}

func TestProcessBuilderDepositRequestPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	builderWC := executionCredentials(byte(cfg.BuilderWithdrawalPrefix))
	t.Run("new builder needs no signature", func(t *testing.T) {
		s := newPQRequestsState(t)
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.BuilderDeposits.Append(&solid.BuilderDepositRequest{PubKey: paddedKey(pqKeyA), WithdrawalCredentials: builderWC, Amount: 5})
		})

		require.Equal(t, 1, s.GetBuilders().Len())
		builder := s.GetBuilders().Get(0)
		require.Equal(t, paddedKey(pqKeyA), builder.Pubkey)
		require.Equal(t, uint64(5), builder.Balance)
		require.Equal(t, farFutureEp, builder.WithdrawableEpoch)
		require.Equal(t, cltypes.BuilderEncodingSize(clparams.IzarVersion), builder.EncodingSizeSSZ())
	})
	t.Run("legacy key registers its derived key and exits", func(t *testing.T) {
		s := newPQRequestsState(t)
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.BuilderDeposits.Append(&solid.BuilderDepositRequest{PubKey: legacyKey, WithdrawalCredentials: builderWC, Amount: 5})
		})

		require.Equal(t, 1, s.GetBuilders().Len())
		builder := s.GetBuilders().Get(0)
		require.Equal(t, paddedKey(legacyBuilderXMSS), builder.Pubkey)
		require.Equal(t, uint64(pqRequestsSlot/32)+cfg.MinBuilderWithdrawabilityDelay, builder.WithdrawableEpoch)
	})
	t.Run("legacy key tops up only a builder with its address", func(t *testing.T) {
		otherWC := builderWC
		otherWC[31] ^= 1
		for _, tc := range []struct {
			name        string
			address     common.Address
			wantBalance uint64
		}{
			{"same address", pqAddress, pqMaxEffectiveBal + 5},
			{"other address", common.BytesToAddress(otherWC[12:]), pqMaxEffectiveBal},
		} {
			t.Run(tc.name, func(t *testing.T) {
				s := newPQRequestsState(t)
				addPQBuilder(s, legacyBuilderXMSS)
				builders := s.GetBuilders()
				builder := *builders.Get(0)
				builder.ExecutionAddress = tc.address
				builders.Set(0, &builder)
				s.SetBuilders(builders)

				applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
					r.BuilderDeposits.Append(&solid.BuilderDepositRequest{PubKey: legacyKey, WithdrawalCredentials: builderWC, Amount: 5})
				})
				require.Equal(t, 1, s.GetBuilders().Len())
				require.Equal(t, tc.wantBalance, s.GetBuilders().Get(0).Balance)
			})
		}
	})
}

func TestProcessVoluntaryExitRequestPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	exitEpoch := func(t *testing.T, s *state.CachingBeaconState, index uint64) uint64 {
		epoch, err := s.ValidatorExitEpoch(int(index))
		require.NoError(t, err)
		return epoch
	}
	apply := func(t *testing.T, s *state.CachingBeaconState) {
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.VoluntaryExits.Append(&solid.VoluntaryExitRequest{PubKey: pqKeyA})
		})
	}

	t.Run("exits an active validator", func(t *testing.T) {
		s := newPQRequestsState(t)
		index := addPQValidator(t, s, pqKeyA)
		apply(t, s)
		require.NotEqual(t, farFutureEp, exitEpoch(t, s, index))
	})
	t.Run("validator active for too short a time", func(t *testing.T) {
		s := newPQRequestsState(t)
		index := addPQValidator(t, s, pqKeyA)
		require.NoError(t, s.SetActivationEpochForValidatorAtIndex(int(index), pqRequestsSlot/32-cfg.ShardCommitteePeriod+1))
		apply(t, s)
		require.Equal(t, farFutureEp, exitEpoch(t, s, index))
	})
	t.Run("validator with a pending partial withdrawal", func(t *testing.T) {
		s := newPQRequestsState(t)
		index := addPQValidator(t, s, pqKeyA)
		s.AppendPendingPartialWithdrawal(&solid.PendingPartialWithdrawal{ValidatorIndex: index, Amount: 1})
		apply(t, s)
		require.Equal(t, farFutureEp, exitEpoch(t, s, index))
	})
	t.Run("unknown key", func(t *testing.T) {
		s := newPQRequestsState(t)
		index := addPQValidator(t, s, pqKeyB)
		apply(t, s)
		require.Equal(t, farFutureEp, exitEpoch(t, s, index))
	})
}

func TestProcessSetSweepThresholdRequest(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	const balance = pqMaxEffectiveBal + 1_000_000_000
	request := func(address common.Address, key common.Bytes40, threshold uint64) solid.SetSweepThresholdRequest {
		return solid.SetSweepThresholdRequest{SourceAddress: address, PubKey: key, Threshold: threshold}
	}
	for _, tc := range []struct {
		name      string
		maxEB     uint64
		request   solid.SetSweepThresholdRequest
		exiting   bool
		wantMaxEB uint64
	}{
		{"lowers the threshold", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, 64_000_000_000), false, 64_000_000_000},
		{"threshold equal to the balance", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, balance), false, balance},
		{"raises the threshold to the max", 64_000_000_000, request(pqAddress, pqKeyA, cfg.MaxEffectiveBalanceIzar), false, cfg.MaxEffectiveBalanceIzar},
		{"unknown key", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyB, 64_000_000_000), false, cfg.MaxEffectiveBalanceIzar},
		{"other source address", cfg.MaxEffectiveBalanceIzar, request(common.Address{0x01}, pqKeyA, 64_000_000_000), false, cfg.MaxEffectiveBalanceIzar},
		{"exiting validator", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, 64_000_000_000), true, cfg.MaxEffectiveBalanceIzar},
		{"below the balance", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, pqMaxEffectiveBal), false, cfg.MaxEffectiveBalanceIzar},
		{"not a multiple of the increment", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, 64_000_000_001), false, cfg.MaxEffectiveBalanceIzar},
		{"above the max", cfg.MaxEffectiveBalanceIzar, request(pqAddress, pqKeyA, cfg.MaxEffectiveBalanceIzar+cfg.EffectiveBalanceIncrement), false, cfg.MaxEffectiveBalanceIzar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQRequestsState(t)
			index := addPQValidator(t, s, pqKeyA)
			require.NoError(t, s.SetValidatorBalance(int(index), balance))
			require.NoError(t, s.SetMaxEffectiveBalanceForValidatorAtIndex(int(index), tc.maxEB))
			if tc.exiting {
				require.NoError(t, s.SetExitEpochForValidatorAtIndex(int(index), pqRequestsEpoch+10))
			}
			applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
				r.SweepThresholds.Append(&tc.request)
			})
			validator, err := s.ValidatorForValidatorIndex(int(index))
			require.NoError(t, err)
			require.Equal(t, tc.wantMaxEB, validator.MaxEffectiveBalance())
		})
	}
}

func TestProcessSetSweepThresholdRequestBelowMinActivationBalance(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	s := newPQRequestsState(t)
	index := addPQValidator(t, s, pqKeyA)
	require.NoError(t, s.SetValidatorBalance(int(index), 16_000_000_000))
	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.SweepThresholds.Append(&solid.SetSweepThresholdRequest{SourceAddress: pqAddress, PubKey: pqKeyA, Threshold: cfg.MinActivationBalance - cfg.EffectiveBalanceIncrement})
	})
	validator, err := s.ValidatorForValidatorIndex(int(index))
	require.NoError(t, err)
	require.Equal(t, cfg.MaxEffectiveBalanceIzar, validator.MaxEffectiveBalance())
}
