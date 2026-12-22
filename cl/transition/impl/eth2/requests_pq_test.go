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
	"crypto/sha3"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/cltypes"
	"github.com/erigontech/erigon/cl/cltypes/solid"
	"github.com/erigontech/erigon/cl/phase1/core/state"
	"github.com/erigontech/erigon/cl/transition/impl/eth2"
	"github.com/erigontech/erigon/common"
)

const (
	pqRequestsEpoch   = 300 // past SHARD_COMMITTEE_PERIOD for validators active from epoch 0
	pqRequestsSlot    = pqRequestsEpoch * 32
	pqParentBidSlot   = pqRequestsSlot - 1
	pqMaxEffectiveBal = 32_000_000_000
)

var (
	pqKeyA      = common.Bytes40{0xa1}
	pqKeyB      = common.Bytes40{0xb2}
	pqAddress   = common.Address{0xee}
	pqVrfRoot   = common.Bytes40{0x77}
	legacyKey   = common.Bytes48{0x80, 0x01, 0x02}
	legacyXMSS  = common.Bytes40(sha3.SumSHAKE256(append(legacyKey[:], 0x00), 40))
	farFutureEp = clparams.MainnetBeaconConfig.FarFutureEpoch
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
	v.SetWithdrawalCredentials(executionCredentials(0x01))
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

func addValidatorPreregistration(s *state.CachingBeaconState, p *solid.ValidatorPreregistration) {
	list := s.GetValidatorPreregistrations()
	list.Append(p)
	s.SetValidatorPreregistrations(list)
}

func addBuilderPreregistration(s *state.CachingBeaconState, p *solid.BuilderPreregistration) {
	list := s.GetBuilderPreregistrations()
	list.Append(p)
	s.SetBuilderPreregistrations(list)
}

func TestProcessDepositRequestPQPreregistrationBinding(t *testing.T) {
	wc := executionCredentials(0x01)
	var signature common.Bytes96
	copy(signature[:], pqVrfRoot[:])
	for _, tc := range []struct {
		name        string
		pubkey      common.Bytes48
		preregKey   common.Bytes40
		preregWC    common.Hash
		preregVrf   common.Bytes40
		expiryEpoch uint64
		wantDeposit bool
		wantPrereg  bool
	}{
		{"matching binding is consumed", paddedKey(pqKeyA), pqKeyA, wc, pqVrfRoot, pqRequestsEpoch, true, false},
		{"other withdrawal credentials are ignored", paddedKey(pqKeyA), pqKeyA, executionCredentials(0x02), pqVrfRoot, pqRequestsEpoch, false, true},
		{"other vrf root is ignored", paddedKey(pqKeyA), pqKeyA, wc, common.Bytes40{0x78}, pqRequestsEpoch, false, true},
		{"expired binding applies until the sweep removes it", paddedKey(pqKeyA), pqKeyA, executionCredentials(0x02), pqVrfRoot, pqRequestsEpoch - 1, false, true},
		{"legacy key binds its derived key", legacyKey, legacyXMSS, wc, pqVrfRoot, pqRequestsEpoch, true, false},
		{"other key is not bound", paddedKey(pqKeyB), pqKeyA, executionCredentials(0x02), pqVrfRoot, pqRequestsEpoch, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newPQRequestsState(t)
			addValidatorPreregistration(s, &solid.ValidatorPreregistration{PubKey: tc.preregKey, WithdrawalCredentials: tc.preregWC, VrfRoot: tc.preregVrf, ExpiryEpoch: tc.expiryEpoch})

			applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
				r.Deposits.Append(&solid.DepositRequest{PubKey: tc.pubkey, WithdrawalCredentials: wc, Amount: pqMaxEffectiveBal, Signature: signature})
			})

			if tc.wantDeposit {
				require.Equal(t, 1, s.GetPendingDeposits().Len())
				require.Equal(t, &solid.PendingDeposit{PubKey: tc.pubkey, WithdrawalCredentials: wc, Amount: pqMaxEffectiveBal, Signature: signature, Slot: pqRequestsSlot}, s.GetPendingDeposits().Get(0))
			} else {
				require.Zero(t, s.GetPendingDeposits().Len())
			}
			require.Equal(t, tc.wantPrereg, s.GetValidatorPreregistrations().Len() == 1)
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

func TestProcessConsolidationRequestPQIgnoresLegacyPubkey(t *testing.T) {
	s := newPQRequestsState(t)
	index := addPQValidator(t, s, pqKeyA)
	legacy := paddedKey(pqKeyA)
	legacy[0] = 0x80

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.Consolidations.Append(&solid.ConsolidationRequest{SourceAddress: pqAddress, SourcePubKey: legacy, TargetPubKey: legacy})
	})
	validator, err := s.ValidatorForValidatorIndex(int(index))
	require.NoError(t, err)
	require.Equal(t, byte(0x01), validator.WithdrawalCredentials()[0])

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.Consolidations.Append(&solid.ConsolidationRequest{SourceAddress: pqAddress, SourcePubKey: paddedKey(pqKeyA), TargetPubKey: paddedKey(pqKeyA)})
	})
	validator, err = s.ValidatorForValidatorIndex(int(index))
	require.NoError(t, err)
	require.Equal(t, byte(0x02), validator.WithdrawalCredentials()[0])
}

func TestProcessBuilderExitRequestPQMatchesKeyAfterPrefix(t *testing.T) {
	s := newPQRequestsState(t)
	addPQBuilder(s, pqKeyA)
	pubkey := paddedKey(pqKeyA)
	pubkey[0] = 0x80

	applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
		r.BuilderExits.Append(&solid.BuilderExitRequest{SourceAddress: pqAddress, PubKey: pubkey})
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
		require.Equal(t, paddedKey(legacyXMSS), builder.Pubkey)
		require.Equal(t, uint64(pqRequestsSlot/32)+cfg.MinBuilderWithdrawabilityDelay, builder.WithdrawableEpoch)
	})
	t.Run("preregistration binds withdrawal credentials", func(t *testing.T) {
		s := newPQRequestsState(t)
		addBuilderPreregistration(s, &solid.BuilderPreregistration{PubKey: pqKeyA, WithdrawalCredentials: builderWC, ExpiryEpoch: pqRequestsEpoch})
		otherWC := builderWC
		otherWC[31] ^= 1
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.BuilderDeposits.Append(&solid.BuilderDepositRequest{PubKey: paddedKey(pqKeyA), WithdrawalCredentials: otherWC, Amount: 5})
		})
		require.Zero(t, s.GetBuilders().Len())
		require.Equal(t, 1, s.GetBuilderPreregistrations().Len())

		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.BuilderDeposits.Append(&solid.BuilderDepositRequest{PubKey: paddedKey(pqKeyA), WithdrawalCredentials: builderWC, Amount: 5})
		})
		require.Equal(t, 1, s.GetBuilders().Len())
		require.Zero(t, s.GetBuilderPreregistrations().Len())
	})
}

func TestProcessValidatorPreregistrationRequestPQ(t *testing.T) {
	wc := executionCredentials(0x01)
	request := &solid.ValidatorPreregistrationRequest{PubKey: pqKeyA, WithdrawalCredentials: wc, VrfRoot: pqVrfRoot}
	want := &solid.ValidatorPreregistration{PubKey: pqKeyA, WithdrawalCredentials: wc, VrfRoot: pqVrfRoot, ExpiryEpoch: pqRequestsEpoch + clparams.MainnetBeaconConfig.PreregistrationExpiryEpochs}
	apply := func(t *testing.T, s *state.CachingBeaconState) {
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) { r.ValidatorPreregistrations.Append(request) })
	}

	t.Run("appends a new record", func(t *testing.T) {
		s := newPQRequestsState(t)
		addValidatorPreregistration(s, &solid.ValidatorPreregistration{PubKey: pqKeyB, ExpiryEpoch: pqRequestsEpoch})
		apply(t, s)
		require.Equal(t, 2, s.GetValidatorPreregistrations().Len())
		require.Equal(t, want, s.GetValidatorPreregistrations().Get(1))
	})
	for _, expiry := range []uint64{pqRequestsEpoch, pqRequestsEpoch - 1} {
		t.Run(fmt.Sprintf("record expiring at epoch %d makes it a no-op", expiry), func(t *testing.T) {
			s := newPQRequestsState(t)
			existing := &solid.ValidatorPreregistration{PubKey: pqKeyA, ExpiryEpoch: expiry}
			addValidatorPreregistration(s, existing)
			apply(t, s)
			require.Equal(t, 1, s.GetValidatorPreregistrations().Len())
			require.Equal(t, existing, s.GetValidatorPreregistrations().Get(0))
		})
	}
	t.Run("full list makes it a no-op even if records expired", func(t *testing.T) {
		s := newPQRequestsState(t)
		list := s.GetValidatorPreregistrations()
		for range clparams.PreregistrationsLimit {
			list.Append(&solid.ValidatorPreregistration{PubKey: pqKeyB})
		}
		s.SetValidatorPreregistrations(list)
		apply(t, s)
		require.Equal(t, clparams.PreregistrationsLimit, s.GetValidatorPreregistrations().Len())
		require.Equal(t, pqKeyB, s.GetValidatorPreregistrations().Get(clparams.PreregistrationsLimit-1).PubKey)
	})
	t.Run("existing validator makes it a no-op", func(t *testing.T) {
		s := newPQRequestsState(t)
		addPQValidator(t, s, pqKeyA)
		apply(t, s)
		require.Zero(t, s.GetValidatorPreregistrations().Len())
	})
	t.Run("pending deposit makes it a no-op", func(t *testing.T) {
		s := newPQRequestsState(t)
		s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: paddedKey(pqKeyA)})
		apply(t, s)
		require.Zero(t, s.GetValidatorPreregistrations().Len())
	})
	t.Run("pending legacy deposit of the derived key makes it a no-op", func(t *testing.T) {
		s := newPQRequestsState(t)
		s.AppendPendingDeposit(&solid.PendingDeposit{PubKey: legacyKey})
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) {
			r.ValidatorPreregistrations.Append(&solid.ValidatorPreregistrationRequest{PubKey: legacyXMSS})
		})
		require.Zero(t, s.GetValidatorPreregistrations().Len())
	})
}

func TestProcessBuilderPreregistrationRequestPQ(t *testing.T) {
	cfg := clparams.MainnetBeaconConfig
	wc := executionCredentials(byte(cfg.BuilderWithdrawalPrefix))
	request := &solid.BuilderPreregistrationRequest{PubKey: pqKeyA, WithdrawalCredentials: wc}
	want := &solid.BuilderPreregistration{PubKey: pqKeyA, WithdrawalCredentials: wc, ExpiryEpoch: pqRequestsEpoch + cfg.PreregistrationExpiryEpochs}
	apply := func(t *testing.T, s *state.CachingBeaconState) {
		applyPQRequests(t, s, func(r *cltypes.ExecutionRequests) { r.BuilderPreregistrations.Append(request) })
	}

	t.Run("appends a new record", func(t *testing.T) {
		s := newPQRequestsState(t)
		apply(t, s)
		require.Equal(t, 1, s.GetBuilderPreregistrations().Len())
		require.Equal(t, want, s.GetBuilderPreregistrations().Get(0))
	})
	for _, expiry := range []uint64{pqRequestsEpoch, pqRequestsEpoch - 1} {
		t.Run(fmt.Sprintf("record expiring at epoch %d makes it a no-op", expiry), func(t *testing.T) {
			s := newPQRequestsState(t)
			addBuilderPreregistration(s, &solid.BuilderPreregistration{PubKey: pqKeyA, ExpiryEpoch: expiry})
			apply(t, s)
			require.Equal(t, 1, s.GetBuilderPreregistrations().Len())
			require.Equal(t, expiry, s.GetBuilderPreregistrations().Get(0).ExpiryEpoch)
		})
	}
	t.Run("full list makes it a no-op even if records expired", func(t *testing.T) {
		s := newPQRequestsState(t)
		list := s.GetBuilderPreregistrations()
		for range clparams.PreregistrationsLimit {
			list.Append(&solid.BuilderPreregistration{PubKey: pqKeyB})
		}
		s.SetBuilderPreregistrations(list)
		apply(t, s)
		require.Equal(t, clparams.PreregistrationsLimit, s.GetBuilderPreregistrations().Len())
	})
	t.Run("existing builder makes it a no-op", func(t *testing.T) {
		s := newPQRequestsState(t)
		addPQBuilder(s, pqKeyA)
		apply(t, s)
		require.Zero(t, s.GetBuilderPreregistrations().Len())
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
